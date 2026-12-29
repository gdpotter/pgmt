//! Applying the migrations a target doesn't have yet.

use crate::commands::migrate::section_executor::{ExecutionMode, SectionExecutor};
use crate::config::Config;
use crate::migration::section_parser::MigrationSection;
use crate::migration::{ParsedMigration, parse_migration_sections, validate_sections};
use crate::migration_tracking::section_tracking::{
    RecordedSections, SectionStatus, record_sections_satisfied, section_statuses,
};
use crate::migration_tracking::{
    TrackingStore, calculate_checksum, initialize_sections, register_migration_start,
};
use crate::modules::{
    ModuleRuntime, ModuleSelection, SectionClassification, SkipNotice, acquisition_pairs,
};
use crate::progress::SectionReporter;
use anyhow::{Context, Result};
use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Instant;
use tracing::debug;

/// Apply migration files to a database, skipping what it already has.
///
/// `migrate apply` and `migrate provision` both end here, so they can't
/// diverge. The caller selects which migrations to consider (provision passes
/// only those after the baseline it just applied), and works on a target opened
/// with [`with_target`](super::target::with_target), which sees to the tracking
/// tables.
///
/// Each migration is decided on, recorded and run before the next. Around that
/// goes the **crossing loop**: a re-anchor below a migration is crossed before
/// it. One at the same version is checked before the migration's sections run
/// and committed after them, because the migration itself can hold what the
/// crossing needs. A re-anchor this target can't cross fails here, so nothing at
/// or after its version runs, base sections included. The last sweep crosses the
/// re-anchors after every migration, which is how a pure re-tag lands on a
/// target that is otherwise up to date.
///
/// Returns whether any migration ran or resumed.
pub(super) async fn apply_pending_migrations(
    pool: &PgPool,
    config: &Config,
    migrations: &[ParsedMigration],
    selection: &ModuleSelection,
    runtime: &mut ModuleRuntime,
) -> Result<bool> {
    let store = TrackingStore::new(pool, &config.migration.tracking_table)?;
    // One read for the whole run: a version's rows are only used before that
    // version is written, and no version writes another's.
    let applied = AppliedState::load(pool, config, &store).await?;

    let mut applied_any = false;
    for migration in migrations {
        let version = migration.version;
        runtime
            .cross_re_anchors_through(Some(version.saturating_sub(1)))
            .await?;

        // A covered migration's file is not read: nothing in it runs here.
        let file = if applied.covered_by_baseline(version) {
            applied.report_covered(migration);
            None
        } else {
            Some(MigrationFile::read(migration)?)
        };
        let sections = file.as_ref().map_or(&[][..], |file| &file.sections);
        let crossing = runtime
            .gate_re_anchor_at(version, &acquisition_pairs(sections))
            .await?;

        if let Some(file) = &file {
            applied.check_unchanged(&store, file).await?;
            // The migration at a re-anchor's version uses the module names from
            // after it. What the target holds is still what it held before.
            let vocabulary = crossing
                .as_ref()
                .map_or(runtime.established(), |crossing| crossing.rewritten());
            let work = applied.decide(file, vocabulary, selection, runtime.established())?;
            work.report_skipped();
            if !work.is_empty() {
                applied_any = true;
                work.announce();
                work.record(pool, config).await?;
                work.run(pool, config).await?;
            }
        }

        if let Some(crossing) = crossing {
            runtime.commit_crossing(crossing).await?;
        }
    }
    runtime.cross_re_anchors_through(None).await?;

    Ok(applied_any)
}

/// A migration file, read and parsed.
struct MigrationFile<'a> {
    migration: &'a ParsedMigration,
    checksum: String,
    sections: Vec<MigrationSection>,
}

impl<'a> MigrationFile<'a> {
    fn read(migration: &'a ParsedMigration) -> Result<Self> {
        let ParsedMigration { path, version, .. } = migration;
        let sql = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read migration file: {}", path.display()))?;
        let sections = parse_migration_sections(path, &sql)
            .with_context(|| format!("Failed to parse migration {version}"))?;
        validate_sections(&sections)
            .with_context(|| format!("Invalid section configuration in migration {version}"))?;
        Ok(Self {
            migration,
            checksum: calculate_checksum(&sql),
            sections,
        })
    }
}

/// What the target had recorded when the run began.
struct AppliedState {
    /// Highest recorded baseline version, if any.
    baseline_version: Option<u64>,
    /// Migration rows only, version → stored whole-file checksum. A version can
    /// also host a baseline row (paired `--create-baseline`) whose checksum is
    /// the baseline file's, not the migration's — it must never enter the
    /// migration checksum comparison.
    applied_migrations: HashMap<u64, String>,
    sections: RecordedSections,
}

impl AppliedState {
    async fn load(pool: &PgPool, config: &Config, store: &TrackingStore) -> Result<Self> {
        let (baselines, migrations): (Vec<_>, Vec<_>) = store
            .recorded_files()
            .await?
            .into_iter()
            .partition(|(_, _, is_baseline)| *is_baseline);
        Ok(Self {
            baseline_version: baselines.iter().map(|(version, _, _)| *version).max(),
            applied_migrations: migrations
                .into_iter()
                .map(|(version, checksum, _)| (version, checksum))
                .collect(),
            sections: RecordedSections::load_migrations(pool, &config.migration.tracking_table)
                .await?,
        })
    }

    /// A recorded baseline covers every migration up to its version, so those
    /// migration files are skipped rather than applied or checksum-compared.
    fn covered_by_baseline(&self, version: u64) -> bool {
        self.baseline_version.is_some_and(|bv| version <= bv)
    }

    /// The stored whole-file checksum of a registered migration. `None` means
    /// this target has never registered the version.
    fn registered(&self, version: u64) -> Option<&String> {
        self.applied_migrations.get(&version)
    }

    /// Say that a migration is skipped because a baseline covers it.
    ///
    /// One merged late, below a baseline this target already has, was never
    /// applied and never will be: that is worth a warning. The migration paired
    /// with a baseline (`--create-baseline`) has the baseline's own version, and
    /// is covered by design.
    fn report_covered(&self, migration: &ParsedMigration) {
        let ParsedMigration {
            version,
            description,
            ..
        } = migration;
        match self.baseline_version {
            Some(baseline) if *version < baseline && self.registered(*version).is_none() => {
                eprintln!(
                    "Warning: migration {version} ({description}) is below the baseline watermark \
                     ({baseline}) and was never applied to this database. It will never run here \
                     or on any other target (fresh provisions replay only migrations after the \
                     baseline). If its changes are needed, run 'pgmt migrate update {version}' to \
                     regenerate it above the baseline."
                )
            }
            _ => debug!("Migration {version} is covered by the baseline, skipping"),
        }
    }

    async fn check_unchanged(&self, store: &TrackingStore, file: &MigrationFile<'_>) -> Result<()> {
        let version = file.migration.version;
        store
            .check_file_unchanged(
                version,
                false,
                &file.sections,
                &file.checksum,
                self.sections.for_version(version),
                self.registered(version).map(String::as_str),
            )
            .await
    }

    /// Decide what this run does with a migration, or refuse it. Writes nothing.
    ///
    /// `vocabulary` is the modules as the migration's own tags name them, and
    /// `established` those the target holds as it runs.
    fn decide<'a>(
        &self,
        file: &'a MigrationFile<'a>,
        vocabulary: &BTreeSet<String>,
        selection: &ModuleSelection,
        established: &BTreeSet<String>,
    ) -> Result<MigrationWork<'a>> {
        let version = file.migration.version;
        let registered = self.registered(version).is_some();
        let (statuses, classification) = classify_migration(
            &file.sections,
            &self.sections,
            version,
            registered,
            vocabulary,
            selection,
            established,
        )?;

        if let Some(v) = &classification.coupling_violation {
            anyhow::bail!(
                "migration {version} couples module '{}' (section '{}') ahead of selected \
                 section '{}'; deploy them together (--modules ...,{})",
                v.module,
                v.earlier_section,
                v.section,
                v.module
            );
        }
        // Registering a migration writes its section rows in the same
        // transaction, and older tables are given one per migration.
        if registered && statuses.is_empty() {
            anyhow::bail!(
                "tracking state corrupt: version {version} has a tracking row but no section \
                 rows; this should be impossible after schema migration — investigate \
                 before re-running"
            );
        }

        Ok(MigrationWork {
            file,
            statuses,
            registered,
            sections: classification,
        })
    }
}

/// What a run does with one migration.
struct MigrationWork<'a> {
    file: &'a MigrationFile<'a>,
    /// The recorded state of its sections, from before this run.
    statuses: BTreeMap<String, SectionStatus>,
    registered: bool,
    sections: SectionClassification,
}

impl MigrationWork<'_> {
    /// Nothing is left to do: every selected section is done, or none is
    /// selected. A migration like that gets no tracking row.
    fn is_empty(&self) -> bool {
        self.sections.to_run.is_empty() && self.sections.to_satisfy.is_empty()
    }

    fn report_skipped(&self) {
        let version = self.file.migration.version;
        for skip in &self.sections.skipped {
            let module = &skip.module;
            match skip.notice {
                SkipNotice::Drift => eprintln!(
                    "Warning: module '{module}' is established on this target but not in the \
                     requested set — its sections in migration {version} were skipped. This is \
                     schema drift until a deploy names it (--modules ...,{module})."
                ),
                SkipNotice::NotEstablished => println!(
                    "Skipping module '{module}' sections in migration {version} (not established \
                     here)"
                ),
            }
        }
    }

    fn announce(&self) {
        let ParsedMigration {
            version,
            description,
            ..
        } = self.file.migration;
        if self.registered {
            let selected = &self.sections.selected;
            let done = selected
                .iter()
                .filter(|(_, s)| self.statuses.get(&s.name).is_some_and(|st| st.is_covered()))
                .count();
            println!(
                "\nResuming migration {version} - {description} ({done}/{} selected sections \
                 already complete)",
                selected.len()
            );
        } else {
            println!("\nApplying migration {version} - {description}");
        }
        for (_, section) in &self.sections.to_satisfy {
            println!(
                "Section '{}' of migration {version}: source '{}' is established here — \
                 recorded satisfied (objects already present; nothing to run)",
                section.name,
                section.remaps.as_deref().unwrap_or("?"),
            );
        }
    }

    /// Record the sections this run accounts for, before any of them runs.
    ///
    /// A first registration writes the migration's row and all its section rows
    /// in one transaction, so a crash can't leave a migration with none. A
    /// resumed one adds the sections this target hasn't seen, which is what
    /// adopting a module does to past versions.
    async fn record(&self, pool: &PgPool, config: &Config) -> Result<()> {
        let tracking_table = &config.migration.tracking_table;
        let version = self.file.migration.version;
        let SectionClassification {
            to_run, to_satisfy, ..
        } = &self.sections;
        if !self.registered {
            return register_migration_start(
                pool,
                tracking_table,
                version,
                &self.file.migration.description,
                &self.file.checksum,
                to_run,
                to_satisfy,
            )
            .await;
        }
        initialize_sections(pool, tracking_table, version, false, to_run).await?;
        record_sections_satisfied(pool, tracking_table, version, false, to_satisfy).await
    }

    /// Run the sections, each recorded as it completes.
    async fn run(&self, pool: &PgPool, config: &Config) -> Result<()> {
        let version = self.file.migration.version;
        let to_run = &self.sections.to_run;
        let start = Instant::now();
        let mut executor = SectionExecutor::new(
            pool.clone(),
            config.migration.tracking_table.clone(),
            SectionReporter::new(to_run.len(), false),
            ExecutionMode::Production,
            false,
        );
        for (_, section) in to_run {
            executor
                .execute_section(version, section)
                .await
                .with_context(|| {
                    format!("Migration {version} failed at section '{}'", section.name)
                })?;
        }
        SectionReporter::new(to_run.len(), false).migration_summary(start.elapsed(), to_run.len());
        Ok(())
    }
}

/// The recorded per-section state of one migration plus the deploy verdict for
/// it. An unregistered version has no section rows, so its statuses are empty
/// and every selected section is still to run.
fn classify_migration(
    sections: &[MigrationSection],
    recorded_sections: &RecordedSections,
    version: u64,
    registered: bool,
    vocabulary: &BTreeSet<String>,
    selection: &ModuleSelection,
    established: &BTreeSet<String>,
) -> Result<(BTreeMap<String, SectionStatus>, SectionClassification)> {
    let statuses = if registered {
        section_statuses(recorded_sections.for_version(version))?
    } else {
        Default::default()
    };
    let classification =
        crate::modules::classify_sections(sections, &statuses, vocabulary, selection, established);
    Ok((statuses, classification))
}

/// Report what `migrate apply` would do, without doing any of it.
///
/// Read-only by construction: it reads the tracking tables and the migration
/// files, classifies each pending migration's sections exactly as the apply
/// loop does, and prints. No DDL runs, no tracking row is written, and no
/// re-anchor is crossed — so the preview describes the run as it stands now,
/// with each migration judged against the target's current state rather than
/// the state its predecessors would have left behind.
pub(super) async fn preview_pending_migrations(
    pool: &PgPool,
    config: &Config,
    migrations: &[ParsedMigration],
    selection: &ModuleSelection,
    runtime: &ModuleRuntime,
) -> Result<()> {
    let store = TrackingStore::new(pool, &config.migration.tracking_table)?;
    let applied = AppliedState::load(pool, config, &store).await?;

    let mut would_run_any = false;
    for migration in migrations {
        if applied.covered_by_baseline(migration.version) {
            continue;
        }

        let sections = MigrationFile::read(migration)?.sections;
        let registered = applied.registered(migration.version).is_some();
        let (
            statuses,
            SectionClassification {
                to_run,
                to_satisfy,
                selected,
                skipped,
                coupling_violation: _,
            },
        ) = classify_migration(
            &sections,
            &applied.sections,
            migration.version,
            registered,
            runtime.established(),
            selection,
            runtime.established(),
        )?;

        if to_run.is_empty() && to_satisfy.is_empty() && skipped.is_empty() {
            continue;
        }

        if !to_run.is_empty() || !to_satisfy.is_empty() {
            would_run_any = true;
            let done = selected
                .iter()
                .filter(|(_, s)| statuses.get(&s.name).is_some_and(|st| st.is_covered()))
                .count();
            if registered {
                println!(
                    "\nWould resume migration {} - {} ({}/{} selected sections already complete)",
                    migration.version,
                    migration.description,
                    done,
                    selected.len()
                );
            } else {
                println!(
                    "\nWould apply migration {} - {}",
                    migration.version, migration.description
                );
            }
        } else {
            println!(
                "\nMigration {} - {}",
                migration.version, migration.description
            );
        }

        for (_, section) in &to_run {
            println!("  Would run section '{}'", section.name);
        }
        for (_, section) in &to_satisfy {
            println!(
                "  Would record section '{}' satisfied: source '{}' is established here \
                 (objects already present; nothing to run)",
                section.name,
                section.remaps.as_deref().unwrap_or("?"),
            );
        }
        for skip in &skipped {
            match skip.notice {
                SkipNotice::Drift => println!(
                    "  Would skip module '{}' sections (established on this target but not in \
                     the requested set - this is schema drift until a deploy names it: \
                     --modules ...,{})",
                    skip.module, skip.module
                ),
                SkipNotice::NotEstablished => println!(
                    "  Would skip module '{}' sections (not established here)",
                    skip.module
                ),
            }
        }
    }

    if !would_run_any {
        println!("Nothing to apply — up to date.");
    }
    Ok(())
}
