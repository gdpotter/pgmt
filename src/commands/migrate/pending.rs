//! Applying the migrations a target doesn't have yet.

use crate::commands::migrate::section_executor::{ExecutionMode, SectionExecutor};
use crate::config::Config;
use crate::migration::section_parser::MigrationSection;
use crate::migration::{ParsedMigration, parse_migration_sections, validate_sections};
use crate::migration_tracking::section_tracking::{
    RecordedSections, SectionStatus, section_statuses,
};
use crate::migration_tracking::{TrackingStore, calculate_checksum, register_migration_start};
use crate::modules::{
    ModuleRuntime, ModuleSelection, SectionClassification, SkipNotice, acquisition_pairs,
    classify_sections,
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
/// A dry run is the same run on a target that keeps none of it: every decision
/// and refusal is the real one, and only the sections' SQL is left out.
///
/// Returns whether any migration ran or resumed.
pub(super) async fn apply_pending_migrations(
    pool: &PgPool,
    config: &Config,
    migrations: &[ParsedMigration],
    selection: &ModuleSelection,
    runtime: &mut ModuleRuntime,
    dry_run: bool,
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
                work.announce(dry_run);
                work.record(pool, config).await?;
                work.run(pool, config, dry_run).await?;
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
        let statuses = section_statuses(self.sections.for_version(version))?;
        let classification = classify_sections(
            &file.sections,
            &statuses,
            vocabulary,
            selection,
            established,
        );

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
                     requested set — its sections in migration {version} are skipped. This is \
                     schema drift until a deploy names it (--modules ...,{module})."
                ),
                SkipNotice::NotEstablished => println!(
                    "Skipping module '{module}' sections in migration {version} (not established \
                     here)"
                ),
            }
        }
    }

    fn announce(&self, dry_run: bool) {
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
            let resuming = if dry_run { "Would resume" } else { "Resuming" };
            println!(
                "\n{resuming} migration {version} - {description} ({done}/{} selected sections \
                 already complete)",
                selected.len()
            );
        } else {
            let applying = if dry_run { "Would apply" } else { "Applying" };
            println!("\n{applying} migration {version} - {description}");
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
    async fn record(&self, pool: &PgPool, config: &Config) -> Result<()> {
        register_migration_start(
            pool,
            &config.migration.tracking_table,
            self.file.migration.version,
            &self.file.migration.description,
            &self.file.checksum,
            &self.sections.to_run,
            &self.sections.to_satisfy,
        )
        .await
    }

    /// Run the sections, each recorded as it completes.
    async fn run(&self, pool: &PgPool, config: &Config, dry_run: bool) -> Result<()> {
        let version = self.file.migration.version;
        let to_run = &self.sections.to_run;
        let start = Instant::now();
        let mut executor = SectionExecutor::new(
            pool.clone(),
            config.migration.tracking_table.clone(),
            SectionReporter::new(to_run.len(), false),
            ExecutionMode::deploy(dry_run),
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
        if !dry_run {
            SectionReporter::new(to_run.len(), false)
                .migration_summary(start.elapsed(), to_run.len());
        }
        Ok(())
    }
}
