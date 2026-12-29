use crate::commands::migrate::pending::{apply_pending_migrations, preview_pending_migrations};
use crate::commands::migrate::target::with_target;
use crate::config::Config;
use crate::migration::baseline::{BaselineFile, apply_baseline_to_target};
use crate::migration::section_parser::MigrationSection;
use crate::migration::{discover_migrations, find_latest_baseline};
use crate::migration_tracking::section_tracking::fetch_section_rows;
use crate::migration_tracking::{TrackingStore, register_baseline_start};
use crate::modules::{ModuleRuntime, ModuleSelection, parse_section_files, remap_source_held};
use anyhow::Result;
use sqlx::PgPool;
use std::collections::BTreeSet;
use std::path::Path;

/// Provision a database from a baseline + post-baseline migrations.
///
/// Unlike `migrate apply` (which only maintains an already-established
/// database), provision is willing to lay down baseline content on a target:
/// the whole baseline on a fresh database, or — on a module project — a
/// single module's baseline sections when adopting it onto an established
/// database (`--modules`). It never diffs or generates SQL against the
/// target: everything it runs is committed (the baseline file and the
/// migration files). If baseline content collides with objects already
/// present, the section apply fails cleanly and is resumable.
pub async fn cmd_migrate_provision(
    config: &Config,
    root_dir: &Path,
    target: &crate::config::TargetUrl,
    dry_run: bool,
    selection: ModuleSelection,
) -> Result<()> {
    with_target(config, target, dry_run, async |pool| {
        provision_inner(config, root_dir, pool, dry_run, selection).await
    })
    .await
}

async fn provision_inner(
    config: &Config,
    root_dir: &Path,
    pool: &PgPool,
    dry_run: bool,
    selection: ModuleSelection,
) -> Result<()> {
    let migrations_dir = root_dir.join(&config.directories.migrations);
    let baselines_dir = root_dir.join(&config.directories.baselines);

    let store = TrackingStore::new(pool, &config.migration.tracking_table)?;
    let established = store.target_is_established().await?;
    let migrations = discover_migrations(&migrations_dir)?;
    let latest_baseline = find_latest_baseline(&baselines_dir)?;

    if let Some(named) = selection.named()
        && named.is_empty()
    {
        println!(
            "No --modules given: provisioning the unmoduled base only ({} declared module(s) \
             not included; use --modules all for everything).",
            config.modules.modules.len()
        );
    }

    // The stored subscription is the establishment source; the runtime
    // also carries the committed re-anchors so the shared apply loop can run
    // the crossing loop for any re-anchor above the derived cursor.
    let mut runtime =
        ModuleRuntime::load(pool, &config.migration.tracking_table, &baselines_dir).await?;

    let files = if selection.named().is_some() {
        parse_section_files(&migrations, &baselines_dir)?
    } else {
        Default::default()
    };

    // Already managed by pgmt: adopt any requested modules that need baseline
    // content, then behave like apply (catch up pending sections).
    if established {
        let needs_baseline = match selection.named() {
            Some(named) => runtime.needing_baseline_content(named.iter()),
            None => Vec::new(),
        };

        if !needs_baseline.is_empty() {
            // Adopt from the latest committed baseline. Provenance-cut
            // sections make an unconsumed re-anchor safe to adopt from:
            // its remap sections whose source the target holds are recorded
            // `satisfied` (objects already present under the source's name),
            // and only the plain sections + remap sections whose source the
            // target lacks actually run.
            let adoption_version = runtime
                .adoption_baseline()
                .map(|(version, _)| version)
                .expect("modules need baseline content, so an adoption baseline exists");
            let baseline = crate::migration::discover_baselines(&baselines_dir)?
                .into_iter()
                .find(|b| b.version == adoption_version)
                .expect("the adoption baseline was discovered from this directory");

            // Adoption constraint: a module's baseline sections may
            // reference its dependencies' objects, so those must already be
            // established here (or be adopted in the same run).
            for module in &needs_baseline {
                for dep in &config.modules.modules[module].depends_on {
                    if !runtime.established().contains(dep) && !needs_baseline.contains(dep) {
                        anyhow::bail!(
                            "adopting module '{}' requires its dependency '{}' on this target; \
                             adopt them together: pgmt migrate provision --modules {},{}",
                            module,
                            dep,
                            module,
                            dep
                        );
                    }
                }
            }

            // The adopted module's baseline sections assume the rest of the
            // target is at the baseline version. Refuse to write a baseline
            // row that would claim coverage the target doesn't have — require
            // the operator to roll its established modules forward first, via
            // an explicit `apply` (so any destructive established-module
            // migrations are surfaced), then re-run provision.
            let pending = crate::modules::established_pending_through(
                pool,
                &config.migration.tracking_table,
                &files,
                runtime.established(),
                baseline.version,
            )
            .await?;
            if !pending.is_empty() {
                let catch_up = if runtime.established().is_empty() {
                    "pgmt migrate apply".to_string()
                } else {
                    format!(
                        "pgmt migrate apply --modules {}",
                        runtime
                            .established()
                            .iter()
                            .cloned()
                            .collect::<Vec<_>>()
                            .join(",")
                    )
                };
                anyhow::bail!(
                    "cannot adopt module(s) {} from baseline {}: this target's established \
                     modules are not caught up to that version (migration(s) {} still pending). \
                     Roll them forward first with `{}`, then re-run provision.",
                    needs_baseline.join(", "),
                    baseline.version,
                    pending
                        .iter()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                        .join(", "),
                    catch_up,
                );
            }

            if dry_run {
                println!(
                    "Would adopt module(s) {} from baseline {} (then apply pending sections).",
                    needs_baseline.join(", "),
                    baseline.version
                );
                return Ok(());
            }

            println!(
                "Adopting module(s) {} from baseline {}...",
                needs_baseline.join(", "),
                baseline.version
            );
            let baseline = BaselineFile::read(&baseline)?;

            // Only the adopted modules' sections: the target's base (and any
            // previously established modules) already exist here — re-running
            // their baseline sections would collide. Per-section rule:
            // a remap section whose source the target already holds is recorded
            // `satisfied` (its objects are present under the source's name);
            // everything else (plain sections, remap sections whose source the
            // target lacks) runs.
            let adopted: BTreeSet<&str> = needs_baseline.iter().map(String::as_str).collect();
            let is_adopted = |section: &MigrationSection| {
                section
                    .module
                    .as_deref()
                    .is_some_and(|m| adopted.contains(m))
            };
            register_and_apply_baseline(
                pool,
                config,
                &baseline,
                &baseline.select(|section| {
                    is_adopted(section) && !remap_source_held(section, runtime.established())
                }),
            )
            .await?;

            // Record the source-covered remap sections as `satisfied`:
            // nothing ran for them, but they are accounted for so the crossing
            // and the incomplete-baseline guard see them as covered.
            let satisfied = baseline.select(|section| {
                is_adopted(section) && remap_source_held(section, runtime.established())
            });
            crate::migration_tracking::section_tracking::record_sections_satisfied(
                pool,
                &config.migration.tracking_table,
                baseline.version,
                true,
                &satisfied,
            )
            .await?;
            println!("✅ Adopted module(s) {}.", needs_baseline.join(", "));
        } else if dry_run {
            println!("Database is already provisioned; previewing any pending migrations.");
            return preview_pending_migrations(pool, config, &migrations, &selection, &runtime)
                .await;
        } else {
            println!("Database is already provisioned; applying any pending migrations.");
        }

        // Explicitly requesting a module IS its adoption: subscribe
        // any newly requested modules — both the baseline-adopted ones above
        // and pure-replay ones the apply loop below will catch up.
        if let Some(named) = selection.named() {
            runtime.record_adopted(named).await?;
        }
        let applied_any =
            apply_pending_migrations(pool, config, &migrations, &selection, &mut runtime).await?;
        if !applied_any {
            println!("Nothing to apply — up to date.");
        }
        return Ok(());
    }

    match latest_baseline {
        Some(baseline) => {
            let baseline = BaselineFile::read(&baseline)?;
            let post_baseline: Vec<_> = migrations
                .iter()
                .filter(|m| m.version > baseline.version)
                .cloned()
                .collect();

            if dry_run {
                println!(
                    "Would provision: apply baseline {} then {} migration(s).",
                    baseline.version,
                    post_baseline.len()
                );
                return Ok(());
            }

            println!("Applying baseline {}...", baseline.version);
            // Parity with apply's per-module skip line: a subset provision drops
            // the baseline sections of modules it wasn't asked for. Name them so
            // the run isn't silent about what it left out — those modules are
            // genuinely not established on this fresh target.
            report_unselected_baseline_modules(&baseline, &selection);
            register_and_apply_baseline(
                pool,
                config,
                &baseline,
                &baseline.select(|section| selection.selects(section.module.as_deref())),
            )
            .await?;

            // Provision never crosses: record the subscription from what was
            // provisioned. The baseline row just laid down seeds the derived
            // cursor to baseline.version, so every re-anchor ≤ it is moot;
            // later re-anchors among the post-baseline migrations are ordinary
            // crossings for the shared apply loop below.
            runtime
                .record_provisioned(&selection.named().cloned().unwrap_or_default())
                .await?;

            apply_pending_migrations(pool, config, &post_baseline, &selection, &mut runtime)
                .await?;
            println!("✅ Provisioned from baseline {}.", baseline.version);
        }
        None => {
            // No baseline: replay all migrations from scratch (valid on a fresh DB).
            if dry_run {
                println!(
                    "Would provision: apply {} migration(s) (no baseline).",
                    migrations.len()
                );
                return Ok(());
            }
            if migrations.is_empty() {
                println!("Nothing to provision: no baseline and no migrations found.");
                return Ok(());
            }
            println!("No baseline found; applying all migrations.");
            // Subscribe the requested modules; no baseline exists, so the
            // derived cursor stays None (and there are no re-anchors either —
            // re-anchors are baselines).
            runtime
                .record_provisioned(&selection.named().cloned().unwrap_or_default())
                .await?;
            apply_pending_migrations(pool, config, &migrations, &selection, &mut runtime).await?;
            println!("✅ Provisioned from migrations.");
        }
    }

    Ok(())
}

/// Announce the baseline sections a subset provision is skipping, one line per
/// module, in the same shape as `apply`'s "not established here" notice. Only
/// module sections the selection excludes are reported; the unmoduled base
/// always provisions and is never named.
fn report_unselected_baseline_modules(baseline: &BaselineFile, selection: &ModuleSelection) {
    let modules = baseline.sections.iter().filter_map(|s| s.module.as_deref());
    let skipped: BTreeSet<&str> = modules
        .filter(|module| !selection.selects(Some(module)))
        .collect();
    for module in skipped {
        println!(
            "Skipping module '{}' sections in baseline {} (not established here)",
            module, baseline.version
        );
    }
}

/// Register the baseline row + Pending rows for the `selected` sections
/// (first-touch, idempotent), then execute them. The registration-first order
/// gives baselines the same resume semantics as migrations.
async fn register_and_apply_baseline(
    pool: &PgPool,
    config: &Config,
    baseline: &BaselineFile,
    selected: &[(i32, MigrationSection)],
) -> Result<()> {
    let tracking_table = &config.migration.tracking_table;
    let version = baseline.version;
    let store = TrackingStore::new(pool, tracking_table)?;
    store
        .check_file_unchanged(
            version,
            true,
            &baseline.sections,
            &baseline.checksum,
            &fetch_section_rows(pool, tracking_table, version, true).await?,
            store.baseline_stored_checksum(version).await?.as_deref(),
        )
        .await?;
    register_baseline_start(
        pool,
        tracking_table,
        version,
        "baseline",
        &baseline.checksum,
        selected,
    )
    .await?;
    apply_baseline_to_target(pool, tracking_table, version, selected, &baseline.name).await
}
