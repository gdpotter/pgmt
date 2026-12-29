use crate::commands::migrate::pending::apply_pending_migrations;
use crate::commands::migrate::target::with_target;
use crate::config::Config;
use crate::migration::{ParsedMigration, discover_migrations};
use crate::migration_tracking::TrackingStore;
use crate::modules::{ModuleRuntime, ModuleSelection};
use anyhow::Result;
use sqlx::PgPool;
use std::collections::BTreeSet;
use std::path::Path;

pub async fn cmd_migrate_apply(
    config: &Config,
    root_dir: &Path,
    target: &crate::config::TargetUrl,
    dry_run: bool,
    selection: ModuleSelection,
) -> Result<()> {
    if dry_run {
        println!("Previewing migrations (dry run) - the target database will not be changed");
    } else {
        println!("Applying migrations to target database");
    }

    let migrations_dir = root_dir.join(&config.directories.migrations);
    let baselines_dir = root_dir.join(&config.directories.baselines);

    // The crossing sweep and the module guards key off committed baselines,
    // not the migrations dir — a repo whose only pending change is a re-anchor
    // baseline must still cross it. So only early-return (before connecting or
    // locking) when the migrations dir is absent AND no baseline exists; an
    // existing-but-empty migrations dir still connects.
    // `discover_migrations` / `discover_baselines` return empty for an absent
    // directory.
    let migrations = discover_migrations(&migrations_dir)?;
    let has_baselines = !crate::migration::discover_baselines(&baselines_dir)?.is_empty();
    if !migrations_dir.exists() && !has_baselines {
        println!("No migrations directory found - nothing to apply");
        return Ok(());
    }

    with_target(config, target, dry_run, async |pool| {
        apply_with_module_guard(
            config,
            root_dir,
            pool,
            &migrations,
            has_baselines,
            dry_run,
            &selection,
        )
        .await
    })
    .await
}

/// The module-aware body of `migrate apply`.
async fn apply_with_module_guard(
    config: &Config,
    root_dir: &Path,
    pool: &PgPool,
    migrations: &[ParsedMigration],
    has_committed_baseline: bool,
    dry_run: bool,
    selection: &ModuleSelection,
) -> Result<()> {
    let store = TrackingStore::new(pool, &config.migration.tracking_table)?;
    if has_committed_baseline {
        refuse_unprovisioned_target(&store).await?;
    }
    refuse_half_applied_baseline(&store, selection).await?;

    // The stored subscription is the establishment source: guards, skip
    // notices and the crossing loop all read it through the runtime.
    let mut runtime = ModuleRuntime::load(
        pool,
        &config.migration.tracking_table,
        &root_dir.join(&config.directories.baselines),
    )
    .await?;
    if let Some(named) = selection.named() {
        adopt_named_modules(&mut runtime, migrations, named).await?;
    }

    let applied_any =
        apply_pending_migrations(pool, config, migrations, selection, &mut runtime, dry_run)
            .await?;
    if !applied_any {
        println!("Nothing to apply — up to date.");
    }
    Ok(())
}

/// Refuse a target pgmt has never written to, in a project with baselines.
///
/// The migrations build on a baseline that was never laid down there, and would
/// fail with a bare `relation does not exist`. A project without baselines
/// applies its migrations from empty, which is fine.
async fn refuse_unprovisioned_target(store: &TrackingStore) -> Result<()> {
    if store.main_table_is_empty().await? {
        anyhow::bail!(
            "this target has no baseline established; provision it first:\n  \
             pgmt migrate provision\n\
             `migrate apply` maintains an already-provisioned database — it does not lay \
             down baseline content, so applying migrations here would fail against a schema \
             the baseline was never applied to."
        );
    }
    Ok(())
}

/// Refuse to build on a baseline that a `migrate provision` didn't finish.
///
/// A baseline's row says it covers every migration up to its version, which is
/// not so for the sections that never ran:
///
/// - Without one of its base sections, the version can't be trusted at all, so
///   every apply is refused.
/// - Without a module's sections, only that module is half-built. The base is
///   sound: its sections ran earlier in the same provision, or the target was
///   already caught up to the baseline, which adopting a module requires. An
///   apply that doesn't name the module goes ahead, with a warning.
///
/// Only `provision` resumes a baseline, so this check is not part of applying
/// migrations, which the two commands share.
async fn refuse_half_applied_baseline(
    store: &TrackingStore,
    selection: &ModuleSelection,
) -> Result<()> {
    let incomplete = store.incomplete_baseline_sections().await?;
    let base_version = incomplete
        .iter()
        .filter(|(_, _, module)| module.is_none())
        .map(|(version, _, _)| *version)
        .max();
    if let Some(version) = base_version {
        anyhow::bail!(
            "baseline {version} is only partially applied — a `migrate provision` did not \
             finish. Complete it with `pgmt migrate provision` before applying migrations."
        );
    }

    let Some(version) = incomplete.iter().map(|(version, _, _)| *version).max() else {
        return Ok(());
    };
    let modules: BTreeSet<&str> = incomplete
        .iter()
        .filter_map(|(_, _, module)| module.as_deref())
        .collect();
    let named = modules.iter().any(|m| selection.selects(Some(m)));
    let modules = Vec::from_iter(modules);
    let (list, args) = (modules.join(", "), modules.join(","));
    if named {
        anyhow::bail!(
            "module(s) {list} have partially applied baseline content (baseline \
             {version}) — a `migrate provision --modules {args}` did not \
             finish. Complete it with `pgmt migrate provision --modules {args}` before \
             applying its migrations."
        );
    }
    eprintln!(
        "Warning: module(s) {list} have partially applied baseline content (baseline \
         {version}) from an unfinished `migrate provision --modules {args}`. \
         This apply does not touch them and proceeds; complete their adoption with \
         `pgmt migrate provision --modules {args}`."
    );
    Ok(())
}

/// Subscribe the target to the modules this apply names, which is how a module
/// is adopted, or refuse one that needs content from a baseline.
///
/// `apply` only replays migrations, so a module whose earlier state is in a
/// baseline has to be adopted with `provision`. The exception is one that a
/// re-anchor will subscribe during this run, because the target already holds
/// all its objects under another module's name. That works without naming the
/// module, so naming it must not be refused, and the crossing records it.
async fn adopt_named_modules(
    runtime: &mut ModuleRuntime,
    migrations: &[ParsedMigration],
    named: &BTreeSet<String>,
) -> Result<()> {
    let by_crossing = runtime.forecast_crossings(migrations).await?;
    let to_adopt: BTreeSet<String> = named.difference(&by_crossing).cloned().collect();

    let need_baseline = runtime.needing_baseline_content(&to_adopt);
    if !need_baseline.is_empty() {
        anyhow::bail!(
            "adopting module(s) {} here requires baseline content — their pre-baseline \
             state lives in the committed baseline, not the migrations.\n\
             Adopt via: pgmt migrate provision --modules {}",
            need_baseline.join(", "),
            need_baseline.join(",")
        );
    }
    runtime.record_adopted(&to_adopt).await
}
