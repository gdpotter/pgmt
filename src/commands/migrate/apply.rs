use crate::commands::migrate::pending::{apply_pending_migrations, preview_pending_migrations};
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
///
/// Under `dry_run` every guard still runs — a refusal is exactly what a preview
/// must surface — but nothing is subscribed, recorded or executed: the run ends
/// in the read-only preview instead of the apply loop.
async fn apply_with_module_guard(
    config: &Config,
    root_dir: &Path,
    pool: &PgPool,
    migrations: &[ParsedMigration],
    has_committed_baseline: bool,
    dry_run: bool,
    selection: &ModuleSelection,
) -> Result<()> {
    // A baseline row whose registered sections aren't all completed is a
    // crashed/incomplete `provision`. Its version must not be blindly trusted as
    // "covers everything ≤ V" — doing so would skip migrations onto a
    // half-built schema. But the untrustworthiness is scoped to what actually
    // failed to land, so scope the refusal by module (apply never resumes a
    // baseline; provision itself resumes such baselines, so this guard lives on
    // the apply command, not the shared apply loop).
    //
    // - An incomplete base section (module IS NULL) means the baseline's base
    //   content is half-built: the version is untrustworthy as a base watermark,
    //   so refuse every apply. This only arises from a crashed fresh provision
    //   that failed on a base section — adoption never runs base sections.
    // - Incomplete module sections mean only those modules are half-built. The
    //   base content of that baseline version DID land: either the base sections
    //   completed in this same provision run before the module section failed,
    //   or (adoption) the base was already caught up to the baseline version via
    //   migrations before adoption began — adoption is gated on exactly that
    //   (`established_pending_through`) and inserts the baseline main row
    //   idempotently (ON CONFLICT DO NOTHING), so a crashed adoption never moves
    //   the watermark past content the base already has. So a base-only (or
    //   any-unaffected-module) apply is safe to proceed; only refuse when the
    //   selection actually names one of the half-built modules.
    let store = TrackingStore::new(pool, &config.migration.tracking_table)?;

    // First-contact guard: in a repo that ships committed baselines, a fresh
    // target must be provisioned, not applied to. A bare `apply` against a
    // target pgmt has never written to (empty tracking → no baseline row) would
    // otherwise run migrations against a schema whose baseline was never laid
    // down, failing with raw `relation does not exist` errors. Scoped to a
    // genuinely-empty target so it can't fire on a mid-flight one, and skipped
    // entirely when the repo ships no baselines — that is the legitimate
    // apply-from-empty flow (fresh replay), which must keep working.
    if has_committed_baseline && store.main_table_is_empty().await? {
        anyhow::bail!(
            "this target has no baseline established; provision it first:\n  \
             pgmt migrate provision\n\
             `migrate apply` maintains an already-provisioned database — it does not lay \
             down baseline content, so applying migrations here would fail against a schema \
             the baseline was never applied to."
        );
    }

    let incomplete = store.incomplete_baseline_sections().await?;
    if !incomplete.is_empty() {
        // Any incomplete base section → the watermark itself is untrustworthy;
        // refuse all applies, naming the version to finish.
        let base_incomplete_version = incomplete
            .iter()
            .filter(|(_, _, module)| module.is_none())
            .map(|(version, _, _)| *version)
            .max();
        if let Some(version) = base_incomplete_version {
            anyhow::bail!(
                "baseline {version} is only partially applied — a `migrate provision` did not \
                 finish. Complete it with `pgmt migrate provision` before applying migrations."
            );
        }

        // All incomplete sections belong to specific modules. Collect the
        // affected modules and the baseline version they belong to.
        let affected_version = incomplete
            .iter()
            .map(|(version, _, _)| *version)
            .max()
            .expect("incomplete is non-empty and all rows carry a module");
        let affected_modules: BTreeSet<String> = incomplete
            .iter()
            .filter_map(|(_, _, module)| module.clone())
            .collect();
        let selection_hits: BTreeSet<&String> = affected_modules
            .iter()
            .filter(|m| selection.selects(Some(m)))
            .collect();

        let module_list = affected_modules
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let module_args = affected_modules
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .join(",");

        if !selection_hits.is_empty() {
            // The selection names a half-built module: applying its migrations
            // onto an unfinished baseline would build on a partial schema.
            anyhow::bail!(
                "module(s) {module_list} have partially applied baseline content (baseline \
                 {affected_version}) — a `migrate provision --modules {module_args}` did not \
                 finish. Complete it with `pgmt migrate provision --modules {module_args}` before \
                 applying its migrations."
            );
        }

        // The half-built modules are unaffected by this selection (e.g. a
        // base-only deploy while billing's adoption is half-done). The base
        // watermark is honest (see above), so proceed — but warn loudly so the
        // stuck adoption doesn't go unnoticed.
        eprintln!(
            "Warning: module(s) {module_list} have partially applied baseline content (baseline \
             {affected_version}) from an unfinished `migrate provision --modules {module_args}`. \
             This apply does not touch them and proceeds; complete their adoption with \
             `pgmt migrate provision --modules {module_args}`."
        );
    }

    // The stored subscription is the establishment source: guards, skip
    // notices and the crossing loop all read it through the runtime.
    let mut runtime = ModuleRuntime::load(
        pool,
        &config.migration.tracking_table,
        &root_dir.join(&config.directories.baselines),
    )
    .await?;

    if let Some(named) = selection.named() {
        // The adoption guard, crossing-aware. `apply` only ever replays
        // sections, so a never-established module whose pre-baseline state
        // lives in a committed baseline normally must be adopted via
        // `provision --modules`. BUT a brand-new module introduced by a
        // committed re-anchor whose sources this target holds whole is
        // subscribed by this apply's own crossing sweep — it needs nothing
        // from the baseline, because the crossing relabels objects the target
        // already holds. Forecast the sweep (read-only) and waive the refusal
        // for exactly those modules: whether a crossing subscribes a module
        // cannot depend on whether the deploy command happened to name it
        // (`--modules all` names every declared module, including one born at
        // a split this target is about to cross).
        // A module that would block the crossing is never in this set, and
        // (a needed-modules block implies the module carries baseline content)
        // still gets the clean baseline-content refusal below when named; when
        // not named, the real apply loop's membrane surfaces unpreempted.
        let would_subscribe = runtime.forecast_crossings(migrations).await?;
        let still_needs: Vec<String> = runtime
            .needing_baseline_content(named.iter())
            .into_iter()
            .filter(|m| !would_subscribe.contains(m))
            .collect();
        if !still_needs.is_empty() {
            anyhow::bail!(
                "adopting module(s) {} here requires baseline content — their pre-baseline \
                 state lives in the committed baseline, not the migrations.\n\
                 Adopt via: pgmt migrate provision --modules {}",
                still_needs.join(", "),
                still_needs.join(",")
            );
        }
        // Explicitly requesting a module IS its adoption — but a module the
        // crossing sweep will subscribe is subscribed by the crossing loop
        // itself (with crossing provenance and the "Crossed re-anchor"
        // message), so subscribe only the pure-replay adoptions here.
        let to_adopt: BTreeSet<String> = named
            .iter()
            .filter(|m| !would_subscribe.contains(*m))
            .cloned()
            .collect();
        if !dry_run {
            runtime.record_adopted(&to_adopt).await?;
        }
    }

    if dry_run {
        return preview_pending_migrations(pool, config, migrations, selection, &runtime).await;
    }

    let applied_any =
        apply_pending_migrations(pool, config, migrations, selection, &mut runtime).await?;
    if !applied_any {
        println!("Nothing to apply — up to date.");
    }
    Ok(())
}
