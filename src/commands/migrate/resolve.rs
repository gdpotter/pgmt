//! `migrate resolve` — explicit break-glass repair of section tracking state.
//!
//! pgmt's normal recovery model is fix-in-repo: per-section checksums let you
//! edit an unapplied section and re-run `migrate apply`, which resumes. That
//! covers the common cases and needs no out-of-band tool.
//!
//! `resolve` is the escape hatch for the states fix-in-repo can't reach, one
//! coordinate at a time (never bulk), always printing the before/after state:
//!
//! - `--mark-completed <version>/<section>`: a DBA manually hot-fixed the
//!   database and a pending/failed/running section should be recorded as done
//!   without executing it again.
//! - `--restamp <version>[/<section>]`: a consciously edited completed section
//!   needs its stored checksum re-stamped to the current file content.
//!
//! (A failed or stale section needs no verb: the next `apply` re-runs it.)
//!
//! Every mutation runs under the same advisory lock `apply`/`provision` take,
//! so resolve can't race a concurrent deploy.

use crate::commands::migrate::target::with_target;
use crate::config::Config;
use crate::migration::section_parser::MigrationSection;
use crate::migration::{discover_baselines, discover_migrations, parse_migration_sections};
use crate::migration_tracking::section_tracking::{
    SectionStatus, StoredSection, fetch_section_rows,
};
use crate::migration_tracking::{TrackingStore, calculate_checksum};
use anyhow::{Context, Result, anyhow, bail};
use sqlx::PgPool;
use std::path::Path;

/// The single mutation the operator requested. Exactly one is built by the
/// caller (clap enforces the mutual exclusion + required-one at parse time).
pub enum ResolveVerb {
    /// `<version>/<section>` — mark the section completed without running it.
    MarkCompleted(String),
    /// `<version>[/<section>]` — re-stamp completed section checksum(s).
    Restamp(String),
}

pub async fn cmd_migrate_resolve(
    config: &Config,
    root_dir: &Path,
    target: &crate::config::TargetUrl,
    verb: ResolveVerb,
    is_baseline: bool,
) -> Result<()> {
    with_target(config, target, false, async |pool| match verb {
        ResolveVerb::MarkCompleted(coord) => {
            let (version, section) = parse_coord_required_section(&coord)?;
            mark_completed(config, root_dir, pool, version, &section, is_baseline).await
        }
        ResolveVerb::Restamp(coord) => {
            let (version, section) = parse_coord_optional_section(&coord)?;
            restamp(
                config,
                root_dir,
                pool,
                version,
                section.as_deref(),
                is_baseline,
            )
            .await
        }
    })
    .await
}

/// The human label for which row space we operate on, for messages.
fn kind(is_baseline: bool) -> &'static str {
    if is_baseline { "baseline" } else { "migration" }
}

async fn mark_completed(
    config: &Config,
    root_dir: &Path,
    pool: &PgPool,
    version: u64,
    section: &str,
    is_baseline: bool,
) -> Result<()> {
    let tracking_table = &config.migration.tracking_table;
    let store = TrackingStore::new(pool, tracking_table)?;

    let status = fetch_section_rows(pool, tracking_table, version, is_baseline)
        .await?
        .into_iter()
        .find(|row| row.section_name == section)
        .map(|row| row.status)
        .ok_or_else(|| {
            anyhow!(
                "no section row exists for {} {}/{}; `resolve` never creates rows — apply the \
                 migration (or provision the baseline) so the section is registered first",
                kind(is_baseline),
                version,
                section
            )
        })?;

    // Covered means completed OR satisfied. A satisfied row is a
    // source-covered adoption record — its objects are already present and it
    // is already accounted for, so overwriting it with `completed` would be a
    // downgrade of an intentional state. Refuse both.
    if status.parse::<SectionStatus>()?.is_covered() {
        bail!(
            "section {}/{} is already {} (covered); nothing to mark — it is already accounted for",
            version,
            section,
            status
        );
    }

    // Re-stamp stored metadata from the current file when it (and the section)
    // still exist, so a manual fix followed by --mark-completed leaves the row
    // self-consistent. If the file or section is pruned, leave metadata as-is.
    let file_section =
        load_file_sections(config, root_dir, version, is_baseline)?.and_then(|(sections, _)| {
            let mut sections = sections.into_iter().enumerate();
            sections.find(|(_, s)| s.name == section)
        });

    if let Some((order, file_section)) = &file_section {
        store
            .restamp_section(version, is_baseline, *order as i32, file_section)
            .await?;
    }
    store
        .mark_section_completed(version, is_baseline, section)
        .await?;

    println!(
        "Marked {} section {}/{} completed:",
        kind(is_baseline),
        version,
        section
    );
    println!("  status: {status} -> completed");
    if file_section.is_some() {
        println!("  re-stamped checksum/mode/module from the current file");
    } else {
        println!(
            "  note: {} file (or section) not found — stored checksum/mode/module left untouched",
            kind(is_baseline)
        );
    }

    Ok(())
}

async fn restamp(
    config: &Config,
    root_dir: &Path,
    pool: &PgPool,
    version: u64,
    section: Option<&str>,
    is_baseline: bool,
) -> Result<()> {
    let tracking_table = &config.migration.tracking_table;
    let store = TrackingStore::new(pool, tracking_table)?;

    // The file must be present — re-stamping recomputes from its content.
    let (file_sections, file_checksum) =
        load_file_sections(config, root_dir, version, is_baseline)?.ok_or_else(|| {
            anyhow!(
                "no {} file found for version {}; --restamp recomputes checksums from the file, \
                 which must be present",
                kind(is_baseline),
                version
            )
        })?;

    let rows = fetch_section_rows(pool, tracking_table, version, is_baseline).await?;

    // Which sections to re-stamp: the named one (must exist + be covered), or
    // every covered section of the version. A `satisfied` row is covered and
    // immutable exactly like `completed`, so it is restampable too — a
    // consciously edited source-covered section re-stamps like any other.
    let is_covered = |row: &StoredSection| {
        row.status
            .parse::<SectionStatus>()
            .is_ok_and(|status| status.is_covered())
    };
    let targets: Vec<&StoredSection> = match section {
        Some(name) => {
            let row = rows
                .iter()
                .find(|row| row.section_name == name)
                .ok_or_else(|| {
                    anyhow!(
                        "no section row exists for {} {}/{}",
                        kind(is_baseline),
                        version,
                        name
                    )
                })?;
            if !is_covered(row) {
                bail!(
                    "section {}/{} is {} (not covered); --restamp only re-stamps covered \
                     (completed/satisfied) sections. To re-run an unapplied section, fix it in \
                     the repo and apply (the next apply re-runs failed/stale sections).",
                    version,
                    name,
                    row.status
                );
            }
            vec![row]
        }
        None => rows.iter().filter(|row| is_covered(row)).collect(),
    };

    if targets.is_empty() {
        println!(
            "No covered {} sections to re-stamp for version {}.",
            kind(is_baseline),
            version
        );
        return Ok(());
    }

    println!(
        "Re-stamping {} covered {} section(s) for version {}:",
        targets.len(),
        kind(is_baseline),
        version
    );

    for row in targets {
        let name = &row.section_name;
        // The section's index in the CURRENT file is its new section_order —
        // restamping a consciously reordered section syncs the stored order too,
        // otherwise the immutability reorder bail would keep blocking it forever.
        let (new_order, fs) = file_sections
            .iter()
            .enumerate()
            .find(|(_, s)| &s.name == name)
            .ok_or_else(|| {
                anyhow!(
                    "section '{}' is recorded as completed for {} {} but no longer exists in the \
                 file; --restamp cannot recompute a removed section",
                    name,
                    kind(is_baseline),
                    version
                )
            })?;
        let new_order = new_order as i32;

        store
            .restamp_section(version, is_baseline, new_order, fs)
            .await?;

        println!(
            "  {}: {} -> {}",
            name,
            row.checksum.as_deref().unwrap_or("(none)"),
            calculate_checksum(&fs.checksum_content())
        );
        if row.section_order != new_order {
            println!("    section_order: {} -> {new_order}", row.section_order);
        }
    }

    // Keep the main-row whole-file fingerprint current too.
    store
        .update_file_checksum(version, is_baseline, &file_checksum)
        .await?;
    println!("  refreshed the main row's file checksum");

    Ok(())
}

/// Load and parse the sections of the migration (or baseline) file for a
/// version, along with its whole-file checksum. `None` when the file is absent
/// (pruned/consolidated away).
fn load_file_sections(
    config: &Config,
    root_dir: &Path,
    version: u64,
    is_baseline: bool,
) -> Result<Option<(Vec<MigrationSection>, String)>> {
    let path = if is_baseline {
        let dir = root_dir.join(&config.directories.baselines);
        discover_baselines(&dir)?
            .into_iter()
            .find(|b| b.version == version)
            .map(|b| b.path)
    } else {
        let dir = root_dir.join(&config.directories.migrations);
        discover_migrations(&dir)?
            .into_iter()
            .find(|m| m.version == version)
            .map(|m| m.path)
    };

    let Some(path) = path else {
        return Ok(None);
    };

    let sql = std::fs::read_to_string(&path)
        .with_context(|| format!("Failed to read {}", path.display()))?;
    let sections = parse_migration_sections(&path, &sql)?;
    Ok(Some((sections, calculate_checksum(&sql))))
}

/// Parse a `<version>/<section>` coordinate where the section part is required.
fn parse_coord_required_section(coord: &str) -> Result<(u64, String)> {
    let (version_str, section) = coord.split_once('/').ok_or_else(|| {
        anyhow!(
            "expected '<version>/<section>', got '{}' — the section name is required for this \
             verb (e.g. 1700000000/create_users)",
            coord
        )
    })?;
    let version = parse_version(version_str)?;
    if section.is_empty() {
        bail!(
            "the section name is required in '<version>/<section>' (got '{}')",
            coord
        );
    }
    Ok((version, section.to_string()))
}

/// Parse a `<version>[/<section>]` coordinate where the section part is optional.
fn parse_coord_optional_section(coord: &str) -> Result<(u64, Option<String>)> {
    match coord.split_once('/') {
        Some((version_str, section)) => {
            let version = parse_version(version_str)?;
            let section = if section.is_empty() {
                None
            } else {
                Some(section.to_string())
            };
            Ok((version, section))
        }
        None => Ok((parse_version(coord)?, None)),
    }
}

fn parse_version(version_str: &str) -> Result<u64> {
    version_str
        .parse::<u64>()
        .with_context(|| format!("invalid version '{}': must be a whole number", version_str))
}
