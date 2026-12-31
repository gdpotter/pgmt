use crate::commands::migrate::pipeline::{BaselinePolicy, GenerationRequest, generate};
use crate::config::Config;
use crate::migration::StartingState;
use crate::migration::find_latest_migration;
use crate::migration::parsing::find_migration_by_version;
use anyhow::{Result, anyhow};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// `migrate update` has no `--create-baseline` flag; re-anchoring is owned by
/// `migrate new`, so point the user there rather than at a flag this subcommand
/// would reject as unknown.
const REANCHOR_HINT: &str =
    "run 'pgmt migrate new <description> --create-baseline' to emit a re-anchoring baseline.";

const NO_CHANGES_SQL: &str = "-- No changes detected\n";

/// Regenerate a migration from the current schema files: the one `version` names,
/// or the latest. An older one than the latest is renumbered.
pub async fn cmd_migrate_update(
    config: &Config,
    root_dir: &Path,
    version: Option<&str>,
    backup: bool,
    dry_run: bool,
    shadow: &crate::config::ShadowDatabase,
) -> Result<()> {
    if dry_run {
        println!("🔍 Dry-run mode: previewing changes without applying them");
    }
    match version {
        Some(version) => println!("Updating migration: {version}"),
        None => println!("Updating latest migration with current changes"),
    }

    let migrations_dir = root_dir.join(&config.directories.migrations);
    let baselines_dir = root_dir.join(&config.directories.baselines);
    std::fs::create_dir_all(&migrations_dir)?;
    std::fs::create_dir_all(&baselines_dir)?;

    let latest = find_latest_migration(&migrations_dir)?;
    let latest_version = latest.as_ref().map(|m| m.version);
    let target_migration = match version {
        None => latest.ok_or_else(|| {
            anyhow!(
                "No migrations found. Use 'pgmt migrate new <description>' to create the first migration."
            )
        })?,
        Some(version) => find_migration_by_version(&migrations_dir, version)?.ok_or_else(|| {
            anyhow!(
                "Migration '{version}' not found. Use 'pgmt migrate status' to see available migrations."
            )
        })?,
    };

    println!(
        "Found migration: {} ({})",
        target_migration.path.display(),
        target_migration.description
    );

    if backup {
        let backup_path = target_migration.path.with_extension("sql.bak");
        if dry_run {
            println!("💾 Would create backup: {}", backup_path.display());
        } else {
            std::fs::copy(&target_migration.path, &backup_path)?;
            println!("💾 Backup created: {}", backup_path.display());
        }
    }

    let is_latest = latest_version == Some(target_migration.version);

    // The latest migration keeps its version; an older one is renumbered to the
    // head of the log, since its replacement has to apply after everything that
    // already ran.
    let new_version = if is_latest {
        target_migration.version
    } else {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| anyhow!("System time is before Unix epoch: {}", e))?
            .as_secs()
    };
    let new_description = target_migration.description.clone();

    let generated = generate(
        config,
        root_dir,
        shadow,
        GenerationRequest {
            version: new_version,
            description: new_description.clone(),
            // Replayed up to the migration being rewritten, whatever version
            // its replacement takes.
            starting_state: StartingState::Before(target_migration.version),
            baseline: BaselinePolicy::IfManaged,
            reanchor_hint: REANCHOR_HINT,
            dry_run,
            stub_migration: false,
        },
    )
    .await?;

    let renumbered_filename = format!(
        "{}{}_{}.sql",
        config.migration.filename_prefix,
        new_version,
        new_description.replace(' ', "_")
    );
    let renumbered_path = migrations_dir.join(&renumbered_filename);

    if !generated.has_changes {
        if is_latest {
            println!("No changes detected - updating migration to be empty");
            if dry_run {
                println!(
                    "🔄 Would update: {} (now empty)",
                    target_migration.path.display()
                );
            } else {
                std::fs::write(&target_migration.path, NO_CHANGES_SQL)?;
                println!(
                    "Updated migration: {} (now empty)",
                    target_migration.path.display()
                );
            }
        } else {
            println!("No changes detected - conflicts resolved by other migrations");
            // An older migration is still renumbered when it has no changes.
            if dry_run {
                println!(
                    "🔄 Would rename {} → {}",
                    target_migration.version, new_version
                );
                println!("   Delete: {}", target_migration.path.display());
                println!("   Create: {}", renumbered_path.display());
            } else {
                let content = format!(
                    "-- Migration: {}\n-- Version: {}{}\n-- Generated by pgmt migrate update (renumbered from {}{})\n-- No changes needed - conflicts resolved by intervening migrations\n",
                    new_description,
                    config.migration.filename_prefix,
                    new_version,
                    config.migration.filename_prefix,
                    target_migration.version
                );
                std::fs::remove_file(&target_migration.path)?;
                std::fs::write(&renumbered_path, &content)?;
                println!(
                    "Migration {} updated to {} (no changes needed)",
                    target_migration.version, new_version
                );
                println!("Created: {}", renumbered_path.display());
            }
        }

        if !generated.partition_diverged {
            if dry_run {
                println!("🔍 Dry-run complete! No changes were made.");
            }
            return Ok(());
        }
        // Pure re-tag: fall through so the re-anchoring baseline is reported
        // and any acquisition sections are written.
    }

    match &generated.baseline {
        Some(baseline) if dry_run => {
            let verb = if is_latest { "update" } else { "create" };
            println!("🔄 Would {} baseline: {}", verb, baseline.path.display())
        }
        Some(baseline) if is_latest => {
            println!("Updated baseline: {}", baseline.path.display())
        }
        Some(baseline) => println!("Created baseline: {}", baseline.path.display()),
        None if is_latest => println!(
            "Skipping baseline update (baseline does not exist and create_baselines_by_default is false)"
        ),
        None => println!("Skipping baseline creation (create_baselines_by_default is false)"),
    }

    // `None` means there is nothing left to write: the no-changes handling
    // above already produced the file.
    if let Some(migration_sql) = &generated.migration_sql {
        if dry_run {
            println!(
                "📝 Preview: Generated migration content ({} chars)",
                migration_sql.len()
            );
            if is_latest {
                println!("🔄 Would update: {}", target_migration.path.display());
            } else {
                println!(
                    "🔄 Would rename {} → {}",
                    target_migration.version, new_version
                );
                println!("   Delete: {}", target_migration.path.display());
                println!("   Create: {}", renumbered_path.display());
            }
            println!("\n📋 Migration preview:\n{}", migration_sql);
        } else if is_latest {
            std::fs::write(&target_migration.path, migration_sql)?;
            println!("Updated migration: {}", target_migration.path.display());
        } else {
            // The no-changes fall-through (a pure re-tag with acquisitions)
            // already moved the file; only delete what still exists.
            if target_migration.path.exists() {
                std::fs::remove_file(&target_migration.path)?;
                println!("Deleted: {}", target_migration.path.display());
            }
            std::fs::write(&renumbered_path, migration_sql)?;
            println!(
                "Migration {} updated to {} (renumbered)",
                target_migration.version, new_version
            );
            println!("Created: {}", renumbered_path.display());
        }
        generated.print_destructive();
    }

    if dry_run {
        println!("🔍 Dry-run complete! No changes were made.");
    } else {
        println!("Migration update complete!");
    }
    Ok(())
}
