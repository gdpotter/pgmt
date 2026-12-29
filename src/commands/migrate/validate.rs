use crate::config::{Config, ShadowDatabase};
use crate::migration::{
    StartingState, discover_migrations, find_latest_baseline, get_migration_starting_state,
};
use crate::schema_ops::desired_and_target;
use crate::validation::validate_catalogs;
use crate::validation_output::{
    BaselineInfo, ValidationFormat, ValidationOutputOptions, format_validation_output,
};
use anyhow::{Result, anyhow};
use std::path::Path;

/// Check that the baseline and migrations add up to the schema files.
pub async fn cmd_migrate_validate(
    config: &Config,
    root_dir: &Path,
    validation_options: &ValidationOutputOptions,
    shadow: &ShadowDatabase,
) -> Result<()> {
    let show_progress = !validation_options.quiet;
    let progress = |message: &str| {
        if show_progress {
            eprintln!("{message}");
        }
    };
    progress("🔍 Validating migration consistency...");

    let migrations_dir = root_dir.join(&config.directories.migrations);
    let baselines_dir = root_dir.join(&config.directories.baselines);
    std::fs::create_dir_all(&migrations_dir)?;
    std::fs::create_dir_all(&baselines_dir)?;

    // Reconstruct expected state from baseline + migration files,
    // through the same replay path migrate new/update use for their starting
    // state — both commands must see the same history.
    progress("📊 Reconstructing expected state from baseline + migration files...");
    let roles_file = root_dir.join(&config.directories.roles);
    let (baselines, migrations_from) = (&baselines_dir, &migrations_dir);
    let expected_catalog = shadow
        .with_fresh(&config.objects, Some(&roles_file), |pool| async move {
            get_migration_starting_state(
                &pool,
                StartingState::FullHistory,
                baselines,
                migrations_from,
                config,
                None,
                show_progress,
            )
            .await
        })
        .await?;

    progress("🔍 Loading desired state from current schema files...");
    let comparison = desired_and_target(
        config,
        root_dir,
        shadow,
        std::future::ready(Ok(expected_catalog)),
    )
    .await?;
    let expected_catalog = comparison.target;
    let desired_catalog = comparison.desired.catalog;

    progress(
        "🔍 Comparing expected state (baseline + migrations) vs desired state (schema files)...",
    );
    let result = validate_catalogs(
        &expected_catalog,
        &desired_catalog,
        config,
        validation_options.format == ValidationFormat::Human,
    )?;

    let all_migrations = discover_migrations(&migrations_dir)?;
    let migration_versions: Vec<u64> = all_migrations.iter().map(|m| m.version).collect();

    let baseline_info = if let Some(latest_baseline) = find_latest_baseline(&baselines_dir)? {
        Some(BaselineInfo {
            version: latest_baseline.version,
            object_count: 0,
            description: format!("baseline_V{}", latest_baseline.version),
        })
    } else {
        None
    };

    let output = format_validation_output(
        &result,
        validation_options,
        &migration_versions,
        &[], // No "unapplied" concept in CI/CD validation
        baseline_info.as_ref(),
    )?;

    println!("{}", output);

    if result.passed {
        progress("✅ Migration consistency validation passed");
        Ok(())
    } else {
        Err(anyhow!(
            "Migration validation failed: Schema files don't match expected state from baseline + migrations (found {} differences)",
            result.differences.len()
        ))
    }
}
