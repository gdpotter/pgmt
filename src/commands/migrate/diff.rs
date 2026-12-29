//! pgmt migrate diff - Detect schema drift in target database
//!
//! This command compares the target (production) database against your
//! schema files to detect drift - changes made outside of migrations.
//!
//! Use this in CI/CD pipelines to ensure production matches the expected schema.

use crate::commands::diff::diff_database;
use crate::commands::diff_output::DiffOutputArgs;
use crate::config::{Config, ShadowDatabase, TargetUrl};
use anyhow::Result;
use std::path::Path;

/// Detect drift between schema files and target database
///
/// Compares your schema files (source of truth) against the target database
/// to detect any drift - changes that were made outside of the migration process.
///
/// Returns whether the target has drifted.
pub async fn cmd_migrate_diff(
    config: &Config,
    root_dir: &Path,
    output: &DiffOutputArgs,
    target: &TargetUrl,
    shadow: &ShadowDatabase,
) -> Result<bool> {
    let drifted = diff_database(
        config,
        root_dir,
        output,
        shadow,
        target.as_str(),
        "target database",
    )
    .await?;
    if drifted {
        eprintln!("\nDrift detected! Target database differs from schema files.");
    } else {
        eprintln!("No drift detected. Target database matches schema files.");
    }
    Ok(drifted)
}
