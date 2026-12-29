//! pgmt diff - Compare schema files against development database
//!
//! This command shows what changes would be applied by `pgmt apply`.
//! It compares your schema files (source of truth) to the dev database.

use super::diff_output::{DiffContext, DiffOutputArgs, output_diff};
use crate::config::{Config, DevUrl, ShadowDatabase};
use crate::diff::plan;
use crate::schema_ops::desired_and_database;
use anyhow::Result;
use std::path::Path;

/// Compare schema files against development database
///
/// This shows what `pgmt apply` would do - the differences between
/// your schema files and the current state of the dev database. Returns whether
/// there are any.
pub async fn cmd_diff(
    config: &Config,
    root_dir: &Path,
    output: &DiffOutputArgs,
    dev: &DevUrl,
    shadow: &ShadowDatabase,
) -> Result<bool> {
    diff_database(
        config,
        root_dir,
        output,
        shadow,
        dev.as_str(),
        "dev database",
    )
    .await
}

/// Print what it would take to bring a database in line with the schema files.
/// Returns whether they differ.
pub(super) async fn diff_database(
    config: &Config,
    root_dir: &Path,
    output: &DiffOutputArgs,
    shadow: &ShadowDatabase,
    url: &str,
    label: &str,
) -> Result<bool> {
    eprintln!("Comparing schema files with {label}...\n");
    let comparison = desired_and_database(config, root_dir, shadow, url, label).await?;
    let (database, schema) = (comparison.target, comparison.desired.catalog);

    let steps = plan(&database, &schema)?;
    let context = DiffContext::new(label, "schema files");
    output_diff(&steps, output, &context, &database, &schema)?;
    Ok(!steps.is_empty())
}
