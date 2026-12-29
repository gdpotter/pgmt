use crate::config::{Config, DevUrl, ShadowDatabase};
use crate::schema_ops::desired_and_database;
use crate::validation::validate_catalogs;
use anyhow::{Result, anyhow};
use std::path::Path;

pub async fn cmd_validate(
    config: &Config,
    root_dir: &Path,
    dev: &DevUrl,
    shadow: &ShadowDatabase,
) -> Result<()> {
    println!("🔍 Validating database against schema files...");
    let comparison =
        desired_and_database(config, root_dir, shadow, dev.as_str(), "dev database").await?;
    let result = validate_catalogs(
        &comparison.target,
        &comparison.desired.catalog,
        config,
        true,
    )?;

    if result.passed {
        println!("✅ {}", result.message);
        Ok(())
    } else {
        println!("❌ {}", result.message);
        Err(anyhow!(
            "Schema validation failed: database does not match expected schema"
        ))
    }
}
