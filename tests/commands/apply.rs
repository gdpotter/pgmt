/// Tests for pgmt apply command functionality
/// These tests verify the actual apply command interface and behavior
use anyhow::Result;
use pgmt::commands::apply::{ExecutionMode, cmd_apply};
use pgmt::config::{
    ConfigBuilder, ConfigInput, DatabasesInput, DevUrlArgs, DirectoriesInput, ShadowDatabaseInput,
    ShadowUrlArgs,
};
use std::fs;
use tempfile::TempDir;

/// Test that apply command interface exists and has expected error handling
#[tokio::test]
async fn test_apply_command_error_handling() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let root_dir = temp_dir.path();

    // Create empty schema directory
    let schema_dir = root_dir.join("schema");
    fs::create_dir_all(&schema_dir)?;

    // Create minimal config with invalid database URL to test error handling
    let config_input = ConfigInput {
        modules: None,
        databases: Some(DatabasesInput {
            dev_url: Some("postgres://invalid-host:9999/invalid-db".to_string()),
            shadow_url: None,
            target_url: None,
            shadow: Some(ShadowDatabaseInput {
                auto: Some(true),
                reset: None,
                url: None,
                docker: None,
            }),
        }),
        directories: Some(DirectoriesInput {
            schema_dir: Some("schema".to_string()),
            migrations_dir: None,
            baselines_dir: None,
            roles_file: None,
        }),
        objects: None,
        migration: None,
        schema: None,
    };

    let config = ConfigBuilder::new()
        .with_file(config_input.clone())
        .resolve()?;
    let dev = DevUrlArgs::default().resolve(&config_input)?;
    let shadow = ShadowUrlArgs::default().resolve(&config_input)?;

    // Test that apply command fails gracefully with invalid config
    let result = cmd_apply(&config, root_dir, ExecutionMode::DryRun, &dev, &shadow).await;
    assert!(
        result.is_err(),
        "Apply command should fail with invalid database URL"
    );

    let error_msg = result.unwrap_err().to_string();
    assert!(!error_msg.is_empty(), "Error message should not be empty");

    Ok(())
}
