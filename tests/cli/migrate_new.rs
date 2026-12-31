use crate::helpers::cli::{next_version_tick, with_cli_helper};
use anyhow::Result;
use predicates::prelude::*;
use std::fs;

#[cfg(not(windows))]
use expectrl::{Eof, Expect};

/// Tests for the migrate new command demonstrating both non-interactive and interactive approaches
mod migrate_new_tests {
    use super::*;

    /// Non-interactive test using assert_cmd - tests the traditional CLI approach
    #[tokio::test]
    async fn test_migrate_new_with_description_non_interactive() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Create a simple schema to generate a migration from
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100) NOT NULL);",
            )?;

            helper
                .command()
                .args(["migrate", "new", "add_users_table", "--create-baseline"])
                .assert()
                .success()
                .stdout(predicate::str::contains(
                    "Generating migration: add_users_table",
                ))
                .stdout(predicate::str::contains("Created baseline:"))
                .stdout(predicate::str::contains("Migration generation complete!"));

            let migrations = helper.list_migration_files()?;
            assert_eq!(migrations.len(), 1);
            assert!(migrations[0].contains("add_users_table"));

            let baselines = helper.list_baseline_files()?;
            assert_eq!(baselines.len(), 1);

            Ok(())
        })
        .await
    }

    /// `--empty` writes a stub to fill in by hand and never consults the
    /// schema files, so pending schema changes stay pending rather than being
    /// captured in a migration the author meant to write themselves.
    #[tokio::test]
    async fn test_migrate_new_empty_ignores_pending_schema_changes() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100) NOT NULL);",
            )?;

            helper
                .command()
                .args(["migrate", "new", "backfill_user_names", "--empty"])
                .assert()
                .success()
                .stdout(predicate::str::contains("Created empty migration:"));

            let migrations = helper.list_migration_files()?;
            assert_eq!(migrations.len(), 1);
            assert!(migrations[0].contains("backfill_user_names"));

            let sql = helper.read_migration_file(&migrations[0])?;
            assert!(
                sql.is_empty(),
                "--empty must write a stub with no SQL of its own: {sql}"
            );

            let baselines = helper.list_baseline_files()?;
            assert!(baselines.is_empty());

            Ok(())
        })
        .await
    }

    /// `--empty` suppresses the generated SQL, not the paired baseline: the
    /// stub is a real migration the author fills in by hand, so it still gets
    /// an anchor. The baseline is built from the schema files, so it is written
    /// even when the diff against history is empty.
    #[tokio::test]
    async fn test_migrate_new_empty_with_create_baseline_writes_both() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100) NOT NULL);",
            )?;

            // An ordinary migration first, so the stub below has nothing left
            // to diff and the baseline is the only reason to read the database.
            helper
                .command()
                .args(["migrate", "new", "create_users"])
                .assert()
                .success();

            tokio::time::sleep(tokio::time::Duration::from_millis(1100)).await;

            helper
                .command()
                .args([
                    "migrate",
                    "new",
                    "backfill_names",
                    "--empty",
                    "--create-baseline",
                ])
                .assert()
                .success()
                .stdout(predicate::str::contains("Created baseline:"))
                .stdout(predicate::str::contains("Created empty migration:"));

            let migrations = helper.list_migration_files()?;
            assert_eq!(migrations.len(), 2);
            let stub = migrations
                .iter()
                .find(|m| m.contains("backfill_names"))
                .expect("the stub migration");
            assert!(
                helper.read_migration_file(stub)?.is_empty(),
                "the stub keeps no SQL of its own"
            );

            let baselines = helper.list_baseline_files()?;
            assert_eq!(
                baselines.len(),
                1,
                "--empty must still produce the requested baseline"
            );
            assert!(
                helper.read_baseline_file(&baselines[0])?.contains("users"),
                "the baseline snapshots the schema files, not the empty stub"
            );

            Ok(())
        })
        .await
    }

    /// Test that baselines are NOT created by default when --create-baseline is not provided
    #[tokio::test]
    async fn test_migrate_new_without_baseline_creation() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Create a simple schema to generate a migration from
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100) NOT NULL);",
            )?;

            helper
                .command()
                .args(["migrate", "new", "add_users_table"])
                .assert()
                .success()
                .stdout(predicate::str::contains(
                    "Generating migration: add_users_table",
                ))
                .stdout(predicate::str::contains("Skipping baseline creation"))
                .stdout(predicate::str::contains("Migration generation complete!"));

            let migrations = helper.list_migration_files()?;
            assert_eq!(migrations.len(), 1);
            assert!(migrations[0].contains("add_users_table"));

            // Verify NO baseline was created (default behavior)
            let baselines = helper.list_baseline_files()?;
            assert_eq!(baselines.len(), 0);

            Ok(())
        })
        .await
    }

    /// A migration that can lose data says so when it is generated, and names the
    /// statements. One that can't doesn't.
    #[tokio::test]
    async fn test_migrate_new_names_destructive_statements() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;
            let warning = "This migration can lose data";
            let drop = r#"• DROP TABLE "public"."events";"#;
            let users = "CREATE TABLE users (id int);";
            let run = |args: &[&str]| helper.command().args(args).assert().success();

            helper.write_schema_file("a.sql", &format!("{users} CREATE TABLE events (id int);"))?;
            run(&["migrate", "new", "create"]).stdout(predicate::str::contains(warning).not());

            next_version_tick();
            helper.write_schema_file("a.sql", users)?;
            run(&["migrate", "new", "drop"])
                .stdout(predicate::str::contains(warning).and(predicate::str::contains(drop)));
            run(&["migrate", "update"])
                .stdout(predicate::str::contains(warning).and(predicate::str::contains(drop)));

            Ok(())
        })
        .await
    }

    /// Regression: omitting --create-baseline must NOT suppress a configured
    /// `create_baselines_by_default: true`. (The flag used to be merged as
    /// `Some(false)` when absent, silently overriding the yaml.)
    #[tokio::test]
    async fn test_config_create_baselines_default_survives_absent_flag() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Flip the config default to true
            let config_path = helper.project_root.join("pgmt.yaml");
            let config = fs::read_to_string(&config_path)?;
            fs::write(
                &config_path,
                config.replace(
                    "create_baselines_by_default: false",
                    "create_baselines_by_default: true",
                ),
            )?;

            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100) NOT NULL);",
            )?;

            helper
                .command()
                .args(["migrate", "new", "add_users_table"]) // no --create-baseline
                .assert()
                .success()
                .stdout(predicate::str::contains("Created baseline:"));

            let baselines = helper.list_baseline_files()?;
            assert_eq!(
                baselines.len(),
                1,
                "config create_baselines_by_default: true must produce a baseline without the flag"
            );

            Ok(())
        })
        .await
    }

    /// Interactive test using expectrl - tests the prompting behavior
    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_migrate_new_interactive_prompting() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Create a simple schema to generate a migration from
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100) NOT NULL);",
            )?;

            // Test the command without description (should prompt)
            let mut session = helper.interactive_command(&["migrate", "new"]).await?;

            // Wait for prompt and respond
            session.expect("Enter migration description")?;
            session.send_line("add_users_from_prompt")?;

            // Verify success messages
            session.expect("Generating migration: add_users_from_prompt")?;
            session.expect("Migration generation complete!")?;

            // Wait for process to complete
            session.expect(Eof)?;

            // Verify migration file was created with correct description
            let migrations = helper.list_migration_files()?;
            assert_eq!(migrations.len(), 1);
            assert!(migrations[0].contains("add_users_from_prompt"));

            // Verify NO baseline was created (default behavior)
            let baselines = helper.list_baseline_files()?;
            assert_eq!(baselines.len(), 0);

            Ok(())
        })
        .await
    }

    /// Test validation errors and re-prompting - simplified version
    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_migrate_new_validation_and_error_handling() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Create a simple schema
            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL);")?;

            let mut session = helper.interactive_command(&["migrate", "new"]).await?;

            // Just test basic prompting and valid input (skip complex validation testing)
            session.expect("Enter migration description")?;
            session.send_line("valid_migration_name")?;
            session.expect("Generating migration: valid_migration_name")?;
            session.expect("Migration generation complete!")?;

            session.expect(Eof)?;

            // Verify the migration was created with the valid name
            let migrations = helper.list_migration_files()?;
            assert_eq!(migrations.len(), 1);
            assert!(migrations[0].contains("valid_migration_name"));

            Ok(())
        })
        .await
    }

    /// Test very long description validation
    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_migrate_new_long_description_validation() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL);")?;

            let mut session = helper.interactive_command(&["migrate", "new"]).await?;

            session.expect("Enter migration description")?;

            // Send a description that's too long (over 100 characters)
            let long_description = "a".repeat(101);
            session.send_line(&long_description)?;

            // Should see error and re-prompt
            session.expect("Description must be 100 characters or less")?;
            session.expect("Enter migration description")?;

            // Provide valid input
            session.send_line("reasonable_length_description")?;
            session.expect("Generating migration: reasonable_length_description")?;
            session.expect("Migration generation complete!")?;

            session.expect(Eof)?;

            Ok(())
        })
        .await
    }

    /// Test that CLI arguments still work when description is provided directly
    #[tokio::test]
    async fn test_migrate_new_bypasses_prompt_when_description_provided() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL);")?;

            // When description is provided, should not prompt at all
            helper
                .command()
                .args(["migrate", "new", "direct_description"])
                .assert()
                .success()
                .stdout(predicate::str::contains(
                    "Generating migration: direct_description",
                ))
                .stdout(predicate::str::contains("Migration generation complete!"))
                // Should NOT contain the prompt text
                .stdout(predicate::str::contains("Enter migration description").not());

            let migrations = helper.list_migration_files()?;
            assert_eq!(migrations.len(), 1);
            assert!(migrations[0].contains("direct_description"));

            Ok(())
        })
        .await
    }

    /// Test help output
    #[tokio::test]
    async fn test_migrate_new_help() -> Result<()> {
        with_cli_helper(async |helper| {
            helper
                .command()
                .args(["migrate", "new", "--help"])
                .assert()
                .success()
                .stdout(predicate::str::contains("Generate migration from diff"))
                .stdout(predicate::str::contains("Description for the migration"));

            Ok(())
        })
        .await
    }

    /// Test that migrate new respects custom directory paths from config
    #[tokio::test]
    async fn test_migrate_new_uses_custom_directories() -> Result<()> {
        with_cli_helper(async |helper| {
            // Create custom directories instead of the defaults
            let custom_migrations = "custom_migrations";
            let custom_baselines = "custom_baselines";
            fs::create_dir_all(helper.project_root.join("schema"))?;
            fs::create_dir_all(helper.project_root.join(custom_migrations))?;
            fs::create_dir_all(helper.project_root.join(custom_baselines))?;

            // Write config with custom directory names
            let config_content = format!(
                r#"databases:
  dev_url: {}
  shadow:
    auto: false
    url: {}

directories:
  schema_dir: schema/
  migrations_dir: {}/
  baselines_dir: {}/
  roles_file: roles.sql

migration:
  validate_baseline_consistency: true
  create_baselines_by_default: false
"#,
                helper.dev_database_url,
                helper.shadow_database_url,
                custom_migrations,
                custom_baselines,
            );
            fs::write(helper.project_root.join("pgmt.yaml"), config_content)?;

            // Create a schema file
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100) NOT NULL);",
            )?;

            // Run migrate new with --create-baseline
            helper
                .command()
                .args(["migrate", "new", "custom_dir_test", "--create-baseline"])
                .assert()
                .success()
                .stdout(predicate::str::contains(
                    "Generating migration: custom_dir_test",
                ))
                .stdout(predicate::str::contains("Created baseline:"))
                .stdout(predicate::str::contains("Migration generation complete!"));

            // Verify migration was created in the custom directory
            let custom_migration_files: Vec<_> =
                fs::read_dir(helper.project_root.join(custom_migrations))?
                    .filter_map(|e| e.ok())
                    .filter(|e| e.path().extension().is_some_and(|ext| ext == "sql"))
                    .collect();
            assert_eq!(
                custom_migration_files.len(),
                1,
                "Expected 1 migration in custom_migrations/"
            );
            let migration_name = custom_migration_files[0]
                .file_name()
                .to_string_lossy()
                .to_string();
            assert!(migration_name.contains("custom_dir_test"));

            // Verify baseline was created in the custom directory
            let custom_baseline_files: Vec<_> =
                fs::read_dir(helper.project_root.join(custom_baselines))?
                    .filter_map(|e| e.ok())
                    .filter(|e| e.path().extension().is_some_and(|ext| ext == "sql"))
                    .collect();
            assert_eq!(
                custom_baseline_files.len(),
                1,
                "Expected 1 baseline in custom_baselines/"
            );

            // Verify nothing was created in the default directories
            let default_migrations = helper.project_root.join("migrations");
            let default_baselines = helper.project_root.join("schema_baselines");
            assert!(
                !default_migrations.exists(),
                "Default migrations/ directory should not exist"
            );
            assert!(
                !default_baselines.exists(),
                "Default schema_baselines/ directory should not exist"
            );

            Ok(())
        })
        .await
    }
}
