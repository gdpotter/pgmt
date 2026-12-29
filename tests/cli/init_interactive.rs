//! CLI tests for pgmt init command
//! These tests verify the init command integration and basic functionality

use anyhow::Result;
use pgmt::commands::init::import::ImportSource;
use std::fs;
use tempfile::TempDir;
// Only run interactive tests on Unix-like systems where expectrl is available

// TODO: Implement interactive tests once the CliTestHelper is properly accessible
// The tests below would require the full interactive pgmt init command to be implemented

#[cfg(not(windows))]
#[tokio::test]
async fn test_init_interactive_help() -> anyhow::Result<()> {
    use crate::helpers::cli::with_cli_helper;
    use expectrl::{Eof, Expect};

    with_cli_helper(async |helper| {
        // Test init help command interactively
        let mut session = helper.interactive_command(&["init", "--help"]).await?;

        // Wait for the help output
        session.expect("Initialize")?;
        session.expect(Eof)?;

        Ok(())
    })
    .await
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_init_command_with_flags() -> anyhow::Result<()> {
    use crate::helpers::cli::with_cli_helper;

    with_cli_helper(async |helper| {
        // Test init command with database URL flag (should work without prompting)
        let result = helper
            .command()
            .args(["init", "--dev-url", "postgres://test/db", "--help"])
            .assert();

        result.success();

        Ok(())
    })
    .await
}

#[cfg(windows)]
#[test]
fn test_init_windows_compatibility() {
    // Test basic init functionality that works on Windows
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("pgmt");
    cmd.args(["init", "--help"]);

    // Should succeed and show init help
    cmd.assert().success();
}

#[test]
fn test_init_cli_help_non_interactive() {
    // This test can run on all platforms using assert_cmd
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("pgmt");
    cmd.args(["init", "--help"]);

    let output = cmd.assert().success();
    let stdout = std::str::from_utf8(&output.get_output().stdout).unwrap();

    // Verify help text contains key information
    assert!(stdout.contains("init"));
    assert!(stdout.contains("Initialize") || stdout.contains("initialize"));
}

#[test]
fn test_init_command_exists_in_cli() {
    // Verify that the init subcommand is recognized
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("pgmt");
    cmd.args(["help", "init"]);

    // Should succeed and show init help
    cmd.assert().success();
}

#[test]
fn test_pgmt_version() {
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("pgmt");
    cmd.args(["--version"]);

    cmd.assert().success();
}

/// Test the init workflow components that can be tested without full interactivity
#[test]
fn test_init_workflow_components() -> Result<()> {
    use pgmt::commands::init::{BaselineCreationConfig, InitOptions, ObjectManagementConfig};
    use pgmt::config::types::Directories;
    use pgmt::prompts::ShadowDatabaseInput;
    use std::path::PathBuf;

    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();
    let dir_defaults = Directories::default();

    // Test that we can create InitOptions struct
    let options = InitOptions {
        project_dir: project_path.clone(),
        dev_database_url: "postgres://localhost/test".to_string(),
        shadow_config: ShadowDatabaseInput::Auto,
        shadow_pg_version: None,
        detected_pg_version: None,
        schema_dir: PathBuf::from("schema"),
        migrations_dir: dir_defaults.migrations.clone(),
        baselines_dir: dir_defaults.baselines.clone(),
        import_source: None,
        object_config: ObjectManagementConfig::default(),
        baseline_config: BaselineCreationConfig::default(),
        tracking_table: pgmt::config::types::TrackingTable::default(),
        roles_file: None,
        objects: Default::default(),
        substrate_exclusions: Vec::new(),
    };

    // Test project structure creation
    pgmt::commands::init::project::create_project_structure(&options)?;

    // Verify structure was created
    assert!(project_path.join("schema").exists());
    assert!(project_path.join("migrations").exists());
    assert!(project_path.join("schema_baselines").exists());

    // Test config file generation
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Verify config was created
    assert!(project_path.join("pgmt.yaml").exists());

    let config_content = fs::read_to_string(project_path.join("pgmt.yaml"))?;
    assert!(config_content.contains("postgres://localhost/test"));
    assert!(config_content.contains("auto: true"));

    Ok(())
}

/// Test error handling in init workflow
#[test]
fn test_init_workflow_error_handling() -> Result<()> {
    use pgmt::commands::init::{BaselineCreationConfig, InitOptions, ObjectManagementConfig};
    use pgmt::config::types::Directories;
    use pgmt::prompts::ShadowDatabaseInput;
    use std::path::PathBuf;

    // Test with non-existent import file
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();
    let non_existent_file = temp_dir.path().join("does_not_exist.sql");
    let dir_defaults = Directories::default();

    let options = InitOptions {
        project_dir: project_path.clone(),
        dev_database_url: "postgres://localhost/test".to_string(),
        shadow_config: ShadowDatabaseInput::Auto,
        shadow_pg_version: None,
        detected_pg_version: None,
        schema_dir: PathBuf::from("schema"),
        migrations_dir: dir_defaults.migrations.clone(),
        baselines_dir: dir_defaults.baselines.clone(),
        import_source: Some(ImportSource::SqlFile(non_existent_file)),
        object_config: ObjectManagementConfig::default(),
        baseline_config: BaselineCreationConfig::default(),
        tracking_table: pgmt::config::types::TrackingTable::default(),
        roles_file: None,
        objects: Default::default(),
        substrate_exclusions: Vec::new(),
    };

    // Project structure creation should still work
    let result = pgmt::commands::init::project::create_project_structure(&options);
    assert!(result.is_ok());

    // Config generation should work
    let result =
        pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir);
    assert!(result.is_ok());

    // Import validation would be handled separately in the import logic

    Ok(())
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_init_with_dev_url_flag() -> Result<()> {
    use crate::helpers::cli::with_cli_helper;

    with_cli_helper(async |helper| {
        // Test init with --dev-url flag (should work without prompting)
        let result = helper
            .command()
            .args([
                "init",
                "--dev-url",
                "postgres://localhost/test_db",
                "--help",
            ])
            .assert();

        // Should succeed (help flag prevents actual init)
        result.success();

        Ok(())
    })
    .await
}

/// Test that CLI handles existing config files appropriately
#[tokio::test]
async fn test_init_with_existing_config() -> Result<()> {
    use crate::helpers::cli::with_cli_helper;

    with_cli_helper(async |helper| {
        helper.init_project()?;

        // Test init in directory that already has a pgmt.yaml
        let result = helper
            .command()
            .args(["init", "--dev-url", "postgres://test/db"])
            .assert();

        let output = result.get_output();
        let stdout_str = std::str::from_utf8(&output.stdout).unwrap_or("");
        let stderr_str = std::str::from_utf8(&output.stderr).unwrap_or("");

        // Should handle existing config appropriately (provide some feedback)
        let has_meaningful_output = !stdout_str.is_empty() || !stderr_str.is_empty();
        assert!(
            has_meaningful_output,
            "Init should provide feedback when config already exists"
        );

        Ok(())
    })
    .await
}

/// Test that --fresh flag help is available
#[test]
fn test_init_fresh_flag_in_help() {
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("pgmt");
    cmd.args(["init", "--help"]);

    let output = cmd.assert().success();
    let stdout = std::str::from_utf8(&output.get_output().stdout).unwrap();

    // Verify --fresh flag is documented in help
    assert!(
        stdout.contains("--fresh"),
        "Help should document --fresh flag"
    );
}

/// Test directory customization flags
#[test]
fn test_init_directory_flags_in_help() {
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("pgmt");
    cmd.args(["init", "--help"]);

    let output = cmd.assert().success();
    let stdout = std::str::from_utf8(&output.get_output().stdout).unwrap();

    // Verify directory flags are documented in help
    assert!(
        stdout.contains("--migrations-dir"),
        "Help should document --migrations-dir flag"
    );
    assert!(
        stdout.contains("--baselines-dir"),
        "Help should document --baselines-dir flag"
    );
    assert!(
        stdout.contains("--schema-dir"),
        "Help should document --schema-dir flag"
    );
}

/// Re-init reads defaults straight from the existing ConfigInput — no mirror
/// struct in between, so every config field is available to the prompts.
/// Exercises the non-interactive (--defaults) path: existing values must win
/// over built-in defaults.
#[tokio::test]
async fn test_gather_uses_existing_config_as_defaults() -> Result<()> {
    use clap::Parser;

    let args = pgmt::commands::init::InitArgs::try_parse_from([
        "init",
        "--defaults",
        "--no-import",
        "--no-baseline",
    ])?;

    // port 1 is never listening: the best-effort extension detection must
    // fail fast and silently rather than block the gather
    let existing: pgmt::config::types::ConfigInput = serde_norway::from_str(
        r#"
databases:
  dev_url: postgres://localhost:1/reinit_db
directories:
  schema_dir: db/schema
  migrations_dir: db/migrations
  baselines_dir: db/baselines
objects:
  include:
    schemas: [public]
"#,
    )?;

    let options =
        pgmt::commands::init::prompts::gather_init_options_with_args(&args, Some(&existing))
            .await?;

    assert_eq!(options.dev_database_url, "postgres://localhost:1/reinit_db");
    assert_eq!(options.schema_dir, std::path::PathBuf::from("db/schema"));
    assert_eq!(options.migrations_dir, "db/migrations");
    assert_eq!(options.baselines_dir, "db/baselines");
    assert_eq!(options.objects.include.schemas, vec!["public".to_string()]);

    Ok(())
}

/// The shadow flags express three mutually exclusive modes; clap must reject
/// contradictory combinations so the precedence chain in gather never sees them.
#[test]
fn test_shadow_flag_constraints() {
    use clap::Parser;
    use pgmt::commands::init::InitArgs;

    // --shadow-platform is meaningless without --shadow-image
    assert!(InitArgs::try_parse_from(["init", "--shadow-platform", "linux/amd64"]).is_err());

    // --shadow-image conflicts with the auto-shadow flags
    assert!(
        InitArgs::try_parse_from(["init", "--shadow-image", "x", "--shadow-pg-version", "16"])
            .is_err()
    );
    assert!(InitArgs::try_parse_from(["init", "--shadow-image", "x", "--auto-shadow"]).is_err());

    // --shadow-url conflicts with every other shadow flag
    assert!(
        InitArgs::try_parse_from(["init", "--shadow-url", "u", "--shadow-image", "x"]).is_err()
    );
    assert!(InitArgs::try_parse_from(["init", "--shadow-url", "u", "--auto-shadow"]).is_err());
    assert!(
        InitArgs::try_parse_from(["init", "--shadow-url", "u", "--shadow-pg-version", "16"])
            .is_err()
    );

    // Valid combinations parse
    assert!(
        InitArgs::try_parse_from([
            "init",
            "--shadow-image",
            "postgis/postgis:16-3.5",
            "--shadow-platform",
            "linux/amd64"
        ])
        .is_ok()
    );
    assert!(InitArgs::try_parse_from(["init", "--shadow-url", "postgres://x/y"]).is_ok());
    assert!(
        InitArgs::try_parse_from(["init", "--auto-shadow", "--shadow-pg-version", "16"]).is_ok()
    );
}

/// `pgmt init --defaults` is fully non-interactive: it succeeds with stdin not
/// a terminal, its banner does not claim schema files were written when no
/// import ran, and a second run updates the existing pgmt.yaml instead of
/// failing on a prompt.
#[test]
fn test_init_defaults_is_non_interactive_and_banner_is_truthful() -> Result<()> {
    use std::process::{Command, Stdio};

    let temp_dir = TempDir::new()?;
    let project_dir = temp_dir.path();

    let first = Command::new(env!("CARGO_BIN_EXE_pgmt"))
        .current_dir(project_dir)
        .args(["init", "--defaults"])
        .stdin(Stdio::null())
        .output()?;

    let stdout = String::from_utf8_lossy(&first.stdout).to_string();
    let stderr = String::from_utf8_lossy(&first.stderr).to_string();
    assert!(
        first.status.success(),
        "first init failed\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        !stdout.contains("directory with modular files"),
        "banner claims modular files were written, but nothing was imported:\n{stdout}"
    );
    assert!(
        stdout.contains("directory (empty"),
        "banner should say the schema directory is empty:\n{stdout}"
    );
    assert!(project_dir.join("pgmt.yaml").exists());

    let schema_dir = project_dir.join("schema");
    let sql_files = count_sql_files(&schema_dir);
    assert_eq!(sql_files, 0, "no schema files should have been written");

    // Second run: an existing pgmt.yaml must be updated without a prompt.
    let second = Command::new(env!("CARGO_BIN_EXE_pgmt"))
        .current_dir(project_dir)
        .args(["init", "--defaults"])
        .stdin(Stdio::null())
        .output()?;

    let stdout2 = String::from_utf8_lossy(&second.stdout).to_string();
    let stderr2 = String::from_utf8_lossy(&second.stderr).to_string();
    assert!(
        second.status.success(),
        "re-init failed\nstdout:\n{stdout2}\nstderr:\n{stderr2}"
    );
    assert!(
        !stderr2.contains("not a terminal"),
        "re-init hit an interactive prompt:\n{stderr2}"
    );
    assert!(
        stdout2.contains("Update mode"),
        "re-init should take the update path:\n{stdout2}"
    );

    Ok(())
}

fn count_sql_files(dir: &std::path::Path) -> usize {
    let mut count = 0;
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                count += count_sql_files(&path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("sql") {
                count += 1;
            }
        }
    }
    count
}

/// Updating an existing project works on the shadow its pgmt.yaml describes: a
/// `reset: branch` database is never written to, and a `reset: clean` one keeps
/// the schemas the project excludes.
#[cfg(not(windows))]
#[tokio::test]
async fn test_reinit_respects_the_shadow_settings() -> Result<()> {
    use crate::helpers::cli::with_cli_helper;
    use expectrl::{Eof, Expect};
    use std::time::Duration;

    for (reset, table) in [("branch", "public.kept"), ("clean", "auth.kept")] {
        with_cli_helper(async |helper| {
            let shadow = helper.connect_to_shadow_db().await?;
            let setup = format!("CREATE SCHEMA auth; CREATE TABLE {table} (id int)");
            sqlx::raw_sql(sqlx::AssertSqlSafe(setup))
                .execute(&shadow)
                .await?;
            shadow.close().await;
            let dev = helper.connect_to_dev_db().await?;
            sqlx::raw_sql("CREATE TABLE imported (id int)")
                .execute(&dev)
                .await?;
            dev.close().await;

            fs::write(
                helper.project_root.join("pgmt.yaml"),
                format!(
                    "databases:\n  shadow:\n    url: {}\n    reset: {reset}\n\
                     objects:\n  exclude:\n    schemas: [auth]\n",
                    helper.shadow_database_url
                ),
            )?;

            let args = [
                "init",
                "--dev-url",
                &helper.dev_database_url,
                "--shadow-url",
                &helper.shadow_database_url,
                "--no-baseline",
            ];
            let mut session = helper.interactive_command(&args).await?;
            let source_url = format!("{}\r", helper.dev_database_url);
            for (shown, keys) in [
                ("Cancel - keep", "\r"),
                // Up from the first choice wraps around to the last.
                ("Live database connection", "k\r"),
                ("Source database URL", source_url.as_str()),
                ("No, cancel", "\r"),
                ("] public", "\r"),
            ] {
                session.expect(shown)?;
                // The menu starts reading keys only after it is drawn.
                tokio::time::sleep(Duration::from_millis(300)).await;
                session.send(keys)?;
            }
            session.expect("Schema validation passed")?;
            session.expect("Project initialized")?;
            session.expect(Eof)?;

            let shadow = helper.connect_to_shadow_db().await?;
            let kept: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                .bind(table)
                .fetch_one(&shadow)
                .await?;
            shadow.close().await;
            assert!(kept, "init dropped {table} from a `reset: {reset}` shadow");
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    }
    Ok(())
}
