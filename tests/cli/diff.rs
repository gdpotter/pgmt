/// Tests for pgmt diff command
/// Verifies CLI interface, output formats, and source comparison
use crate::helpers::cli::with_cli_helper;
use crate::helpers::harness::with_test_db;
use anyhow::Result;
use predicates::prelude::*;

mod diff_basic {
    use super::*;

    /// Test basic diff command with no arguments (dev → schema)
    #[tokio::test]
    async fn test_diff_default_no_changes() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Create schema
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100));",
            )?;

            // Apply schema to dev database
            helper
                .command()
                .args(["apply", "--force"])
                .assert()
                .success();

            // Diff should show no changes
            helper
                .command()
                .arg("diff")
                .assert()
                .success()
                .stdout(predicate::str::contains("No differences found"));

            Ok(())
        })
        .await
    }

    /// Test diff detects schema changes
    #[tokio::test]
    async fn test_diff_detects_schema_changes() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Create initial schema
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100));",
            )?;

            // Apply to dev database
            helper.command().args(["apply", "--force"]).assert().success();

            // Modify schema
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100), email VARCHAR(255));",
            )?;

            // Diff should detect the change
            helper
                .command()
                .arg("diff")
                .assert()
                .code(1) // Exit code 1 for differences found
                .stdout(predicate::str::contains("Found"))
                .stdout(predicate::str::contains("differences"));

            Ok(())
        })
        .await
    }
}

mod diff_formats {
    use super::*;

    /// Test --format summary output
    #[tokio::test]
    async fn test_diff_format_summary() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Create schema with table
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100));",
            )?;

            // Apply to dev
            helper.command().args(["apply", "--force"]).assert().success();

            // Add a new column - this will definitely be detected
            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100), email VARCHAR(255));",
            )?;

            // Test summary format
            helper
                .command()
                .args(["diff", "--format", "summary"])
                .assert()
                .code(1)
                .stdout(predicate::str::contains("Schema Diff Summary"))
                .stdout(predicate::str::contains("changes"));

            Ok(())
        })
        .await
    }

    /// Test --format sql output
    #[tokio::test]
    async fn test_diff_format_sql() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL PRIMARY KEY);")?;

            helper
                .command()
                .args(["apply", "--force"])
                .assert()
                .success();

            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100));",
            )?;

            // Test SQL format
            helper
                .command()
                .args(["diff", "--format", "sql"])
                .assert()
                .code(1)
                .stdout(predicate::str::contains("-- SQL to bring"))
                .stdout(predicate::str::contains("ALTER TABLE"));

            Ok(())
        })
        .await
    }

    /// Test --format json output
    #[tokio::test]
    async fn test_diff_format_json() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL PRIMARY KEY);")?;

            helper
                .command()
                .args(["apply", "--force"])
                .assert()
                .success();

            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100));",
            )?;

            // stdout is the JSON document and nothing else: a CI job pipes it
            // straight into jq, so anything printed beside it is a parse error.
            let assert = helper
                .command()
                .args(["diff", "--format", "json"])
                .assert()
                .code(1);
            let stdout = String::from_utf8(assert.get_output().stdout.clone())?;
            let parsed: serde_json::Value = serde_json::from_str(&stdout)?;

            assert_eq!(parsed["has_differences"], serde_json::json!(true));
            assert!(parsed["summary"]["total_changes"].as_u64().unwrap() > 0);

            // Each change names its object in fields a filter can key on, not as
            // a rendered blob. `Table { schema: "public", ... }` — Rust's `Debug`
            // form of the identity — is what this pins against.
            let change = &parsed["changes"][0];
            assert_eq!(change["kind"], serde_json::json!("table"));
            assert_eq!(change["schema"], serde_json::json!("public"));
            assert_eq!(change["name"], serde_json::json!("users"));
            assert_eq!(change["object"], serde_json::json!("table public.users"));
            assert!(change["destructive"].is_boolean());
            assert!(change["sql"].is_array());
            assert!(
                !stdout.contains("schema: \""),
                "the JSON must not carry a Rust Debug rendering: {stdout}"
            );

            Ok(())
        })
        .await
    }

    /// Test --format detailed shows actual diff for view changes
    #[tokio::test]
    async fn test_diff_format_detailed_shows_diff() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Create a view
            helper.write_schema_file(
                "tables/users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT);",
            )?;
            helper.write_schema_file(
                "views/user_list.sql",
                "CREATE VIEW user_list AS SELECT id FROM users;",
            )?;

            helper
                .command()
                .args(["apply", "--force"])
                .assert()
                .success();

            // Modify the view significantly (add a column)
            helper.write_schema_file(
                "views/user_list.sql",
                "CREATE VIEW user_list AS SELECT id, name FROM users;",
            )?;

            // Test detailed format shows the change
            // Note: Depending on dependencies, this might be DROP+CREATE or REPLACE
            // Both are valid, so we just check that differences are shown
            helper
                .command()
                .args(["diff", "--format", "detailed"])
                .assert()
                .code(1)
                .stdout(predicate::str::contains("Found"))
                .stdout(predicate::str::contains("differences"))
                .stdout(
                    predicate::str::contains("Diff:")
                        .or(predicate::str::contains("DROP VIEW"))
                        .or(predicate::str::contains("CREATE VIEW")),
                );

            Ok(())
        })
        .await
    }

    /// Log records go to stderr, so raising the log level cannot corrupt the
    /// JSON on stdout.
    ///
    /// This was a `> drift.json` that produced unparseable output only
    /// sometimes: the log line that broke it was a slow-statement warning, so it
    /// appeared under CI's load and never in development.
    #[tokio::test]
    async fn test_diff_json_survives_logging() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL PRIMARY KEY);")?;

            helper
                .command()
                .args(["apply", "--force"])
                .assert()
                .success();

            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100));",
            )?;

            let assert = helper
                .command()
                .env("RUST_LOG", "debug")
                .args(["diff", "--format", "json"])
                .assert()
                .code(1);

            let stdout = String::from_utf8(assert.get_output().stdout.clone())?;
            let stderr = String::from_utf8(assert.get_output().stderr.clone())?;
            serde_json::from_str::<serde_json::Value>(&stdout)
                .map_err(|e| anyhow::anyhow!("stdout was not valid JSON ({e}): {stdout}"))?;
            assert!(
                !stderr.is_empty(),
                "the debug log should have gone somewhere, and stdout is not it"
            );

            Ok(())
        })
        .await
    }
}

// Note: The diff_sources module was removed because pgmt diff no longer supports
// --from and --to options. It now always compares schema files vs dev database.
// Use `pgmt migrate diff` to compare schema files vs target database.

mod diff_output_file {
    use super::*;
    use std::fs;

    /// Test --output-sql saves to file
    #[tokio::test]
    async fn test_diff_output_sql_to_file() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL PRIMARY KEY);")?;

            helper
                .command()
                .args(["apply", "--force"])
                .assert()
                .success();

            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100));",
            )?;

            let output_file = helper.project_root.join("drift.sql");

            // Generate SQL to file
            helper
                .command()
                .args([
                    "diff",
                    "--format",
                    "sql",
                    "--output-sql",
                    output_file.to_str().unwrap(),
                ])
                .assert()
                .code(1)
                // The confirmation is a diagnostic, not payload: it goes to
                // stderr so that `--format json --output-sql` still leaves clean
                // JSON on stdout for a CI job to parse.
                .stdout(predicate::str::is_empty())
                .stderr(predicate::str::contains("SQL saved to"));

            // Verify file was created and contains SQL
            assert!(output_file.exists());
            let content = fs::read_to_string(&output_file)?;
            assert!(content.contains("ALTER TABLE"));
            assert!(content.contains("-- SQL to bring"));
            // The renderers terminate their own statements; nothing appends a
            // second semicolon on the way out.
            assert!(!content.contains(";;"));

            Ok(())
        })
        .await
    }
}

mod diff_exit_codes {
    use super::*;

    /// Test exit code 0 when no differences
    #[tokio::test]
    async fn test_diff_exit_code_no_changes() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL PRIMARY KEY);")?;

            helper
                .command()
                .args(["apply", "--force"])
                .assert()
                .success();

            // Exit code 0 for no differences
            helper.command().arg("diff").assert().success();

            Ok(())
        })
        .await
    }

    /// Test exit code 1 when differences found
    #[tokio::test]
    async fn test_diff_exit_code_with_changes() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            helper.write_schema_file("users.sql", "CREATE TABLE users (id SERIAL PRIMARY KEY);")?;

            helper
                .command()
                .args(["apply", "--force"])
                .assert()
                .success();

            helper.write_schema_file(
                "users.sql",
                "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100));",
            )?;

            // Exit code 1 for differences found
            helper.command().arg("diff").assert().code(1);

            Ok(())
        })
        .await
    }
}

mod diff_cleanup {
    use super::*;
    use pgmt::docker::DockerManager;
    use std::process::Command;

    fn containers_named(name: &str) -> Result<String> {
        let filter = format!("name={name}");
        let output = Command::new("docker")
            .args(["ps", "--all", "--quiet", "--filter", &filter])
            .output()?;
        assert!(output.status.success(), "{output:?}");
        Ok(String::from_utf8(output.stdout)?)
    }

    /// `pgmt diff` exits with 1 when it finds differences, and still removes its
    /// shadow container.
    #[tokio::test]
    async fn test_differences_do_not_leave_a_container() -> Result<()> {
        if DockerManager::new().await.is_err() {
            println!("Skipping Docker test - Docker daemon not available");
            return Ok(());
        }
        with_cli_helper(async |helper| {
            helper.init_project()?;
            helper.write_schema_file("users.sql", "CREATE TABLE users (id INT);")?;
            let name = format!("pgmt_test_diff_{}", uuid::Uuid::new_v4().simple());
            std::fs::write(
                helper.project_root.join("pgmt.yaml"),
                format!(
                    "databases:\n  dev_url: {}\n  shadow:\n    docker:\n      \
                     image: postgres:18-alpine\n      container_name: {name}\n",
                    helper.dev_database_url
                ),
            )?;

            helper
                .command()
                .args(["diff", "--verbose"])
                .assert()
                .code(1)
                .stderr(predicate::str::contains(&name));
            assert_eq!(containers_named(&name)?, "");
            Ok(())
        })
        .await
    }
}

#[tokio::test]
async fn test_diff_names_a_setting_that_pgmt_does_not_support() -> Result<()> {
    if with_test_db(async |db| db.pg_major_version().await).await < 14 {
        return Ok(());
    }
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_schema_file("t.sql", "CREATE TABLE t (id int);")?;
        helper
            .command()
            .args(["apply", "--force"])
            .assert()
            .success()
            .stderr(predicate::str::contains("doesn't support").not());

        helper.write_schema_file(
            "t.sql",
            "CREATE TABLE t (id int); ALTER TABLE t REPLICA IDENTITY FULL;",
        )?;
        helper
            .command()
            .args(["diff"])
            .assert()
            .success()
            .stdout(predicate::str::contains("relreplident").not())
            .stderr(predicate::str::contains(
                "pg_class.relreplident: table public.t",
            ));
        Ok(())
    })
    .await
}
