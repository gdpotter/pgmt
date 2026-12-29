use crate::helpers::cli::{CliTestHelper, with_cli_helper};
use anyhow::Result;
use predicates::prelude::*;
use serde_json::{Value, json};

const USERS: &str = "CREATE TABLE users (id INT);";

/// A project with a baseline and a migration after it, which add up to its
/// schema files.
fn write_project(helper: &CliTestHelper) -> Result<()> {
    helper.init_project()?;
    let baselines = helper.baselines_dir();
    std::fs::create_dir_all(&baselines)?;
    std::fs::write(baselines.join("baseline_1000.sql"), USERS)?;
    helper.write_migration_file("2000_posts.sql", "CREATE TABLE posts (id INT);")?;
    helper.write_schema_file("users.sql", USERS)?;
    helper.write_schema_file("posts.sql", "CREATE TABLE posts (id INT);")?;
    Ok(())
}

/// `pgmt migrate validate --format json | jq` works only if the result is all
/// there is on stdout, however much is replayed first.
#[tokio::test]
async fn test_migrate_validate_json_is_all_of_stdout() -> Result<()> {
    with_cli_helper(async |helper| {
        write_project(helper)?;
        let validate = || {
            let mut command = helper.command();
            command.args(["migrate", "validate", "--format", "json"]);
            command.assert()
        };

        let valid = validate().success();
        let result: Value = serde_json::from_slice(&valid.get_output().stdout)?;
        assert_eq!(result["status"], "success");
        assert_eq!(result["exit_code"], 0);
        assert_eq!(result["baseline"]["version"], 1000);
        assert_eq!(result["applied_migrations"], json!([2000]));
        assert_eq!(result["conflicts"], json!([]));

        helper.write_schema_file("extra.sql", "CREATE TABLE extra (id INT);")?;
        let conflict = validate().failure();
        let result: Value = serde_json::from_slice(&conflict.get_output().stdout)?;
        assert_eq!(result["status"], "conflict");
        assert_eq!(result["exit_code"], 1);
        assert_eq!(result["conflicts"][0]["object_name"], "extra");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_migrate_validate_human_format() -> Result<()> {
    with_cli_helper(async |helper| {
        write_project(helper)?;
        helper
            .command()
            .args(["migrate", "validate"])
            .assert()
            .success()
            .stdout(predicate::str::contains(
                "Schema files match expected state from baseline + migrations",
            ))
            .stderr(predicate::str::contains("Applying 2000 - posts"));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_migrate_validate_quiet_shows_no_progress() -> Result<()> {
    with_cli_helper(async |helper| {
        write_project(helper)?;
        helper
            .command()
            .args(["migrate", "validate", "--quiet"])
            .assert()
            .success()
            .stdout(predicate::str::is_match(r"^\s*$").unwrap())
            .stderr(predicate::str::is_empty());
        Ok(())
    })
    .await
}
