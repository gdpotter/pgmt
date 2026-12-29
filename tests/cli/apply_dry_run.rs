//! `migrate apply --dry-run` and `migrate provision --dry-run`: the preview
//! reports the pending migrations, the sections that would run and the module
//! sections it would skip, and leaves nothing behind in the target.

use crate::helpers::cli::{
    CliTestHelper, THREE_MODULES_YAML, enable_modules, with_cli_helper, write_three_module_schema,
};
use anyhow::Result;
use predicates::prelude::*;

/// A pending migration is listed with its sections, and nothing about the
/// target changes: its DDL never runs and no tracking row is written. A real
/// apply afterwards still does the work.
#[tokio::test]
async fn test_apply_dry_run_previews_without_touching_target() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;

        helper.write_migration_file(
            "1000_initial.sql",
            r#"-- pgmt:section name="tables" mode="transactional"
CREATE TABLE users (id SERIAL PRIMARY KEY);

-- pgmt:section name="seed" mode="transactional"
INSERT INTO users DEFAULT VALUES;
"#,
        )?;

        helper
            .command()
            .args([
                "migrate",
                "apply",
                "--target-url",
                &helper.dev_database_url,
                "--dry-run",
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("dry run"))
            .stdout(predicate::str::contains("Would apply migration 1000"))
            .stdout(predicate::str::contains("Would run section 'tables'"))
            .stdout(predicate::str::contains("Would run section 'seed'"));

        assert_eq!(relations(helper).await?, Vec::<String>::new());

        // The real apply still has the whole migration to do.
        helper
            .command()
            .args(["migrate", "apply", "--target-url", &helper.dev_database_url])
            .assert()
            .success()
            .stdout(predicate::str::contains("Applying migration 1000"));
        assert!(helper.table_exists_in_dev("public", "users").await?);

        // Up to date: the preview says so and still changes nothing.
        helper
            .command()
            .args([
                "migrate",
                "apply",
                "--target-url",
                &helper.dev_database_url,
                "--dry-run",
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("Nothing to apply"));

        Ok(())
    })
    .await
}

/// Every table, index and sequence in the target.
async fn relations(helper: &CliTestHelper) -> Result<Vec<String>> {
    let pool = helper.connect_to_dev_db().await?;
    let names = sqlx::query_scalar(
        "SELECT relname::text FROM pg_class
         WHERE relnamespace = 'public'::regnamespace ORDER BY relname",
    )
    .fetch_all(&pool)
    .await?;
    pool.close().await;
    Ok(names)
}

/// `migrate provision --dry-run` leaves a fresh target as empty as it found it,
/// and on a provisioned one previews what is pending.
#[tokio::test]
async fn test_provision_dry_run_previews_without_touching_target() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_migration_file("1000_initial.sql", "CREATE TABLE users (id int);")?;
        let provision = |dry_run: bool| {
            let mut command = helper.command();
            command.args(["migrate", "provision", "--target-url"]);
            command.arg(&helper.dev_database_url);
            if dry_run {
                command.arg("--dry-run");
            }
            command.assert().success()
        };

        provision(true)
            .stdout(predicate::str::contains(
                "Would provision: apply 1 migration",
            ))
            .stdout(predicate::str::contains("Would apply migration 1000"));
        assert_eq!(relations(helper).await?, Vec::<String>::new());

        provision(false);
        let provisioned = relations(helper).await?;
        helper.write_migration_file("2000_more.sql", "CREATE TABLE posts (id int);")?;
        provision(true).stdout(predicate::str::contains("Would apply migration 2000"));
        assert_eq!(relations(helper).await?, provisioned);
        Ok(())
    })
    .await
}

/// A target whose tracking table is from before pgmt recorded sections is
/// previewed as the real run would read it, and stays in its old shape.
#[tokio::test]
async fn test_apply_dry_run_leaves_an_old_tracking_table_alone() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        let applied = "CREATE TABLE users (id int);";
        helper.write_migration_file("1000_initial.sql", applied)?;
        helper.write_migration_file("2000_more.sql", "CREATE TABLE posts (id int);")?;

        let pool = helper.connect_to_dev_db().await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE pgmt_migrations (
                 version BIGINT PRIMARY KEY, description TEXT NOT NULL,
                 applied_at TIMESTAMPTZ DEFAULT now(), checksum TEXT NOT NULL);
             INSERT INTO pgmt_migrations VALUES (1000, 'initial', now(), '{}')",
            pgmt::migration_tracking::calculate_checksum(applied)
        )))
        .execute(&pool)
        .await?;

        helper
            .command()
            .args(["migrate", "apply", "--dry-run", "--target-url"])
            .arg(&helper.dev_database_url)
            .assert()
            .success()
            .stdout(predicate::str::contains("Would apply migration 2000"))
            .stdout(predicate::str::contains("migration 1000").not());

        assert_eq!(
            relations(helper).await?,
            ["pgmt_migrations", "pgmt_migrations_pkey"]
        );
        let columns: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_attribute
             WHERE attrelid = 'pgmt_migrations'::regclass AND attnum > 0",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(columns, 4, "a dry run must not add columns");
        pool.close().await;
        Ok(())
    })
    .await
}

/// On a module project, a bare dry run previews the base and names the module
/// sections it would skip — the same verdict the real bare apply reaches.
#[tokio::test]
async fn test_apply_dry_run_reports_skipped_module_sections() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        enable_modules(helper, THREE_MODULES_YAML)?;
        write_three_module_schema(helper)?;
        // An unmoduled file → the base, which always deploys.
        helper.write_schema_file("meta.sql", "CREATE TABLE meta (k TEXT PRIMARY KEY);")?;

        helper
            .command()
            .args(["migrate", "new", "initial"])
            .assert()
            .success();

        helper
            .command()
            .args([
                "migrate",
                "apply",
                "--target-url",
                &helper.dev_database_url,
                "--dry-run",
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("Would apply migration"))
            .stdout(predicate::str::contains(
                "Skipping module 'core' sections in migration",
            ))
            .stdout(predicate::str::contains(
                "Skipping module 'analytics' sections in migration",
            ));

        assert!(
            !helper.table_exists_in_dev("public", "meta").await?,
            "dry run must not deploy the base either"
        );
        assert!(!helper.table_exists_in_dev("public", "users").await?);

        Ok(())
    })
    .await
}

/// Previewing a fresh provision from a baseline names the baseline's own
/// sections, and lays none of them down.
#[tokio::test]
async fn test_provision_dry_run_previews_the_baseline() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_schema_file("users.sql", "CREATE TABLE users (id int);")?;
        helper
            .command()
            .args(["migrate", "new", "initial", "--create-baseline"])
            .assert()
            .success();

        helper
            .command()
            .args(["migrate", "provision", "--dry-run", "--target-url"])
            .arg(&helper.dev_database_url)
            .assert()
            .success()
            .stdout(predicate::str::contains("Would provision: apply baseline"))
            .stdout(predicate::str::contains("Would run section 'default'"))
            .stdout(predicate::str::contains("Provisioned from").not());
        assert_eq!(relations(helper).await?, Vec::<String>::new());
        Ok(())
    })
    .await
}
