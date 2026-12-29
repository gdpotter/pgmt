//! What `pgmt apply` runs in each mode, and what it says about it.

use crate::helpers::cli::with_cli_helper;
use anyhow::Result;
use predicates::prelude::*;

/// Skipping is what `--safe-only` is for, so what it skipped is listed once and
/// is not also reported as a dev database that failed to match.
#[tokio::test]
async fn test_safe_only_skips_destructive_statements() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        let pool = helper.connect_to_dev_db().await?;
        sqlx::raw_sql("CREATE TABLE gone (id INT); CREATE TABLE kept (id INT, old INT)")
            .execute(&pool)
            .await?;
        helper.write_schema_file("kept.sql", "CREATE TABLE kept (id INT, new INT);")?;

        helper
            .command()
            .args(["apply", "--safe-only"])
            .assert()
            .success()
            .stdout(predicate::str::contains("DROP TABLE"))
            .stdout(predicate::str::contains("Applied 1 statement, skipped 2"))
            .stderr(predicate::str::is_empty());

        let columns: Vec<String> = sqlx::query_scalar(
            "SELECT table_name || '.' || column_name FROM information_schema.columns
             WHERE table_schema = 'public' ORDER BY 1",
        )
        .fetch_all(&pool)
        .await?;
        pool.close().await;
        assert_eq!(columns, ["gone.id", "kept.id", "kept.new", "kept.old"]);
        Ok(())
    })
    .await
}

/// A dev database that doesn't match after the whole plan ran is reported, with
/// what differs.
#[tokio::test]
async fn test_apply_names_what_still_differs() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        let pool = helper.connect_to_dev_db().await?;
        sqlx::raw_sql(
            "CREATE SCHEMA audit;
             CREATE FUNCTION audit.add_column() RETURNS event_trigger LANGUAGE plpgsql
             AS $$ BEGIN ALTER TABLE public.users ADD COLUMN audited INT; END $$;
             CREATE EVENT TRIGGER add_column ON ddl_command_end WHEN TAG IN ('CREATE TABLE')
             EXECUTE FUNCTION audit.add_column()",
        )
        .execute(&pool)
        .await?;
        pool.close().await;
        helper.write_schema_file("audit.sql", "CREATE SCHEMA audit;")?;
        helper.write_schema_file(
            "audit_fn.sql",
            "-- require: audit.sql
             CREATE FUNCTION audit.add_column() RETURNS event_trigger LANGUAGE plpgsql
             AS $$ BEGIN ALTER TABLE public.users ADD COLUMN audited INT; END $$;",
        )?;
        helper.write_schema_file("users.sql", "CREATE TABLE users (id INT);")?;

        helper
            .command()
            .args(["apply", "--force"])
            .assert()
            .success()
            .stderr(predicate::str::contains("Still differs after applying"))
            .stderr(predicate::str::contains("users"));
        Ok(())
    })
    .await
}
