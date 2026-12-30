//! A section that fails is run again as its retry settings say, in every mode.

use crate::helpers::cli::{CliTestHelper, with_cli_helper};
use anyhow::Result;
use sqlx::PgPool;
use std::time::Duration;

const FILENAME: &str = "1000000030_retry.sql";

fn section(options: &str, sql: &str) -> String {
    format!("-- pgmt:section name=\"change\" {options}\n{sql};\n")
}

async fn apply(helper: &CliTestHelper) -> Result<(bool, String)> {
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_pgmt"))
        .args(["migrate", "apply", "--target-url", &helper.dev_database_url])
        .current_dir(&helper.project_root)
        .output()
        .await?;
    let text = [output.stdout, output.stderr].concat();
    Ok((
        output.status.success(),
        String::from_utf8_lossy(&text).into_owned(),
    ))
}

async fn status_and_error(pool: &PgPool) -> Result<(String, Option<String>)> {
    Ok(
        sqlx::query_as("SELECT status, last_error FROM public.pgmt_migrations_sections")
            .fetch_one(pool)
            .await?,
    )
}

/// Applies the section while another session holds a lock on `jobs` for a while.
async fn apply_with_jobs_locked(options: &str, held_for: Duration) -> Result<(String, String)> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        let sql = "UPDATE jobs SET n = n + 1";
        helper.write_migration_file(FILENAME, &section(options, sql))?;
        let pool = helper.connect_to_dev_db().await?;
        sqlx::raw_sql("CREATE TABLE jobs (n int); INSERT INTO jobs VALUES (0)")
            .execute(&pool)
            .await?;

        let mut lock = pool.begin().await?;
        sqlx::query("LOCK TABLE jobs").execute(&mut *lock).await?;
        let release = async {
            tokio::time::sleep(held_for).await;
            lock.rollback().await
        };
        let (applied, released) = tokio::join!(apply(helper), release);
        released?;
        let (succeeded, output) = applied?;

        let n: i32 = sqlx::query_scalar("SELECT n FROM jobs")
            .fetch_one(&pool)
            .await?;
        assert_eq!(n, i32::from(succeeded), "{output}");
        let (status, _) = status_and_error(&pool).await?;
        pool.close().await;
        Ok((status, output))
    })
    .await
}

#[tokio::test]
async fn test_every_mode_retries_a_lock_timeout() -> Result<()> {
    for mode in ["transactional", "non-transactional", "autocommit"] {
        let options = format!(
            "mode=\"{mode}\" lock_timeout=\"1s\" retry_attempts=\"20\" retry_delay=\"1s\" \
             on_lock_timeout=\"retry\""
        );
        let (status, output) = apply_with_jobs_locked(&options, Duration::from_secs(3)).await?;
        assert_eq!(status, "completed", "{mode}: {output}");
        assert!(output.contains("Lock timeout on attempt 1"), "{output}");
        assert!(output.contains("succeeded on attempt"), "{output}");
    }
    Ok(())
}

#[tokio::test]
async fn test_a_lock_timeout_is_not_retried_unless_asked() -> Result<()> {
    let options = "lock_timeout=\"1s\" retry_attempts=\"20\" retry_delay=\"1s\"";
    let (status, output) = apply_with_jobs_locked(options, Duration::from_secs(6)).await?;
    assert_eq!(status, "failed", "{output}");
    assert!(!output.contains("Attempt 2/20"), "{output}");
    Ok(())
}

/// PostgreSQL checks a deferred constraint when the transaction commits.
#[tokio::test]
async fn test_a_refused_commit_is_a_failure_of_the_section() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        let sql = "CREATE TABLE a (id int PRIMARY KEY);
             CREATE TABLE b (a int REFERENCES a DEFERRABLE INITIALLY DEFERRED);
             INSERT INTO b VALUES (1)";
        helper.write_migration_file(FILENAME, &section("retry_attempts=\"2\"", sql))?;
        let (succeeded, output) = apply(helper).await?;
        assert!(!succeeded);
        assert!(output.contains("Attempt 2/2"), "{output}");

        let pool = helper.connect_to_dev_db().await?;
        let (status, error) = status_and_error(&pool).await?;
        pool.close().await;
        assert_eq!(status, "failed");
        assert!(error.unwrap_or_default().contains("foreign key"));
        Ok(())
    })
    .await
}
