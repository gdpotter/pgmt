//! Tests for non-transactional section failure reporting, specifically the
//! detect-and-report of INVALID indexes left behind by a failed or interrupted
//! CREATE INDEX CONCURRENTLY.
//!
//! When a unique CIC hits a duplicate (or a run crashes mid-CIC), Postgres
//! leaves an INVALID index behind. Re-running the CREATE then dies with
//! `already exists`. pgmt must NEVER auto-drop the index and NEVER parse the
//! section SQL — after the final retry fails it runs a READ-ONLY catalog probe
//! and, if any invalid index is present, appends guidance to the error (and to
//! the recorded `last_error`).

use crate::helpers::cli::with_cli_helper;
use anyhow::Result;
use predicates::prelude::*;

/// A transactional seed section plants duplicate values, then a
/// non-transactional section builds a UNIQUE index CONCURRENTLY over them — so
/// the CIC fails with a unique violation and leaves an INVALID index behind.
const DUP_CIC_MIGRATION: &str = r#"-- pgmt:section name="seed"
CREATE TABLE dup_cic (id INT, val INT);
INSERT INTO dup_cic (id, val) VALUES (1, 100), (2, 100);

-- pgmt:section name="build_index"
-- pgmt:  mode="non-transactional"
-- pgmt:  timeout="10s"
CREATE UNIQUE INDEX CONCURRENTLY idx_dup_cic_val ON dup_cic(val);
"#;
const DUP_CIC_FILENAME: &str = "1000000020_dup_cic.sql";
const DUP_CIC_VERSION: i64 = 1000000020;
const INVALID_INDEX_NAME: &str = "idx_dup_cic_val";

/// A non-transactional section whose CIC references a table that does not
/// exist: it fails BEFORE any index is created, so there is no invalid index
/// and the failure must stay plain (no invalid-index guidance).
const MISSING_TABLE_MIGRATION: &str = r#"-- pgmt:section name="build_index"
-- pgmt:  mode="non-transactional"
-- pgmt:  timeout="10s"
CREATE INDEX CONCURRENTLY idx_ghost ON ghost_table(col);
"#;
const MISSING_TABLE_FILENAME: &str = "1000000021_missing_table.sql";

/// Query whether a named index exists and is valid in the dev database.
/// Returns `(exists, is_valid)`.
async fn index_state(
    helper: &crate::helpers::cli::CliTestHelper,
    name: &str,
) -> Result<(bool, bool)> {
    let pool = helper.connect_to_dev_db().await?;
    let row: Option<(bool,)> = sqlx::query_as(
        "SELECT i.indisvalid
         FROM pg_index i
         JOIN pg_class c ON c.oid = i.indexrelid
         WHERE c.relname = $1",
    )
    .bind(name)
    .fetch_optional(&pool)
    .await?;
    pool.close().await;
    Ok(match row {
        Some((valid,)) => (true, valid),
        None => (false, false),
    })
}

/// A failed unique CIC over duplicate data must fail loud AND report the
/// leftover invalid index — in both stderr and the recorded `last_error` — with
/// the `DROP INDEX CONCURRENTLY IF EXISTS` guidance.
#[tokio::test]
async fn test_failed_cic_reports_invalid_index() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_migration_file(DUP_CIC_FILENAME, DUP_CIC_MIGRATION)?;

        helper
            .command()
            .args(["migrate", "apply", "--target-url", &helper.dev_database_url])
            .assert()
            .failure()
            .stderr(predicate::str::contains("Invalid index(es) found"))
            .stderr(predicate::str::contains(INVALID_INDEX_NAME))
            .stderr(predicate::str::contains(
                "DROP INDEX CONCURRENTLY IF EXISTS",
            ));

        // The CIC really did leave an INVALID index behind.
        let (exists, valid) = index_state(helper, INVALID_INDEX_NAME).await?;
        assert!(exists, "the failed CIC must leave the index behind");
        assert!(!valid, "the leftover index must be INVALID");

        // The enriched guidance also lands in the recorded last_error.
        let (status, last_error) = helper
            .section_row_in_dev(DUP_CIC_VERSION, "build_index")
            .await?
            .expect("build_index section row should exist");
        assert_eq!(status, "failed", "the CIC section must be failed");
        let last_error = last_error.expect("failed section must record last_error");
        assert!(
            last_error.contains("Invalid index(es) found"),
            "last_error must carry the invalid-index note: {last_error}"
        );
        assert!(
            last_error.contains(INVALID_INDEX_NAME),
            "last_error must name the invalid index: {last_error}"
        );
        assert!(
            last_error.contains("DROP INDEX CONCURRENTLY IF EXISTS"),
            "last_error must carry the DROP guidance: {last_error}"
        );

        Ok(())
    })
    .await
}

/// Following the documented recovery — remove the offending data and run the
/// recommended `DROP INDEX CONCURRENTLY IF EXISTS` manually (as the user would
/// after adding the DROP guard) — a re-run of apply completes the section and
/// leaves a VALID index.
#[tokio::test]
async fn test_invalid_index_guidance_enables_recovery() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_migration_file(DUP_CIC_FILENAME, DUP_CIC_MIGRATION)?;

        // First apply fails at the CIC, leaving an invalid index.
        helper
            .command()
            .args(["migrate", "apply", "--target-url", &helper.dev_database_url])
            .assert()
            .failure();
        let (_, valid) = index_state(helper, INVALID_INDEX_NAME).await?;
        assert!(!valid, "precondition: leftover index is INVALID");

        // Simulate the documented recovery: fix the data and drop the invalid
        // index (DROP INDEX CONCURRENTLY cannot run in a transaction, so it goes
        // through the pool's implicit autocommit).
        let pool = helper.connect_to_dev_db().await?;
        sqlx::query("DELETE FROM dup_cic WHERE id = 2")
            .execute(&pool)
            .await?;
        sqlx::query("DROP INDEX CONCURRENTLY IF EXISTS idx_dup_cic_val")
            .execute(&pool)
            .await?;
        pool.close().await;

        // Re-run apply: the seed section is already completed (skipped), and the
        // CIC now succeeds over the de-duplicated data.
        helper
            .command()
            .args(["migrate", "apply", "--target-url", &helper.dev_database_url])
            .assert()
            .success();

        let (exists, valid) = index_state(helper, INVALID_INDEX_NAME).await?;
        assert!(
            exists && valid,
            "the recovered index must be present and VALID"
        );

        let (status, _) = helper
            .section_row_in_dev(DUP_CIC_VERSION, "build_index")
            .await?
            .expect("build_index section row should exist");
        assert_eq!(
            status, "completed",
            "the recovered CIC section must be completed"
        );

        Ok(())
    })
    .await
}

/// A non-transactional section that fails for an unrelated reason (its target
/// table does not exist) leaves no invalid index, so the error must stay plain
/// — no invalid-index guidance noise.
#[tokio::test]
async fn test_no_invalid_index_no_noise() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_migration_file(MISSING_TABLE_FILENAME, MISSING_TABLE_MIGRATION)?;

        helper
            .command()
            .args(["migrate", "apply", "--target-url", &helper.dev_database_url])
            .assert()
            .failure()
            .stderr(predicate::str::contains("Invalid index(es) found").not());

        Ok(())
    })
    .await
}

/// The other recovery the guidance offers: the `DROP` as a new section before
/// the failed one, added to a migration that is already partly applied.
#[tokio::test]
async fn test_invalid_index_can_be_dropped_by_a_new_section() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_migration_file(DUP_CIC_FILENAME, DUP_CIC_MIGRATION)?;
        let apply = || {
            let mut command = helper.command();
            command.args(["migrate", "apply", "--target-url", &helper.dev_database_url]);
            command.assert()
        };
        apply().failure();

        let pool = helper.connect_to_dev_db().await?;
        sqlx::query("DELETE FROM dup_cic WHERE id = 2")
            .execute(&pool)
            .await?;
        pool.close().await;
        let (seed, build) = DUP_CIC_MIGRATION
            .split_once("-- pgmt:section name=\"build_index\"")
            .expect("the migration has the section");
        let edited = format!(
            "{seed}-- pgmt:section name=\"drop_invalid\" mode=\"non-transactional\"\n\
             DROP INDEX CONCURRENTLY IF EXISTS {INVALID_INDEX_NAME};\n\n\
             -- pgmt:section name=\"build_index\"{build}"
        );
        helper.write_migration_file(DUP_CIC_FILENAME, &edited)?;
        apply().success();

        let state = index_state(helper, INVALID_INDEX_NAME).await?;
        assert_eq!(state, (true, true), "the index exists and is valid");
        Ok(())
    })
    .await
}

/// A section that runs outside of a transaction can't hold several statements.
/// The failure says so, and is recorded.
#[tokio::test]
async fn test_several_statements_outside_a_transaction_are_explained() -> Result<()> {
    for (mode, statements) in [
        (
            "non-transactional",
            "DROP INDEX CONCURRENTLY IF EXISTS i;\nCREATE INDEX CONCURRENTLY i ON pair(a);",
        ),
        (
            "autocommit",
            "UPDATE pair SET a = 1;\nUPDATE pair SET a = 2;",
        ),
    ] {
        with_cli_helper(async |helper| {
            helper.init_project()?;
            let sql = format!(
                "-- pgmt:section name=\"seed\"\nCREATE TABLE pair (a INT);\n\n\
                 -- pgmt:section name=\"several\" mode=\"{mode}\"\n{statements}\n"
            );
            helper.write_migration_file("1000000022_several.sql", &sql)?;
            helper
                .command()
                .args(["migrate", "apply", "--target-url", &helper.dev_database_url])
                .assert()
                .failure()
                .stderr(predicate::str::contains(
                    "Put each statement in a section of its own",
                ));
            let (status, error) = helper
                .section_row_in_dev(1000000022, "several")
                .await?
                .expect("the section is recorded");
            assert_eq!(status, "failed", "{mode}");
            assert!(error.is_some(), "{mode}");
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    }
    Ok(())
}

/// A section's timeouts apply to its own SQL and to nothing after it.
#[tokio::test]
async fn test_timeouts_stay_with_their_section() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_migration_file(
            "1000000023_timeouts.sql",
            "-- pgmt:section name=\"first\" mode=\"autocommit\" timeout=\"20s\" lock_timeout=\"7s\"\n\
             CREATE TABLE seen AS SELECT 1 AS section, current_setting('statement_timeout') AS statement, \
             current_setting('lock_timeout') AS lock;\n\n\
             -- pgmt:section name=\"second\" mode=\"autocommit\" timeout=\"30s\"\n\
             INSERT INTO seen VALUES (2, current_setting('statement_timeout'), current_setting('lock_timeout'));\n",
        )?;
        helper
            .command()
            .args(["migrate", "apply", "--target-url", &helper.dev_database_url])
            .assert()
            .success();
        let pool = helper.connect_to_dev_db().await?;
        let seen: Vec<(String, String)> =
            sqlx::query_as("SELECT statement, lock FROM seen ORDER BY section")
                .fetch_all(&pool)
                .await?;
        pool.close().await;
        let expected = [("20s", "7s"), ("30s", "0")].map(|(s, l)| (s.to_string(), l.to_string()));
        assert_eq!(seen, expected);
        Ok(())
    })
    .await
}
