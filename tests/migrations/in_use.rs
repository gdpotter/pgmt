//! The plan check in `helpers::in_use` against PostgreSQL itself.
//!
//! Every migration test checks that it stays quiet about a plan PostgreSQL
//! accepts. Here it has to speak up. These plans are the bare difference between
//! two databases, without the steps the planner adds to keep a DROP from failing.

use crate::helpers::in_use::still_in_use;
use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::diff::diff_all;
use rstest::rstest;

const F_INT: &str = "CREATE FUNCTION f() RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1'";
const F_BIGINT: &str = "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql IMMUTABLE AS 'SELECT 1'";
const G: &str = "CREATE FUNCTION g(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1'";

#[rstest]
#[case::column_default(&[], F_INT, F_BIGINT, "CREATE TABLE t (a bigint DEFAULT f())")]
#[case::domain_default(&[], F_INT, F_BIGINT, "CREATE DOMAIN d AS bigint DEFAULT f()")]
#[case::domain_check(&[], F_INT, F_BIGINT, "CREATE DOMAIN d AS bigint CHECK (VALUE > f())")]
#[case::view(&[], F_INT, F_BIGINT, "CREATE VIEW v AS SELECT f() AS a")]
#[case::constraint(&[], F_INT, F_BIGINT, "CREATE TABLE t (a bigint CHECK (a > f()))")]
#[case::index(&["CREATE TABLE t (a bigint)"], F_INT, F_BIGINT, "CREATE INDEX i ON t ((a + f()))")]
#[case::policy(
    &["CREATE TABLE t (a bigint)"], F_INT, F_BIGINT,
    "CREATE POLICY p ON t USING (a > f())"
)]
#[case::view_of_retyped_column(
    &[], "CREATE TABLE t (a int, b int)", "CREATE TABLE t (a bigint, b int)",
    "CREATE VIEW v AS SELECT b FROM t WHERE a > 0"
)]
#[case::view_of_dropped_column(
    &[G], "CREATE TABLE t (a int, b int)", "CREATE TABLE t (b int)",
    "CREATE VIEW v AS SELECT g(b) AS b FROM t"
)]
#[tokio::test]
async fn test_agrees_with_postgres(
    #[case] common: &[&str],
    #[case] before: &str,
    #[case] after: &str,
    #[case] user: &str,
) -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let (initial_db, target_db) = helper.setup_migration_test().await;
    for (db, changed) in [(&initial_db, before), (&target_db, after)] {
        for sql in common {
            db.execute(sql).await;
        }
        db.execute(changed).await;
        db.execute(user).await;
    }
    let old = Catalog::load_unfiltered(initial_db.pool()).await?;
    let new = Catalog::load_unfiltered(target_db.pool()).await?;

    let steps = diff_all(&old, &new);
    let found = still_in_use(&steps, &old, &new);
    let error = helper.apply_error(&initial_db, &steps).await;
    let refused = error.as_deref().is_some_and(|error| {
        error.contains("other objects depend on it") || error.contains("cannot alter type")
    });
    assert_eq!(!found.is_empty(), refused, "{found:#?}\nvs {error:?}");
    assert_eq!(refused, error.is_some(), "an unrelated failure: {error:?}");

    initial_db.cleanup().await;
    target_db.cleanup().await;
    Ok(())
}
