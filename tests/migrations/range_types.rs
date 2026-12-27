//! Migrations of range types, and of what is built on them.

use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::id::DbObjectId;
use pgmt::diff::operations::{MigrationStep, SqlRenderer};
use rstest::rstest;

const DIFF: &str = "CREATE FUNCTION app.diff(float8, float8) RETURNS float8 \
                    LANGUAGE sql IMMUTABLE AS 'SELECT $1 - $2'";
const SPAN: &str = "CREATE TYPE app.span AS RANGE (subtype = float8, subtype_diff = app.diff)";

/// The plan's SQL, without the grants every new type and function gets.
fn sql(steps: &[MigrationStep]) -> Vec<String> {
    steps
        .iter()
        .filter(|step| !step.is_grant())
        .flat_map(|step| step.to_sql())
        .map(|rendered| rendered.sql)
        .collect()
}

#[rstest]
#[case::plain(
    &[], "CREATE TYPE app.r AS RANGE (subtype = timestamp with time zone)",
    r#"CREATE TYPE "app"."r" AS RANGE (SUBTYPE = timestamp with time zone);"#
)]
#[case::difference_function(
    &[DIFF], SPAN,
    r#"CREATE TYPE "app"."span" AS RANGE (SUBTYPE = double precision, SUBTYPE_DIFF = "app"."diff");"#
)]
#[case::collation_and_operator_class(
    &["CREATE COLLATION app.c (provider = libc, locale = 'C')"],
    "CREATE TYPE app.r AS RANGE (subtype = text, subtype_opclass = text_pattern_ops, collation = app.c)",
    r#"CREATE TYPE "app"."r" AS RANGE (SUBTYPE = text, SUBTYPE_OPCLASS = "pg_catalog"."text_pattern_ops", COLLATION = "app"."c");"#
)]
#[case::over_a_domain(
    &["CREATE DOMAIN app.\"Pos\" AS int CHECK (VALUE > 0)"],
    "CREATE TYPE app.r AS RANGE (subtype = app.\"Pos\")",
    r#"CREATE TYPE "app"."r" AS RANGE (SUBTYPE = app."Pos");"#
)]
#[tokio::test]
async fn test_create_range(
    #[case] needs: &[&str],
    #[case] create: &str,
    #[case] expected: &str,
) -> Result<()> {
    let target: Vec<&str> = needs.iter().copied().chain([create]).collect();
    MigrationTestHelper::new()
        .await
        .run_migration_test(&["CREATE SCHEMA app"], &[], &target, |steps, _| {
            let sql = sql(steps);
            assert_eq!(sql.last().unwrap(), expected);
            assert_eq!(
                sql.len(),
                needs.len() + 1,
                "nothing but the types: {sql:#?}"
            );
            Ok(())
        })
        .await?;
    Ok(())
}

/// The functions, the multirange type and the cast that come with a range are
/// the range as far as anything using them goes.
#[tokio::test]
async fn test_users_of_a_range_follow_it() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let mut target = vec![
        DIFF,
        SPAN,
        "CREATE TABLE app.a (s app.span DEFAULT app.span(0, 1), many app.span[])",
        "CREATE VIEW app.b AS SELECT app.span(1, 2) AS s",
        "CREATE FUNCTION app.c(app.span) RETURNS boolean LANGUAGE sql AS 'SELECT isempty($1)'",
        "CREATE INDEX a_s ON app.a USING gist (s)",
    ];
    if helper.pg_major_version().await >= 14 {
        target.push("CREATE TABLE app.multi (m app.span_multirange)");
        target.push("CREATE VIEW app.d AS SELECT app.span(1, 2)::app.span_multirange AS m");
    }
    helper
        .run_migration_test(&["CREATE SCHEMA app"], &[], &target, |steps, catalog| {
            let names: Vec<String> = catalog.functions.iter().map(|f| f.name.clone()).collect();
            assert_eq!(names, ["c", "diff"], "only what was written");
            assert!(catalog.casts.is_empty(), "{:?}", catalog.casts);
            assert_eq!(sql(steps).len(), target.len());
            Ok(())
        })
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_changed_range_is_recreated_with_its_users() -> Result<()> {
    let view = "CREATE VIEW app.v AS SELECT app.span(1, 2) AS s";
    let comment = "COMMENT ON TYPE app.span IS 'a span'";
    MigrationTestHelper::new()
        .await
        .run_migration_test(
            &["CREATE SCHEMA app", DIFF],
            &[
                "CREATE TYPE app.span AS RANGE (subtype = float8)",
                view,
                comment,
            ],
            &[SPAN, view, comment],
            |steps, catalog| {
                let sql = sql(steps);
                assert_eq!(sql[0], r#"DROP VIEW "app"."v";"#);
                assert_eq!(sql[1], r#"DROP TYPE "app"."span";"#);
                assert_eq!(catalog.types[0].comment.as_deref(), Some("a span"));
                Ok(())
            },
        )
        .await?;
    Ok(())
}

/// The range is built on the function, so a changed function takes it along.
#[tokio::test]
async fn test_recreated_difference_function() -> Result<()> {
    let steps = MigrationTestHelper::new()
        .await
        .run_migration_test(
            &["CREATE SCHEMA app"],
            &[DIFF, SPAN],
            &[
                "CREATE FUNCTION app.diff(x float8, y float8) RETURNS float8 \
                 LANGUAGE sql IMMUTABLE AS 'SELECT $1 - $2'",
                SPAN,
            ],
            |_, _| Ok(()),
        )
        .await?;
    let span = DbObjectId::Type {
        schema: "app".to_string(),
        name: "span".to_string(),
    };
    assert_eq!(steps.iter().filter(|step| step.id() == span).count(), 2);
    Ok(())
}

#[tokio::test]
async fn test_named_multirange() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }
    helper
        .run_migration_test(
            &["CREATE SCHEMA app"],
            &[],
            &[
                "CREATE TYPE app.r AS RANGE (subtype = int, multirange_type_name = app.rs)",
                // Named after the range by default, as `int4multirange` is.
                "CREATE TYPE app.dayrange AS RANGE (subtype = date)",
                "CREATE TABLE app.t (a app.rs, b app.daymultirange)",
            ],
            |steps, _| {
                let sql = sql(steps).join("\n");
                assert!(
                    sql.contains(r#"RANGE (SUBTYPE = integer, MULTIRANGE_TYPE_NAME = "app"."rs")"#),
                    "{sql}"
                );
                assert!(sql.contains("RANGE (SUBTYPE = date);"), "{sql}");
                Ok(())
            },
        )
        .await?;
    Ok(())
}
