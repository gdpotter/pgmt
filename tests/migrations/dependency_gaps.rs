//! Migrations that PostgreSQL rejects because the plan is missing a dependency
//! or orders a step before what it needs.
//!
//! Each test states the behavior the plan should have and is ignored until it
//! does. `run_migration_test` applies the plan to a real database, so a test
//! passes once the plan applies and converges. Run them with
//! `cargo test --test mod dependency_gaps -- --ignored`.

use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::diff::operations::{MigrationStep, TableOperation};

const F_INT: &str = "CREATE FUNCTION public.f() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$";
const F_BIGINT: &str = "CREATE FUNCTION public.f() RETURNS bigint LANGUAGE sql AS $$ SELECT 1 $$";

/// The plan from `initial` to `target` applies, converges, and never recreates
/// a table, which would discard its rows.
async fn assert_applies_keeping_tables(initial: &[&str], target: &[&str]) -> Result<()> {
    MigrationTestHelper::new()
        .await
        .run_migration_test(&[], initial, target, |steps, _| {
            assert!(
                !steps
                    .iter()
                    .any(|s| matches!(s, MigrationStep::Table(TableOperation::Drop { .. }))),
                "a kept table must never be recreated, got: {steps:#?}"
            );
            Ok(())
        })
        .await?;
    Ok(())
}

/// A view that stops reading a column releases it, so the view is replaced
/// before the column is dropped.
#[tokio::test]
#[ignore = "the DROP COLUMN is ordered before the view's replace"]
async fn test_view_replaced_before_column_it_stops_reading_is_dropped() -> Result<()> {
    assert_applies_keeping_tables(
        &[
            "CREATE TABLE public.t (id int PRIMARY KEY, old_flag boolean)",
            "CREATE VIEW public.v AS SELECT id FROM public.t WHERE old_flag",
        ],
        &[
            "CREATE TABLE public.t (id int PRIMARY KEY)",
            "CREATE VIEW public.v AS SELECT id FROM public.t",
        ],
    )
    .await
}

/// A view that only filters on a retyped column blocks the ALTER, though none
/// of its own column types change.
#[tokio::test]
#[ignore = "views record no dependency on the columns they read"]
async fn test_view_filtering_on_retyped_column_is_recreated() -> Result<()> {
    assert_applies_keeping_tables(
        &[
            "CREATE TABLE public.t (id int PRIMARY KEY, note uuid)",
            "CREATE VIEW public.v AS SELECT id FROM public.t WHERE note IS NOT NULL",
        ],
        &[
            "CREATE TABLE public.t (id int PRIMARY KEY, note text)",
            "CREATE VIEW public.v AS SELECT id FROM public.t WHERE note IS NOT NULL",
        ],
    )
    .await
}

/// One table drops a column whose DEFAULT calls a recreated function and adds
/// another that calls it: the first change belongs before the function's DROP
/// and the second after its CREATE.
#[tokio::test]
#[ignore = "one ALTER TABLE step holds both changes, so no position suits both"]
async fn test_default_moved_between_columns_around_recreated_function() -> Result<()> {
    assert_applies_keeping_tables(
        &[
            F_INT,
            "CREATE TABLE public.t (id int PRIMARY KEY, a bigint DEFAULT public.f())",
        ],
        &[
            F_BIGINT,
            "CREATE TABLE public.t (id int PRIMARY KEY, b bigint DEFAULT public.f())",
        ],
    )
    .await
}

/// A DEFAULT that casts through a recreated enum is lifted across the enum's
/// DROP, as one that calls a recreated function is.
#[tokio::test]
#[ignore = "a type used only inside a DEFAULT expression is not recorded"]
async fn test_default_casting_through_recreated_enum_is_lifted() -> Result<()> {
    let table =
        "CREATE TABLE public.t (id int PRIMARY KEY, m text DEFAULT ('ok'::public.mood)::text)";
    assert_applies_keeping_tables(
        &[
            "CREATE TYPE public.mood AS ENUM ('ok', 'sad', 'meh')",
            table,
        ],
        &["CREATE TYPE public.mood AS ENUM ('ok', 'sad')", table],
    )
    .await
}

/// A domain in use by a table can't be recreated around a function its DEFAULT
/// calls, so the domain's DEFAULT is lifted instead.
#[tokio::test]
#[ignore = "the domain is dropped while a table column still uses it"]
async fn test_domain_default_calling_recreated_function_is_lifted() -> Result<()> {
    let domain = "CREATE DOMAIN public.d AS bigint DEFAULT public.f()";
    let table = "CREATE TABLE public.t (id int PRIMARY KEY, x public.d)";
    assert_applies_keeping_tables(&[F_INT, domain, table], &[F_BIGINT, domain, table]).await
}
