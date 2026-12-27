//! A kept table is never recreated around an object its columns depend on:
//! that would discard its rows. A column's reference is changed instead.
//!
//! When a routine or sequence a column DEFAULT uses is dropped, the plan drops
//! the default before it and sets the default again after its recreate. Both
//! statements only change the catalog. A column whose type or generation
//! expression uses a dropped object can't be lifted that way, so the table is
//! still kept and PostgreSQL rejects the drop.
//!
//! The tests that use `run_migration_test` apply the plan to a real database
//! and check that it converges.

use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::id::DbObjectId;
use pgmt::diff::operations::{ColumnAction, MigrationStep, OperationKind, TableOperation};

const NEXT_N_INT: &str =
    "CREATE FUNCTION public.next_n() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$";
const NEXT_N_BIGINT: &str =
    "CREATE FUNCTION public.next_n() RETURNS bigint LANGUAGE sql AS $$ SELECT 1 $$";
const T_DEFAULT_NEXT_N: &str =
    "CREATE TABLE public.t (id int PRIMARY KEY, n bigint DEFAULT public.next_n())";

fn next_n() -> DbObjectId {
    DbObjectId::Function {
        schema: "public".into(),
        name: "next_n".into(),
        arguments: String::new(),
    }
}

/// The position of the structural DROP or CREATE of `id`, ignoring the grant and
/// comment steps that share its id.
fn position_of(steps: &[MigrationStep], kind: OperationKind, id: &DbObjectId) -> Option<usize> {
    steps.iter().position(|s| {
        !s.is_grant()
            && !matches!(s, MigrationStep::Comment(_))
            && s.operation_kind() == kind
            && &s.id() == id
    })
}

/// The position of the first ALTER TABLE t step with an action `matches` accepts.
fn alter_t(steps: &[MigrationStep], matches: impl Fn(&ColumnAction) -> bool) -> Option<usize> {
    steps.iter().position(|s| {
        matches!(s, MigrationStep::Table(TableOperation::Alter { name, actions, .. })
            if name == "t" && actions.iter().any(&matches))
    })
}

fn drop_default(steps: &[MigrationStep]) -> Option<usize> {
    alter_t(
        steps,
        |a| matches!(a, ColumnAction::DropDefault { name } if name == "n"),
    )
}

fn set_default(steps: &[MigrationStep]) -> Option<usize> {
    alter_t(
        steps,
        |a| matches!(a, ColumnAction::SetDefault { name, .. } if name == "n"),
    )
}

fn assert_no_table_recreate(steps: &[MigrationStep]) {
    assert!(
        !steps
            .iter()
            .any(|s| matches!(s, MigrationStep::Table(TableOperation::Drop { .. }))),
        "a kept table must never be recreated, got: {steps:#?}"
    );
}

/// A function whose return type changes must be dropped and recreated. The
/// default calling it is lifted across that, not the table.
#[tokio::test]
async fn test_recreated_function_lifts_column_default() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &[NEXT_N_INT, T_DEFAULT_NEXT_N],
            &[NEXT_N_BIGINT, T_DEFAULT_NEXT_N],
            |steps, _| {
                assert_no_table_recreate(steps);
                let lift = drop_default(steps).expect("DROP DEFAULT");
                let drop_fn =
                    position_of(steps, OperationKind::Drop, &next_n()).expect("DROP FUNCTION");
                let create_fn =
                    position_of(steps, OperationKind::Create, &next_n()).expect("CREATE FUNCTION");
                let restore = set_default(steps).expect("SET DEFAULT");
                assert!(lift < drop_fn && drop_fn < create_fn && create_fn < restore);
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// The same lift when the default's text changes too but still calls the
/// recreated function: the diff's own SET DEFAULT is the restore.
#[tokio::test]
async fn test_recreated_function_lifts_changed_default_that_still_uses_it() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &[NEXT_N_INT, T_DEFAULT_NEXT_N],
            &[
                NEXT_N_BIGINT,
                "CREATE TABLE public.t (id int PRIMARY KEY, n bigint DEFAULT (public.next_n() + 1))",
            ],
            |steps, _| {
                assert_no_table_recreate(steps);
                let lift = drop_default(steps).expect("DROP DEFAULT");
                let drop_fn = position_of(steps, OperationKind::Drop, &next_n()).expect("DROP FUNCTION");
                let create_fn =
                    position_of(steps, OperationKind::Create, &next_n()).expect("CREATE FUNCTION");
                let restore = set_default(steps).expect("SET DEFAULT");
                assert!(lift < drop_fn && drop_fn < create_fn && create_fn < restore);
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Removing a default and the function it called: the DROP DEFAULT the diff
/// makes runs before the function's DROP.
#[tokio::test]
async fn test_removed_default_drops_before_its_function() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &[NEXT_N_INT, T_DEFAULT_NEXT_N],
            &["CREATE TABLE public.t (id int PRIMARY KEY, n bigint)"],
            |steps, _| {
                assert_no_table_recreate(steps);
                let release = drop_default(steps).expect("DROP DEFAULT");
                let drop_fn =
                    position_of(steps, OperationKind::Drop, &next_n()).expect("DROP FUNCTION");
                assert!(release < drop_fn);
                assert!(set_default(steps).is_none());
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// A default switching to another function releases the old one by itself: its
/// SET DEFAULT runs after the new function's CREATE and before the old one's
/// DROP, with no extra DROP DEFAULT.
#[tokio::test]
async fn test_switched_default_releases_old_function() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let next_m = DbObjectId::Function {
        schema: "public".into(),
        name: "next_m".into(),
        arguments: String::new(),
    };

    helper
        .run_migration_test(
            &[],
            &[NEXT_N_INT, T_DEFAULT_NEXT_N],
            &[
                "CREATE FUNCTION public.next_m() RETURNS bigint LANGUAGE sql AS $$ SELECT 2 $$",
                "CREATE TABLE public.t (id int PRIMARY KEY, n bigint DEFAULT public.next_m())",
            ],
            |steps, _| {
                assert_no_table_recreate(steps);
                assert!(drop_default(steps).is_none(), "no lift needed: {steps:#?}");
                let create_m =
                    position_of(steps, OperationKind::Create, &next_m).expect("CREATE next_m");
                let switch = set_default(steps).expect("SET DEFAULT");
                let drop_n =
                    position_of(steps, OperationKind::Drop, &next_n()).expect("DROP next_n");
                assert!(create_m < switch && switch < drop_n);
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// A column retyped away from an enum releases it: the ALTER COLUMN TYPE runs
/// before the enum's DROP.
#[tokio::test]
async fn test_retyped_column_releases_old_type() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let mood = DbObjectId::Type {
        schema: "public".into(),
        name: "mood".into(),
    };

    helper
        .run_migration_test(
            &[],
            &[
                "CREATE TYPE public.mood AS ENUM ('ok', 'sad')",
                "CREATE TABLE public.t (id int PRIMARY KEY, m public.mood)",
            ],
            &["CREATE TABLE public.t (id int PRIMARY KEY, m text)"],
            |steps, _| {
                assert_no_table_recreate(steps);
                let retype = alter_t(
                    steps,
                    |a| matches!(a, ColumnAction::AlterType { name, .. } if name == "m"),
                )
                .expect("ALTER COLUMN m TYPE");
                let drop_type = position_of(steps, OperationKind::Drop, &mood).expect("DROP TYPE");
                assert!(retype < drop_type);
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// A generated column's expression can't be lifted. The table is still kept,
/// and PostgreSQL rejects the function's DROP while the table keeps its rows.
///
/// PostgreSQL 14 and earlier record a generated column's dependency on a
/// function as automatic, so there the DROP succeeds and silently drops the
/// generated column instead. The test covers 15 and later.
#[tokio::test]
async fn test_generated_column_on_recreated_function_keeps_table() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    if helper.pg_major_version().await < 15 {
        return Ok(());
    }
    let (initial_db, target_db) = helper.setup_migration_test().await;

    let table = "CREATE TABLE public.t (id int PRIMARY KEY, d bigint GENERATED ALWAYS AS (public.dbl(id)) STORED)";
    initial_db
        .execute("CREATE FUNCTION public.dbl(x int) RETURNS integer LANGUAGE sql IMMUTABLE AS $$ SELECT x * 2 $$")
        .await;
    initial_db.execute(table).await;
    initial_db
        .execute("INSERT INTO public.t (id) VALUES (1)")
        .await;
    target_db
        .execute("CREATE FUNCTION public.dbl(x int) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$ SELECT x * 2 $$")
        .await;
    target_db.execute(table).await;

    let initial = Catalog::load_unfiltered(initial_db.pool()).await?;
    let target = Catalog::load_unfiltered(target_db.pool()).await?;
    let steps = helper.run_migration_pipeline(&initial, &target).await?;

    assert_no_table_recreate(&steps);
    assert!(drop_default(&steps).is_none());

    let error = helper
        .apply_error(&initial_db, &steps)
        .await
        .expect("dropping the function must fail while a generated column uses it");
    assert!(
        error.contains("because other objects depend on it"),
        "{error}"
    );
    let (rows,): (i64,) = sqlx::query_as("SELECT count(*) FROM public.t")
        .fetch_one(initial_db.pool())
        .await?;
    assert_eq!(rows, 1, "the table keeps its rows");

    initial_db.cleanup().await;
    target_db.cleanup().await;
    Ok(())
}
