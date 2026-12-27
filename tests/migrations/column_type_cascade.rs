//! What a column type change drops and recreates around its `ALTER COLUMN ... TYPE`.
//!
//! PostgreSQL refuses the ALTER only while an object depends on the retyped
//! column itself (`pg_depend.refobjsubid = attnum`). Those objects are dropped
//! first and recreated after, and so is everything built on them, since a DROP
//! would otherwise fail on its dependents. Objects that only depend on the
//! table or its row type are left alone.
//!
//! Every test applies the plan to a real database (`run_migration_test`), so a
//! missing or misordered drop fails the test rather than only an assertion.

use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::id::DbObjectId;
use pgmt::diff::operations::{ColumnAction, MigrationStep, OperationKind, TableOperation};

const LEDGER: &str =
    "CREATE TABLE public.ledger (id uuid PRIMARY KEY, amount numeric NOT NULL, note uuid)";
const LEDGER_NOTE_TEXT: &str =
    "CREATE TABLE public.ledger (id uuid PRIMARY KEY, amount numeric NOT NULL, note text)";
const LEDGER_AMOUNT_12_2: &str =
    "CREATE TABLE public.ledger (id uuid PRIMARY KEY, amount numeric(12,2) NOT NULL, note uuid)";

/// A BEGIN ATOMIC function reading only `ledger.amount`.
const LEDGER_TOTAL: &str = "CREATE FUNCTION public.ledger_total() RETURNS numeric LANGUAGE sql STABLE \
     BEGIN ATOMIC SELECT coalesce(sum(amount), 0) FROM public.ledger; END";
const LEDGER_SUMMARY: &str =
    "CREATE VIEW public.ledger_summary AS SELECT public.ledger_total() AS total";

fn function(name: &str) -> DbObjectId {
    DbObjectId::Function {
        schema: "public".into(),
        name: name.into(),
        arguments: String::new(),
    }
}

fn view(name: &str) -> DbObjectId {
    DbObjectId::View {
        schema: "public".into(),
        name: name.into(),
    }
}

fn trigger(name: &str) -> DbObjectId {
    DbObjectId::Trigger {
        schema: "public".into(),
        table: "ledger".into(),
        name: name.into(),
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

fn drop_of(steps: &[MigrationStep], id: &DbObjectId) -> Option<usize> {
    position_of(steps, OperationKind::Drop, id)
}

fn create_of(steps: &[MigrationStep], id: &DbObjectId) -> Option<usize> {
    position_of(steps, OperationKind::Create, id)
}

/// The position of the `ALTER TABLE ledger ALTER COLUMN <column> TYPE ...`.
fn alter_type_of(steps: &[MigrationStep], column: &str) -> usize {
    steps
        .iter()
        .position(|s| {
            matches!(s, MigrationStep::Table(TableOperation::Alter { name, actions, .. })
                if name == "ledger"
                    && actions.iter().any(|a| matches!(a, ColumnAction::AlterType { name, .. } if name == column)))
        })
        .unwrap_or_else(|| panic!("plan has no ALTER COLUMN {column} TYPE"))
}

/// The plan touches nothing but the table: every step is the one ALTER TABLE.
fn assert_only_alter_table(steps: &[MigrationStep]) {
    assert!(
        steps
            .iter()
            .all(|s| matches!(s, MigrationStep::Table(TableOperation::Alter { name, .. }) if name == "ledger")),
        "expected only the ALTER TABLE, got {steps:#?}"
    );
}

/// A type change on a column the function never reads leaves the function, and
/// the view on it, alone.
#[tokio::test]
async fn test_type_change_on_unread_column_keeps_begin_atomic_function() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }

    helper
        .run_migration_test(
            &[],
            &[LEDGER, LEDGER_TOTAL, LEDGER_SUMMARY],
            &[LEDGER_NOTE_TEXT, LEDGER_TOTAL, LEDGER_SUMMARY],
            |steps, _| {
                alter_type_of(steps, "note");
                assert_only_alter_table(steps);
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// A type change on a column the function reads drops the view on the function
/// before the function, and recreates them in the opposite order.
#[tokio::test]
async fn test_type_change_on_read_column_cascades_through_view_on_function() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }

    helper
        .run_migration_test(
            &[],
            &[LEDGER, LEDGER_TOTAL, LEDGER_SUMMARY],
            &[LEDGER_AMOUNT_12_2, LEDGER_TOTAL, LEDGER_SUMMARY],
            |steps, _| {
                let drop_view = drop_of(steps, &view("ledger_summary")).expect("DROP VIEW");
                let drop_fn = drop_of(steps, &function("ledger_total")).expect("DROP FUNCTION");
                let alter = alter_type_of(steps, "amount");
                let create_fn =
                    create_of(steps, &function("ledger_total")).expect("CREATE FUNCTION");
                let create_view = create_of(steps, &view("ledger_summary")).expect("CREATE VIEW");

                assert!(
                    drop_view < drop_fn,
                    "view must be dropped before its function"
                );
                assert!(drop_fn < alter, "function must be dropped before the ALTER");
                assert!(
                    alter < create_fn,
                    "function must be recreated after the ALTER"
                );
                assert!(
                    create_fn < create_view,
                    "view must be recreated after its function"
                );
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// The walk from a cascaded function is transitive: a view on a view on the
/// function is recreated too.
#[tokio::test]
async fn test_type_change_cascades_through_view_chain_on_function() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }

    let outer = "CREATE VIEW public.ledger_report AS SELECT total * 2 AS doubled FROM public.ledger_summary";

    helper
        .run_migration_test(
            &[],
            &[LEDGER, LEDGER_TOTAL, LEDGER_SUMMARY, outer],
            &[LEDGER_AMOUNT_12_2, LEDGER_TOTAL, LEDGER_SUMMARY, outer],
            |steps, _| {
                let drop_outer = drop_of(steps, &view("ledger_report")).expect("DROP outer view");
                let drop_inner = drop_of(steps, &view("ledger_summary")).expect("DROP inner view");
                let drop_fn = drop_of(steps, &function("ledger_total")).expect("DROP FUNCTION");
                let create_fn =
                    create_of(steps, &function("ledger_total")).expect("CREATE FUNCTION");
                let create_inner =
                    create_of(steps, &view("ledger_summary")).expect("CREATE inner view");
                let create_outer =
                    create_of(steps, &view("ledger_report")).expect("CREATE outer view");

                assert!(drop_outer < drop_inner && drop_inner < drop_fn);
                assert!(create_fn < create_inner && create_inner < create_outer);
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// A view recreated by the cascade keeps its grants and comment: the DROP
/// discards both, so the plan has to state them again.
#[tokio::test]
async fn test_type_change_cascade_restores_view_grants_and_comment() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }

    let grant = "GRANT SELECT ON public.ledger_summary TO test_app_user";
    let comment = "COMMENT ON VIEW public.ledger_summary IS 'running total'";

    helper
        .run_migration_test(
            &[],
            &[LEDGER, LEDGER_TOTAL, LEDGER_SUMMARY, grant, comment],
            &[LEDGER_AMOUNT_12_2, LEDGER_TOTAL, LEDGER_SUMMARY, grant, comment],
            |steps, final_catalog| {
                assert!(drop_of(steps, &view("ledger_summary")).is_some());

                let summary = final_catalog
                    .views
                    .iter()
                    .find(|v| v.name == "ledger_summary")
                    .expect("view exists after migration");
                assert_eq!(summary.comment.as_deref(), Some("running total"));

                let has_select = final_catalog.grants.iter().any(|g| {
                    g.target.object == view("ledger_summary")
                        && matches!(&g.grantee, pgmt::catalog::grant::GranteeType::Role(r) if r == "test_app_user")
                        && g.privileges.contains(&"SELECT".to_string())
                });
                assert!(has_select, "recreated view must keep its SELECT grant");
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Objects that depend on the table or its row type but name no retyped column
/// survive the change: a plpgsql function taking, returning and declaring the
/// row type, a non-ATOMIC SQL function returning it, and a trigger.
#[tokio::test]
async fn test_type_change_keeps_row_type_functions_and_plain_trigger() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    let objects = [
        "CREATE FUNCTION public.echo_row(r public.ledger) RETURNS public.ledger LANGUAGE plpgsql AS \
         $$ DECLARE x public.ledger%ROWTYPE; BEGIN x := r; RETURN x; END $$",
        "CREATE FUNCTION public.all_rows() RETURNS SETOF public.ledger LANGUAGE sql AS \
         $$ SELECT * FROM public.ledger $$",
        "CREATE FUNCTION public.touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE TRIGGER ledger_touch BEFORE UPDATE ON public.ledger FOR EACH ROW EXECUTE FUNCTION public.touch()",
    ];
    let initial: Vec<&str> = std::iter::once(LEDGER).chain(objects).collect();
    let target: Vec<&str> = std::iter::once(LEDGER_NOTE_TEXT).chain(objects).collect();

    helper
        .run_migration_test(&[], &initial, &target, |steps, _| {
            alter_type_of(steps, "note");
            assert_only_alter_table(steps);
            Ok(())
        })
        .await?;

    Ok(())
}

/// A trigger naming the retyped column, in `UPDATE OF` or in its WHEN clause,
/// is dropped and recreated around the change. A trigger naming another column
/// is not.
#[tokio::test]
async fn test_type_change_cascades_triggers_naming_the_column() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    let objects = [
        "CREATE FUNCTION public.touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE TRIGGER note_update_of BEFORE UPDATE OF note ON public.ledger \
         FOR EACH ROW EXECUTE FUNCTION public.touch()",
        "CREATE TRIGGER note_when BEFORE UPDATE ON public.ledger FOR EACH ROW \
         WHEN (OLD.note IS DISTINCT FROM NEW.note) EXECUTE FUNCTION public.touch()",
        "CREATE TRIGGER amount_update_of BEFORE UPDATE OF amount ON public.ledger \
         FOR EACH ROW EXECUTE FUNCTION public.touch()",
    ];
    let initial: Vec<&str> = std::iter::once(LEDGER).chain(objects).collect();
    let target: Vec<&str> = std::iter::once(LEDGER_NOTE_TEXT).chain(objects).collect();

    helper
        .run_migration_test(&[], &initial, &target, |steps, _| {
            let alter = alter_type_of(steps, "note");
            for name in ["note_update_of", "note_when"] {
                let drop =
                    drop_of(steps, &trigger(name)).unwrap_or_else(|| panic!("DROP TRIGGER {name}"));
                let create = create_of(steps, &trigger(name))
                    .unwrap_or_else(|| panic!("CREATE TRIGGER {name}"));
                assert!(drop < alter && alter < create);
            }
            assert!(drop_of(steps, &trigger("amount_update_of")).is_none());
            assert!(drop_of(steps, &function("touch")).is_none());
            Ok(())
        })
        .await?;

    Ok(())
}

/// A table whose column DEFAULT calls the cascaded function is kept: its
/// default is dropped before the function and set again after the function is
/// recreated, instead of the table being recreated and losing its rows.
#[tokio::test]
async fn test_type_change_cascade_lifts_dependent_default() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }

    let snapshot = "CREATE TABLE public.snapshot (id int PRIMARY KEY, total numeric DEFAULT public.ledger_total())";

    helper
        .run_migration_test(
            &[],
            &[LEDGER, LEDGER_TOTAL, snapshot],
            &[LEDGER_AMOUNT_12_2, LEDGER_TOTAL, snapshot],
            |steps, _| {
                let default_action = |want_drop: bool| {
                    steps.iter().position(|s| {
                        matches!(s, MigrationStep::Table(TableOperation::Alter { name, actions, .. })
                            if name == "snapshot" && actions.iter().any(|a| if want_drop {
                                matches!(a, ColumnAction::DropDefault { name } if name == "total")
                            } else {
                                matches!(a, ColumnAction::SetDefault { name, .. } if name == "total")
                            }))
                    })
                };
                let drop_default = default_action(true).expect("DROP DEFAULT on snapshot.total");
                let set_default = default_action(false).expect("SET DEFAULT on snapshot.total");
                let drop_fn = drop_of(steps, &function("ledger_total")).expect("DROP FUNCTION");
                let alter = alter_type_of(steps, "amount");
                let create_fn =
                    create_of(steps, &function("ledger_total")).expect("CREATE FUNCTION");

                assert!(drop_default < drop_fn && drop_fn < alter);
                assert!(alter < create_fn && create_fn < set_default);
                assert!(
                    !steps
                        .iter()
                        .any(|s| matches!(s, MigrationStep::Table(TableOperation::Drop { .. }))),
                    "the table must never be recreated"
                );
                Ok(())
            },
        )
        .await?;

    Ok(())
}
