//! Migrations that PostgreSQL rejects when the plan is missing a dependency or
//! orders a step before what it needs.
//!
//! `run_migration_test` applies the plan to a real database, so a test passes
//! once the plan applies and converges.

use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::diff::operations::{DomainOperation, MigrationStep, OperationKind, TableOperation};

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

async fn assert_applies_and_converges(initial: &[&str], target: &[&str]) -> Result<()> {
    MigrationTestHelper::new()
        .await
        .run_migration_test(&[], initial, target, |_, _| Ok(()))
        .await?;
    Ok(())
}

/// A view that stops reading a column releases it, so the view is replaced
/// before the column is dropped.
#[tokio::test]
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

const T_USING_D: &str = "CREATE TABLE public.t (id int PRIMARY KEY, x public.d)";

/// A domain in use by a table can't be recreated around a function its DEFAULT
/// calls, so the domain's DEFAULT is lifted instead.
#[tokio::test]
async fn test_domain_default_calling_recreated_function_is_lifted() -> Result<()> {
    let domain = "CREATE DOMAIN public.d AS bigint DEFAULT public.f()";
    assert_keeps_domain_and_table(&[F_INT, domain, T_USING_D], &[F_BIGINT, domain, T_USING_D]).await
}

/// The same for a CHECK, which is dropped and added again.
#[tokio::test]
async fn test_domain_check_calling_recreated_function_is_lifted() -> Result<()> {
    let domain = "CREATE DOMAIN public.d AS bigint CONSTRAINT small CHECK (VALUE > public.f())";
    assert_keeps_domain_and_table(&[F_INT, domain, T_USING_D], &[F_BIGINT, domain, T_USING_D]).await
}

/// The domain's own diff already replaces the default and the CHECK, so only
/// what it leaves out is added.
#[tokio::test]
async fn test_domain_expressions_that_change_around_a_recreated_function() -> Result<()> {
    assert_keeps_domain_and_table(
        &[
            F_INT,
            "CREATE DOMAIN public.d AS bigint DEFAULT public.f() \
                CONSTRAINT kept CHECK (VALUE > public.f() - 1) \
                CONSTRAINT changed CHECK (VALUE > public.f() - 2) \
                CONSTRAINT removed CHECK (VALUE > public.f() - 3)",
            T_USING_D,
        ],
        &[
            F_BIGINT,
            "CREATE FUNCTION public.g(p bigint DEFAULT public.f()) RETURNS bigint LANGUAGE sql AS 'SELECT p'",
            "CREATE DOMAIN public.d AS bigint DEFAULT public.g() \
                CONSTRAINT kept CHECK (VALUE > public.f() - 1) \
                CONSTRAINT changed CHECK (VALUE > public.g(1) - 2)",
            T_USING_D,
        ],
    )
    .await
}

/// A default and a CHECK that call a function removed along with them.
#[tokio::test]
async fn test_domain_expressions_removed_with_their_function() -> Result<()> {
    assert_keeps_domain_and_table(
        &[
            F_INT,
            "CREATE DOMAIN public.d AS bigint DEFAULT public.f() CHECK (VALUE > public.f())",
            T_USING_D,
        ],
        &["CREATE DOMAIN public.d AS bigint", T_USING_D],
    )
    .await
}

/// A domain over a recreated domain is recreated with it, default included.
#[tokio::test]
async fn test_domain_over_a_recreated_domain_is_recreated() -> Result<()> {
    let outer =
        "CREATE DOMAIN public.e AS public.d DEFAULT '1'::public.d CHECK (VALUE IS NOT NULL)";
    assert_applies_and_converges(
        &["CREATE DOMAIN public.d AS int", outer],
        &["CREATE DOMAIN public.d AS bigint", outer],
    )
    .await
}

/// The plan applies and converges, and keeps the domain `d` and every table.
async fn assert_keeps_domain_and_table(initial: &[&str], target: &[&str]) -> Result<()> {
    MigrationTestHelper::new()
        .await
        .run_migration_test(&[], initial, target, |steps, _| {
            assert!(
                !steps.iter().any(|s| matches!(
                    s,
                    MigrationStep::Table(TableOperation::Drop { .. })
                        | MigrationStep::Domain(DomainOperation::Drop { .. })
                )),
                "the table and its domain are kept, got: {steps:#?}"
            );
            Ok(())
        })
        .await?;
    Ok(())
}

/// A DEFAULT is lifted around a changed operator, which is recreated, as it is
/// around a function.
#[tokio::test]
async fn test_default_using_changed_operator_is_lifted() -> Result<()> {
    let eq = "CREATE FUNCTION public.eq(integer, integer) RETURNS boolean \
              LANGUAGE sql IMMUTABLE AS 'SELECT $1 = $2'";
    let eq2 = "CREATE FUNCTION public.eq2(integer, integer) RETURNS boolean \
               LANGUAGE sql IMMUTABLE AS 'SELECT $1 = $2'";
    let operator = |function: &str| {
        format!(
            "CREATE OPERATOR public.=== (LEFTARG = integer, RIGHTARG = integer, FUNCTION = public.{function})"
        )
    };
    let table =
        "CREATE TABLE public.t (id int PRIMARY KEY, b boolean DEFAULT (1 OPERATOR(public.===) 1))";
    assert_applies_keeping_tables(
        &[eq, eq2, &operator("eq"), table],
        &[eq, eq2, &operator("eq2"), table],
    )
    .await
}

/// A column whose DEFAULT cast through a recreated domain takes that domain as
/// its own type in the same ALTER TABLE. The new type has to exist first, so the
/// step waits for the domain's recreate and the DEFAULT is lifted ahead of it.
#[tokio::test]
async fn test_column_becomes_the_recreated_domain_its_default_cast_through() -> Result<()> {
    assert_applies_keeping_tables(
        &[
            "CREATE DOMAIN public.d AS varchar(10)",
            "CREATE TABLE public.t (id int PRIMARY KEY, m text DEFAULT ('ok'::public.d)::text)",
        ],
        &[
            "CREATE DOMAIN public.d AS text",
            "CREATE TABLE public.t (id int PRIMARY KEY, m public.d)",
        ],
    )
    .await
}

/// An exclusion constraint's predicate names its function on the index behind it.
#[tokio::test]
async fn test_exclusion_constraint_is_recreated_around_function_in_its_predicate() -> Result<()> {
    let function = |ret: &str| {
        format!(
            "CREATE FUNCTION public.g(integer) RETURNS {ret} LANGUAGE sql IMMUTABLE AS 'SELECT 1'"
        )
    };
    let table =
        "CREATE TABLE public.t (id int, EXCLUDE USING btree (id WITH =) WHERE (public.g(id) = 1))";
    assert_applies_keeping_tables(
        &[&function("integer"), table],
        &[&function("bigint"), table],
    )
    .await
}

/// A view that reads another view's column is recreated with it.
#[tokio::test]
async fn test_view_reading_a_column_of_a_recreated_view() -> Result<()> {
    let outer = "CREATE VIEW public.b AS SELECT id FROM public.a WHERE note IS NOT NULL";
    assert_applies_keeping_tables(
        &[
            "CREATE TABLE public.t (id int PRIMARY KEY, note uuid)",
            "CREATE VIEW public.a AS SELECT id, note FROM public.t",
            outer,
        ],
        &[
            "CREATE TABLE public.t (id int PRIMARY KEY, note text)",
            "CREATE VIEW public.a AS SELECT id, note FROM public.t",
            outer,
        ],
    )
    .await
}

/// A default moves to another overload of the function it called. The old
/// overload goes before the new one is created, so the default is dropped before
/// both and set after them.
#[tokio::test]
async fn test_default_moves_to_another_overload_of_its_function() -> Result<()> {
    let function = |arg: &str| {
        format!("CREATE FUNCTION public.g({arg}) RETURNS integer LANGUAGE sql AS 'SELECT 1'")
    };
    assert_applies_keeping_tables(
        &[
            &function("integer"),
            "CREATE TABLE public.t (id int PRIMARY KEY, n int DEFAULT public.g(1))",
        ],
        &[
            &function("bigint"),
            "CREATE TABLE public.t (id int PRIMARY KEY, n int DEFAULT public.g(1::bigint))",
        ],
    )
    .await
}

/// A default cast through an enum that is replaced by a domain of the same name.
/// The enum has to go before the domain takes its name.
#[tokio::test]
async fn test_default_moves_to_a_domain_taking_its_enums_name() -> Result<()> {
    assert_applies_keeping_tables(
        &[
            "CREATE TYPE public.x AS ENUM ('a')",
            "CREATE TABLE public.t (id int PRIMARY KEY, n text DEFAULT ('a'::public.x)::text)",
        ],
        &[
            "CREATE DOMAIN public.x AS varchar(5)",
            "CREATE TABLE public.t (id int PRIMARY KEY, n text DEFAULT ('b'::public.x)::text)",
        ],
    )
    .await
}

/// A column with a default becomes a generated one. The column is dropped and
/// added again, which takes its default with it.
#[tokio::test]
async fn test_column_with_default_becomes_generated() -> Result<()> {
    assert_applies_keeping_tables(
        &["CREATE TABLE public.t (id int PRIMARY KEY, n int DEFAULT 1)"],
        &["CREATE TABLE public.t (id int PRIMARY KEY, n int GENERATED ALWAYS AS (id + 1) STORED)"],
    )
    .await
}

/// A column's privilege is revoked before the column is dropped.
#[tokio::test]
async fn test_column_privilege_on_a_dropped_column() -> Result<()> {
    MigrationTestHelper::new()
        .await
        .run_migration_test(
            &["DO $$ BEGIN CREATE ROLE gap_reader; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$"],
            &[
                "CREATE TABLE public.t (id int PRIMARY KEY, a int, b int)",
                "GRANT SELECT (a, b) ON public.t TO gap_reader",
            ],
            &[
                "CREATE TABLE public.t (id int PRIMARY KEY, b int)",
                "GRANT SELECT (b) ON public.t TO gap_reader",
            ],
            |_, _| Ok(()),
        )
        .await?;
    Ok(())
}

/// A sequence outlives the table that owned it, so it is released before the
/// table's drop would take it along.
#[tokio::test]
async fn test_sequence_outlives_the_table_that_owned_it() -> Result<()> {
    assert_applies_and_converges(
        &[
            "CREATE TABLE public.t (id int PRIMARY KEY)",
            "CREATE SEQUENCE public.q OWNED BY public.t.id",
        ],
        &["CREATE SEQUENCE public.q"],
    )
    .await
}

/// A generated column goes before the columns it reads, whatever their order in
/// the table.
#[tokio::test]
async fn test_generated_column_is_dropped_before_what_it_reads() -> Result<()> {
    let generated = "integer GENERATED ALWAYS AS (a * 2) STORED";
    let before = format!("CREATE TABLE public.t (a integer, twice {generated}, n integer)");
    let after = format!("CREATE TABLE public.t (twice {generated}, a integer, n integer)");
    let neither = "CREATE TABLE public.t (n integer)";
    assert_applies_and_converges(&[&before], &[neither]).await?;
    assert_applies_and_converges(&[&after], &[neither]).await
}

/// A sequence goes with the column or the table that owns it. Dropping it as well
/// would fail, whether or not a primary key, another DEFAULT or a view uses it.
#[tokio::test]
async fn test_owned_sequence_goes_with_its_column() -> Result<()> {
    let serial = "CREATE TABLE public.t (id serial PRIMARY KEY, n int)";
    let plain = "CREATE TABLE public.t (n int)";
    let grant = "GRANT USAGE ON SEQUENCE public.t_id_seq TO PUBLIC";
    let comment = "COMMENT ON SEQUENCE public.t_id_seq IS 'ids'";
    let view = "CREATE VIEW public.v AS SELECT last_value FROM public.t_id_seq";
    let shares = "CREATE TABLE public.u (id int DEFAULT nextval('public.t_id_seq'))";
    let shares_no_more = "CREATE TABLE public.u (id int)";
    let default = "ALTER TABLE public.t ALTER n SET DEFAULT nextval('public.t_id_seq')";
    let renamed = "CREATE TABLE public.t (n int, key serial)";

    assert_applies_and_converges(&[serial, grant, comment], &[plain]).await?;
    assert_applies_and_converges(&[serial, view], &[plain]).await?;
    assert_applies_and_converges(&[serial, default], &[plain]).await?;
    assert_applies_and_converges(&[serial, shares], &[plain, shares_no_more]).await?;
    assert_applies_and_converges(&[serial, shares], &[shares_no_more]).await?;
    assert_applies_and_converges(&[serial], &[renamed]).await
}

/// A sequence that moves to another column is released before its old one is
/// dropped. Recreating it would lose its position.
#[tokio::test]
async fn test_sequence_moves_off_a_dropped_column() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    helper
        .run_migration_test(
            &["CREATE SEQUENCE public.q"],
            &[
                "CREATE TABLE public.t (a int, b int)",
                "ALTER SEQUENCE public.q OWNED BY public.t.a",
            ],
            &[
                "CREATE TABLE public.t (b int)",
                "ALTER SEQUENCE public.q OWNED BY public.t.b",
            ],
            |steps, _| {
                let touched = steps.iter().filter(|s| s.id().kind() == "sequence");
                let kinds: Vec<_> = touched.map(|s| s.operation_kind()).collect();
                assert_eq!(kinds, [OperationKind::Alter], "{steps:#?}");
                Ok(())
            },
        )
        .await?;
    Ok(())
}

/// PostgreSQL rebuilds a foreign key when the type of its own column changes, so
/// only one whose referenced column changes has to go first.
#[tokio::test]
async fn test_foreign_key_stays_when_only_its_own_column_is_retyped() -> Result<()> {
    let child = |id: &str| format!("CREATE TABLE public.c (p {id} REFERENCES public.p)");
    MigrationTestHelper::new()
        .await
        .run_migration_test(
            &["CREATE TABLE public.p (id int PRIMARY KEY)"],
            &[&child("int")],
            &[&child("bigint")],
            |steps, _| {
                assert_eq!(steps.len(), 1, "{steps:#?}");
                Ok(())
            },
        )
        .await?;
    Ok(())
}

/// A default moves to a new function that calls the recreated one the old
/// default called: the new function can only be created after that one's DROP.
#[tokio::test]
async fn test_default_moves_to_a_caller_of_its_recreated_function() -> Result<()> {
    assert_applies_keeping_tables(
        &[
            F_INT,
            "CREATE TABLE public.t (id int PRIMARY KEY, n bigint DEFAULT public.f())",
        ],
        &[
            F_BIGINT,
            "CREATE FUNCTION public.g(p bigint DEFAULT public.f()) RETURNS bigint LANGUAGE sql AS 'SELECT p'",
            "CREATE TABLE public.t (id int PRIMARY KEY, n bigint DEFAULT public.g())",
        ],
    )
    .await
}

const KEYLESS_PARENT: &str = "CREATE TABLE public.z_parent (id int NOT NULL)";
const KEYED_PARENT: &str = "CREATE TABLE public.z_parent (id int PRIMARY KEY)";
const CHILD: &str = "CREATE TABLE public.a_child (parent int)";
const CHILD_WITH_FK: &str =
    "CREATE TABLE public.a_child (parent int REFERENCES public.z_parent (id))";

/// A foreign key is added after the primary key it references.
#[tokio::test]
async fn test_primary_key_is_added_before_a_foreign_key_to_it() -> Result<()> {
    assert_applies_keeping_tables(&[KEYLESS_PARENT, CHILD], &[KEYED_PARENT, CHILD_WITH_FK]).await
}

/// A foreign key is dropped before the primary key it references.
#[tokio::test]
async fn test_foreign_key_is_dropped_before_the_primary_key_it_references() -> Result<()> {
    assert_applies_keeping_tables(&[KEYED_PARENT, CHILD_WITH_FK], &[KEYLESS_PARENT, CHILD]).await
}

/// A view that groups by a primary key needs the key, not only its column.
#[tokio::test]
async fn test_primary_key_is_added_before_a_view_grouping_by_it() -> Result<()> {
    let table = |key: &str| format!("CREATE TABLE public.z_t (id int {key}, name text)");
    assert_applies_keeping_tables(
        &[&table("NOT NULL")],
        &[
            &table("PRIMARY KEY"),
            "CREATE VIEW public.a_v AS SELECT id, name FROM public.z_t GROUP BY id",
        ],
    )
    .await
}

/// A primary key moves to another column: the old one goes before the new one
/// is added, and before its column can allow nulls.
#[tokio::test]
async fn test_primary_key_moves_to_another_column() -> Result<()> {
    assert_applies_keeping_tables(
        &["CREATE TABLE public.t (a int, b int, CONSTRAINT t_a PRIMARY KEY (a))"],
        &["CREATE TABLE public.t (a int, b int, CONSTRAINT t_b PRIMARY KEY (b))"],
    )
    .await
}

/// A primary key that a foreign key references, or that a view groups by, can be
/// renamed or changed. Both are recreated, and what is on them is kept.
#[tokio::test]
async fn test_primary_key_in_use_is_changed() -> Result<()> {
    let schema = |key: &str| {
        [
            format!("CREATE TABLE public.z_t (id int, name text, {key})"),
            "CREATE TABLE public.a_child (parent int CONSTRAINT fk REFERENCES public.z_t)".into(),
            "COMMENT ON CONSTRAINT fk ON public.a_child IS 'the parent'".into(),
            "CREATE VIEW public.a_v AS SELECT id, name FROM public.z_t GROUP BY id".into(),
            "GRANT SELECT ON public.a_v TO PUBLIC".into(),
        ]
    };
    let old = schema("CONSTRAINT k PRIMARY KEY (id)");
    let old: Vec<&str> = old.iter().map(String::as_str).collect();
    for key in [
        "CONSTRAINT k2 PRIMARY KEY (id)",
        "CONSTRAINT k PRIMARY KEY (id) INCLUDE (name)",
    ] {
        let new = schema(key);
        let new: Vec<&str> = new.iter().map(String::as_str).collect();
        assert_applies_keeping_tables(&old, &new).await?;
    }
    Ok(())
}

/// The comment on a primary key that is changed is put on the new one.
#[tokio::test]
async fn test_changed_primary_key_keeps_its_comment() -> Result<()> {
    const COMMENT: &str = "COMMENT ON CONSTRAINT k ON public.t IS 'the key'";
    assert_applies_keeping_tables(
        &[
            "CREATE TABLE public.t (a int, b int, CONSTRAINT k PRIMARY KEY (a))",
            COMMENT,
        ],
        &[
            "CREATE TABLE public.t (a int, b int, CONSTRAINT k PRIMARY KEY (b))",
            COMMENT,
        ],
    )
    .await
}

/// The only statements are the tables' own: a table is created with its primary
/// key, and dropped with its constraints.
#[tokio::test]
async fn test_table_is_created_and_dropped_with_its_constraints() -> Result<()> {
    let old = [
        "CREATE TABLE public.old_parent (id int CONSTRAINT k PRIMARY KEY, n int UNIQUE CHECK (n > 0))",
        "CREATE TABLE public.old_child (parent int REFERENCES public.old_parent)",
    ];
    let new = ["CREATE TABLE public.new (id int PRIMARY KEY)"];
    MigrationTestHelper::new()
        .await
        .run_migration_test(&[], &old, &new, |steps, _| {
            let tables = steps.iter().map(|step| match step {
                MigrationStep::Table(op) => Some(op.operation_kind()),
                _ => None,
            });
            let tables: Vec<_> = tables.collect();
            assert_eq!(tables.len(), 3, "{steps:?}");
            assert!(tables.iter().all(Option::is_some), "{steps:?}");
            Ok(())
        })
        .await?;
    Ok(())
}

/// A new table's primary key can have the name of an old table's. The old one
/// has to go first.
#[tokio::test]
async fn test_primary_key_name_moves_to_another_table() -> Result<()> {
    assert_applies_and_converges(
        &[
            "CREATE TABLE public.a (id int, CONSTRAINT k PRIMARY KEY (id))",
            "CREATE TABLE public.b (id int NOT NULL)",
        ],
        &[
            "CREATE TABLE public.a (id int NOT NULL)",
            "CREATE TABLE public.b (id int, CONSTRAINT k PRIMARY KEY (id))",
        ],
    )
    .await
}
