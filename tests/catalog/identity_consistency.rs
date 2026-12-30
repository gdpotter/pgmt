//! `CatalogIdentity::load` and a full `Catalog` load must see the same objects.
//!
//! The identity snapshot is one UNION ALL composed from the shared exclusion
//! fragments the converters apply, with a branch per kind. A missing branch, or
//! a branch whose filters do not add up to what its converter does, misattributes
//! objects during incremental apply and module partitioning, silently — and none
//! of it is compile-time checked. The symmetric difference below turns that class
//! of drift into a test failure.

use crate::helpers::every_kind;
use crate::helpers::harness::with_test_db;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::id::DbObjectId;
use pgmt::catalog::identity::CatalogIdentity;
use sqlx::{Executor, PgPool};
use std::collections::BTreeSet;

/// What both sides have to agree on beyond one object of every kind: the shapes
/// one of them could take for an object, or miss.
const EDGE_CASES: &[&str] = &[
    // A foreign key onto a standalone unique index (not a constraint):
    // pg_constraint.conindid on the FK points at that index.
    "CREATE UNIQUE INDEX users_email_idx ON app.users (email)",
    r#"CREATE TABLE app.orders (
        id integer PRIMARY KEY,
        user_id integer NOT NULL REFERENCES app.users (id),
        user_email app.email REFERENCES app.users (email),
        total numeric(10, 2) NOT NULL
    )"#,
    "CREATE INDEX orders_total_idx ON app.orders (total) WHERE total > 0",
    // A partitioned table and its partition: their row types are the relations'
    // own, so neither side may report them as composite types.
    r#"CREATE TABLE app.events (
        id integer CHECK (id > 0),
        occurred_on date NOT NULL,
        PRIMARY KEY (id, occurred_on)
    ) PARTITION BY RANGE (occurred_on)"#,
    "CREATE INDEX events_day ON app.events (occurred_on)",
    "CREATE TABLE app.event_notes (id integer, day date,
        FOREIGN KEY (id, day) REFERENCES app.events)",
    "CREATE FUNCTION app.on_event() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
    "CREATE TRIGGER on_event BEFORE INSERT ON app.events FOR EACH ROW EXECUTE FUNCTION app.on_event()",
    "CREATE TABLE app.events_2024 PARTITION OF app.events \
     FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')",
    // Both sequence shapes: an identity column's sequence is internal to the
    // column and belongs to neither side, while a SERIAL column's is a sequence
    // of its own that both sides must report. The exclusion constraint owns its
    // backing index, which neither side reports as an index.
    r#"CREATE TABLE app.tickets (
        id integer GENERATED ALWAYS AS IDENTITY,
        seq serial,
        slot text,
        EXCLUDE USING btree (slot WITH =)
    )"#,
    "CREATE MATERIALIZED VIEW app.order_totals AS SELECT user_id, sum(total) AS total FROM app.orders GROUP BY user_id",
    "GRANT SELECT ON app.users TO test_read_only",
];

/// The identity of every object the catalog holds but the `public` schema, which
/// the snapshot never reports: it is in every database from initdb onward.
fn catalog_object_ids(catalog: &Catalog) -> BTreeSet<DbObjectId> {
    let public = DbObjectId::Schema {
        name: "public".to_string(),
    };
    let ids = catalog.objects().into_iter().map(|object| object.id());
    ids.filter(|id| *id != public).collect()
}

/// Load both sides and assert they report the same identities.
async fn assert_sides_agree(pool: &PgPool) -> Result<()> {
    let catalog = Catalog::load_unfiltered(pool).await?;
    let snapshot = CatalogIdentity::load(pool).await?;

    let from_catalog = catalog_object_ids(&catalog);
    let from_snapshot = snapshot.objects.clone();

    let only_in_catalog: Vec<String> = from_catalog
        .difference(&from_snapshot)
        .map(|id| id.to_string())
        .collect();
    let only_in_snapshot: Vec<String> = from_snapshot
        .difference(&from_catalog)
        .map(|id| id.to_string())
        .collect();

    assert!(
        only_in_catalog.is_empty() && only_in_snapshot.is_empty(),
        "identity snapshot and full catalog disagree\n\
         only in Catalog::load_unfiltered ({}):\n  {:?}\n\
         only in CatalogIdentity::load ({}):\n  {:?}",
        only_in_catalog.len(),
        only_in_catalog,
        only_in_snapshot.len(),
        only_in_snapshot,
    );

    Ok(())
}

#[tokio::test]
async fn test_identity_snapshot_matches_full_catalog() -> Result<()> {
    with_test_db(async |db| {
        for statement in every_kind::SCHEMA.iter().chain(EDGE_CASES) {
            db.execute(statement).await;
        }

        every_kind::assert_present(&Catalog::load_unfiltered(db.pool()).await?);
        assert_sides_agree(db.pool()).await
    })
    .await
}

/// A temporary table's trigger and policy belong to neither side.
///
/// A session that creates a temporary object gets a `pg_temp_N` namespace, and
/// the `pg_class`, `pg_trigger` and `pg_policy` rows hanging off it are visible
/// to every session in the cluster. Both sides must read "system schema" the
/// same way, or a temporary table's sub-objects are excluded by the converters
/// and still reported by the snapshot.
#[tokio::test]
async fn test_temporary_objects_belong_to_neither_side() -> Result<()> {
    with_test_db(async |db| {
        db.execute(
            r#"CREATE FUNCTION public.touch() RETURNS trigger AS $$
               BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql"#,
        )
        .await;

        // The temporary objects live for as long as the session that created
        // them, so the connection is held for the duration of the assertions.
        let mut session = db.pool().acquire().await?;
        for statement in [
            "CREATE TEMP TABLE scratch (id integer PRIMARY KEY, note text)",
            "CREATE TRIGGER scratch_touch BEFORE UPDATE ON scratch \
             FOR EACH ROW EXECUTE FUNCTION public.touch()",
            "ALTER TABLE scratch ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY scratch_all ON scratch USING (id > 0)",
        ] {
            session
                .execute(sqlx::AssertSqlSafe(statement.to_string()))
                .await?;
        }

        assert_sides_agree(db.pool()).await
    })
    .await
}

/// A dependency map is pruned to the ids `id_present_in` accepts, so it has to
/// accept every one the catalog holds, and columns and comments through what
/// they are on.
#[tokio::test]
async fn test_id_present_in_resolves_every_dependency_key() -> Result<()> {
    with_test_db(async |db| {
        for statement in every_kind::SCHEMA.iter().chain(EDGE_CASES) {
            db.execute(statement).await;
        }

        let catalog = Catalog::load_unfiltered(db.pool()).await?;
        let present = catalog.object_ids();
        every_kind::assert_present(&catalog);
        for id in catalog.forward_deps.keys() {
            assert!(Catalog::id_present_in(&present, id), "{id:?} is missing");
        }

        let table = |name: &str| DbObjectId::Table {
            schema: "app".to_string(),
            name: name.to_string(),
        };
        let some_table = catalog.tables[0].id();
        for (table, expected) in [(some_table, true), (table("no_such_table"), false)] {
            for id in [
                table.clone(),
                DbObjectId::Comment {
                    object_id: Box::new(table.clone()),
                },
            ] {
                assert_eq!(Catalog::id_present_in(&present, &id), expected, "{id:?}");
            }
        }

        Ok(())
    })
    .await
}
