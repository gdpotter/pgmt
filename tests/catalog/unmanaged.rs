//! What a load reports as left over.

use crate::helpers::every_kind;
use crate::helpers::harness::with_test_db;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::config::filter::ObjectFilter;
use pgmt::config::types::{Objects, TrackingTable};

async fn unmanaged(statements: &[&str]) -> Result<Vec<String>> {
    with_test_db(async |db| {
        for statement in statements {
            db.execute(statement).await;
        }
        let catalog = Catalog::load_unfiltered(db.pool()).await?;
        Ok(catalog.unmanaged.iter().map(ToString::to_string).collect())
    })
    .await
}

/// Nor is a part of a supported object, or of an extension.
#[tokio::test]
async fn test_no_supported_kind_is_unmanaged() -> Result<()> {
    let mut statements = every_kind::SCHEMA.to_vec();
    statements.extend([
        "CREATE EXTENSION pg_trgm",
        "CREATE EXTENSION hstore",
        "CREATE DOMAIN app.required AS text NOT NULL DEFAULT 'x'",
        "CREATE TABLE app.parts (
           id int GENERATED ALWAYS AS IDENTITY, n serial, label text NOT NULL DEFAULT 'x',
           size int, doubled int GENERATED ALWAYS AS (size * 2) STORED,
           parent int REFERENCES app.users DEFERRABLE, UNIQUE (n), EXCLUDE (size WITH =))",
        "CREATE INDEX ON app.parts USING gin (label gin_trgm_ops)",
        "CREATE FUNCTION app.labels(app.parts) RETURNS SETOF app.parts LANGUAGE sql AS 'SELECT $1'",
        "CREATE TEMP TABLE scratch (id int PRIMARY KEY DEFAULT 1, label text)",
    ]);
    assert_eq!(unmanaged(&statements).await?, Vec::<String>::new());
    Ok(())
}

#[tokio::test]
async fn test_unsupported_objects_are_named_with_what_needs_them() -> Result<()> {
    let found = unmanaged(&[
        "CREATE TABLE plain (id int, n int)",
        "CREATE VIEW plain_view AS SELECT id, n FROM plain",
        "ALTER VIEW plain_view ALTER COLUMN n SET DEFAULT 3",
        "CREATE TABLE events (id int, at date NOT NULL) PARTITION BY RANGE (at)",
        "CREATE TABLE events_2026 PARTITION OF events
           FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "CREATE UNIQUE INDEX events_id ON events (id, at)",
        "ALTER TABLE events ADD CHECK (id > 0), ADD PRIMARY KEY (id, at)",
        "CREATE TABLE refs (id int, at date, FOREIGN KEY (id, at) REFERENCES events)",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
        "CREATE TRIGGER t BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION f()",
        "CREATE FUNCTION on_ddl() RETURNS event_trigger LANGUAGE plpgsql AS 'BEGIN END'",
        "CREATE EVENT TRIGGER audit ON ddl_command_end EXECUTE FUNCTION on_ddl()",
        "CREATE STATISTICS plain_stats ON id, n FROM plain",
        "CREATE RULE keep AS ON DELETE TO plain DO INSTEAD NOTHING",
        "CREATE PUBLICATION feed FOR TABLE plain",
        "CREATE TEXT SEARCH CONFIGURATION words (COPY = english)",
        "CREATE TABLE doc (
           body text, terms tsvector GENERATED ALWAYS AS (to_tsvector('words', body)) STORED)",
        "CREATE OPERATOR CLASS int_ops FOR TYPE int USING btree AS
           OPERATOR 1 <, OPERATOR 3 =, FUNCTION 1 btint4cmp(int, int)",
        "CREATE INDEX plain_n ON plain (n int_ops)",
        "CREATE FOREIGN DATA WRAPPER wrapper",
        "CREATE SERVER remote FOREIGN DATA WRAPPER wrapper",
        "CREATE FOREIGN TABLE far (id int) SERVER remote",
        "CREATE VIEW near AS SELECT id FROM far",
        "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO PUBLIC",
    ])
    .await?;
    assert_eq!(
        found,
        [
            "default acl for role postgres on tables",
            "default value for public.plain_view.n",
            "event trigger audit",
            "foreign table public.far (needed by view public.near)",
            "foreign-data wrapper wrapper",
            "operator family public.int_ops USING btree (needed by index public.plain_n)",
            "publication feed",
            "rule keep on public.plain",
            "server remote",
            "statistics object public.plain_stats",
            "text search configuration public.words (needed by table public.doc)",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn test_a_quoted_schema_can_be_excluded() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE SCHEMA \"MixedCase\"").await;
        db.execute("CREATE TABLE \"MixedCase\".daily (a int, b int)")
            .await;
        db.execute("CREATE STATISTICS \"MixedCase\".both ON a, b FROM \"MixedCase\".daily")
            .await;
        let mut objects = Objects::default();
        objects.exclude.schemas.push("MixedCase".to_string());
        let filter = ObjectFilter::new(&objects, &TrackingTable::default());

        let everything = Catalog::load_unfiltered(db.pool()).await?;
        assert_eq!(everything.unmanaged.len(), 1);
        let managed = Catalog::load_managed(db.pool(), &filter).await?;
        assert_eq!(managed.unmanaged, []);
        Ok(())
    })
    .await
}
