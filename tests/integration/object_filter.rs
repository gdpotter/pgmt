//! `objects.include` and `objects.exclude` cover every kind of object.

use crate::helpers::harness::with_test_db;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::config::filter::ObjectFilter;
use pgmt::config::types::{ObjectExclude, Objects, TrackingTable};

/// One of each kind of object, in the schema `other`.
const OTHER: &[&str] = &[
    "CREATE SCHEMA other",
    "CREATE COLLATION other.co (provider = icu, locale = 'en-US')",
    "CREATE TYPE other.ty AS ENUM ('a', 'b')",
    "CREATE DOMAIN other.d AS int CHECK (VALUE > 0)",
    "CREATE FUNCTION other.f(int, int) RETURNS int LANGUAGE sql AS 'SELECT $1'",
    "CREATE FUNCTION other.to_ty(int) RETURNS other.ty LANGUAGE sql AS $$SELECT 'a'::other.ty$$",
    "CREATE PROCEDURE other.p() LANGUAGE sql AS 'SELECT 1'",
    "CREATE FUNCTION other.touch() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
    "CREATE AGGREGATE other.agg(int) (SFUNC = other.f, STYPE = int)",
    "CREATE OPERATOR other.=== (FUNCTION = other.f, LEFTARG = int, RIGHTARG = int)",
    "CREATE CAST (int AS other.ty) WITH FUNCTION other.to_ty(int)",
    "CREATE SEQUENCE other.s",
    "CREATE TABLE other.t (id int PRIMARY KEY, n int, CONSTRAINT c CHECK (n > 0))",
    "CREATE INDEX t_n ON other.t (n)",
    "CREATE TRIGGER tr BEFORE INSERT ON other.t FOR EACH ROW EXECUTE FUNCTION other.touch()",
    "ALTER TABLE other.t ENABLE ROW LEVEL SECURITY",
    "CREATE POLICY po ON other.t USING (true)",
    "CREATE VIEW other.v AS SELECT id FROM other.t",
    "GRANT SELECT ON other.t TO pg_monitor",
    "GRANT USAGE ON DOMAIN other.d TO pg_monitor",
    "COMMENT ON DOMAIN other.d IS 'a domain'",
];

#[tokio::test]
async fn test_nothing_in_an_excluded_schema_is_managed() -> Result<()> {
    with_test_db(async |db| {
        let filter = excluding_other();
        let load = async || Catalog::load_unfiltered(db.pool()).await;

        let without = filter.filter_catalog(load().await?);
        for sql in OTHER {
            db.execute(sql).await;
        }
        let with = filter.filter_catalog(load().await?);

        let steps = pgmt::diff::plan(&with, &without)?;
        assert!(
            steps.is_empty(),
            "pgmt would change: {:#?}",
            summaries(&steps)
        );
        assert_eq!(with.forward_deps, without.forward_deps);
        Ok(())
    })
    .await
}

/// A cast has no schema, so it goes by what it uses.
#[tokio::test]
async fn test_a_cast_between_an_included_and_an_excluded_schema_is_managed() -> Result<()> {
    with_test_db(async |db| {
        for sql in [
            "CREATE SCHEMA app",
            "CREATE SCHEMA other",
            "CREATE TYPE app.ty AS ENUM ('a')",
            "CREATE TYPE other.ty AS ENUM ('a')",
            "CREATE TYPE other.ty2 AS ENUM ('a')",
            "CREATE CAST (app.ty AS other.ty) WITH INOUT",
            "CREATE CAST (other.ty AS other.ty2) WITH INOUT",
        ] {
            db.execute(sql).await;
        }
        let catalog = Catalog::load_unfiltered(db.pool()).await?;
        let filtered = excluding_other().filter_catalog(catalog);
        let casts: Vec<_> = filtered.casts.iter().map(|c| c.source.as_str()).collect();
        assert_eq!(casts, ["app.ty"]);
        Ok(())
    })
    .await
}

fn excluding_other() -> ObjectFilter {
    let objects = Objects {
        exclude: ObjectExclude {
            schemas: vec!["other".to_string()],
            tables: vec![],
        },
        ..Objects::default()
    };
    ObjectFilter::new(&objects, &TrackingTable::default())
}

fn summaries(steps: &[pgmt::diff::operations::MigrationStep]) -> Vec<String> {
    steps.iter().map(|step| step.summary()).collect()
}
