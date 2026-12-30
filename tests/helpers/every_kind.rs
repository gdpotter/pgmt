//! A schema with an object of every kind pgmt manages, for the checks that hold
//! for all of them.

use pgmt::catalog::Catalog;

pub const SCHEMA: &[&str] = &[
    "CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\"",
    "CREATE SCHEMA app",
    "CREATE TYPE app.status AS ENUM ('active', 'retired')",
    "CREATE TYPE app.point2d AS (x integer, y integer)",
    "CREATE TYPE app.span AS RANGE (SUBTYPE = integer)",
    "CREATE DOMAIN app.email AS text CHECK (VALUE LIKE '%@%')",
    "CREATE COLLATION app.case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
    "CREATE SEQUENCE app.counter",
    r#"CREATE TABLE app.users (
        id integer PRIMARY KEY,
        email app.email NOT NULL,
        state app.status NOT NULL DEFAULT 'active',
        nickname text,
        CONSTRAINT users_id_positive CHECK (id > 0),
        CONSTRAINT users_nickname_unique UNIQUE (nickname)
    )"#,
    "CREATE INDEX users_state_idx ON app.users (state)",
    "CREATE TABLE app.visits (day date PRIMARY KEY, note text) PARTITION BY RANGE (day)",
    "CREATE TABLE app.visits_2026 PARTITION OF app.visits FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
    "CREATE VIEW app.active_users AS SELECT id, email FROM app.users WHERE state = 'active'",
    "CREATE MATERIALIZED VIEW app.states AS SELECT state, count(*) AS users FROM app.users GROUP BY state",
    r#"CREATE FUNCTION app.touch() RETURNS trigger AS $$
       BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql"#,
    "CREATE PROCEDURE app.noop() AS $$ BEGIN END $$ LANGUAGE plpgsql",
    "CREATE TRIGGER users_touch BEFORE UPDATE ON app.users FOR EACH ROW EXECUTE FUNCTION app.touch()",
    "ALTER TABLE app.users ENABLE ROW LEVEL SECURITY",
    "CREATE POLICY users_self ON app.users USING (id > 0)",
    "CREATE FUNCTION app.combine(integer, integer) RETURNS integer AS $$ SELECT $1 + $2 $$ LANGUAGE sql IMMUTABLE",
    "CREATE OPERATOR app.=== (LEFTARG = integer, RIGHTARG = integer, FUNCTION = app.combine)",
    "CREATE AGGREGATE app.total (integer) (SFUNC = app.combine, STYPE = integer, INITCOND = '0')",
    "CREATE FUNCTION app.email_to_status(app.email) RETURNS app.status AS $$ SELECT 'active'::app.status $$ LANGUAGE sql IMMUTABLE",
    "CREATE CAST (app.email AS app.status) WITH FUNCTION app.email_to_status(app.email)",
];

/// Assert that the catalog of a test's fixture has something of every kind, so
/// that a kind the fixture lacks can't pass the test by being absent.
pub fn assert_present(catalog: &Catalog) {
    // Names every field, so that a new kind of object has to be added.
    let Catalog {
        schemas,
        tables,
        views,
        types,
        domains,
        collations,
        functions,
        aggregates,
        operators,
        casts,
        sequences,
        indexes,
        constraints,
        triggers,
        policies,
        extensions,
        grants,
        scope: _,
        forward_deps: _,
        reverse_deps: _,
        creation_order: _,
        unmanaged: _,
        conversions: _,
    } = catalog;
    for (kind, absent) in [
        ("schemas", schemas.is_empty()),
        ("tables", tables.is_empty()),
        (
            "partitions",
            !tables.iter().any(|t| t.settings.partition_of.is_some()),
        ),
        ("views", !views.iter().any(|v| !v.is_materialized())),
        (
            "materialized views",
            !views.iter().any(|v| v.is_materialized()),
        ),
        ("types", types.is_empty()),
        ("domains", domains.is_empty()),
        ("collations", collations.is_empty()),
        ("functions", functions.is_empty()),
        ("aggregates", aggregates.is_empty()),
        ("operators", operators.is_empty()),
        ("casts", casts.is_empty()),
        ("sequences", sequences.is_empty()),
        ("indexes", indexes.is_empty()),
        ("constraints", constraints.is_empty()),
        ("triggers", triggers.is_empty()),
        ("policies", policies.is_empty()),
        ("extensions", extensions.is_empty()),
        ("grants", grants.is_empty()),
    ] {
        assert!(!absent, "the fixture has no {kind}");
    }
}
