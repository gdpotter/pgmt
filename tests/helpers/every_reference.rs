//! A schema that uses every kind of referent in every place an expression or a
//! type can go.

/// One of everything an expression can reference, in schema `s`, so that an edge
/// names the place it came from.
fn referents(s: &str) -> Vec<String> {
    vec![
        format!("CREATE SCHEMA {s}"),
        format!(
            "CREATE FUNCTION {s}.f(integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT 1'"
        ),
        format!("CREATE TYPE {s}.ty AS ENUM ('a')"),
        format!("CREATE DOMAIN {s}.dom AS integer"),
        format!("CREATE COLLATION {s}.coll (locale = 'C')"),
        format!(
            "CREATE FUNCTION {s}.op_fn(integer, integer) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'"
        ),
        format!(
            "CREATE OPERATOR {s}.=== (LEFTARG = integer, RIGHTARG = integer, FUNCTION = {s}.op_fn)"
        ),
        format!("CREATE SEQUENCE {s}.seq"),
        format!("CREATE TABLE {s}.src (a integer, b integer)"),
        format!("CREATE VIEW {s}.src_view AS SELECT a, b FROM {s}.src"),
        format!("CREATE MATERIALIZED VIEW {s}.src_mat AS SELECT a, b FROM {s}.src"),
        format!("CREATE TABLE {s}.t (id integer, other integer)"),
    ]
}

/// A boolean expression using each referent once. Sequences only fit where a
/// volatile call is allowed, and relations only where a subquery is.
fn expression(s: &str, volatile: bool, subquery: bool) -> String {
    let mut e = format!(
        "({s}.f(1) = 1 AND 'a'::{s}.ty IS NOT NULL AND 1::{s}.dom IS NOT NULL \
         AND length('a' COLLATE {s}.coll) = 1 AND 1 OPERATOR({s}.===) 1 AND public.similarity('a', 'b') > 0"
    );
    if volatile {
        e.push_str(&format!(" AND nextval('{s}.seq'::regclass) > 0"));
    }
    if subquery {
        e.push_str(&format!(
            " AND EXISTS (SELECT 1 FROM {s}.src WHERE src.a > 0) AND EXISTS (SELECT 1 FROM {s}.src_view WHERE src_view.b > 0) AND EXISTS (SELECT 1 FROM {s}.src_mat WHERE src_mat.b > 0)"
        ));
    }
    e.push(')');
    e
}

/// All of it.
pub fn schema(pg_version: u32) -> Vec<String> {
    parts(pg_version).concat()
}

/// The schema in parts that have nothing to do with each other, but for the
/// extensions that the first one creates.
pub fn parts(pg_version: u32) -> Vec<Vec<String>> {
    let mut parts: Vec<Vec<String>> = vec![vec![
        "CREATE EXTENSION pg_trgm SCHEMA public".into(),
        "CREATE EXTENSION citext SCHEMA public".into(),
    ]];
    let mut place =
        |s: &str, volatile: bool, subquery: bool, build: &dyn Fn(&str) -> Vec<String>| {
            let mut sql = referents(s);
            sql.extend(build(&expression(s, volatile, subquery)));
            parts.push(sql);
        };
    place("in_default", true, false, &|e| {
        vec![format!(
            "ALTER TABLE in_default.t ADD x boolean DEFAULT {e}"
        )]
    });
    place("in_generated", false, false, &|e| {
        vec![format!(
            "ALTER TABLE in_generated.t ADD x boolean GENERATED ALWAYS AS {e} STORED"
        )]
    });
    place("in_check", true, false, &|e| {
        vec![format!(
            "ALTER TABLE in_check.t ADD CONSTRAINT chk CHECK {e}"
        )]
    });
    place("in_index", false, false, &|e| {
        vec![format!("CREATE INDEX idx ON in_index.t ({e})")]
    });
    place("in_predicate", false, false, &|e| {
        vec![format!("CREATE INDEX idx ON in_predicate.t (id) WHERE {e}")]
    });
    place("in_exclude", false, false, &|e| {
        vec![format!(
            "ALTER TABLE in_exclude.t ADD CONSTRAINT exc EXCLUDE USING btree (id WITH =) WHERE {e}"
        )]
    });
    place("in_using", true, true, &|e| {
        vec![format!("CREATE POLICY pol ON in_using.t USING {e}")]
    });
    place("in_with_check", true, true, &|e| {
        vec![format!(
            "CREATE POLICY pol ON in_with_check.t WITH CHECK {e}"
        )]
    });
    place("in_when", true, false, &|e| {
        vec![
        "CREATE FUNCTION in_when.fire() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'".into(),
        format!("CREATE TRIGGER trg BEFORE INSERT ON in_when.t FOR EACH ROW WHEN {e} EXECUTE FUNCTION in_when.fire()"),
    ]
    });
    place("in_view", true, true, &|e| {
        vec![format!(
            "CREATE VIEW in_view.v AS SELECT id FROM in_view.t WHERE other > 0 AND {e}"
        )]
    });
    place("in_materialized", true, true, &|e| {
        vec![
            format!(
                "CREATE MATERIALIZED VIEW in_materialized.v AS SELECT id, other FROM in_materialized.t WHERE other > 0 AND {e}"
            ),
            "CREATE UNIQUE INDEX v_id ON in_materialized.v (id) WHERE other > 0".into(),
        ]
    });
    place("in_partition_key", false, false, &|e| {
        vec![
            format!(
                "CREATE TABLE in_partition_key.p (id integer) PARTITION BY LIST ((id > 0 OR {e}))"
            ),
            "CREATE TABLE in_partition_key.p_1 PARTITION OF in_partition_key.p FOR VALUES IN (true)"
                .into(),
        ]
    });
    place("in_partition", true, false, &|e| {
        vec![
            format!(
                "CREATE TABLE in_partition.p (id integer PRIMARY KEY, other integer,
                    x boolean DEFAULT {e}, CONSTRAINT chk CHECK (other > 0)) PARTITION BY LIST (id)"
            ),
            "CREATE INDEX p_other ON in_partition.p (other)".into(),
            "CREATE TABLE in_partition.p_1 PARTITION OF in_partition.p FOR VALUES IN (1)".into(),
            format!("ALTER TABLE in_partition.p_1 ADD CONSTRAINT own CHECK {e}"),
            "CREATE INDEX p_1_x ON in_partition.p_1 (x)".into(),
            "CREATE TABLE in_partition.r (
                whole integer REFERENCES in_partition.p,
                one integer REFERENCES in_partition.p_1)"
                .into(),
            "CREATE VIEW in_partition.grouped AS SELECT id, other FROM in_partition.p_1 GROUP BY id"
                .into(),
            "CREATE FUNCTION in_partition.fire() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'".into(),
            "CREATE TRIGGER trg BEFORE INSERT ON in_partition.p FOR EACH ROW EXECUTE FUNCTION in_partition.fire()".into(),
        ]
    });
    place("in_domain_default", true, false, &|e| {
        vec![format!(
            "CREATE DOMAIN in_domain_default.d AS boolean DEFAULT {e}"
        )]
    });
    place("in_domain_check", true, false, &|e| {
        vec![format!(
            "CREATE DOMAIN in_domain_check.d AS boolean CHECK (VALUE OR {e})"
        )]
    });
    place("in_param", true, false, &|e| {
        vec![format!(
            "CREATE FUNCTION in_param.g(p boolean DEFAULT {e}) RETURNS integer LANGUAGE sql AS 'SELECT 1'"
        )]
    });
    if pg_version >= 14 {
        place("in_atomic", true, true, &|e| {
            vec![format!(
                "CREATE FUNCTION in_atomic.g() RETURNS integer LANGUAGE sql BEGIN ATOMIC SELECT id FROM in_atomic.t WHERE {e}; END"
            )]
        });
    }

    // Every kind of type, in every place an object declares one.
    for s in [
        "as_column",
        "as_argument",
        "as_return",
        "as_attribute",
        "as_operand",
        "as_state",
        "as_view_column",
        "as_materialized_column",
    ] {
        let mut sql = Vec::from([
            format!("CREATE SCHEMA {s}"),
            format!("CREATE TYPE {s}.en AS ENUM ('a')"),
            format!("CREATE TYPE {s}.en_arr AS ENUM ('a')"),
            format!("CREATE DOMAIN {s}.dom AS integer"),
            format!("CREATE TYPE {s}.comp AS (a integer)"),
            format!("CREATE TYPE {s}.rng AS RANGE (SUBTYPE = integer)"),
            format!("CREATE TABLE {s}.row_t (a integer)"),
            format!("CREATE VIEW {s}.row_v AS SELECT 1 AS a"),
            format!("CREATE MATERIALIZED VIEW {s}.row_m AS SELECT 1 AS a"),
        ]);
        let types = [
            "en", "en_arr[]", "dom", "comp", "rng", "row_t", "row_v", "row_m",
        ];
        let mut all: Vec<String> = types.iter().map(|t| format!("{s}.{t}")).collect();
        all.push("public.citext".into());
        for (i, ty) in all.iter().enumerate() {
            sql.push(match s {
                "as_column" => format!("CREATE TABLE {s}.t{i} (x {ty})"),
                "as_argument" => format!("CREATE FUNCTION {s}.f{i}(x {ty}) RETURNS integer LANGUAGE sql AS 'SELECT 1'"),
                "as_return" => format!("CREATE FUNCTION {s}.f{i}() RETURNS {ty} LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'"),
                "as_attribute" => format!("CREATE TYPE {s}.c{i} AS (x {ty})"),
                "as_view_column" => format!("CREATE VIEW {s}.v{i} AS SELECT NULL::{ty} AS x"),
                "as_materialized_column" => format!("CREATE MATERIALIZED VIEW {s}.v{i} AS SELECT NULL::{ty} AS x"),
                "as_operand" => format!("CREATE FUNCTION {s}.f{i}(x {ty}, y {ty}) RETURNS boolean LANGUAGE sql AS 'SELECT true'"),
                _ => format!("CREATE FUNCTION {s}.f{i}(s {ty}, y integer) RETURNS {ty} LANGUAGE plpgsql AS 'BEGIN RETURN s; END'"),
            });
            if s == "as_operand" {
                sql.push(format!(
                    "CREATE OPERATOR {s}.=== (LEFTARG = {ty}, RIGHTARG = {ty}, FUNCTION = {s}.f{i})"
                ));
            }
            if s == "as_state" {
                sql.push(format!(
                    "CREATE AGGREGATE {s}.agg{i}(integer) (SFUNC = {s}.f{i}, STYPE = {ty})"
                ));
            }
        }
        parts.push(sql);
    }
    // References that aren't an expression or a declared type.
    parts.push(vec![
        "CREATE SCHEMA misc".into(),
        "CREATE COLLATION misc.c_col (locale = 'C')".into(),
        "CREATE COLLATION misc.c_dom (locale = 'C')".into(),
        "CREATE COLLATION misc.c_att (locale = 'C')".into(),
        "CREATE COLLATION misc.c_rng (locale = 'C')".into(),
        "CREATE COLLATION misc.c_idx (locale = 'C')".into(),
        "CREATE TABLE misc.t (id integer PRIMARY KEY, u integer UNIQUE, i integer, txt text COLLATE misc.c_col, s serial, idn integer GENERATED ALWAYS AS IDENTITY, tri text)".into(),
        "CREATE UNIQUE INDEX t_i ON misc.t (i)".into(),
        "CREATE INDEX t_txt ON misc.t (tri COLLATE misc.c_idx)".into(),
        "CREATE INDEX t_tri ON misc.t USING gin (tri public.gin_trgm_ops)".into(),
        "CREATE DOMAIN misc.d AS text COLLATE misc.c_dom".into(),
        "CREATE DOMAIN misc.dd AS misc.d".into(),
        "CREATE TYPE misc.comp AS (a text COLLATE misc.c_att)".into(),
        "CREATE TYPE misc.sub AS ENUM ('a')".into(),
        "CREATE TYPE misc.rng AS RANGE (SUBTYPE = misc.sub)".into(),
        "CREATE TYPE misc.rng_c AS RANGE (SUBTYPE = text, COLLATION = misc.c_rng)".into(),
        "CREATE TABLE misc.child (a integer REFERENCES misc.t (id), b integer REFERENCES misc.t (u), c integer REFERENCES misc.t (i))".into(),
        "CREATE FUNCTION misc.to_sub(misc.comp) RETURNS misc.sub LANGUAGE sql IMMUTABLE AS $$ SELECT 'a'::misc.sub $$".into(),
        "CREATE CAST (misc.comp AS misc.sub) WITH FUNCTION misc.to_sub(misc.comp)".into(),
        "CREATE FUNCTION misc.fire() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'".into(),
        "CREATE TRIGGER upd BEFORE UPDATE OF u ON misc.t FOR EACH ROW EXECUTE FUNCTION misc.fire()".into(),
        "CREATE VIEW misc.writable AS SELECT id FROM misc.t".into(),
        "CREATE TRIGGER instead INSTEAD OF INSERT ON misc.writable FOR EACH ROW EXECUTE FUNCTION misc.fire()".into(),
        "CREATE CONSTRAINT TRIGGER con AFTER INSERT ON misc.t FROM misc.child FOR EACH ROW EXECUTE FUNCTION misc.fire()".into(),
        "CREATE TRIGGER trans AFTER UPDATE ON misc.t REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION misc.fire()".into(),
        "CREATE FUNCTION misc.st(integer, integer) RETURNS integer LANGUAGE sql AS 'SELECT 1'".into(),
        "CREATE FUNCTION misc.fin(integer) RETURNS integer LANGUAGE sql AS 'SELECT 1'".into(),
        "CREATE AGGREGATE misc.agg(integer) (SFUNC = misc.st, STYPE = integer, FINALFUNC = misc.fin, COMBINEFUNC = misc.st, INITCOND = '0')".into(),
        "CREATE VIEW misc.uses_agg AS SELECT misc.agg(id) AS a, u FROM misc.t GROUP BY u".into(),
        "CREATE VIEW misc.pk_group AS SELECT id, txt FROM misc.t GROUP BY id".into(),
        "CREATE TABLE misc.gen (a integer, b integer, twice integer GENERATED ALWAYS AS (a * 2) STORED)".into(),
        "CREATE TABLE misc.tree (id integer PRIMARY KEY, up integer REFERENCES misc.tree (id))".into(),
        "CREATE TABLE misc.pair (a integer, b integer, n integer DEFAULT nextval('misc.t_s_seq'), CHECK (a < b), UNIQUE (a, b))".into(),
        "CREATE SCHEMA ext".into(),
        "CREATE EXTENSION fuzzystrmatch SCHEMA ext".into(),
    ]);
    parts
}
