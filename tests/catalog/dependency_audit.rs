//! The dependencies the catalog records must match the ones PostgreSQL does.
//!
//! Each converter reads the `pg_depend` rows it knows to look for, so a kind of
//! reference it doesn't expect is dropped silently: the plan then orders a
//! CREATE too early, or drops something still in use. Here one query over the
//! whole of `pg_depend` is compared with what a load records, for a schema that
//! uses every kind of referent in every place an expression or a type can go.
//!
//! The two are not meant to be equal. Every difference has to match an entry in
//! one of the lists below, which say why it is there, and every entry has to
//! match a difference, so an entry is removed along with the gap it describes.

use crate::helpers::harness::with_test_db;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::id::DbObjectId;
use std::collections::BTreeSet;

/// A dependency as the `Display` forms of its two ends: `(dependent, referent)`.
type Edge = (String, String);

/// Differences an audit accepts: every edge whose ends match these globs.
struct Known {
    from: &'static str,
    to: &'static [&'static str],
    why: &'static str,
    /// The first PostgreSQL major version that shows the difference.
    since: u32,
}

const fn known(from: &'static str, to: &'static [&'static str], why: &'static str) -> Known {
    Known {
        from,
        to,
        why,
        since: 0,
    }
}

const fn known_since(
    since: u32,
    from: &'static str,
    to: &'static [&'static str],
    why: &'static str,
) -> Known {
    Known {
        from,
        to,
        why,
        since,
    }
}

/// Edges PostgreSQL records that the catalog leaves out on purpose.
const NOT_NEEDED: &[Known] = &[
    known(
        "function *",
        &["extension plpgsql"],
        "plpgsql is installed in every database and pgmt doesn't manage it",
    ),
    known(
        "extension *",
        &["schema public"],
        "public is in every database, so nothing has to create it first",
    ),
    known(
        "index *",
        &["column *"],
        "the edge to the table orders it, and PostgreSQL drops or rebuilds it with the column",
    ),
    known(
        "constraint *",
        &["column *"],
        "the edge to the table orders it, and the cascade finds the foreign keys on a retyped column",
    ),
    known(
        "sequence *",
        &["table *", "column *"],
        "OWNED BY is set in a step of its own, after the sequence and the table",
    ),
];

/// Edges the catalog should record and doesn't. A plan that relies on one can be
/// rejected by PostgreSQL.
const GAPS: &[Known] = &[
    known("view *", &["column *"], "only the relation is recorded"),
    known("view *", &["sequence *"], "the converter skips sequences"),
    known(
        "view *",
        &["aggregate *"],
        "recorded as a function, which nothing has the identity of",
    ),
    known(
        "view misc.pk_group",
        &["collation *"],
        "an output column's own collation is recorded on the view, not its rule",
    ),
    known(
        "table in_default.t",
        &["type *", "domain *", "collation *", "operator *"],
        "only functions and sequences are read from a DEFAULT",
    ),
    known(
        "table in_generated.t",
        &["type *", "domain *", "collation *", "operator *"],
        "only functions are read from a generation expression",
    ),
    known(
        "constraint in_check.*",
        &["collation *", "sequence *"],
        "only types, routines and operators are read",
    ),
    known(
        "constraint in_exclude.*",
        &[
            "function *",
            "type *",
            "domain *",
            "collation *",
            "operator *",
            "extension *",
        ],
        "PostgreSQL records these on the backing index, which nothing reads",
    ),
    known(
        "index *",
        &["collation *", "operator *"],
        "only types, routines and operator classes are read",
    ),
    known(
        "policy *",
        &[
            "type *",
            "domain *",
            "collation *",
            "operator *",
            "sequence *",
        ],
        "only relations, columns and functions are read",
    ),
    known(
        "trigger in_when.*",
        &["collation *", "sequence *"],
        "only types, routines and operators are read",
    ),
    known(
        "trigger misc.t.con",
        &["table misc.child"],
        "the FROM table of a constraint trigger isn't read",
    ),
    known(
        "domain in_*",
        &["collation *", "sequence *"],
        "only types, routines and operators are read",
    ),
    known(
        "function in_param.*",
        &["collation *", "operator *", "extension pg_trgm"],
        "operators and collations aren't read, and an extension's function is recorded as our own",
    ),
    known_since(
        14,
        "function in_atomic.*",
        &["collation *", "operator *", "extension pg_trgm"],
        "operators and collations aren't read, and an extension's function is recorded as our own",
    ),
    known(
        "type as_attribute.*",
        &["table *", "view *"],
        "a relation's row type is recorded as a type of that name",
    ),
    known(
        "type misc.rng*",
        &["type misc.sub", "collation *"],
        "a range's subtype and collation aren't read",
    ),
    known_since(
        14,
        "function *_multirange()",
        &["type *"],
        "a range's generated multirange constructors are loaded as our own functions",
    ),
];

/// Edges the catalog records that PostgreSQL doesn't: the wrong identity for
/// one of the gaps above.
const WRONG_IDENTITY: &[Known] = &[
    known(
        "function in_param.*",
        &["function public.similarity(*"],
        "an extension's function should be recorded as the extension",
    ),
    known_since(
        14,
        "function in_atomic.*",
        &["function public.similarity(*"],
        "an extension's function should be recorded as the extension",
    ),
    known(
        "view misc.uses_agg",
        &["function misc.agg(*"],
        "an aggregate should be recorded as an aggregate",
    ),
    known(
        "type as_attribute.*",
        &["type as_attribute.row_*"],
        "a relation's row type should be recorded as the relation",
    ),
    known_since(
        14,
        "function *_multirange(*",
        &["type *_multirange"],
        "generated by CREATE TYPE ... AS RANGE, so not an object of ours",
    ),
    known_since(
        14,
        "cast (* AS *_multirange)",
        &["type *_multirange"],
        "generated by CREATE TYPE ... AS RANGE, so not an object of ours",
    ),
];

/// Every `pg_depend` edge out of an object that isn't an extension's, with both
/// ends named as `DbObjectId` displays them.
///
/// Identities are rebuilt here rather than shared with the converters, which are
/// what is being checked. An address stands for the object that owns it: a
/// rewrite rule for its view, a default for its table, an index for its
/// constraint, an array for its element type. An address with no rule here comes
/// back as `unresolved ...` and fails the audit.
///
/// Left out are the parts PostgreSQL adds by itself: TOAST tables, a foreign
/// key's internal triggers, and the members of an operator family.
const PG_DEPEND_EDGES: &str = r#"
WITH ns AS (
    SELECT oid, nspname FROM pg_namespace
    WHERE nspname NOT LIKE 'pg\_%' AND nspname <> 'information_schema'
),
-- Relations, including those that stand for another object.
rel AS (
    SELECT c.oid, c.relkind,
        CASE
            WHEN c.relkind IN ('r', 'p') THEN format('table %s.%s', n.nspname, c.relname)
            WHEN c.relkind = 'v' THEN format('view %s.%s', n.nspname, c.relname)
            WHEN c.relkind = 'c' THEN format('type %s.%s', n.nspname, c.relname)
            WHEN c.relkind = 'S' THEN COALESCE(
                (SELECT format('table %s.%s', tn.nspname, t.relname)
                   FROM pg_depend d JOIN pg_class t ON t.oid = d.refobjid
                   JOIN pg_namespace tn ON tn.oid = t.relnamespace
                  WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid
                    AND d.refclassid = 'pg_class'::regclass AND d.deptype = 'i'),
                format('sequence %s.%s', n.nspname, c.relname))
            WHEN c.relkind IN ('i', 'I') THEN COALESCE(
                (SELECT CASE WHEN con.contype = 'p' THEN format('table %s.%s', n.nspname, t.relname)
                             ELSE format('constraint %s.%s.%s', n.nspname, t.relname, con.conname) END
                   FROM pg_constraint con JOIN pg_class t ON t.oid = con.conrelid
                  WHERE con.conindid = c.oid AND con.contype IN ('p', 'u', 'x')),
                format('index %s.%s', n.nspname, c.relname))
        END AS id
    FROM pg_class c JOIN ns n ON n.oid = c.relnamespace
),
base_type AS (
    SELECT t.oid, CASE
            WHEN t.typtype = 'd' THEN format('domain %s.%s', n.nspname, t.typname)
            WHEN t.typtype = 'c' THEN (SELECT id FROM rel WHERE rel.oid = t.typrelid)
            WHEN t.typtype IN ('e', 'r') THEN format('type %s.%s', n.nspname, t.typname)
        END AS id
    FROM pg_type t JOIN ns n ON n.oid = t.typnamespace
),
element_type AS (
    SELECT oid, id FROM base_type WHERE id IS NOT NULL
    UNION ALL
    -- A multirange stands for its range.
    SELECT m.oid, b.id FROM pg_type m
      JOIN pg_depend d ON d.classid = 'pg_type'::regclass AND d.objid = m.oid
                      AND d.refclassid = 'pg_type'::regclass AND d.deptype = 'i'
      JOIN base_type b ON b.oid = d.refobjid
     WHERE m.typtype = 'm'
),
typ AS (
    SELECT oid, id FROM element_type
    UNION ALL
    SELECT t.typarray, e.id FROM pg_type t JOIN element_type e ON e.oid = t.oid
     WHERE t.typarray <> 0
),
raw_id (classid, objid, id) AS (
    SELECT 'pg_namespace'::regclass::oid, oid, format('schema %s', nspname) FROM ns
    UNION ALL SELECT 'pg_extension'::regclass, oid, format('extension %s', extname) FROM pg_extension
    UNION ALL SELECT 'pg_class'::regclass, oid, id FROM rel
    UNION ALL SELECT 'pg_type'::regclass, oid, id FROM typ
    UNION ALL SELECT 'pg_rewrite'::regclass, r.oid, rel.id FROM pg_rewrite r JOIN rel ON rel.oid = r.ev_class
    UNION ALL SELECT 'pg_attrdef'::regclass, a.oid, rel.id FROM pg_attrdef a JOIN rel ON rel.oid = a.adrelid
    UNION ALL SELECT 'pg_proc'::regclass, p.oid,
        format('%s %s.%s(%s)', CASE p.prokind WHEN 'p' THEN 'procedure' WHEN 'a' THEN 'aggregate' ELSE 'function' END,
               n.nspname, p.proname, pg_get_function_identity_arguments(p.oid))
        FROM pg_proc p JOIN ns n ON n.oid = p.pronamespace
    UNION ALL SELECT 'pg_operator'::regclass, o.oid,
        format('operator %s.%s(%s, %s)', n.nspname, o.oprname,
               CASE o.oprleft WHEN 0 THEN 'NONE' ELSE format_type(o.oprleft, NULL) END,
               CASE o.oprright WHEN 0 THEN 'NONE' ELSE format_type(o.oprright, NULL) END)
        FROM pg_operator o JOIN ns n ON n.oid = o.oprnamespace
    UNION ALL SELECT 'pg_cast'::regclass, c.oid,
        format('cast (%s AS %s)', format_type(c.castsource, NULL), format_type(c.casttarget, NULL))
        FROM pg_cast c
    UNION ALL SELECT 'pg_collation'::regclass, c.oid, format('collation %s.%s', n.nspname, c.collname)
        FROM pg_collation c JOIN ns n ON n.oid = c.collnamespace
    UNION ALL SELECT 'pg_constraint'::regclass, c.oid,
        CASE WHEN c.contypid <> 0 THEN (SELECT id FROM base_type WHERE oid = c.contypid)
             WHEN c.contype IN ('p', 'n') THEN rel.id
             WHEN c.contype = 't' THEN (SELECT format('trigger %s.%s.%s', n.nspname, r.relname, t.tgname)
                                          FROM pg_trigger t WHERE t.tgconstraint = c.oid)
             ELSE format('constraint %s.%s.%s', n.nspname, r.relname, c.conname) END
        FROM pg_constraint c JOIN ns n ON n.oid = c.connamespace
        LEFT JOIN rel ON rel.oid = c.conrelid LEFT JOIN pg_class r ON r.oid = c.conrelid
    UNION ALL SELECT 'pg_trigger'::regclass, t.oid, format('trigger %s.%s.%s', n.nspname, r.relname, t.tgname)
        FROM pg_trigger t JOIN pg_class r ON r.oid = t.tgrelid JOIN ns n ON n.oid = r.relnamespace
        WHERE NOT t.tgisinternal
    UNION ALL SELECT 'pg_policy'::regclass, p.oid, format('policy %s.%s.%s', n.nspname, r.relname, p.polname)
        FROM pg_policy p JOIN pg_class r ON r.oid = p.polrelid JOIN ns n ON n.oid = r.relnamespace
),
marked_member AS (
    SELECT d.classid, d.objid, format('extension %s', e.extname) AS id
      FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
     WHERE d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e'
),
member AS (
    SELECT * FROM marked_member
    UNION
    -- Before PostgreSQL 17 an extension's array types aren't marked as its own.
    SELECT m.classid, t.typarray, m.id
      FROM marked_member m JOIN pg_type t ON t.oid = m.objid
     WHERE m.classid = 'pg_type'::regclass AND t.typarray <> 0
)
SELECT DISTINCT
    COALESCE(src.id, 'unresolved ' || pg_describe_object(d.classid, d.objid, 0)),
    COALESCE(m.id, tgt.id, 'unresolved ' || pg_describe_object(d.refclassid, d.refobjid, 0)),
    CASE WHEN m.id IS NULL AND d.refobjsubid > 0 AND tgt.id ~ '^(table|view) ' THEN (
        SELECT format('column %s.%s', substr(tgt.id, strpos(tgt.id, ' ') + 1), a.attname)
          FROM pg_attribute a
         WHERE a.attrelid = d.refobjid AND a.attnum = d.refobjsubid) END
FROM pg_depend d
LEFT JOIN raw_id src ON src.classid = d.classid AND src.objid = d.objid
LEFT JOIN member m ON m.classid = d.refclassid AND m.objid = d.refobjid
LEFT JOIN raw_id tgt ON tgt.classid = d.refclassid AND tgt.objid = d.refobjid
WHERE d.objid >= 16384 AND d.deptype <> 'e'
  AND d.classid NOT IN ('pg_amop'::regclass, 'pg_amproc'::regclass)
  AND NOT EXISTS (SELECT 1 FROM pg_trigger t
                   WHERE d.classid = 'pg_trigger'::regclass AND t.oid = d.objid AND t.tgisinternal)
  AND NOT EXISTS (SELECT 1 FROM pg_class c
                   WHERE d.classid = 'pg_class'::regclass AND c.oid = d.objid
                     AND c.relnamespace = 'pg_toast'::regnamespace)
  AND NOT EXISTS (SELECT 1 FROM pg_type t
                   WHERE d.classid = 'pg_type'::regclass AND t.oid = d.objid
                     AND t.typnamespace = 'pg_toast'::regnamespace)
  AND NOT EXISTS (SELECT 1 FROM member sm WHERE sm.classid = d.classid AND sm.objid = d.objid)
"#;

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
            " AND EXISTS (SELECT 1 FROM {s}.src WHERE src.a > 0) AND EXISTS (SELECT 1 FROM {s}.src_view WHERE src_view.b > 0)"
        ));
    }
    e.push(')');
    e
}

fn fixture(pg_version: u32) -> Vec<String> {
    let mut sql: Vec<String> = vec![
        "CREATE EXTENSION pg_trgm SCHEMA public".into(),
        "CREATE EXTENSION citext SCHEMA public".into(),
    ];
    let mut place =
        |s: &str, volatile: bool, subquery: bool, build: &dyn Fn(&str) -> Vec<String>| {
            sql.extend(referents(s));
            sql.extend(build(&expression(s, volatile, subquery)));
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
    ] {
        sql.extend([
            format!("CREATE SCHEMA {s}"),
            format!("CREATE TYPE {s}.en AS ENUM ('a')"),
            format!("CREATE TYPE {s}.en_arr AS ENUM ('a')"),
            format!("CREATE DOMAIN {s}.dom AS integer"),
            format!("CREATE TYPE {s}.comp AS (a integer)"),
            format!("CREATE TYPE {s}.rng AS RANGE (SUBTYPE = integer)"),
            format!("CREATE TABLE {s}.row_t (a integer)"),
            format!("CREATE VIEW {s}.row_v AS SELECT 1 AS a"),
        ]);
        let types = ["en", "en_arr[]", "dom", "comp", "rng", "row_t", "row_v"];
        let mut all: Vec<String> = types.iter().map(|t| format!("{s}.{t}")).collect();
        all.push("public.citext".into());
        for (i, ty) in all.iter().enumerate() {
            sql.push(match s {
                "as_column" => format!("CREATE TABLE {s}.t{i} (x {ty})"),
                "as_argument" => format!("CREATE FUNCTION {s}.f{i}(x {ty}) RETURNS integer LANGUAGE sql AS 'SELECT 1'"),
                "as_return" => format!("CREATE FUNCTION {s}.f{i}() RETURNS {ty} LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'"),
                "as_attribute" => format!("CREATE TYPE {s}.c{i} AS (x {ty})"),
                "as_view_column" => format!("CREATE VIEW {s}.v{i} AS SELECT NULL::{ty} AS x"),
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
    }
    // References that aren't an expression or a declared type.
    sql.extend([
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
        "CREATE CONSTRAINT TRIGGER con AFTER INSERT ON misc.t FROM misc.child FOR EACH ROW EXECUTE FUNCTION misc.fire()".into(),
        "CREATE TRIGGER trans AFTER UPDATE ON misc.t REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION misc.fire()".into(),
        "CREATE FUNCTION misc.st(integer, integer) RETURNS integer LANGUAGE sql AS 'SELECT 1'".into(),
        "CREATE FUNCTION misc.fin(integer) RETURNS integer LANGUAGE sql AS 'SELECT 1'".into(),
        "CREATE AGGREGATE misc.agg(integer) (SFUNC = misc.st, STYPE = integer, FINALFUNC = misc.fin, COMBINEFUNC = misc.st, INITCOND = '0')".into(),
        "CREATE VIEW misc.uses_agg AS SELECT misc.agg(id) AS a, u FROM misc.t GROUP BY u".into(),
        "CREATE VIEW misc.pk_group AS SELECT id, txt FROM misc.t GROUP BY id".into(),
        "CREATE SCHEMA ext".into(),
        "CREATE EXTENSION fuzzystrmatch SCHEMA ext".into(),
    ]);
    sql
}

/// Every edge must match an entry, and every entry an edge.
fn unexplained(edges: &BTreeSet<Edge>, lists: &[&[Known]], pg_version: u32) -> Vec<String> {
    let matches = |pattern: &str, text: &str| glob::Pattern::new(pattern).unwrap().matches(text);
    let entries: Vec<(&Known, &str)> = lists
        .iter()
        .flat_map(|list| list.iter())
        .filter(|k| pg_version >= k.since)
        .flat_map(|k| k.to.iter().map(move |to| (k, *to)))
        .collect();

    let new = edges
        .iter()
        .filter(|(from, to)| {
            !entries
                .iter()
                .any(|(k, pattern)| matches(k.from, from) && matches(pattern, to))
        })
        .map(|(from, to)| format!("not listed: {from} -> {to}"));
    let stale = entries
        .iter()
        .filter(|(k, pattern)| {
            !edges
                .iter()
                .any(|(from, to)| matches(k.from, from) && matches(pattern, to))
        })
        .map(|(k, pattern)| {
            format!(
                "listed but no longer different, remove it: {} -> {pattern} ({})",
                k.from, k.why
            )
        });
    new.chain(stale).collect()
}

#[tokio::test]
async fn test_recorded_dependencies_match_pg_depend() -> Result<()> {
    with_test_db(async |db| {
        let pg_version = db.pg_major_version().await;
        for statement in fixture(pg_version) {
            db.execute(&statement).await;
        }

        let catalog = Catalog::load_unfiltered(db.pool()).await?;
        let recorded: BTreeSet<Edge> = catalog
            .forward_deps
            .iter()
            .filter(|(id, _)| !matches!(id, DbObjectId::Grant { .. }))
            .flat_map(|(id, deps)| deps.iter().map(|d| (id.to_string(), d.to_string())))
            .collect();

        // Argument types are printed relative to the search path, so it has to
        // be the one a catalog load sets.
        let mut conn = db.pool().acquire().await?;
        sqlx::query("SET search_path = public, pg_catalog")
            .execute(&mut *conn)
            .await?;
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(PG_DEPEND_EDGES)
            .fetch_all(&mut *conn)
            .await?;
        let actual: BTreeSet<Edge> = rows
            .into_iter()
            // A table's default on its own column, or a view's own rule.
            .filter(|(from, to, _)| from != to)
            .flat_map(|(from, to, column)| {
                let column = column.map(|column| (from.clone(), column));
                std::iter::once((from, to)).chain(column)
            })
            .collect();

        let missing = unexplained(
            &actual.difference(&recorded).cloned().collect(),
            &[NOT_NEEDED, GAPS],
            pg_version,
        );
        let wrong = unexplained(
            &recorded.difference(&actual).cloned().collect(),
            &[WRONG_IDENTITY],
            pg_version,
        );
        assert!(
            missing.is_empty() && wrong.is_empty(),
            "recorded dependencies differ from pg_depend on PostgreSQL {pg_version}\n\
             in pg_depend but not recorded:\n  {}\n\
             recorded but not in pg_depend:\n  {}",
            missing.join("\n  "),
            wrong.join("\n  "),
        );
        Ok(())
    })
    .await
}
