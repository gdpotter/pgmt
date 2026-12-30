//! The dependencies the catalog records must match the ones PostgreSQL does.
//!
//! A reference a converter doesn't record is lost silently: the plan then orders
//! a CREATE too early, or drops something still in use. Here one query over the
//! whole of `pg_depend` is compared with what a load records, for a schema that
//! uses every kind of referent in every place an expression or a type can go.
//!
//! The two differ only in what the catalog leaves out on purpose. Each such
//! difference has to match an entry in the list below, which says why it is there,
//! and each entry has to match a difference.

use crate::helpers::harness::with_test_db;
use crate::helpers::{every_kind, every_reference};
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::dependency::Hold;
use pgmt::catalog::id::DbObjectId;
use std::collections::BTreeSet;

/// A dependency as the `Display` forms of its two ends, `(dependent, referent)`,
/// and what dropping the referent does to the dependent.
type Edge = (String, String, Hold);

/// Differences an audit accepts: every edge whose ends match these globs.
struct Known {
    from: &'static str,
    to: &'static [&'static str],
    why: &'static str,
}

const fn known(from: &'static str, to: &'static [&'static str], why: &'static str) -> Known {
    Known { from, to, why }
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
];

/// Every `pg_depend` edge out of an object that isn't an extension's, with both
/// ends named as `DbObjectId` displays them.
///
/// Identities are rebuilt here rather than shared with the converters, which are
/// what is being checked. An address stands for the object that owns it: a
/// rewrite rule for its view, a default for its table, an index for its
/// constraint, an array for its element type, a range's constructor for the range.
/// An address with no rule here comes back as `unresolved ...` and fails the
/// audit.
///
/// Left out are the parts PostgreSQL adds by itself: TOAST tables, a foreign
/// key's internal triggers, the members of an operator family, and what a
/// partition has because its parent does.
const PG_DEPEND_EDGES: &str = r#"
WITH RECURSIVE
-- The parts a foreign key has for each partition of the table it references.
foreign_key_part (oid, whole) AS (
    SELECT part.oid, whole.oid FROM pg_constraint part
      JOIN pg_constraint whole ON whole.oid = part.conparentid AND whole.conrelid = part.conrelid
    UNION
    SELECT part.oid, whole.oid FROM foreign_key_part part
      JOIN pg_constraint middle ON middle.oid = part.whole
      JOIN pg_constraint whole ON whole.oid = middle.conparentid AND whole.conrelid = middle.conrelid
),
ns AS (
    SELECT oid, nspname FROM pg_namespace
    WHERE nspname NOT LIKE 'pg\_%' AND nspname <> 'information_schema'
),
-- Relations, including those that stand for another object.
rel AS (
    SELECT c.oid, c.relkind,
        CASE
            WHEN c.relkind IN ('r', 'p') THEN format('table %s.%s', n.nspname, c.relname)
            WHEN c.relkind = 'v' THEN format('view %s.%s', n.nspname, c.relname)
            WHEN c.relkind = 'm' THEN format('materialized view %s.%s', n.nspname, c.relname)
            WHEN c.relkind = 'c' THEN format('type %s.%s', n.nspname, c.relname)
            WHEN c.relkind = 'S' THEN COALESCE(
                (SELECT format('table %s.%s', tn.nspname, t.relname)
                   FROM pg_depend d JOIN pg_class t ON t.oid = d.refobjid
                   JOIN pg_namespace tn ON tn.oid = t.relnamespace
                  WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid
                    AND d.refclassid = 'pg_class'::regclass AND d.deptype = 'i'),
                format('sequence %s.%s', n.nspname, c.relname))
            WHEN c.relkind IN ('i', 'I') THEN COALESCE(
                (SELECT format('constraint %s.%s.%s', n.nspname, t.relname, con.conname)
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
-- The functions and the cast that come with a range.
part AS (
    SELECT DISTINCT d.classid, d.objid, typ.id
      FROM pg_depend d JOIN typ ON typ.oid = d.refobjid
     WHERE d.classid IN ('pg_proc'::regclass, 'pg_cast'::regclass)
       AND d.refclassid = 'pg_type'::regclass AND d.deptype = 'i'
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
        WHERE NOT EXISTS (SELECT 1 FROM part WHERE classid = 'pg_proc'::regclass AND objid = p.oid)
    UNION ALL SELECT classid, objid, id FROM part
    UNION ALL SELECT 'pg_operator'::regclass, o.oid,
        format('operator %s.%s(%s, %s)', n.nspname, o.oprname,
               CASE o.oprleft WHEN 0 THEN 'NONE' ELSE format_type(o.oprleft, NULL) END,
               CASE o.oprright WHEN 0 THEN 'NONE' ELSE format_type(o.oprright, NULL) END)
        FROM pg_operator o JOIN ns n ON n.oid = o.oprnamespace
    UNION ALL SELECT 'pg_cast'::regclass, c.oid,
        format('cast (%s AS %s)', format_type(c.castsource, NULL), format_type(c.casttarget, NULL))
        FROM pg_cast c
        WHERE NOT EXISTS (SELECT 1 FROM part WHERE classid = 'pg_cast'::regclass AND objid = c.oid)
    UNION ALL SELECT 'pg_collation'::regclass, c.oid, format('collation %s.%s', n.nspname, c.collname)
        FROM pg_collation c JOIN ns n ON n.oid = c.collnamespace
    UNION ALL SELECT 'pg_constraint'::regclass, c.oid,
        CASE WHEN c.contypid <> 0 THEN (SELECT id FROM base_type WHERE oid = c.contypid)
             WHEN c.contype = 'n' THEN rel.id
             WHEN c.contype = 't' THEN (SELECT format('trigger %s.%s.%s', n.nspname, r.relname, t.tgname)
                                          FROM pg_trigger t WHERE t.tgconstraint = c.oid)
             ELSE format('constraint %s.%s.%s', n.nspname, r.relname, COALESCE(
                (SELECT min(whole.conname) FROM foreign_key_part part
                   JOIN pg_constraint whole ON whole.oid = part.whole
                  WHERE part.oid = c.oid AND NOT EXISTS (
                    SELECT 1 FROM foreign_key_part further WHERE further.oid = part.whole)),
                c.conname)) END
        FROM pg_constraint c JOIN ns n ON n.oid = c.connamespace
        LEFT JOIN rel ON rel.oid = c.conrelid LEFT JOIN pg_class r ON r.oid = c.conrelid
    UNION ALL SELECT 'pg_trigger'::regclass, t.oid, format('trigger %s.%s.%s', n.nspname, r.relname, t.tgname)
        FROM pg_trigger t JOIN pg_class r ON r.oid = t.tgrelid JOIN ns n ON n.oid = r.relnamespace
        WHERE NOT t.tgisinternal
    UNION ALL SELECT 'pg_policy'::regclass, p.oid, format('policy %s.%s.%s', n.nspname, r.relname, p.polname)
        FROM pg_policy p JOIN pg_class r ON r.oid = p.polrelid JOIN ns n ON n.oid = r.relnamespace
),
-- What a partition has from its parent.
from_parent (classid, objid) AS (
    SELECT 'pg_class'::regclass::oid, oid FROM pg_class
     WHERE relkind IN ('i', 'I') AND relispartition
    UNION ALL SELECT 'pg_constraint'::regclass, oid FROM pg_constraint
     WHERE conrelid <> 0 AND oid NOT IN (SELECT oid FROM foreign_key_part)
       AND (conparentid <> 0
            OR coninhcount > 0 AND EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = conrelid AND c.relispartition))
    UNION ALL SELECT 'pg_trigger'::regclass, oid FROM pg_trigger WHERE tgparentid <> 0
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
    CASE WHEN m.id IS NULL AND d.refobjsubid > 0 AND tgt.id ~ '^(table|(materialized )?view) ' THEN (
        SELECT format('column %s.%s', substring(tgt.id FROM '(?:table|view) (.*)'), a.attname)
          FROM pg_attribute a
         WHERE a.attrelid = d.refobjid AND a.attnum = d.refobjsubid) END,
    -- Before PostgreSQL 15 what a generation expression names is recorded as
    -- automatic, under the column.
    d.deptype <> 'n'
      AND NOT (d.deptype = 'a' AND d.classid = 'pg_class'::regclass AND d.objsubid > 0)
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
  AND NOT EXISTS (SELECT 1 FROM from_parent f WHERE f.classid = d.classid AND f.objid = d.objid)
  AND NOT EXISTS (SELECT 1 FROM member sm WHERE sm.classid = d.classid AND sm.objid = d.objid)
"#;

/// Every edge must match an entry, and every entry an edge.
fn unexplained(edges: &BTreeSet<Edge>, accepted: &[Known]) -> Vec<String> {
    let matches = |pattern: &str, text: &str| glob::Pattern::new(pattern).unwrap().matches(text);
    let entries: Vec<(&Known, &str)> = accepted
        .iter()
        .flat_map(|k| k.to.iter().map(move |to| (k, *to)))
        .collect();

    let new = edges
        .iter()
        .filter(|(from, to, _)| {
            !entries
                .iter()
                .any(|(k, pattern)| matches(k.from, from) && matches(pattern, to))
        })
        .map(|(from, to, hold)| format!("not listed: {from} -> {to} ({hold:?})"));
    let stale = entries
        .iter()
        .filter(|(k, pattern)| {
            !edges
                .iter()
                .any(|(from, to, _)| matches(k.from, from) && matches(pattern, to))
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
        for statement in every_reference::schema(pg_version) {
            db.execute(&statement).await;
        }

        let catalog = Catalog::load_unfiltered(db.pool()).await?;
        every_kind::assert_present(&catalog);
        let recorded: BTreeSet<Edge> = catalog
            .forward_deps
            .iter()
            .filter(|(id, _)| !matches!(id, DbObjectId::Grant { .. }))
            .flat_map(|(id, deps)| {
                deps.iter()
                    .map(|d| (id.to_string(), d.on.to_string(), d.hold))
            })
            .collect();

        // Argument types are printed relative to the search path, so it has to
        // be the one a catalog load sets.
        let mut conn = db.pool().acquire().await?;
        sqlx::query("SET search_path = public, pg_catalog")
            .execute(&mut *conn)
            .await?;
        let rows: Vec<(String, String, Option<String>, bool)> = sqlx::query_as(PG_DEPEND_EDGES)
            .fetch_all(&mut *conn)
            .await?;
        let actual: BTreeSet<Edge> = rows
            .into_iter()
            // What a table or a view has on itself: a column's NOT NULL or identity,
            // a view's own rule. Only a generated column uses another column.
            .filter(|(from, to, _, goes_with)| from != to || !goes_with)
            .flat_map(|(from, to, column, goes_with)| {
                let hold = if goes_with {
                    Hold::GoesWith
                } else {
                    Hold::Blocks
                };
                let column = column.map(|column| (from.clone(), column, hold));
                std::iter::once((from, to, hold)).chain(column)
            })
            .filter(|(from, to, _)| from != to)
            .collect();

        let missing = unexplained(&actual.difference(&recorded).cloned().collect(), NOT_NEEDED);
        let wrong = unexplained(&recorded.difference(&actual).cloned().collect(), &[]);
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
