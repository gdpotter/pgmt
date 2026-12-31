//! What the database holds that no loader accounts for.
//!
//! No kind of object is named here. PostgreSQL lists every catalog whose rows
//! are objects, and names any object from its address, so a kind that nothing
//! loads is reported as soon as someone uses it, and stops being reported once
//! a loader puts it in the [`OidIndex`].

use anyhow::Result;
use sqlx::PgConnection;
use sqlx::postgres::types::Oid;
use std::collections::BTreeMap;

use super::exclusion::{FIRST_USER_OID, is_system_schema};
use super::oid_index::OidIndex;
use super::shared::Class;
use crate::catalog::unmanaged::Unmanaged;

/// Catalogs whose rows have an OID and aren't objects: the labels of an enum,
/// which are part of the type, and large objects, which are data.
const NOT_OBJECTS: [&str; 2] = ["pg_enum", "pg_largeobject_metadata"];

#[derive(sqlx::FromRow)]
struct Row {
    kind: String,
    schema: Option<String>,
    relation: Option<String>,
    identity: String,
    /// The addresses of what uses it, as parallel arrays.
    user_classes: Vec<String>,
    user_oids: Vec<Oid>,
}

pub async fn load(conn: &mut PgConnection, index: &OidIndex) -> Result<Vec<Unmanaged>> {
    let catalogs = sqlx::query!(
        r#"
        SELECT c.oid AS "oid!", c.relname AS "name!"
        FROM pg_class c
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'oid'
        WHERE c.relnamespace = 'pg_catalog'::regnamespace
          AND c.relkind = 'r'
          AND NOT c.relisshared
          AND c.relname <> ALL($1::text[]::name[])
        ORDER BY c.oid
        "#,
        &NOT_OBJECTS.map(str::to_string)
    )
    .fetch_all(&mut *conn)
    .await?;

    let oid_of: BTreeMap<&str, Oid> = catalogs.iter().map(|c| (c.name.as_str(), c.oid)).collect();
    let (classes, oids): (Vec<Oid>, Vec<Oid>) = index
        .iter()
        .filter_map(|(class, oid, _)| Some((*oid_of.get(class.name())?, oid)))
        .unzip();
    let names: Vec<&str> = oid_of.keys().copied().collect();

    // The names of PostgreSQL's own catalogs are all that is put into the text.
    let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(query(&names)))
        .bind(classes)
        .bind(oids)
        .fetch_all(&mut *conn)
        .await?;

    Ok(rows
        .into_iter()
        .filter(|row| !is_system_schema(row.schema.as_deref().unwrap_or(&row.identity)))
        .map(|row| {
            let mut needed_by: Vec<_> = row
                .user_classes
                .iter()
                .zip(&row.user_oids)
                .filter_map(|(class, oid)| index.get(Class::from_name(class)?, *oid).cloned())
                .collect();
            needed_by.sort();
            needed_by.dedup();
            Unmanaged {
                description: format!("{} {}", row.kind, row.identity),
                schema: row.schema,
                relation: row.relation,
                needed_by,
            }
        })
        .collect())
}

/// Every object that isn't loaded, isn't part of another object, and isn't an
/// extension's. `$1` and `$2` are the addresses of what is loaded.
fn query(catalogs: &[&str]) -> String {
    let objects: Vec<String> = catalogs
        .iter()
        .map(|catalog| {
            format!(
                "SELECT 'pg_catalog.{catalog}'::regclass::oid AS class, oid \
                 FROM pg_catalog.{catalog} WHERE oid >= {}",
                FIRST_USER_OID.0
            )
        })
        .collect();
    let objects = objects.join("\n    UNION ALL ");
    format!(
        r#"
WITH RECURSIVE loaded AS MATERIALIZED (
    SELECT * FROM unnest($1::oid[], $2::oid[]) AS l (class, oid)
),
missed AS MATERIALIZED (
    SELECT class, oid FROM (
    {objects}
    ) AS o
    EXCEPT SELECT class, oid FROM loaded
),
-- An object can depend on its own columns, which doesn't make it a part of another.
unmanaged AS MATERIALIZED (
    SELECT m.class, m.oid
    FROM missed m
    WHERE NOT EXISTS (
        SELECT FROM pg_depend d
        LEFT JOIN missed whole ON whole.class = d.refclassid AND whole.oid = d.refobjid
        WHERE d.classid = m.class AND d.objid = m.oid
          AND (d.refclassid, d.refobjid) <> (m.class, m.oid)
          AND (d.deptype IN ('i', 'e', 'P', 'S')
               OR (d.deptype = 'a' AND whole.oid IS NOT NULL))
    )
),
part (whole_class, whole_oid, class, oid) AS (
    SELECT class, oid, class, oid FROM unmanaged
    UNION
    SELECT p.whole_class, p.whole_oid, m.class, m.oid
    FROM part p
    JOIN pg_depend d ON d.refclassid = p.class AND d.refobjid = p.oid
                    AND d.deptype IN ('i', 'a', 'P', 'S')
    JOIN missed m ON m.class = d.classid AND m.oid = d.objid
),
-- What uses it can be a part itself, such as the rule that holds a view's query.
used_by AS (
    SELECT p.whole_class, p.whole_oid, holder.class, holder.oid
    FROM part p
    JOIN pg_depend d ON d.refclassid = p.class AND d.refobjid = p.oid
    CROSS JOIN LATERAL (
        SELECT d.classid AS class, d.objid AS oid
        UNION
        SELECT h.refclassid, h.refobjid
        FROM pg_depend h
        WHERE h.classid = d.classid AND h.objid = d.objid AND h.deptype = 'i'
    ) AS holder
    JOIN loaded l ON l.class = holder.class AND l.oid = holder.oid
    WHERE NOT EXISTS (
        SELECT FROM part own WHERE own.class = d.classid AND own.oid = d.objid
    )
)
SELECT
    i.type AS kind,
    -- It comes quoted, as in "MixedCase".
    (parse_ident(i.schema))[1] AS schema,
    c.relname::text AS relation,
    i.identity,
    ARRAY(SELECT k.relname::text FROM used_by s JOIN pg_class k ON k.oid = s.class
          WHERE s.whole_class = u.class AND s.whole_oid = u.oid
          ORDER BY s.class, s.oid) AS user_classes,
    ARRAY(SELECT s.oid FROM used_by s JOIN pg_class k ON k.oid = s.class
          WHERE s.whole_class = u.class AND s.whole_oid = u.oid
          ORDER BY s.class, s.oid) AS user_oids
FROM unmanaged u
CROSS JOIN LATERAL pg_catalog.pg_identify_object(u.class, u.oid, 0) AS i
LEFT JOIN pg_class c ON u.class = 'pg_class'::regclass AND c.oid = u.oid
ORDER BY kind, i.identity
"#
    )
}
