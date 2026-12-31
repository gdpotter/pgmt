//! Settings of supported objects that pgmt doesn't carry over.
//!
//! No setting is named here. The schema files and pgmt's own SQL for them are
//! each run on a fresh database, so whatever the catalog rows of an object have
//! in the first and not in the second is something pgmt lost. What is listed is
//! only what differs between two databases for another reason.

use super::raw::exclusion::FIRST_USER_OID;
use super::raw::grant;
use anyhow::Result;
use serde_json::Value;
use sqlx::postgres::types::Oid;
use sqlx::types::Json;
use sqlx::{PgConnection, PgPool};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Columns that say how or when a row was stored, or that follow from others.
const NOT_SETTINGS: &[&str] = &[
    "oid",
    "relfilenode",
    "relpages",
    "reltuples",
    "relallvisible",
    "relallfrozen",
    "reltoastrelid",
    "relnatts",
    "relhasindex",
    "relhasrules",
    "relhastriggers",
    "relhassubclass",
    "attnum",
    "attcacheoff",
    // PostgreSQL ignores it, and has 0 for an array on a partition.
    "attndims",
    "attinhcount",
    "attislocal",
    "atthasmissing",
    "attmissingval",
    "indcheckxmin",
    // The text of `typdefaultbin`.
    "typdefault",
];

/// Catalogs whose rows aren't settings of an object: statistics, dependencies
/// and data, and enum labels, whose order is stored as numbers that depend on
/// how they were added.
const NOT_SETTINGS_CATALOGS: &[&str] = &[
    "pg_depend",
    "pg_enum",
    "pg_init_privs",
    "pg_largeobject",
    "pg_largeobject_metadata",
    "pg_statistic",
    "pg_statistic_ext_data",
];

/// A catalog row: the object it belongs to, and what tells it apart from the
/// other rows of that object in the same catalog.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RowKey {
    catalog: String,
    object: String,
    part: Option<String>,
}

/// The catalog rows of every object users created in a database, with names in
/// place of OIDs and column numbers.
#[derive(Debug, Default)]
pub struct Settings {
    /// The objects there are, as PostgreSQL identifies them.
    objects: BTreeMap<(String, u32), String>,
    rows: BTreeMap<RowKey, BTreeMap<String, Value>>,
}

/// Something an object has in one database and not in another.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Lost {
    /// The catalog column that holds it: `pg_class.relreplident`. Only the
    /// catalog if a whole row is missing.
    pub setting: String,
    /// What has it: `table public.users`, `column email of table public.users`.
    pub on: String,
}

/// How the rows of one catalog are read.
#[derive(sqlx::FromRow)]
struct CatalogTable {
    name: String,
    /// The primary key. Its first column says which object a row belongs to.
    key: Vec<String>,
    /// The column with the privileges on it.
    acl: Option<String>,
    columns: Vec<String>,
}

/// The first OID to read of a catalog. PostgreSQL's own schemas are read too,
/// because `public` is one unless the shadow database was cleaned, which creates
/// it again.
fn first_oid(catalog: &str) -> u32 {
    match catalog {
        "pg_namespace" => 0,
        _ => FIRST_USER_OID.0,
    }
}

/// Leaves out the rows of objects that PostgreSQL names after an OID: the TOAST
/// table of a table with its index, and the triggers behind a foreign key. No
/// other database has one of the same name to compare it with.
fn only_comparable(catalog: &str) -> &'static str {
    match catalog {
        "pg_class" => "AND t.relnamespace <> 'pg_toast'::regnamespace",
        "pg_attribute" => {
            "AND t.attnum > 0 AND NOT t.attisdropped AND t.attrelid NOT IN \
             (SELECT oid FROM pg_class WHERE relnamespace = 'pg_toast'::regnamespace)"
        }
        "pg_index" => {
            "AND t.indexrelid NOT IN \
             (SELECT oid FROM pg_class WHERE relnamespace = 'pg_toast'::regnamespace)"
        }
        "pg_trigger" => r"AND NOT (t.tgisinternal AND t.tgname LIKE '%\_ConstraintTrigger\_%')",
        _ => "",
    }
}

/// Who has which privileges on each object or column, by its catalog, its OID or
/// that of its table, and the column's name.
type Privileges = BTreeMap<(String, u32, Option<String>), BTreeSet<String>>;

/// A row with its catalog and the OID its key starts with.
type Row = (String, Oid, Json<BTreeMap<String, Value>>);

/// Columns that refer to rows of another catalog.
#[derive(sqlx::FromRow)]
struct Reference {
    catalog: String,
    columns: Vec<String>,
    referenced: String,
}

impl Settings {
    /// Read them all. Empty before PostgreSQL 14, which doesn't say what the
    /// columns of its catalogs refer to.
    pub async fn load(pool: &PgPool) -> Result<Self> {
        let mut tx = pool.begin().await?;
        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&mut *tx)
            .await?;
        if version < 140_000 {
            return Ok(Self::default());
        }
        // Names of functions and types are shown relative to it.
        sqlx::query("SET LOCAL search_path = pg_catalog")
            .execute(&mut *tx)
            .await?;
        // Compiling the queries takes longer than running them.
        sqlx::query("SET LOCAL jit = off").execute(&mut *tx).await?;
        Self::read(&mut tx).await
    }

    async fn read(conn: &mut PgConnection) -> Result<Self> {
        let tables: Vec<CatalogTable> = sqlx::query_as(
            r#"
            SELECT c.relname::text AS name,
                   ARRAY(SELECT a.attname::text
                         FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k (attnum, n)
                         JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
                         ORDER BY k.n) AS key,
                   (SELECT a.attname::text FROM pg_attribute a
                    WHERE a.attrelid = c.oid AND a.attnum > 0
                      AND a.atttypid = 'aclitem[]'::regtype) AS acl,
                   ARRAY(SELECT a.attname::text FROM pg_attribute a
                         WHERE a.attrelid = c.oid AND a.attnum > 0
                           AND a.atttypid <> ALL ('{pg_node_tree,xid,aclitem[]}'::regtype[])
                           AND a.attname <> ALL ($2::text[]::name[])
                         ORDER BY a.attnum) AS columns
            FROM pg_class c
            JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
            WHERE c.relnamespace = 'pg_catalog'::regnamespace
              AND c.relkind = 'r' AND NOT c.relisshared
              AND c.relname <> ALL($1::text[]::name[])
            ORDER BY c.relname
            "#,
        )
        .bind(NOT_SETTINGS_CATALOGS)
        .bind(NOT_SETTINGS)
        .fetch_all(&mut *conn)
        .await?;
        let references: Vec<Reference> = sqlx::query_as(
            "SELECT r.fktable::regclass::text AS catalog, r.fkcols AS columns,
                    r.pktable::regclass::text AS referenced
             FROM pg_get_catalog_foreign_keys() AS r",
        )
        .fetch_all(&mut *conn)
        .await?;

        let objects = Self::read_objects(conn, &tables).await?;
        let rows = Self::read_rows(conn, &tables).await?;
        let privileges = Self::read_privileges(conn).await?;
        Ok(Self::name_rows(
            objects,
            rows,
            privileges,
            &tables,
            &references,
        ))
    }

    /// The owner is only called that, since pgmt doesn't manage who it is.
    async fn read_privileges(conn: &mut PgConnection) -> Result<Privileges> {
        let raw = grant::fetch(conn).await?;
        let mut privileges = Privileges::new();
        for row in raw.acl_rows {
            let catalog = match row.column_name {
                Some(_) => "pg_attribute".to_string(),
                None => row.class,
            };
            let grantee = match raw.roles.name(row.grantee) {
                _ if row.grantee == row.owner => "the owner",
                Some(role) => &format!("role {role}"),
                None => "PUBLIC",
            };
            let option = if row.grantable {
                " WITH GRANT OPTION"
            } else {
                ""
            };
            let on = privileges.entry((catalog, row.oid.0, row.column_name));
            on.or_default()
                .insert(format!("{} TO {grantee}{option}", row.privilege));
        }
        Ok(privileges)
    }

    async fn read_objects(
        conn: &mut PgConnection,
        tables: &[CatalogTable],
    ) -> Result<BTreeMap<(String, u32), String>> {
        let with_oids: Vec<String> = tables
            .iter()
            .filter(|table| table.key == ["oid"])
            .map(|CatalogTable { name, .. }| {
                format!(
                    "SELECT '{name}' AS catalog, t.oid, i.type || ' ' || i.identity AS name \
                     FROM pg_catalog.{name} t, \
                     pg_identify_object('pg_catalog.{name}'::regclass, t.oid, 0) i \
                     WHERE t.oid >= {first_oid} {}",
                    only_comparable(name),
                    first_oid = first_oid(name)
                )
            })
            .collect();
        // The names of PostgreSQL's own catalogs are all that is put into the text.
        let found: Vec<(String, Oid, Option<String>)> =
            sqlx::query_as(sqlx::AssertSqlSafe(with_oids.join(" UNION ALL ")))
                .fetch_all(&mut *conn)
                .await?;
        Ok(found
            .into_iter()
            .filter_map(|(catalog, oid, name)| Some(((catalog, oid.0), name?)))
            .collect())
    }

    async fn read_rows(conn: &mut PgConnection, tables: &[CatalogTable]) -> Result<Vec<Row>> {
        let queries: Vec<String> = tables
            .iter()
            .map(|table| {
                let CatalogTable { name, key, .. } = table;
                let first = &key[0];
                // A column's number is what other rows refer to it by.
                let number = (name == "pg_attribute").then_some("attnum");
                let columns = table.columns.iter().map(String::as_str).chain(number);
                let columns: Vec<String> = columns.map(|c| format!("t.{c}")).collect();
                format!(
                    "SELECT '{name}', t.{first}::oid, row_to_json(r) \
                     FROM pg_catalog.{name} t, LATERAL (SELECT {}) r \
                     WHERE t.{first}::oid >= {first_oid} {}",
                    columns.join(", "),
                    only_comparable(name),
                    first_oid = first_oid(name)
                )
            })
            .collect();
        Ok(
            sqlx::query_as(sqlx::AssertSqlSafe(queries.join(" UNION ALL ")))
                .fetch_all(conn)
                .await?,
        )
    }

    fn name_rows(
        objects: BTreeMap<(String, u32), String>,
        rows: Vec<Row>,
        mut privileges: Privileges,
        tables: &[CatalogTable],
        references: &[Reference],
    ) -> Self {
        let tables: HashMap<&str, &CatalogTable> =
            tables.iter().map(|t| (t.name.as_str(), t)).collect();
        let mut references_of: HashMap<&str, Vec<&Reference>> = HashMap::new();
        for reference in references {
            let of = references_of.entry(&reference.catalog).or_default();
            of.push(reference);
        }
        let column_names: HashMap<(u32, i64), String> = rows
            .iter()
            .filter(|(catalog, ..)| catalog == "pg_attribute")
            .filter_map(|(_, table, row)| {
                let name = row.get("attname")?.as_str()?.to_string();
                Some(((table.0, row.get("attnum")?.as_i64()?), name))
            })
            .collect();

        let mut named = BTreeMap::new();
        for (catalog, oid, Json(row)) in rows {
            let table = tables[catalog.as_str()];
            let references = references_of.get(catalog.as_str());
            let references = references.map(Vec::as_slice).unwrap_or_default();

            let of_key = |r: &&&Reference| r.columns == table.key[..1];
            let owner_catalog = match references.iter().find(of_key) {
                Some(reference) => reference.referenced.clone(),
                None => catalog.clone(),
            };
            let Some(object) = objects.get(&(owner_catalog, oid.0)) else {
                continue;
            };

            let mut values = row.clone();
            for reference in references {
                match &reference.columns[..] {
                    [column] if reference.referenced == "pg_authid" => {
                        values.remove(column);
                    }
                    [column] => {
                        let name = |n: i64| {
                            let key = (reference.referenced.clone(), u32::try_from(n).ok()?);
                            objects.get(&key).cloned()
                        };
                        replace_numbers(&mut values, column, name);
                    }
                    [of, column] if reference.referenced == "pg_attribute" => {
                        let Some(of) = row
                            .get(of)
                            .and_then(numbers)
                            .and_then(|n| n.first().copied())
                        else {
                            continue;
                        };
                        let name = |n: i64| {
                            let key = (u32::try_from(of).ok()?, n);
                            column_names.get(&key).cloned()
                        };
                        replace_numbers(&mut values, column, name);
                    }
                    _ => {}
                }
            }

            let part = match catalog.as_str() {
                "pg_attribute" => row.get("attname").and_then(Value::as_str).map(String::from),
                _ => table.key.get(1).map(|column| values[column].to_string()),
            };
            if let Some(acl) = &table.acl {
                let column = part.clone().filter(|_| catalog == "pg_attribute");
                let on = privileges.remove(&(catalog.clone(), oid.0, column));
                values.insert(acl.clone(), on.into_iter().flatten().collect());
            }
            values.remove("attnum");
            for (column, value) in &mut values {
                if column.ends_with("options") {
                    normalize_options(value);
                }
            }
            let key = RowKey {
                catalog,
                object: object.clone(),
                part,
            };
            named.insert(key, values);
        }
        Self {
            objects,
            rows: named,
        }
    }

    /// What objects have here and not in `other`. One that isn't in `other` at
    /// all is left out: pgmt doesn't manage it.
    pub fn lost_in(&self, other: &Settings) -> Vec<Lost> {
        let there: BTreeSet<&String> = other.objects.values().collect();
        let mut lost = Vec::new();
        for (key, row) in &self.rows {
            if !there.contains(&key.object) {
                continue;
            }
            let on = match (&key.part, key.catalog.as_str()) {
                (Some(column), "pg_attribute") => format!("column {column} of {}", key.object),
                _ => key.object.clone(),
            };
            match other.rows.get(key) {
                None => lost.push(Lost {
                    setting: key.catalog.clone(),
                    on,
                }),
                Some(kept) => {
                    let differs = row
                        .iter()
                        .filter(|(column, v)| kept.get(*column) != Some(v));
                    lost.extend(differs.map(|(column, _)| Lost {
                        setting: format!("{}.{column}", key.catalog),
                        on: on.clone(),
                    }));
                }
            }
        }
        lost.sort();
        lost
    }
}

/// One line for each setting, with what has it.
pub fn list(lost: &[Lost]) -> String {
    const SHOWN: usize = 5;
    let mut by_setting: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for Lost { setting, on } in lost {
        by_setting.entry(setting).or_default().push(on);
    }
    let lines: Vec<String> = by_setting
        .into_iter()
        .map(|(setting, on)| {
            let more = match on.len().saturating_sub(SHOWN) {
                0 => String::new(),
                more => format!(", and {more} more"),
            };
            let shown = on[..on.len().min(SHOWN)].join(", ");
            format!("  - {setting}: {shown}{more}")
        })
        .collect();
    lines.join("\n")
}

/// The numbers in a column that refers to other rows. PostgreSQL writes an array
/// of them as a JSON array, or as `1 2 3` for an `int2vector` or `oidvector`.
fn numbers(value: &Value) -> Option<Vec<i64>> {
    match value {
        Value::Number(n) => Some(vec![n.as_i64()?]),
        Value::String(s) => s.split_whitespace().map(|n| n.parse().ok()).collect(),
        Value::Array(items) => items
            .iter()
            .map(|item| numbers(item)?.first().copied())
            .collect(),
        _ => None,
    }
}

/// Put names in place of the numbers that `name` knows.
fn replace_numbers(
    row: &mut BTreeMap<String, Value>,
    column: &str,
    name: impl Fn(i64) -> Option<String>,
) {
    if let Some(value) = row.get_mut(column)
        && let Some(numbers) = numbers(value)
    {
        let names = numbers
            .into_iter()
            .map(|n| name(n).map_or(Value::from(n), Value::from));
        *value = names.collect();
    }
}

/// PostgreSQL keeps `name=value` options in the order and the words they were
/// written in. Newer versions also add one of their own to each column.
fn normalize_options(options: &mut Value) {
    let Value::Array(list) = options else { return };
    let mut normal: Vec<String> = list
        .iter()
        .filter_map(Value::as_str)
        .filter(|option| !option.starts_with("pg_"))
        .map(|option| match option.split_once('=') {
            Some((name, "on" | "yes")) => format!("{name}=true"),
            Some((name, "off" | "no")) => format!("{name}=false"),
            _ => option.to_string(),
        })
        .collect();
    normal.sort();
    *options = match normal.is_empty() {
        true => Value::Null,
        false => normal.into(),
    };
}
