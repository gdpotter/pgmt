//! Raw table rows and their conversion into logical tables.
//!
//! The fetches keep the OIDs and attnums the converter resolves with, plus the
//! outputs of the server-side functions that cannot be computed in Rust:
//! `format_type` for a column's rendered type, and `pg_get_expr` for defaults and
//! generation expressions.

use crate::catalog::dependency::{Dependency, Hold};
use crate::catalog::target::SubObject;
use anyhow::{Context, Result};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use std::collections::BTreeMap;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, FIRST_USER_OID, is_system_schema};
use super::index::with_toast_parameters;
use super::oid_index::OidIndex;
use super::shared::{Class, SharedCatalog};
use crate::catalog::collation::CollationRef;
use crate::catalog::id::DbObjectId;
use crate::catalog::sequence::SequenceSettings;
use crate::catalog::table::{
    Column, Generated, GeneratedStorage, Identity, IdentityKind, PartitionOf, Table, TableSettings,
};
use crate::render::quote_ident;

/// One `pg_class` row of `relkind = 'r'` or `'p'`, before names are resolved and OIDs are
/// discarded.
#[derive(Debug, Clone)]
pub struct RawTable {
    pub oid: Oid,
    pub namespace: Oid,
    pub name: String,
    pub rls_enabled: bool,
    pub rls_forced: bool,
    /// `pg_class.relpersistence`: 'p' permanent, 'u' unlogged.
    pub persistence: String,
    pub reloptions: Option<Vec<String>>,
    /// The `reloptions` of the TOAST table.
    pub toast_reloptions: Option<Vec<String>>,
    /// `pg_get_partkeydef` of a partitioned table.
    pub partition_key: Option<String>,
    /// `pg_get_expr(relpartbound)` of a partition, and the table it is part of.
    pub partition_bound: Option<String>,
    pub parent_namespace: Option<Oid>,
    pub parent_name: Option<String>,
}

/// One `pg_attribute` row of a table, with its default/generation expression.
#[derive(Debug, Clone)]
pub struct RawColumn {
    pub attrelid: Oid,
    pub attnum: i32,
    pub name: String,
    /// `atttypid`, unresolved: an array's own OID, not its element type's.
    pub type_oid: Oid,
    /// `format_type(atttypid, atttypmod)` — carries type modifiers and array
    /// brackets, which no Rust-side reconstruction can recover.
    pub formatted_type: String,
    /// `pg_get_expr` of the `pg_attrdef` entry: the DEFAULT expression, or the
    /// generation expression when the column is `GENERATED ... STORED`.
    pub expression: Option<String>,
    pub attgenerated: Option<String>,
    pub attidentity: Option<String>,
    pub not_null: bool,
    pub attndims: i32,
    /// `attcollation` and the column type's own `typcollation`, unresolved.
    /// A collation equal to the type's default is the absence of a choice, and
    /// comparing the OIDs is what tells the two apart — a user collation that
    /// happens to be named "default" is still a choice.
    pub attcollation: Oid,
    pub type_collation: Oid,
    /// `attcollation`'s namespace and name, unresolved.
    pub collation_namespace: Option<Oid>,
    pub collation_name: Option<String>,
    /// The `pg_attrdef` row that `expression` is from.
    pub expression_oid: Option<Oid>,
    /// The constraint behind `not_null`, which PostgreSQL has from version 18 on.
    pub not_null_oid: Option<Oid>,
}

/// The sequence behind an identity column.
#[derive(Debug, Clone)]
pub struct RawIdentitySequence {
    pub attrelid: Oid,
    pub attnum: i32,
    pub settings: SequenceSettings,
}

/// Everything the table converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawTables {
    pub tables: Vec<RawTable>,
    pub columns: Vec<RawColumn>,
    pub identity_sequences: Vec<RawIdentitySequence>,
}

/// A converted table, still beside the OIDs the comment pass addresses it by.
#[derive(Debug, Clone)]
pub struct ConvertedTable {
    pub oid: Oid,
    pub table: Table,
    /// The attnum of each column of `table`, positionally aligned. Column
    /// comments are addressed by attnum in `pg_description` but by name in the
    /// logical world; this is the correspondence, and it does not outlive the
    /// conversion.
    pub column_attnums: Vec<i32>,
}

/// Fetch every table and column, unresolved, from [`FIRST_USER_OID`] on.
pub async fn fetch(conn: &mut PgConnection) -> Result<RawTables> {
    info!("Fetching tables...");
    let tables = fetch_tables(&mut *conn).await?;
    info!("Fetching table columns...");
    let columns = fetch_columns(&mut *conn).await?;
    let identity_sequences = fetch_identity_sequences(&mut *conn).await?;

    Ok(RawTables {
        tables,
        columns,
        identity_sequences,
    })
}

/// Fetch tables and convert them into the logical catalog, with the table's own
/// comment and its column comments attached through the OID index.
pub async fn load(conn: &mut PgConnection, shared: &SharedCatalog) -> Result<Vec<Table>> {
    Ok(load_with_exclusions(conn, shared)
        .await?
        .log_and_take_objects("table"))
}

/// The same load, keeping the named reason for every raw row that did not
/// become a table.
pub async fn load_with_exclusions(
    conn: &mut PgConnection,
    shared: &SharedCatalog,
) -> Result<Converted<Table>> {
    let raw = fetch(conn).await?;
    let mut converted = convert(&raw, shared)?;

    // Identity first, then the index, then the OID-addressed state: a comment
    // can only be attached to an object whose identity is already known.
    let mut index = OidIndex::new();
    for entry in &converted.objects {
        index.insert(Class::PgClass, entry.oid, entry.table.id())?;
    }

    let table_comments = index.object_comments(&shared.descriptions, Class::PgClass);
    let column_comments = index.subobject_comments(&shared.descriptions, Class::PgClass);

    for entry in &mut converted.objects {
        let id = entry.table.id();
        entry.table.comment = table_comments.get(&id).map(|text| text.to_string());

        if let Some(by_attnum) = column_comments.get(&id) {
            for (column, attnum) in entry.table.columns.iter_mut().zip(&entry.column_attnums) {
                column.comment = by_attnum.get(attnum).map(|text| text.to_string());
            }
        }
    }

    for column in &raw.columns {
        let Some(id) = index.get(Class::PgClass, column.attrelid).cloned() else {
            continue;
        };
        if let Some(oid) = column.expression_oid {
            index.insert(Class::PgAttrdef, oid, id.clone())?;
        }
        if let Some(oid) = column.not_null_oid {
            index.insert(Class::PgConstraint, oid, id)?;
        }
    }
    converted.index = index;

    Ok(converted.map(|entry| entry.table))
}

/// Resolve raw tables into logical ones, keeping each table's OID (and its
/// columns' attnums) beside it so OID-addressed state can still be attached
/// before the identities cross the firewall.
///
/// Tables in a system schema and tables owned by an extension are dropped here,
/// each recorded with its named reason, along with the columns, keys and
/// dependencies belonging to them.
pub fn convert(raw: &RawTables, shared: &SharedCatalog) -> Result<Converted<ConvertedTable>> {
    let namespaces = &shared.namespaces;

    // The tables that survive filtering, by OID, so every per-column row can be
    // routed to its table (or dropped with it).
    let mut kept: BTreeMap<u32, usize> = BTreeMap::new();
    let mut converted: Converted<ConvertedTable> = Converted::new();

    for row in &raw.tables {
        let schema = namespaces
            .name(row.namespace)
            .with_context(|| format!("table {} has no namespace entry", row.name))?;

        if is_system_schema(schema) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "table",
                schema,
                &row.name,
                ExclusionReason::SystemSchema,
            ));
            continue;
        }
        if let Some(extension) = shared.extensions.owner(Class::PgClass, row.oid) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "table",
                schema,
                &row.name,
                ExclusionReason::ExtensionOwned {
                    extension: extension.to_string(),
                },
            ));
            continue;
        }

        let mut table = Table::new(
            schema.to_string(),
            row.name.clone(),
            Vec::new(),
            None,
            vec![Dependency::on(DbObjectId::Schema {
                name: schema.to_string(),
            })],
        );
        table.rls_enabled = row.rls_enabled;
        table.rls_forced = row.rls_forced;
        table.settings = TableSettings {
            unlogged: row.persistence == "u",
            storage_parameters: with_toast_parameters(&row.reloptions, &row.toast_reloptions),
            partition_key: row.partition_key.clone(),
            partition_of: partition_of(row, shared)?,
        };
        // The parent of a partition, and what a partition key's expressions use.
        let used = shared.column_references(Class::PgClass, row.oid, 0);
        table.depends_on.extend(used);
        dedup_preserving_order(&mut table.depends_on);

        kept.insert(row.oid.0, converted.objects.len());
        converted.objects.push(ConvertedTable {
            oid: row.oid,
            table,
            column_attnums: Vec::new(),
        });
    }

    let identity_sequences: BTreeMap<(u32, i32), SequenceSettings> = raw
        .identity_sequences
        .iter()
        .map(|row| ((row.attrelid.0, row.attnum), row.settings.clone()))
        .collect();

    for row in &raw.columns {
        let Some(&idx) = kept.get(&row.attrelid.0) else {
            continue;
        };

        let resolved = shared.resolve_type(row.type_oid);
        let column = SubObject::Column {
            name: row.name.clone(),
        };
        let table = &mut converted.objects[idx].table;
        if let Some(dep) = resolved.as_ref().and_then(|t| t.dependency()) {
            let dependency = Dependency::on(dep).of_part(column.clone());
            table.depends_on.push(dependency);
        }

        // A user-defined type is rendered schema-qualified; a built-in or an
        // extension-provided one keeps the server's rendering (extension types
        // are resolved through the extension's schema, not qualified by pgmt).
        let data_type = match &resolved {
            Some(t) if t.extension.is_none() && t.schema.is_some_and(|s| !is_system_schema(s)) => {
                format!(
                    "{}.{}{}",
                    quote_ident(t.schema.unwrap_or_default()),
                    quote_ident(t.name),
                    "[]".repeat(row.attndims as usize)
                )
            }
            _ => row.formatted_type.clone(),
        };

        // Only a collation that differs from the column type's own is a choice
        // the column made; `text` inheriting the database default is not.
        let collation = (row.attcollation != Oid(0) && row.attcollation != row.type_collation)
            .then(|| {
                row.collation_namespace
                    .zip(row.collation_name.as_ref())
                    .and_then(|(namespace, name)| {
                        Some(CollationRef {
                            schema: shared.namespaces.name(namespace)?.to_string(),
                            name: name.clone(),
                        })
                    })
            })
            .flatten();
        // A user-defined collation must exist before the table that uses it;
        // the collations PostgreSQL ships are not managed objects.
        if let Some(collation) = &collation
            && !is_system_schema(&collation.schema)
        {
            let dependency = Dependency::on(collation.id()).of_part(column);
            table.depends_on.push(dependency);
        }

        // From PostgreSQL 17 on, a partition's column says it is an identity too,
        // but the parent's is the only one there is.
        let is_partition = table.settings.partition_of.is_some();
        let identity = match IdentityKind::from_attidentity(row.attidentity.as_deref()) {
            Some(kind) if !is_partition => Some(Identity {
                kind,
                sequence: identity_sequences
                    .get(&(row.attrelid.0, row.attnum))
                    .with_context(|| format!("identity column {} has no sequence", row.name))?
                    .clone(),
            }),
            _ => None,
        };
        let storage = GeneratedStorage::from_attgenerated(row.attgenerated.as_deref());
        let (default, generated) = match (row.expression.clone(), storage) {
            (Some(expression), Some(storage)) => (
                None,
                Some(Generated {
                    expression,
                    storage,
                }),
            ),
            (default, _) => (default, None),
        };
        let expression = match &generated {
            Some(_) => SubObject::GeneratedExpression {
                column: row.name.clone(),
            },
            None => SubObject::ColumnDefault {
                column: row.name.clone(),
            },
        };
        // Of its own table, a generation expression reads other columns. The rest
        // says nothing: that the expression goes with its own column, and that it
        // uses the table as a whole, as a DEFAULT does through a constant such as
        // `'t'::regclass`.
        let own = table.id();
        let mut used = shared.column_references(Class::PgAttrdef, row.attrelid, row.attnum);
        used.retain(|dep| {
            dep.on.object != own || (dep.on.sub.is_some() && dep.hold == Hold::Blocks)
        });
        dedup_preserving_order(&mut used);
        let used = used.into_iter().map(|dep| dep.of_part(expression.clone()));
        table.depends_on.extend(used);

        table.columns.push(Column {
            name: row.name.clone(),
            data_type,
            default,
            not_null: row.not_null,
            generated,
            identity,
            collation,
            comment: None,
        });
        converted.objects[idx].column_attnums.push(row.attnum);
    }

    // The raw fetches order by OID; ordering by name is what callers see.
    converted
        .objects
        .sort_by(|a, b| (&a.table.schema, &a.table.name).cmp(&(&b.table.schema, &b.table.name)));

    Ok(converted)
}

fn partition_of(row: &RawTable, shared: &SharedCatalog) -> Result<Option<PartitionOf>> {
    let (Some(bound), Some(namespace), Some(name)) =
        (&row.partition_bound, row.parent_namespace, &row.parent_name)
    else {
        return Ok(None);
    };
    let schema = shared.namespaces.name(namespace);
    let schema = schema.with_context(|| format!("table {name} has no namespace entry"))?;
    Ok(Some(PartitionOf {
        schema: schema.to_string(),
        name: name.clone(),
        bound: bound.clone(),
    }))
}

async fn fetch_tables(conn: &mut PgConnection) -> Result<Vec<RawTable>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            c.oid AS "oid!",
            c.relnamespace AS "namespace!",
            c.relname AS "name!",
            c.relrowsecurity AS "rls_enabled!",
            c.relforcerowsecurity AS "rls_forced!",
            c.relpersistence::text AS "persistence!",
            c.reloptions AS "reloptions?",
            toast.reloptions AS "toast_reloptions?",
            pg_catalog.pg_get_partkeydef(c.oid) AS "partition_key?",
            pg_catalog.pg_get_expr(c.relpartbound, c.oid) AS "partition_bound?",
            parent.relnamespace AS "parent_namespace?",
            parent.relname AS "parent_name?"
        FROM pg_class c
        LEFT JOIN pg_class toast ON toast.oid = c.reltoastrelid
        LEFT JOIN pg_inherits i ON c.relispartition AND i.inhrelid = c.oid
        LEFT JOIN pg_class parent ON parent.oid = i.inhparent
        WHERE c.relkind IN ('r', 'p')
          AND c.oid >= $1
        ORDER BY c.oid
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawTable {
            oid: row.oid,
            namespace: row.namespace,
            name: row.name,
            rls_enabled: row.rls_enabled,
            rls_forced: row.rls_forced,
            persistence: row.persistence,
            reloptions: row.reloptions,
            toast_reloptions: row.toast_reloptions,
            partition_key: row.partition_key,
            partition_bound: row.partition_bound,
            parent_namespace: row.parent_namespace,
            parent_name: row.parent_name,
        })
        .collect())
}

async fn fetch_columns(conn: &mut PgConnection) -> Result<Vec<RawColumn>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            a.attrelid AS "attrelid!",
            a.attnum AS "attnum!",
            a.attname AS "name!",
            a.atttypid AS "type_oid!",
            pg_catalog.format_type(a.atttypid, a.atttypmod) AS "formatted_type!",
            pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) AS "expression?",
            a.attgenerated::text AS "attgenerated?",
            a.attidentity::text AS "attidentity?",
            a.attnotnull AS "not_null!",
            COALESCE(a.attndims, 0)::int AS "attndims!: i32",
            a.attcollation AS "attcollation!",
            t.typcollation AS "type_collation!",
            coll.collnamespace AS "collation_namespace?",
            coll.collname AS "collation_name?",
            ad.oid AS "expression_oid?",
            nn.oid AS "not_null_oid?"
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid AND c.relkind IN ('r', 'p')
        JOIN pg_type t ON t.oid = a.atttypid
        LEFT JOIN pg_attrdef ad
          ON ad.adrelid = a.attrelid
         AND ad.adnum = a.attnum
        LEFT JOIN pg_constraint nn
          ON nn.conrelid = a.attrelid
         AND nn.contype = 'n'
         AND nn.conkey = ARRAY[a.attnum]
        LEFT JOIN pg_collation coll ON coll.oid = a.attcollation AND a.attcollation != 0
        WHERE a.attnum > 0
          AND NOT a.attisdropped
          AND a.attrelid >= $1
        ORDER BY a.attrelid, a.attnum
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawColumn {
            attrelid: row.attrelid,
            attnum: row.attnum as i32,
            name: row.name,
            type_oid: row.type_oid,
            formatted_type: row.formatted_type,
            expression: row.expression,
            attgenerated: row.attgenerated,
            attidentity: row.attidentity,
            not_null: row.not_null,
            attndims: row.attndims,
            attcollation: row.attcollation,
            type_collation: row.type_collation,
            collation_namespace: row.collation_namespace,
            collation_name: row.collation_name,
            expression_oid: row.expression_oid,
            not_null_oid: row.not_null_oid,
        })
        .collect())
}

async fn fetch_identity_sequences(conn: &mut PgConnection) -> Result<Vec<RawIdentitySequence>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            d.refobjid AS "attrelid!",
            d.refobjsubid AS "attnum!",
            pg_catalog.format_type(s.seqtypid, NULL) AS "data_type!",
            s.seqstart AS "start_value!",
            s.seqmin AS "min_value!",
            s.seqmax AS "max_value!",
            s.seqincrement AS "increment!",
            s.seqcache AS "cache!",
            s.seqcycle AS "cycle!"
        FROM pg_sequence s
        JOIN pg_depend d
          ON d.classid = 'pg_class'::regclass
         AND d.objid = s.seqrelid
         AND d.refclassid = 'pg_class'::regclass
         AND d.deptype = 'i'
        ORDER BY s.seqrelid
        "#
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawIdentitySequence {
            attrelid: row.attrelid,
            attnum: row.attnum,
            settings: SequenceSettings {
                data_type: row.data_type,
                start_value: row.start_value,
                min_value: row.min_value,
                max_value: row.max_value,
                increment: row.increment,
                cache: row.cache,
                cycle: row.cycle,
            },
        })
        .collect())
}
