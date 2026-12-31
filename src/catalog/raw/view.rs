//! Raw view rows and their conversion into logical views.
//!
//! The fetches keep the OIDs and attnums the converter resolves with, plus the
//! outputs of the server-side functions that cannot be computed in Rust:
//! `pg_get_viewdef` for the view body and `format_type` for a column's rendered
//! type.

use crate::catalog::dependency::Dependency;
use anyhow::{Context, Result, anyhow, bail};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use std::collections::BTreeMap;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, FIRST_USER_OID, is_system_schema};
use super::index::with_toast_parameters;
use super::oid_index::OidIndex;
use super::shared::{Class, ResolvedType, SharedCatalog};
use crate::catalog::id::DbObjectId;
use crate::catalog::view::{CheckOption, Materialized, View, ViewColumn, ViewKind, ViewOptions};
use crate::render::quote_ident;

/// One `pg_class` row of `relkind` 'v' or 'm', before names are resolved and OIDs are
/// discarded.
#[derive(Debug, Clone)]
pub struct RawView {
    pub oid: Oid,
    pub namespace: Oid,
    pub name: String,
    /// `pg_get_viewdef(oid, true)` — the view body as the server renders it.
    /// Absent for a view in a system schema, which the converter excludes:
    /// rendering the whole of `information_schema` costs more than the load.
    pub definition: Option<String>,
    pub is_materialized: bool,
    pub is_populated: bool,
    pub reloptions: Option<Vec<String>>,
    /// Those of its TOAST table, which only a materialized view can have.
    pub toast_reloptions: Option<Vec<String>>,
}

/// One `pg_attribute` row of a view.
#[derive(Debug, Clone)]
pub struct RawViewColumn {
    pub attrelid: Oid,
    pub attnum: i32,
    pub name: String,
    /// `atttypid`, unresolved: an array's own OID, not its element type's.
    pub type_oid: Oid,
    /// `format_type(atttypid, atttypmod)` — carries type modifiers and array
    /// brackets, which no Rust-side reconstruction can recover.
    pub formatted_type: String,
    pub attndims: i32,
}

/// Everything the view converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawViews {
    pub views: Vec<RawView>,
    pub columns: Vec<RawViewColumn>,
}

/// A converted view, still beside the OID the comment pass addresses it by.
#[derive(Debug, Clone)]
pub struct ConvertedView {
    pub oid: Oid,
    pub view: View,
    /// The attnum of each column of `view`, positionally aligned. Column
    /// comments are addressed by attnum in `pg_description` but by name in the
    /// logical world; this is the correspondence, and it does not outlive the
    /// conversion.
    pub column_attnums: Vec<i32>,
}

/// Fetch every view, materialized or not, and view column, unresolved, from
/// [`FIRST_USER_OID`] on.
pub async fn fetch(conn: &mut PgConnection) -> Result<RawViews> {
    info!("Fetching views...");
    let views = fetch_views(&mut *conn).await?;
    info!("Fetching view columns...");
    let columns = fetch_columns(&mut *conn).await?;

    Ok(RawViews { views, columns })
}

/// Fetch views and convert them into the logical catalog, with the view's own
/// comment and its column comments attached through the OID index.
pub async fn load(conn: &mut PgConnection, shared: &SharedCatalog) -> Result<Vec<View>> {
    Ok(load_with_exclusions(conn, shared)
        .await?
        .log_and_take_objects("view"))
}

/// The same load, keeping the named reason for every raw row that did not
/// become a view.
pub async fn load_with_exclusions(
    conn: &mut PgConnection,
    shared: &SharedCatalog,
) -> Result<Converted<View>> {
    let raw = fetch(conn).await?;
    let mut converted = convert(&raw, shared)?;

    // Identity first, then the index, then the OID-addressed state: a comment
    // can only be attached to an object whose identity is already known.
    let index = OidIndex::from_pairs(
        Class::PgClass,
        converted
            .objects
            .iter()
            .map(|entry| (entry.oid, entry.view.id())),
    )?;
    let view_comments = index.object_comments(&shared.descriptions, Class::PgClass);
    let column_comments = index.subobject_comments(&shared.descriptions, Class::PgClass);

    for entry in &mut converted.objects {
        let id = entry.view.id();
        entry.view.comment = view_comments.get(&id).map(|text| text.to_string());

        if let Some(by_attnum) = column_comments.get(&id) {
            for (column, attnum) in entry.view.columns.iter_mut().zip(&entry.column_attnums) {
                column.comment = by_attnum.get(attnum).map(|text| text.to_string());
            }
        }
    }

    converted.index = index;

    Ok(converted.map(|entry| entry.view))
}

/// Resolve raw views into logical ones, keeping each view's OID (and its
/// columns' attnums) beside it so OID-addressed state can still be attached
/// before the identities cross the firewall.
///
/// Views in a system schema and views owned by an extension are dropped here,
/// each recorded with its named reason, along with the columns belonging
/// to them.
pub fn convert(raw: &RawViews, shared: &SharedCatalog) -> Result<Converted<ConvertedView>> {
    let namespaces = &shared.namespaces;

    // The views that survive filtering, by OID, so every column row
    // can be routed to its view (or dropped with it).
    let mut kept: BTreeMap<u32, usize> = BTreeMap::new();
    let mut converted: Converted<ConvertedView> = Converted::new();

    for row in &raw.views {
        let schema = namespaces
            .name(row.namespace)
            .with_context(|| format!("view {} has no namespace entry", row.name))?;

        let kind = match row.is_materialized {
            true => "materialized view",
            false => "view",
        };
        if is_system_schema(schema) {
            converted.excluded.push(Excluded::new(
                row.oid,
                kind,
                schema,
                &row.name,
                ExclusionReason::SystemSchema,
            ));
            continue;
        }
        if let Some(extension) = shared.extensions.owner(Class::PgClass, row.oid) {
            converted.excluded.push(Excluded::new(
                row.oid,
                kind,
                schema,
                &row.name,
                ExclusionReason::ExtensionOwned {
                    extension: extension.to_string(),
                },
            ));
            continue;
        }

        // Only a row the fetch skipped rendering — that is, one excluded above —
        // may lack a definition; a view that converts without one would be
        // rendered as an empty `CREATE VIEW`.
        let definition = row.definition.clone().ok_or_else(|| {
            anyhow!(
                "{kind} {schema}.{} was fetched without a definition",
                row.name
            )
        })?;

        kept.insert(row.oid.0, converted.objects.len());
        converted.objects.push(ConvertedView {
            oid: row.oid,
            view: View {
                schema: schema.to_string(),
                name: row.name.clone(),
                definition,
                columns: Vec::new(),
                comment: None,
                kind: view_kind(row).with_context(|| format!("{kind} {schema}.{}", row.name))?,
                depends_on: Vec::new(),
            },
            column_attnums: Vec::new(),
        });
    }

    for row in &raw.columns {
        let Some(&idx) = kept.get(&row.attrelid.0) else {
            continue;
        };
        let entry = &mut converted.objects[idx];
        entry.view.columns.push(ViewColumn {
            name: row.name.clone(),
            type_: Some(build_column_type(
                &row.formatted_type,
                shared.resolve_type(row.type_oid).as_ref(),
                row.attndims,
            )),
            comment: None,
        });
        entry.column_attnums.push(row.attnum);
    }

    for entry in &mut converted.objects {
        // What the body names is recorded under the view's rewrite rule, and an
        // output column's own type and collation under the view.
        let view_id = entry.view.id();
        entry.view.depends_on = [Class::PgRewrite, Class::PgClass]
            .into_iter()
            .flat_map(|class| shared.references(class, entry.oid))
            .filter(|dep| dep.on.object != view_id)
            .collect();
        // A view body references the same object once per column it uses.
        dedup_preserving_order(&mut entry.view.depends_on);

        // The `public` schema is assumed to exist rather than depended on: it
        // is present in every database from initdb onward, so the edge could
        // never order anything. Recording it, as most converters do, is
        // equally correct.
        if entry.view.schema != "public" {
            entry
                .view
                .depends_on
                .push(Dependency::on(DbObjectId::Schema {
                    name: entry.view.schema.clone(),
                }));
        }
    }

    // The raw fetches order by OID; ordering by name is what callers see.
    converted
        .objects
        .sort_by(|a, b| (&a.view.schema, &a.view.name).cmp(&(&b.view.schema, &b.view.name)));

    Ok(converted)
}

/// Render a column's type, schema-qualifying a user-defined one and preserving
/// array brackets. An extension-provided or built-in type keeps the server's
/// rendering: extension types resolve through the extension's schema and are
/// never qualified by pgmt.
fn build_column_type(
    formatted_type: &str,
    resolved: Option<&ResolvedType<'_>>,
    attndims: i32,
) -> String {
    let Some(resolved) = resolved else {
        return formatted_type.to_string();
    };
    if resolved.extension.is_some() {
        return formatted_type.to_string();
    }
    let Some(schema) = resolved.schema.filter(|s| !is_system_schema(s)) else {
        return formatted_type.to_string();
    };

    let brackets = if attndims > 0 {
        "[]".repeat(attndims as usize)
    } else if formatted_type.ends_with("[]") {
        "[]".to_string()
    } else {
        String::new()
    };
    format!(
        "{}.{}{brackets}",
        quote_ident(schema),
        quote_ident(resolved.name)
    )
}

fn view_kind(row: &RawView) -> Result<ViewKind> {
    if row.is_materialized {
        return Ok(ViewKind::Materialized(Materialized {
            storage_parameters: with_toast_parameters(&row.reloptions, &row.toast_reloptions),
            populated: row.is_populated,
        }));
    }
    let options = view_options(row.reloptions.as_deref().unwrap_or_default())?;
    Ok(ViewKind::Plain(options))
}

/// The options of a view, from its `reloptions`.
fn view_options(reloptions: &[String]) -> Result<ViewOptions> {
    let mut options = ViewOptions::default();
    for option in reloptions {
        match option.split_once('=') {
            Some(("security_invoker", value)) => options.security_invoker = is_on(value),
            Some(("security_barrier", value)) => options.security_barrier = is_on(value),
            Some(("check_option", "local")) => options.check_option = Some(CheckOption::Local),
            Some(("check_option", "cascaded")) => {
                options.check_option = Some(CheckOption::Cascaded)
            }
            _ => bail!("Unknown view option: {option}"),
        }
    }
    Ok(options)
}

/// PostgreSQL stores a boolean option as it was written, and accepts any
/// beginning of these words that is not ambiguous.
fn is_on(value: &str) -> bool {
    let value = value.to_lowercase();
    value == "1" || value == "on" || "true".starts_with(&value) || "yes".starts_with(&value)
}

async fn fetch_views(conn: &mut PgConnection) -> Result<Vec<RawView>> {
    // The system-schema test mirrors `exclusion::sql::not_a_system_namespace`,
    // spelled out because `sqlx::query!` takes a literal: the row still has to
    // arrive for the converter to account for its exclusion, but rendering the
    // body of a view the converter drops is pure cost.
    let rows = sqlx::query!(
        r#"
        SELECT
            c.oid AS "oid!",
            c.relnamespace AS "namespace!",
            c.relname AS "name!",
            CASE
                WHEN n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                 AND n.nspname NOT LIKE 'pg_temp_%'
                 AND n.nspname NOT LIKE 'pg_toast_temp_%'
                THEN pg_catalog.pg_get_viewdef(c.oid, true)
            END AS "definition?",
            c.relkind = 'm' AS "is_materialized!",
            c.relispopulated AS "is_populated!",
            c.reloptions AS "reloptions?",
            toast.reloptions AS "toast_reloptions?"
        FROM pg_class c
        JOIN pg_namespace n ON c.relnamespace = n.oid
        LEFT JOIN pg_class toast ON toast.oid = c.reltoastrelid
        WHERE c.relkind IN ('v', 'm')
          AND c.oid >= $1
        ORDER BY c.oid
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawView {
            oid: row.oid,
            namespace: row.namespace,
            name: row.name,
            definition: row.definition,
            is_materialized: row.is_materialized,
            is_populated: row.is_populated,
            reloptions: row.reloptions,
            toast_reloptions: row.toast_reloptions,
        })
        .collect())
}

async fn fetch_columns(conn: &mut PgConnection) -> Result<Vec<RawViewColumn>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            a.attrelid AS "attrelid!",
            a.attnum AS "attnum!",
            a.attname AS "name!",
            a.atttypid AS "type_oid!",
            pg_catalog.format_type(a.atttypid, a.atttypmod) AS "formatted_type!",
            COALESCE(a.attndims, 0)::int AS "attndims!: i32"
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid AND c.relkind IN ('v', 'm')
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
        .map(|row| RawViewColumn {
            attrelid: row.attrelid,
            attnum: row.attnum as i32,
            name: row.name,
            type_oid: row.type_oid,
            formatted_type: row.formatted_type,
            attndims: row.attndims,
        })
        .collect())
}
