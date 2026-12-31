//! Raw trigger rows and their conversion into logical triggers.
//!
//! The fetch keeps the OIDs the converter resolves with, plus the outputs of
//! the server-side functions that cannot be computed in Rust:
//! `pg_get_triggerdef`, which is the authoritative rendering of a trigger
//! (timing, events, WHEN clause, arguments), and
//! `pg_get_function_identity_arguments` for the trigger function's identity.

use anyhow::{Context, Result};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, FIRST_USER_OID, is_system_schema};
use super::oid_index::OidIndex;
use super::shared::{Class, SharedCatalog};
use crate::catalog::DependsOn;
use crate::catalog::triggers::{Trigger, TriggerState};

/// One `pg_trigger` row, before names are resolved and OIDs are discarded.
#[derive(Debug, Clone)]
pub struct RawTrigger {
    pub oid: Oid,
    pub name: String,
    /// The triggering relation. Its OID is what decides extension ownership: a
    /// trigger gets no `deptype = 'e'` row of its own, only its table does.
    pub table_oid: Oid,
    pub table_namespace: Oid,
    pub table_name: String,
    /// `pg_trigger.tgisinternal`: the trigger enforces a constraint rather than
    /// being one a user wrote.
    pub is_internal: bool,
    /// The table a constraint trigger names in its FROM clause.
    pub from_table_namespace: Option<Oid>,
    pub from_table_name: Option<String>,
    pub function_namespace: Oid,
    pub function_name: String,
    /// `pg_get_function_identity_arguments` of the trigger function.
    pub function_args: String,
    /// `pg_get_triggerdef` — the authoritative definition a recreate replays.
    pub definition: String,
    pub tgenabled: String,
    /// It is on a partition because its parent has it.
    pub is_from_parent: bool,
}

/// Everything the trigger converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawTriggers {
    pub triggers: Vec<RawTrigger>,
}

/// Fetch every trigger on a table, view or materialized view, unresolved,
/// from [`FIRST_USER_OID`] on.
///
/// The relation kinds are the shape of what pgmt models, so they are selected
/// here; which of those triggers are pgmt's to manage is the converter's call.
pub async fn fetch(conn: &mut PgConnection) -> Result<RawTriggers> {
    Ok(RawTriggers {
        triggers: fetch_triggers(&mut *conn).await?,
    })
}

async fn fetch_triggers(conn: &mut PgConnection) -> Result<Vec<RawTrigger>> {
    info!("Fetching triggers...");
    let rows = sqlx::query!(
        r#"
        SELECT
            t.oid AS "oid!",
            t.tgname AS "name!",
            c.oid AS "table_oid!",
            c.relnamespace AS "table_namespace!",
            c.relname AS "table_name!",
            t.tgisinternal AS "is_internal!",
            ft.relnamespace AS "from_table_namespace?",
            ft.relname AS "from_table_name?",
            p.pronamespace AS "function_namespace!",
            p.proname AS "function_name!",
            pg_catalog.pg_get_function_identity_arguments(p.oid) AS "function_args!",
            pg_catalog.pg_get_triggerdef(t.oid) AS "definition!",
            t.tgenabled::text AS "tgenabled!",
            t.tgparentid <> 0 AS "is_from_parent!"
        FROM pg_trigger t
        JOIN pg_class c ON t.tgrelid = c.oid
        JOIN pg_proc p ON t.tgfoid = p.oid
        LEFT JOIN pg_class ft ON ft.oid = t.tgconstrrelid
        WHERE c.relkind IN ('r', 'p', 'v', 'm')
          AND t.oid >= $1
        ORDER BY t.oid
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawTrigger {
            oid: row.oid,
            name: row.name,
            table_oid: row.table_oid,
            table_namespace: row.table_namespace,
            table_name: row.table_name,
            is_internal: row.is_internal,
            from_table_namespace: row.from_table_namespace,
            from_table_name: row.from_table_name,
            function_namespace: row.function_namespace,
            function_name: row.function_name,
            function_args: row.function_args,
            definition: row.definition,
            tgenabled: row.tgenabled,
            is_from_parent: row.is_from_parent,
        })
        .collect())
}

/// Fetch triggers and convert them into the logical catalog, with each trigger's
/// comment attached through the OID index.
pub async fn load(conn: &mut PgConnection, shared: &SharedCatalog) -> Result<Vec<Trigger>> {
    Ok(load_with_exclusions(conn, shared)
        .await?
        .log_and_take_objects("trigger"))
}

/// The same load, keeping the named reason for every raw row that did not become
/// a trigger.
pub async fn load_with_exclusions(
    conn: &mut PgConnection,
    shared: &SharedCatalog,
) -> Result<Converted<Trigger>> {
    let raw = fetch(conn).await?;
    let mut converted = convert(&raw, shared)?;

    // Identity first, then the index, then the OID-addressed state: a comment
    // can only be attached to an object whose identity is already known.
    let index = OidIndex::from_pairs(
        Class::PgTrigger,
        converted
            .objects
            .iter()
            .map(|(oid, trigger)| (*oid, trigger.id())),
    )?;
    let comments = index.object_comments(&shared.descriptions, Class::PgTrigger);
    for (_, trigger) in &mut converted.objects {
        trigger.comment = comments.get(&trigger.id()).map(|text| text.to_string());
    }

    converted.index = index;

    Ok(converted.map(|(_, trigger)| trigger))
}

/// Resolve raw triggers into logical ones, keeping each trigger's OID beside it
/// so OID-addressed state can still be attached before the identities cross the
/// firewall.
///
/// Triggers on a system table, triggers whose table belongs to an extension, and
/// the internal triggers that enforce constraints are dropped here, each with its
/// named reason.
pub fn convert(raw: &RawTriggers, shared: &SharedCatalog) -> Result<Converted<(Oid, Trigger)>> {
    let mut converted: Converted<(Oid, Trigger)> = Converted::new();

    for row in &raw.triggers {
        let schema = shared
            .namespaces
            .name(row.table_namespace)
            .with_context(|| format!("trigger {} has no namespace entry", row.name))?;

        if is_system_schema(schema) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "trigger",
                schema,
                &row.name,
                ExclusionReason::SystemSchema,
            ));
            continue;
        }
        // A trigger never carries extension membership itself, even when an
        // extension script created it; only its table does.
        if let Some(extension) = shared.extensions.owner_of_relation_subobject(row.table_oid) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "trigger",
                schema,
                &row.name,
                ExclusionReason::ExtensionOwned {
                    extension: extension.to_string(),
                },
            ));
            continue;
        }
        if row.is_from_parent {
            converted.excluded.push(Excluded::new(
                row.oid,
                "trigger",
                schema,
                &row.name,
                ExclusionReason::FromParent,
            ));
            continue;
        }
        if row.is_internal {
            converted.excluded.push(Excluded::new(
                row.oid,
                "trigger",
                schema,
                &row.name,
                ExclusionReason::InternalTrigger,
            ));
            continue;
        }

        let function_schema = shared
            .namespaces
            .name(row.function_namespace)
            .with_context(|| {
                format!(
                    "trigger function {} has no namespace entry",
                    row.function_name
                )
            })?;

        // The table or view it is on, its function, what the WHEN clause names, and
        // the columns it names. PostgreSQL refuses to retype such a column, so a
        // type change cascades to the trigger through it.
        let mut depends_on = shared.references(Class::PgTrigger, row.oid);
        dedup_preserving_order(&mut depends_on);

        converted.objects.push((
            row.oid,
            Trigger {
                schema: schema.to_string(),
                table_name: row.table_name.clone(),
                name: row.name.clone(),
                function_schema: function_schema.to_string(),
                function_name: row.function_name.clone(),
                function_args: row.function_args.clone(),
                comment: None,
                depends_on,
                definition: row.definition.clone(),
                state: TriggerState::from_tgenabled(&row.tgenabled)?,
            },
        ));
    }

    // The raw fetch orders by OID; ordering by name is what callers see.
    converted.objects.sort_by(|(_, a), (_, b)| {
        (&a.schema, &a.table_name, &a.name).cmp(&(&b.schema, &b.table_name, &b.name))
    });

    Ok(converted)
}
