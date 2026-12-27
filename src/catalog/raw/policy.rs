//! Raw RLS policy rows and their conversion into logical policies.
//!
//! The fetches keep the OIDs the converter resolves with, plus the outputs of
//! the server-side functions that cannot be computed in Rust: `pg_get_expr` for
//! the USING and WITH CHECK expressions, and the role names `polroles` resolves
//! to. Everything else — schema-name resolution, extension-ownership and
//! system-schema exclusion, dependency derivation, comment attachment — happens
//! in the converter, where the OIDs die.
//!
//! A policy depends on what its expressions name. The columns among those make a
//! cascade precise enough to recreate only the policies reading a changed one.

use anyhow::{Context, Result};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, is_system_schema};
use super::oid_index::OidIndex;
use super::shared::{SharedCatalog, class};
use crate::catalog::DependsOn;
use crate::catalog::id::DbObjectId;
use crate::catalog::policy::{Policy, PolicyCommand};

/// One `pg_policy` row, before names are resolved and OIDs are discarded.
#[derive(Debug, Clone)]
pub struct RawPolicy {
    pub oid: Oid,
    pub name: String,
    /// The table the policy is on. Its OID is what decides extension ownership:
    /// a policy gets no `deptype = 'e'` row of its own, only its table does.
    pub table_oid: Oid,
    pub table_namespace: Oid,
    pub table_name: String,
    /// `pg_policy.polcmd`: '*' all, 'r' select, 'a' insert, 'w' update,
    /// 'd' delete.
    pub command: String,
    /// `pg_policy.polpermissive`: PERMISSIVE when true, RESTRICTIVE when false.
    pub permissive: bool,
    /// The role names `polroles` resolves to; empty means PUBLIC.
    pub roles: Vec<String>,
    /// `pg_get_expr(polqual, polrelid)`.
    pub using_expr: Option<String>,
    /// `pg_get_expr(polwithcheck, polrelid)`.
    pub with_check_expr: Option<String>,
}

/// Everything the policy converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawPolicies {
    pub policies: Vec<RawPolicy>,
}

/// Fetch every policy, unresolved and unfiltered.
pub async fn fetch(conn: &mut PgConnection) -> Result<RawPolicies> {
    info!("Fetching RLS policies...");
    Ok(RawPolicies {
        policies: fetch_policies(&mut *conn).await?,
    })
}

/// Fetch policies and convert them into the logical catalog, with each policy's
/// comment attached through the OID index.
#[allow(dead_code)]
pub async fn load(conn: &mut PgConnection, shared: &SharedCatalog) -> Result<Vec<Policy>> {
    Ok(load_with_exclusions(conn, shared)
        .await?
        .log_and_take_objects("policy"))
}

/// The same load, keeping the named reason for every raw row that did not become
/// a policy.
pub async fn load_with_exclusions(
    conn: &mut PgConnection,
    shared: &SharedCatalog,
) -> Result<Converted<Policy>> {
    let raw = fetch(conn).await?;
    let mut converted = convert(&raw, shared)?;

    // Identity first, then the index, then the OID-addressed state: a comment
    // can only be attached to an object whose identity is already known.
    let index = OidIndex::from_pairs(
        class::PG_POLICY,
        converted
            .objects
            .iter()
            .map(|(oid, policy)| (*oid, policy.id())),
    )?;
    let comments = index.object_comments(&shared.descriptions, class::PG_POLICY);
    for (_, policy) in &mut converted.objects {
        policy.comment = comments.get(&policy.id()).map(|text| text.to_string());
    }

    converted.index = index;

    Ok(converted.map(|(_, policy)| policy))
}

/// Resolve raw policies into logical ones, keeping each policy's OID beside it so
/// OID-addressed state can still be attached before the identities cross the
/// firewall.
///
/// Policies on a system table and policies whose table belongs to an extension
/// are dropped here, each with its named reason.
pub fn convert(raw: &RawPolicies, shared: &SharedCatalog) -> Result<Converted<(Oid, Policy)>> {
    let mut converted: Converted<(Oid, Policy)> = Converted::new();

    for row in &raw.policies {
        let schema = shared
            .namespaces
            .name(row.table_namespace)
            .with_context(|| format!("policy {} has no namespace entry", row.name))?;

        if is_system_schema(schema) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "policy",
                schema,
                &row.name,
                ExclusionReason::SystemSchema,
            ));
            continue;
        }
        // A policy never carries extension membership itself, even when an
        // extension script created it; only its table does.
        if let Some(extension) = shared.extensions.owner_of_relation_subobject(row.table_oid) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "policy",
                schema,
                &row.name,
                ExclusionReason::ExtensionOwned {
                    extension: extension.to_string(),
                },
            ));
            continue;
        }

        converted.objects.push((
            row.oid,
            Policy {
                schema: schema.to_string(),
                table_name: row.table_name.clone(),
                name: row.name.clone(),
                command: command(&row.command),
                permissive: row.permissive,
                roles: row.roles.clone(),
                using_expr: row.using_expr.clone(),
                with_check_expr: row.with_check_expr.clone(),
                comment: None,
                depends_on: vec![DbObjectId::Table {
                    schema: schema.to_string(),
                    name: row.table_name.clone(),
                }],
            },
        ));
    }

    for (oid, policy) in &mut converted.objects {
        policy
            .depends_on
            .extend(shared.references(class::PG_POLICY, *oid));
        // An expression references the same relation once per column it reads.
        dedup_preserving_order(&mut policy.depends_on);
    }

    // The raw fetch orders by OID; ordering by name is what callers see.
    converted.objects.sort_by(|(_, a), (_, b)| {
        (&a.schema, &a.table_name, &a.name).cmp(&(&b.schema, &b.table_name, &b.name))
    });

    Ok(converted)
}

/// The command a `polcmd` char names. An unrecognized char is treated as ALL,
/// the widest reading and the one a policy without a command clause has.
fn command(polcmd: &str) -> PolicyCommand {
    match polcmd {
        "r" => PolicyCommand::Select,
        "a" => PolicyCommand::Insert,
        "w" => PolicyCommand::Update,
        "d" => PolicyCommand::Delete,
        _ => PolicyCommand::All,
    }
}

async fn fetch_policies(conn: &mut PgConnection) -> Result<Vec<RawPolicy>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            p.oid AS "oid!",
            p.polname AS "name!",
            c.oid AS "table_oid!",
            c.relnamespace AS "table_namespace!",
            c.relname AS "table_name!",
            p.polcmd::text AS "command!",
            p.polpermissive AS "permissive!",
            COALESCE(
                ARRAY(
                    SELECT rolname FROM pg_roles
                    WHERE oid = ANY(p.polroles)
                    ORDER BY rolname
                ),
                '{}'::text[]
            ) AS "roles!: Vec<String>",
            pg_catalog.pg_get_expr(p.polqual, p.polrelid) AS "using_expr?",
            pg_catalog.pg_get_expr(p.polwithcheck, p.polrelid) AS "with_check_expr?"
        FROM pg_policy p
        JOIN pg_class c ON p.polrelid = c.oid
        ORDER BY p.oid
        "#
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawPolicy {
            oid: row.oid,
            name: row.name,
            table_oid: row.table_oid,
            table_namespace: row.table_namespace,
            table_name: row.table_name,
            command: row.command,
            permissive: row.permissive,
            roles: row.roles,
            using_expr: row.using_expr,
            with_check_expr: row.with_check_expr,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_every_polcmd_char_names_a_command() {
        assert_eq!(command("*"), PolicyCommand::All);
        assert_eq!(command("r"), PolicyCommand::Select);
        assert_eq!(command("a"), PolicyCommand::Insert);
        assert_eq!(command("w"), PolicyCommand::Update);
        assert_eq!(command("d"), PolicyCommand::Delete);
    }
}
