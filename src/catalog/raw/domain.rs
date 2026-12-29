//! Raw domain rows and their conversion into logical domains.
//!
//! The fetches keep the OIDs the converter resolves with, plus the outputs of
//! the server-side functions that cannot be computed in Rust: `format_type` for
//! the rendered base type, `pg_get_expr` for the default, and
//! `pg_get_constraintdef` for each CHECK constraint.

use anyhow::{Context, Result};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use std::collections::BTreeMap;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, is_system_schema};
use super::oid_index::OidIndex;
use super::shared::{Class, SharedCatalog};
use crate::catalog::collation::CollationRef;
use crate::catalog::domain::{Domain, DomainCheckConstraint};
use crate::catalog::id::DbObjectId;
use crate::catalog::target::AttrTarget;

/// One `pg_type` row of `typtype = 'd'`, before names are resolved and OIDs are
/// discarded.
#[derive(Debug, Clone)]
pub struct RawDomain {
    pub oid: Oid,
    pub namespace: Oid,
    pub name: String,
    /// `format_type(typbasetype, typtypmod)` — carries type modifiers and array
    /// brackets, which no Rust-side reconstruction can recover.
    pub base_type: String,
    /// `typbasetype`, unresolved: an array's own OID, not its element type's.
    pub base_type_oid: Oid,
    pub not_null: bool,
    /// `pg_get_expr` of `typdefaultbin`.
    pub default: Option<String>,
    /// `typcollation`'s namespace and name, unresolved. A domain over a
    /// collatable type always has one; which of them is a meaningful override
    /// is the converter's call.
    pub collation_namespace: Option<Oid>,
    pub collation_name: Option<String>,
    /// The constraint behind `not_null`, which PostgreSQL has from version 17 on.
    pub not_null_oid: Option<Oid>,
}

/// One CHECK constraint on a domain, already rendered by
/// `pg_get_constraintdef`.
#[derive(Debug, Clone)]
pub struct RawDomainCheckConstraint {
    pub oid: Oid,
    pub domain_oid: Oid,
    pub name: String,
    pub expression: String,
}

/// Everything the domain converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawDomains {
    pub domains: Vec<RawDomain>,
    pub check_constraints: Vec<RawDomainCheckConstraint>,
}

/// Fetch every domain and domain CHECK constraint in the database, unresolved
/// and unfiltered.
pub async fn fetch(conn: &mut PgConnection) -> Result<RawDomains> {
    info!("Fetching domains...");
    let domains = fetch_domains(&mut *conn).await?;
    info!("Fetching domain constraints...");
    let check_constraints = fetch_check_constraints(&mut *conn).await?;

    Ok(RawDomains {
        domains,
        check_constraints,
    })
}

/// Fetch domains and convert them into the logical catalog, with comments
/// attached through the OID index.
pub async fn load(conn: &mut PgConnection, shared: &SharedCatalog) -> Result<Vec<Domain>> {
    Ok(load_with_exclusions(conn, shared)
        .await?
        .log_and_take_objects("domain"))
}

/// The same load, keeping the named reason for every raw row that did not
/// become a domain.
pub async fn load_with_exclusions(
    conn: &mut PgConnection,
    shared: &SharedCatalog,
) -> Result<Converted<Domain>> {
    let raw = fetch(conn).await?;
    let mut converted = convert(&raw, shared)?;

    // Identity first, then the index, then the OID-addressed state: a comment
    // can only be attached to an object whose identity is already known.
    let mut index = OidIndex::from_pairs(
        Class::PgType,
        converted
            .objects
            .iter()
            .map(|(oid, domain)| (*oid, domain.id())),
    )?;
    let comments = index.object_comments(&shared.descriptions, Class::PgType);
    for (_, domain) in &mut converted.objects {
        domain.comment = comments.get(&domain.id()).map(|text| text.to_string());
    }

    let checks = raw.check_constraints.iter().map(|c| (c.domain_oid, c.oid));
    let not_null = raw.domains.iter();
    let not_null = not_null.filter_map(|d| Some((d.oid, d.not_null_oid?)));
    for (domain, constraint) in checks.chain(not_null) {
        if let Some(id) = index.get(Class::PgType, domain).cloned() {
            index.insert(Class::PgConstraint, constraint, id)?;
        }
    }
    converted.index = index;

    Ok(converted.map(|(_, domain)| domain))
}

/// Resolve raw domains into logical ones, keeping each domain's OID beside it so
/// OID-addressed state can still be attached before the identities cross the
/// firewall.
///
/// Domains in a system schema and domains owned by an extension are dropped
/// here, each recorded with its named reason, along with the CHECK constraints
/// belonging to them.
pub fn convert(raw: &RawDomains, shared: &SharedCatalog) -> Result<Converted<(Oid, Domain)>> {
    let namespaces = &shared.namespaces;
    let constraints = check_constraints_by_domain(raw, shared);
    let mut converted: Converted<(Oid, Domain)> = Converted::new();

    for row in &raw.domains {
        let schema = namespaces
            .name(row.namespace)
            .with_context(|| format!("domain {} has no namespace entry", row.name))?;

        if is_system_schema(schema) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "domain",
                schema,
                &row.name,
                ExclusionReason::SystemSchema,
            ));
            continue;
        }
        if let Some(extension) = shared.extensions.owner(Class::PgType, row.oid) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "domain",
                schema,
                &row.name,
                ExclusionReason::ExtensionOwned {
                    extension: extension.to_string(),
                },
            ));
            continue;
        }

        let mut type_depends_on: Vec<AttrTarget> = Vec::new();
        // The base type: an extension-provided type is depended on through its
        // extension, a user-defined one directly.
        if let Some(dep) = shared
            .resolve_type(row.base_type_oid)
            .and_then(|base| base.dependency())
        {
            type_depends_on.push(dep.into());
        }

        // Every domain over a collatable type carries a collation, but the
        // database-wide `pg_catalog."default"` is the absence of a choice and
        // renders nothing.
        let collation = row
            .collation_namespace
            .zip(row.collation_name.as_ref())
            .and_then(|(namespace, name)| {
                let collation_schema = namespaces.name(namespace)?;
                (!(collation_schema == "pg_catalog" && name == "default")).then(|| CollationRef {
                    schema: collation_schema.to_string(),
                    name: name.clone(),
                })
            });
        // A user-defined collation must exist before the domain that uses it;
        // the collations PostgreSQL ships are not managed objects.
        if let Some(collation) = &collation
            && !is_system_schema(&collation.schema)
        {
            type_depends_on.push(collation.id().into());
        }

        let domain_id = DbObjectId::Domain {
            schema: schema.to_string(),
            name: row.name.clone(),
        };
        // PostgreSQL records what the DEFAULT names under the domain, together
        // with its base type and collation.
        let mut default_depends_on = shared.references(Class::PgType, row.oid);
        default_depends_on.retain(|dep| dep.object != domain_id && !type_depends_on.contains(dep));
        let check_constraints = constraints.get(&row.oid.0).cloned().unwrap_or_default();

        let mut depends_on: Vec<AttrTarget> = vec![AttrTarget::object(DbObjectId::Schema {
            name: schema.to_string(),
        })];
        depends_on.extend(type_depends_on.iter().cloned());
        for check in &check_constraints {
            depends_on.extend(check.depends_on.iter().cloned());
        }
        depends_on.extend(default_depends_on.iter().cloned());
        depends_on.retain(|dep| dep.object != domain_id);
        dedup_preserving_order(&mut depends_on);

        converted.objects.push((
            row.oid,
            Domain {
                schema: schema.to_string(),
                name: row.name.clone(),
                base_type: row.base_type.clone(),
                not_null: row.not_null,
                default: row.default.clone(),
                collation,
                check_constraints,
                comment: None,
                depends_on,
                type_depends_on,
                default_depends_on,
            },
        ));
    }

    // The raw fetch orders by OID; ordering by name is what callers see.
    converted
        .objects
        .sort_by(|(_, a), (_, b)| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));

    Ok(converted)
}

/// The CHECK constraints of each domain, in constraint-name order, keyed by the
/// domain's OID.
fn check_constraints_by_domain(
    raw: &RawDomains,
    shared: &SharedCatalog,
) -> BTreeMap<u32, Vec<DomainCheckConstraint>> {
    let mut by_domain: BTreeMap<u32, Vec<DomainCheckConstraint>> = BTreeMap::new();
    for row in &raw.check_constraints {
        by_domain
            .entry(row.domain_oid.0)
            .or_default()
            .push(DomainCheckConstraint {
                name: row.name.clone(),
                expression: row.expression.clone(),
                depends_on: shared.references(Class::PgConstraint, row.oid),
            });
    }
    by_domain
}

async fn fetch_domains(conn: &mut PgConnection) -> Result<Vec<RawDomain>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            t.oid AS "oid!",
            t.typnamespace AS "namespace!",
            t.typname AS "name!",
            pg_catalog.format_type(t.typbasetype, t.typtypmod) AS "base_type!",
            t.typbasetype AS "base_type_oid!",
            t.typnotnull AS "not_null!",
            pg_catalog.pg_get_expr(t.typdefaultbin, 0) AS "default?",
            coll.collnamespace AS "collation_namespace?",
            coll.collname AS "collation_name?",
            nn.oid AS "not_null_oid?"
        FROM pg_type t
        LEFT JOIN pg_constraint nn ON nn.contypid = t.oid AND nn.contype = 'n'
        LEFT JOIN pg_collation coll ON coll.oid = t.typcollation AND t.typcollation != 0
        WHERE t.typtype = 'd'
        ORDER BY t.oid
        "#
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawDomain {
            oid: row.oid,
            namespace: row.namespace,
            name: row.name,
            base_type: row.base_type,
            base_type_oid: row.base_type_oid,
            not_null: row.not_null,
            default: row.default,
            collation_namespace: row.collation_namespace,
            collation_name: row.collation_name,
            not_null_oid: row.not_null_oid,
        })
        .collect())
}

async fn fetch_check_constraints(conn: &mut PgConnection) -> Result<Vec<RawDomainCheckConstraint>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            con.oid AS "oid!",
            con.contypid AS "domain_oid!",
            con.conname AS "name!",
            pg_catalog.pg_get_constraintdef(con.oid, true) AS "expression!"
        FROM pg_constraint con
        WHERE con.contype = 'c'
          AND con.contypid != 0
        ORDER BY con.contypid, con.conname
        "#
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawDomainCheckConstraint {
            oid: row.oid,
            domain_oid: row.domain_oid,
            name: row.name,
            expression: row.expression,
        })
        .collect())
}
