//! Raw enum/composite/range type rows and their conversion into logical custom
//! types.
//!
//! The fetches keep the OIDs and attnums the converter resolves with, plus the
//! one server-side-function output that cannot be computed in Rust:
//! `format_type` for a composite attribute's rendered type.

use crate::catalog::dependency::Dependency;
use crate::catalog::target::SubObject;
use anyhow::{Context, Result, bail};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use std::collections::BTreeMap;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, FIRST_USER_OID, is_system_schema};
use super::oid_index::OidIndex;
use super::shared::{Class, SharedCatalog};
use crate::catalog::collation::CollationRef;
use crate::catalog::custom_type::{
    CompositeAttribute, CustomType, EnumValue, RangeDefinition, TypeKind,
};
use crate::catalog::id::DbObjectId;
use crate::render::quote_ident;

/// One `pg_type` row of `typtype` enum, composite or range, before names are
/// resolved and OIDs are discarded.
#[derive(Debug, Clone)]
pub struct RawCustomType {
    pub oid: Oid,
    pub namespace: Oid,
    pub name: String,
    /// `pg_type.typtype`: 'e' enum, 'c' composite, 'r' range.
    pub typtype: String,
    /// `typrelid`, the `pg_class` entry backing a composite type, and `None` for
    /// every other kind. Attribute comments are addressed under this OID, not
    /// under the type's.
    pub relation_oid: Option<Oid>,
    /// The `pg_range` row of a range type.
    pub range: Option<RawRange>,
}

/// An object as its namespace and name, unresolved.
pub type RawName = (Oid, String);

/// One `pg_range` row.
#[derive(Debug, Clone)]
pub struct RawRange {
    /// `format_type(rngsubtype, NULL)`.
    pub subtype: String,
    /// The operator class, unless it is a default one.
    pub operator_class: Option<RawName>,
    /// The collation, unless it is the subtype's own.
    pub collation: Option<RawName>,
    pub canonical: Option<RawName>,
    pub difference: Option<RawName>,
    pub multirange: Option<RawName>,
}

/// One `pg_enum` label of an enum type.
#[derive(Debug, Clone)]
pub struct RawEnumValue {
    pub type_oid: Oid,
    pub name: String,
    pub sort_order: f32,
}

/// One attribute of a composite type.
#[derive(Debug, Clone)]
pub struct RawCompositeAttribute {
    pub type_oid: Oid,
    pub attnum: i32,
    pub name: String,
    /// `atttypid`, unresolved: an array's own OID, not its element type's.
    pub attribute_type_oid: Oid,
    /// `format_type(atttypid, atttypmod)` — carries type modifiers and array
    /// brackets, which no Rust-side reconstruction can recover.
    pub formatted_type: String,
    /// `attcollation` and the attribute type's own `typcollation`, unresolved.
    /// A collation equal to the type's default is the absence of a choice, and
    /// comparing the OIDs is what tells the two apart — a user collation that
    /// happens to be named "default" is still a choice.
    pub attcollation: Oid,
    pub type_collation: Oid,
    /// `attcollation`'s namespace and name, unresolved.
    pub collation_namespace: Option<Oid>,
    pub collation_name: Option<String>,
}

/// Everything the custom-type converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawCustomTypes {
    pub types: Vec<RawCustomType>,
    pub enum_values: Vec<RawEnumValue>,
    pub composite_attributes: Vec<RawCompositeAttribute>,
}

/// A converted type, still beside the OIDs the comment pass addresses it by.
#[derive(Debug, Clone)]
pub struct ConvertedCustomType {
    pub oid: Oid,
    /// The composite type's backing `pg_class` entry, which its attribute
    /// comments are keyed by.
    pub relation_oid: Option<Oid>,
    pub custom_type: CustomType,
    /// The attnum of each attribute of `custom_type`, positionally aligned.
    /// Attribute comments are addressed by attnum in `pg_description` but by
    /// name in the logical world; this is the correspondence, and it does not
    /// outlive the conversion.
    pub attribute_attnums: Vec<i32>,
}

/// Fetch every enum, composite and range type with their labels and attributes,
/// unresolved, from [`FIRST_USER_OID`] on.
pub async fn fetch(conn: &mut PgConnection) -> Result<RawCustomTypes> {
    info!("Fetching types...");
    let types = fetch_types(&mut *conn).await?;
    info!("Fetching enum values...");
    let enum_values = fetch_enum_values(&mut *conn).await?;
    info!("Fetching composite type attributes...");
    let composite_attributes = fetch_composite_attributes(&mut *conn).await?;

    Ok(RawCustomTypes {
        types,
        enum_values,
        composite_attributes,
    })
}

/// Fetch types and convert them into the logical catalog, with the type's own
/// comment and its composite attributes' comments attached through the OID
/// index.
pub async fn load(conn: &mut PgConnection, shared: &SharedCatalog) -> Result<Vec<CustomType>> {
    Ok(load_with_exclusions(conn, shared)
        .await?
        .log_and_take_objects("type"))
}

/// The same load, keeping the named reason for every raw row that did not
/// become a type.
pub async fn load_with_exclusions(
    conn: &mut PgConnection,
    shared: &SharedCatalog,
) -> Result<Converted<CustomType>> {
    let raw = fetch(conn).await?;
    let mut converted = convert(&raw, shared)?;

    // Identity first, then the index, then the OID-addressed state: a comment
    // can only be attached to an object whose identity is already known. A
    // composite type is indexed under both its OIDs, because `pg_description`
    // keys the type's own comment by `pg_type` and its attributes' comments by
    // the backing `pg_class` entry.
    let mut index = OidIndex::new();
    for entry in &converted.objects {
        let id = entry.custom_type.id();
        index.insert(Class::PgType, entry.oid, id.clone())?;
        if let Some(relation_oid) = entry.relation_oid {
            index.insert(Class::PgClass, relation_oid, id)?;
        }
    }

    let type_comments = index.object_comments(&shared.descriptions, Class::PgType);
    let attribute_comments = index.subobject_comments(&shared.descriptions, Class::PgClass);

    for entry in &mut converted.objects {
        let id = entry.custom_type.id();
        entry.custom_type.comment = type_comments.get(&id).map(|text| text.to_string());

        if let Some(by_attnum) = attribute_comments.get(&id) {
            for (attribute, attnum) in entry
                .custom_type
                .composite_attributes
                .iter_mut()
                .zip(&entry.attribute_attnums)
            {
                attribute.comment = by_attnum.get(attnum).map(|text| text.to_string());
            }
        }
    }

    converted.index = index;

    Ok(converted.map(|entry| entry.custom_type))
}

/// Resolve raw types into logical ones, keeping each type's OIDs (and its
/// attributes' attnums) beside it so OID-addressed state can still be attached
/// before the identities cross the firewall.
///
/// Types in a system schema and types owned by an extension are dropped here,
/// each recorded with its named reason, along with the labels and attributes
/// belonging to them.
pub fn convert(
    raw: &RawCustomTypes,
    shared: &SharedCatalog,
) -> Result<Converted<ConvertedCustomType>> {
    let namespaces = &shared.namespaces;

    // The types that survive filtering, by OID, so every label and attribute row
    // can be routed to its type (or dropped with it).
    let mut kept: BTreeMap<u32, usize> = BTreeMap::new();
    let mut converted: Converted<ConvertedCustomType> = Converted::new();

    for row in &raw.types {
        let schema = namespaces
            .name(row.namespace)
            .with_context(|| format!("type {} has no namespace entry", row.name))?;

        if is_system_schema(schema) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "type",
                schema,
                &row.name,
                ExclusionReason::SystemSchema,
            ));
            continue;
        }
        if let Some(extension) = shared.extensions.owner(Class::PgType, row.oid) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "type",
                schema,
                &row.name,
                ExclusionReason::ExtensionOwned {
                    extension: extension.to_string(),
                },
            ));
            continue;
        }

        let mut depends_on = vec![Dependency::on(DbObjectId::Schema {
            name: schema.to_string(),
        })];
        let kind = match (row.typtype.as_str(), &row.range) {
            ("e", _) => TypeKind::Enum,
            ("c", _) => TypeKind::Composite,
            ("r", Some(range)) => {
                // The subtype, collation and functions, and the extension an
                // operator class comes from.
                depends_on.extend(shared.references(Class::PgType, row.oid));
                TypeKind::Range(convert_range(range, row, shared)?)
            }
            (other, _) => bail!("type {schema}.{} has unexpected kind {other}", row.name),
        };

        kept.insert(row.oid.0, converted.objects.len());
        converted.objects.push(ConvertedCustomType {
            oid: row.oid,
            relation_oid: row.relation_oid,
            custom_type: CustomType {
                schema: schema.to_string(),
                name: row.name.clone(),
                kind,
                enum_values: Vec::new(),
                composite_attributes: Vec::new(),
                comment: None,
                depends_on,
            },
            attribute_attnums: Vec::new(),
        });
    }

    // `enumsortorder` is where an enum's label order lives physically, and this is
    // where it dies: the labels are ordered by it once, here, and the logical type
    // carries only the resulting sequence. Two databases that reached the same
    // label order by different routes (`ADD VALUE BEFORE` allocates fractional
    // sort orders) must compare equal.
    let mut enum_values: Vec<&RawEnumValue> = raw.enum_values.iter().collect();
    enum_values.sort_by(|a, b| {
        a.sort_order
            .partial_cmp(&b.sort_order)
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    for row in enum_values {
        let Some(&idx) = kept.get(&row.type_oid.0) else {
            continue;
        };
        converted.objects[idx]
            .custom_type
            .enum_values
            .push(EnumValue {
                name: row.name.clone(),
            });
    }

    for row in &raw.composite_attributes {
        let Some(&idx) = kept.get(&row.type_oid.0) else {
            continue;
        };
        let entry = &mut converted.objects[idx];
        let resolved = shared.resolve_type(row.attribute_type_oid);
        let part = SubObject::Column {
            name: row.name.clone(),
        };

        // An extension-provided type is depended on through its extension, and a
        // relation's row type through the relation.
        if let Some(dep) = resolved.as_ref().and_then(|attr| attr.dependency()) {
            let dependency = Dependency::on(dep).of_part(part.clone());
            entry.custom_type.depends_on.push(dependency);
        }

        // Only a collation that differs from the attribute type's own is a
        // choice the attribute made; `text` inheriting the database default is
        // not.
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
        // A user-defined collation must exist before the composite type that
        // uses it; the collations PostgreSQL ships are not managed objects.
        if let Some(collation) = &collation
            && !is_system_schema(&collation.schema)
        {
            let dependency = Dependency::on(collation.id()).of_part(part);
            entry.custom_type.depends_on.push(dependency);
        }

        entry
            .custom_type
            .composite_attributes
            .push(CompositeAttribute {
                name: row.name.clone(),
                type_name: row.formatted_type.clone(),
                collation,
                comment: None,
            });
        entry.attribute_attnums.push(row.attnum);
    }

    for entry in &mut converted.objects {
        // A range can be built on one thing twice.
        dedup_preserving_order(&mut entry.custom_type.depends_on);
    }

    // The raw fetches order by OID; ordering by name is what callers see.
    converted.objects.sort_by(|a, b| {
        (&a.custom_type.schema, &a.custom_type.name)
            .cmp(&(&b.custom_type.schema, &b.custom_type.name))
    });

    Ok(converted)
}

fn convert_range(
    range: &RawRange,
    row: &RawCustomType,
    shared: &SharedCatalog,
) -> Result<RangeDefinition> {
    let schema_of = |(namespace, name): &RawName| {
        let schema = shared.namespaces.name(*namespace);
        schema.with_context(|| format!("{name} has no namespace entry"))
    };
    let qualified = |raw: &Option<RawName>| -> Result<Option<String>> {
        let Some(raw) = raw else { return Ok(None) };
        let schema = quote_ident(schema_of(raw)?);
        Ok(Some(format!("{schema}.{}", quote_ident(&raw.1))))
    };
    let collation = match &range.collation {
        Some(raw) => Some(CollationRef {
            schema: schema_of(raw)?.to_string(),
            name: raw.1.clone(),
        }),
        None => None,
    };
    let default_multirange = (row.namespace, default_multirange_name(&row.name));
    Ok(RangeDefinition {
        subtype: range.subtype.clone(),
        operator_class: qualified(&range.operator_class)?,
        collation,
        canonical: qualified(&range.canonical)?,
        difference: qualified(&range.difference)?,
        multirange_name: qualified(
            &range
                .multirange
                .clone()
                .filter(|name| *name != default_multirange),
        )?,
    })
}

/// The name PostgreSQL gives a range's multirange type unless told otherwise:
/// `dayrange` gets `daymultirange`, and `span` gets `span_multirange`.
fn default_multirange_name(range: &str) -> String {
    /// `NAMEDATALEN - 1`, the most bytes a name can have.
    const MAX_LENGTH: usize = 63;
    fn clip(name: &str, length: usize) -> &str {
        &name[..name.floor_char_boundary(length)]
    }

    let name = match range.find("range") {
        Some(at) => format!("{}multi{}", &range[..at], &range[at..]),
        None => {
            let suffix = "_multirange";
            format!("{}{suffix}", clip(range, MAX_LENGTH - suffix.len()))
        }
    };
    clip(&name, MAX_LENGTH).to_string()
}

async fn fetch_types(conn: &mut PgConnection) -> Result<Vec<RawCustomType>> {
    // A relation's row type is not a type pgmt manages — it exists because the
    // relation does, and is created and dropped with it. Every relkind but 'c'
    // is such a relation: 'c' is the backing entry a standalone composite type
    // owns, which is the one case where the `pg_type` row is the real object.
    //
    // `sqlx::query!` needs a string literal, so the rule cannot be interpolated
    // from one place: the identity snapshot's `type` branch (`raw::snapshot`)
    // spells the same NOT EXISTS test, and the two must be changed together or
    // the snapshot starts reporting types the catalog does not.
    let rows = sqlx::query!(
        r#"
        SELECT
            t.oid AS "oid!",
            t.typnamespace AS "namespace!",
            t.typname AS "name!",
            t.typtype::text AS "typtype!",
            NULLIF(t.typrelid, 0::oid) AS "relation_oid?",
            pg_catalog.format_type(r.rngsubtype, NULL) AS "range_subtype?",
            opc.opcnamespace AS "opclass_namespace?",
            opc.opcname AS "opclass_name?",
            coll.collnamespace AS "collation_namespace?",
            coll.collname AS "collation_name?",
            canonical.pronamespace AS "canonical_namespace?",
            canonical.proname AS "canonical_name?",
            difference.pronamespace AS "difference_namespace?",
            difference.proname AS "difference_name?",
            multirange.typnamespace AS "multirange_namespace?",
            multirange.typname AS "multirange_name?"
        FROM pg_type t
        LEFT JOIN pg_range r ON r.rngtypid = t.oid
        LEFT JOIN pg_type subtype ON subtype.oid = r.rngsubtype
        LEFT JOIN pg_opclass opc ON opc.oid = r.rngsubopc AND NOT opc.opcdefault
        LEFT JOIN pg_collation coll
          ON coll.oid = r.rngcollation AND r.rngcollation != subtype.typcollation
        LEFT JOIN pg_proc canonical ON canonical.oid = r.rngcanonical
        LEFT JOIN pg_proc difference ON difference.oid = r.rngsubdiff
        -- PostgreSQL 13 has no rngmultitypid, and to_jsonb reads that as NULL.
        LEFT JOIN pg_type multirange
          ON multirange.oid = (to_jsonb(r)->>'rngmultitypid')::oid
        WHERE t.typtype IN ('e', 'c', 'r')
          AND t.oid >= $1
          AND NOT EXISTS (
            SELECT 1 FROM pg_class c
            WHERE c.reltype = t.oid
              AND c.relkind != 'c'
          )
        ORDER BY t.oid
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawCustomType {
            oid: row.oid,
            namespace: row.namespace,
            name: row.name,
            typtype: row.typtype,
            relation_oid: row.relation_oid,
            range: row.range_subtype.map(|subtype| RawRange {
                subtype,
                operator_class: row.opclass_namespace.zip(row.opclass_name),
                collation: row.collation_namespace.zip(row.collation_name),
                canonical: row.canonical_namespace.zip(row.canonical_name),
                difference: row.difference_namespace.zip(row.difference_name),
                multirange: row.multirange_namespace.zip(row.multirange_name),
            }),
        })
        .collect())
}

async fn fetch_enum_values(conn: &mut PgConnection) -> Result<Vec<RawEnumValue>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            e.enumtypid AS "type_oid!",
            e.enumlabel AS "name!",
            e.enumsortorder AS "sort_order!"
        FROM pg_enum e
        WHERE e.enumtypid >= $1
        ORDER BY e.enumtypid, e.enumsortorder
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawEnumValue {
            type_oid: row.type_oid,
            name: row.name,
            sort_order: row.sort_order,
        })
        .collect())
}

async fn fetch_composite_attributes(conn: &mut PgConnection) -> Result<Vec<RawCompositeAttribute>> {
    let rows = sqlx::query!(
        r#"
        SELECT
            t.oid AS "type_oid!",
            a.attnum AS "attnum!",
            a.attname AS "name!",
            a.atttypid AS "attribute_type_oid!",
            pg_catalog.format_type(a.atttypid, a.atttypmod) AS "formatted_type!",
            a.attcollation AS "attcollation!",
            attr_t.typcollation AS "type_collation!",
            coll.collnamespace AS "collation_namespace?",
            coll.collname AS "collation_name?"
        FROM pg_type t
        JOIN pg_class c ON t.typrelid = c.oid
        JOIN pg_attribute a ON a.attrelid = c.oid
        JOIN pg_type attr_t ON attr_t.oid = a.atttypid
        LEFT JOIN pg_collation coll ON coll.oid = a.attcollation AND a.attcollation != 0
        WHERE t.typtype = 'c'
          AND t.oid >= $1
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY t.oid, a.attnum
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawCompositeAttribute {
            type_oid: row.type_oid,
            attnum: row.attnum as i32,
            name: row.name,
            attribute_type_oid: row.attribute_type_oid,
            formatted_type: row.formatted_type,
            attcollation: row.attcollation,
            type_collation: row.type_collation,
            collation_namespace: row.collation_namespace,
            collation_name: row.collation_name,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::default_multirange_name;

    #[test]
    fn test_default_multirange_name() {
        assert_eq!(default_multirange_name("span"), "span_multirange");
        assert_eq!(default_multirange_name("dayrange"), "daymultirange");
        assert_eq!(
            default_multirange_name("range_of_days"),
            "multirange_of_days"
        );
        // Clipped to the length PostgreSQL allows, without splitting a character.
        let long = "é".repeat(31);
        assert_eq!(
            default_multirange_name(&long),
            format!("{}_multirange", "é".repeat(26))
        );
    }
}
