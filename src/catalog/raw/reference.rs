//! What each object's definition references, read once for every kind.
//!
//! PostgreSQL records what a definition names as `pg_depend` rows: a view calling
//! a function, a CHECK using an operator, a DEFAULT casting through an enum. The
//! rows look the same whichever kind of object they come from, so one query reads
//! them all and one function turns a row into a dependency. A converter asks for
//! an object's references by the catalog table and OID they are recorded under;
//! it has no query of its own, so it can't miss a kind of referent that another
//! converter handles.
//!
//! What an object belongs to, such as an index's table, is recorded the same way
//! and read here too, so a converter doesn't have to know that a trigger can also
//! be on a view.
//!
//! `pg_depend` isn't the whole answer for every kind. A converter adds the edges
//! PostgreSQL doesn't record and leaves out the ones pgmt has no use for.

use anyhow::Result;
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use std::collections::BTreeMap;
use tracing::info;

use super::exclusion::is_system_schema;
use super::shared::{Class, SharedCatalog};
use crate::catalog::dependency::{Dependency, Hold};
use crate::catalog::id::DbObjectId;
use crate::catalog::target::AttrTarget;
use crate::catalog::utils::relation_id;

/// One `pg_depend` edge from an object to something its definition names or that
/// it belongs to.
///
/// The names are the parts of a referent's identity only its own catalog table
/// can give; each group is `None` for an edge to any other catalog.
#[derive(Debug, Clone)]
pub struct RawReference {
    /// The attnum of the column the edge comes from, or 0 for the object itself.
    pub source_column: i32,
    pub hold: Hold,
    /// The catalog table the reference addresses, or `None` for one that holds
    /// nothing a definition is ordered by.
    pub ref_class: Option<Class>,
    pub ref_oid: Oid,

    /// Referenced relation (`pg_class`).
    pub relation_kind: Option<String>,
    pub relation_namespace: Option<Oid>,
    pub relation_name: Option<String>,
    /// The referenced column, when the edge addresses one (`refobjsubid > 0`).
    pub relation_column: Option<String>,
    /// Referenced table constraint (`pg_constraint`), or the one the referenced
    /// relation is the index of.
    pub constraint_namespace: Option<Oid>,
    pub constraint_table: Option<String>,
    pub constraint_name: Option<String>,

    /// Referenced routine (`pg_proc`).
    pub routine_kind: Option<String>,
    pub routine_namespace: Option<Oid>,
    pub routine_name: Option<String>,
    pub routine_args: Option<String>,

    /// Referenced operator (`pg_operator`). The operand types are already
    /// rendered by `format_type`; `None` stands for an absent operand.
    pub operator_namespace: Option<Oid>,
    pub operator_name: Option<String>,
    pub operator_left_type: Option<String>,
    pub operator_right_type: Option<String>,

    /// Referenced collation (`pg_collation`).
    pub collation_namespace: Option<Oid>,
    pub collation_name: Option<String>,
}

/// Every object's references, by the catalog table and OID they are recorded
/// under.
///
/// Two of those tables have no object of their own, so their rows are filed under
/// the relation they belong to: a rewrite rule's (`pg_rewrite`) under its view,
/// and a column default's (`pg_attrdef`) under its table, with the column in
/// [`RawReference::source_column`].
#[derive(Debug, Clone, Default)]
pub struct References {
    by_source: BTreeMap<(Class, u32), Vec<RawReference>>,
}

impl References {
    fn of(&self, class: Class, oid: Oid) -> &[RawReference] {
        self.by_source
            .get(&(class, oid.0))
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
}

impl SharedCatalog {
    /// What the object's definition depends on, including what each of its
    /// columns does. Repeats are left in: one referent is recorded once per
    /// column of it that is read.
    pub fn references(&self, class: Class, oid: Oid) -> Vec<Dependency> {
        self.references
            .of(class, oid)
            .iter()
            .flat_map(|reference| reference.dependencies(self))
            .collect()
    }

    /// What one column's definition depends on.
    pub fn column_references(&self, class: Class, oid: Oid, attnum: i32) -> Vec<Dependency> {
        self.references
            .of(class, oid)
            .iter()
            .filter(|reference| reference.source_column == attnum)
            .flat_map(|reference| reference.dependencies(self))
            .collect()
    }
}

impl RawReference {
    /// The dependencies this edge creates.
    fn dependencies(&self, shared: &SharedCatalog) -> impl Iterator<Item = Dependency> {
        let hold = self.hold;
        let referents = self.referents(shared).into_iter();
        referents.map(move |on| Dependency {
            part: None,
            on,
            hold,
        })
    }

    /// What this edge is to: the column and its relation for an edge to a
    /// column, one object for any other edge, and nothing for a
    /// referent pgmt doesn't manage (a built-in, an operator class).
    ///
    /// An extension-provided referent (pg_trgm's `gin_trgm_ops`, citext) resolves
    /// to the extension: the object is filtered from the catalog, so the
    /// dependent must depend on what creates it.
    fn referents(&self, shared: &SharedCatalog) -> Vec<AttrTarget> {
        let Some(ref_class) = self.ref_class else {
            return Vec::new();
        };
        if let Some(extension) = shared.extensions.owner(ref_class, self.ref_oid) {
            return vec![AttrTarget::object(DbObjectId::Extension {
                name: extension.to_string(),
            })];
        }

        // A range's constructor is the range as far as a user of it goes.
        if let Some(owner) = shared.types.owner_of(ref_class, self.ref_oid) {
            return type_dependency(shared, owner);
        }

        let object = match ref_class {
            Class::PgClass => return self.relation(shared),
            // The shared type map is what classifies a type reference: a
            // reference to an array resolves to its element type, and a domain
            // is a domain rather than a type.
            Class::PgType => return type_dependency(shared, self.ref_oid),
            Class::PgProc => self.routine(shared),
            Class::PgOperator => self.operator(shared),
            Class::PgCollation => self.collation(shared),
            Class::PgConstraint => self.constraint(shared),
            // A definition doesn't refer to these, or, for an operator class, only
            // to a built-in or an extension's.
            Class::PgAttrdef
            | Class::PgCast
            | Class::PgExtension
            | Class::PgNamespace
            | Class::PgOpclass
            | Class::PgPolicy
            | Class::PgRewrite
            | Class::PgTrigger => None,
        };
        object.map(AttrTarget::object).into_iter().collect()
    }

    fn relation(&self, shared: &SharedCatalog) -> Vec<AttrTarget> {
        let (Some(schema), Some(name), Some(relkind)) = (
            user_schema(shared, self.relation_namespace),
            self.relation_name.clone(),
            self.relation_kind.as_deref(),
        ) else {
            return Vec::new();
        };
        if matches!(relkind, "i" | "I") {
            let index = DbObjectId::Index { schema, name };
            return vec![AttrTarget::object(self.constraint(shared).unwrap_or(index))];
        }
        let Some(relation) = relation_id(relkind, schema, name) else {
            return Vec::new();
        };

        // The column is what a DROP COLUMN or a type change cascades through;
        // the relation is what orders the two objects. A composite type has
        // attributes in place of columns.
        let column = self
            .relation_column
            .as_ref()
            .map(|column| AttrTarget::column(relation.clone(), column));
        column
            .into_iter()
            .chain([AttrTarget::object(relation)])
            .collect()
    }

    fn constraint(&self, shared: &SharedCatalog) -> Option<DbObjectId> {
        Some(DbObjectId::Constraint {
            schema: user_schema(shared, self.constraint_namespace)?,
            table: self.constraint_table.clone()?,
            name: self.constraint_name.clone()?,
        })
    }

    fn routine(&self, shared: &SharedCatalog) -> Option<DbObjectId> {
        let schema = user_schema(shared, self.routine_namespace)?;
        let name = self.routine_name.clone()?;
        let arguments = self.routine_args.clone().unwrap_or_default();
        Some(match self.routine_kind.as_deref() {
            Some("a") => DbObjectId::Aggregate {
                schema,
                name,
                arguments,
            },
            Some("p") => DbObjectId::Procedure {
                schema,
                name,
                arguments,
            },
            _ => DbObjectId::Function {
                schema,
                name,
                arguments,
            },
        })
    }

    fn operator(&self, shared: &SharedCatalog) -> Option<DbObjectId> {
        Some(DbObjectId::Operator {
            schema: user_schema(shared, self.operator_namespace)?,
            name: self.operator_name.clone()?,
            arguments: format!(
                "{}, {}",
                self.operator_left_type.as_deref().unwrap_or("NONE"),
                self.operator_right_type.as_deref().unwrap_or("NONE")
            ),
        })
    }

    fn collation(&self, shared: &SharedCatalog) -> Option<DbObjectId> {
        Some(DbObjectId::Collation {
            schema: user_schema(shared, self.collation_namespace)?,
            name: self.collation_name.clone()?,
        })
    }
}

fn type_dependency(shared: &SharedCatalog, oid: Oid) -> Vec<AttrTarget> {
    let referent = shared.resolve_type(oid);
    let dependency = referent.and_then(|t| t.dependency());
    dependency.map(AttrTarget::object).into_iter().collect()
}

/// The name of a schema whose objects pgmt manages, or `None` for a system one.
fn user_schema(shared: &SharedCatalog, namespace: Option<Oid>) -> Option<String> {
    let schema = shared.namespaces.name(namespace?)?;
    (!is_system_schema(schema)).then(|| schema.to_string())
}

/// Read the references of every object in the database.
pub async fn fetch(conn: &mut PgConnection) -> Result<References> {
    info!("Fetching object references...");
    // A normal ('n') row is a reference a definition makes. An automatic ('a') or
    // internal ('i') one points at what the object goes with. The exception is a
    // generated column: before PostgreSQL 15 what its expression names is recorded
    // as automatic, under the column itself instead of its `pg_attrdef` row, and
    // dropping it would silently drop the column. An index or constraint that a
    // partition has from its parent goes with the parent's ('P') and with the
    // partition ('S').
    //
    // Objects created by initdb have OIDs below 16384 and are never pgmt's.
    //
    // `pg_constraint` has no index on `conindid`, so the join on it has to be one
    // PostgreSQL can hash. With a condition on `rel` it reads every constraint for
    // every reference in a database without statistics, such as a new shadow.
    let rows = sqlx::query!(
        r#"
        SELECT DISTINCT
            CASE WHEN gen.is_generated THEN 'pg_attrdef' ELSE src.relname::text END AS "source_class!",
            COALESCE(rw.ev_class, ad.adrelid, d.objid) AS "source_oid!",
            COALESCE(ad.adnum::integer, d.objsubid) AS "source_column!",
            ref.relname::text AS "ref_class!",
            d.refobjid AS "ref_oid!",
            d.deptype <> 'n' AND NOT gen.is_generated AS "goes_with!",

            rel.relkind::text AS "relation_kind?",
            rel.relnamespace AS "relation_namespace?",
            rel.relname::text AS "relation_name?",
            att.attname::text AS "relation_column?",
            con_table.relnamespace AS "constraint_namespace?",
            con_table.relname::text AS "constraint_table?",
            COALESCE(con.conname, key.conname)::text AS "constraint_name?",

            p.prokind::text AS "routine_kind?",
            p.pronamespace AS "routine_namespace?",
            p.proname::text AS "routine_name?",
            pg_catalog.pg_get_function_identity_arguments(p.oid) AS "routine_args?",

            o.oprnamespace AS "operator_namespace?",
            o.oprname::text AS "operator_name?",
            CASE WHEN o.oprleft <> 0 THEN pg_catalog.format_type(o.oprleft, NULL) END AS "operator_left_type?",
            CASE WHEN o.oprright <> 0 THEN pg_catalog.format_type(o.oprright, NULL) END AS "operator_right_type?",

            coll.collnamespace AS "collation_namespace?",
            coll.collname::text AS "collation_name?"
        FROM pg_depend d
        CROSS JOIN LATERAL (
            SELECT d.deptype = 'a' AND d.classid = 'pg_class'::regclass AND d.objsubid > 0
                AS is_generated
        ) gen
        JOIN pg_class src ON src.oid = d.classid
        JOIN pg_class ref ON ref.oid = d.refclassid
        LEFT JOIN pg_rewrite rw ON d.classid = 'pg_rewrite'::regclass AND rw.oid = d.objid
        LEFT JOIN pg_attrdef ad ON d.classid = 'pg_attrdef'::regclass AND ad.oid = d.objid
        LEFT JOIN pg_class rel ON d.refclassid = 'pg_class'::regclass AND rel.oid = d.refobjid
        LEFT JOIN pg_attribute att
          ON att.attrelid = rel.oid AND att.attnum = d.refobjsubid AND d.refobjsubid > 0
        LEFT JOIN pg_constraint key
          ON key.conindid = CASE WHEN d.refclassid = 'pg_class'::regclass THEN d.refobjid END
         AND key.contype IN ('p', 'u', 'x')
        LEFT JOIN pg_constraint con
          ON d.refclassid = 'pg_constraint'::regclass AND con.oid = d.refobjid
        LEFT JOIN pg_class con_table ON con_table.oid = COALESCE(con.conrelid, key.conrelid)
        LEFT JOIN pg_proc p ON d.refclassid = 'pg_proc'::regclass AND p.oid = d.refobjid
        LEFT JOIN pg_operator o ON d.refclassid = 'pg_operator'::regclass AND o.oid = d.refobjid
        LEFT JOIN pg_collation coll
          ON d.refclassid = 'pg_collation'::regclass AND coll.oid = d.refobjid
        WHERE d.objid >= 16384
          AND d.deptype IN ('n', 'a', 'i', 'P', 'S')
        ORDER BY 1, 2, 3, 4, 5, 6, 10
        "#
    )
    .fetch_all(&mut *conn)
    .await?;

    let mut by_source: BTreeMap<(Class, u32), Vec<RawReference>> = BTreeMap::new();
    for row in rows {
        let Some(source_class) = Class::from_name(&row.source_class) else {
            continue;
        };
        by_source
            .entry((source_class, row.source_oid.0))
            .or_default()
            .push(RawReference {
                source_column: row.source_column,
                hold: if row.goes_with {
                    Hold::GoesWith
                } else {
                    Hold::Blocks
                },
                ref_class: Class::from_name(&row.ref_class),
                ref_oid: row.ref_oid,
                relation_kind: row.relation_kind,
                relation_namespace: row.relation_namespace,
                relation_name: row.relation_name,
                relation_column: row.relation_column,
                constraint_namespace: row.constraint_namespace,
                constraint_table: row.constraint_table,
                constraint_name: row.constraint_name,
                routine_kind: row.routine_kind,
                routine_namespace: row.routine_namespace,
                routine_name: row.routine_name,
                routine_args: row.routine_args,
                operator_namespace: row.operator_namespace,
                operator_name: row.operator_name,
                operator_left_type: row.operator_left_type,
                operator_right_type: row.operator_right_type,
                collation_namespace: row.collation_namespace,
                collation_name: row.collation_name,
            });
    }
    Ok(References { by_source })
}
