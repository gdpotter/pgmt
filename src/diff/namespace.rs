//! PostgreSQL namespace-slot tracking for migration ordering.
//!
//! `DbObjectId` answers "is this the same object?" (identity, with the object
//! type as part of the key). PostgreSQL, however, enforces name uniqueness over
//! a *coarser* key that crosses object types: many different kinds of object
//! share a single name-space within a schema. Dropping one object and creating a
//! differently-typed object with the same name must be sequenced drop-before-
//! create, even though there is no `pg_depend` edge between them.
//!
//! A [`NamespaceSlot`] is that coarser coordinate. Two steps that occupy the same
//! slot collide in the catalog and must not coexist mid-migration.

use crate::catalog::Catalog;
use crate::catalog::constraint::Constraint;
use crate::catalog::id::DbObjectId;

/// A name-space coordinate that PostgreSQL enforces uniqueness on, coarser than
/// object identity and crossing object types.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum NamespaceSlot {
    /// `pg_class` relation namespace (per schema): tables, views, indexes,
    /// sequences, and the backing indexes of constraints all share this. An
    /// index named `foo` collides with a table named `foo` in the same schema.
    Relation { schema: String, name: String },
    /// Constraint names must be unique per table.
    Constraint {
        schema: String,
        table: String,
        name: String,
    },
    /// A table has one primary key at a time, whatever it is called.
    PrimaryKey { schema: String, table: String },
    /// `pg_type` namespace (per schema): standalone types and domains.
    Type { schema: String, name: String },
    /// `pg_proc` namespace, shared by functions and procedures. PostgreSQL keys
    /// it by argument types too, so overloads can coexist. They share a slot
    /// because a call can be ambiguous while they do: with both `f(integer)` and
    /// `f(integer, boolean DEFAULT false)`, `f(1)` is an error.
    Routine { schema: String, name: String },
}

/// The namespace slots a step occupies. May return more than one: an index-
/// backed constraint (PRIMARY KEY / UNIQUE / EXCLUSION) occupies both its
/// per-table [`NamespaceSlot::Constraint`] slot *and* a
/// [`NamespaceSlot::Relation`] slot, because its backing index lives in
/// `pg_class` under the table's schema with the same name. Claiming the relation
/// slot for *all* constraints (including CHECK/FK, which have no backing index)
/// is conservative: the worst case is a harmless extra drop-before-create edge
/// that only materializes when some other step also claims that exact slot.
///
/// `catalog` is the one that has the object.
pub fn namespace_slots(id: &DbObjectId, catalog: &Catalog) -> Vec<NamespaceSlot> {
    match id {
        DbObjectId::Table { schema, name }
        | DbObjectId::View { schema, name }
        | DbObjectId::MaterializedView { schema, name }
        | DbObjectId::Sequence { schema, name }
        | DbObjectId::Index { schema, name } => vec![NamespaceSlot::Relation {
            schema: schema.clone(),
            name: name.clone(),
        }],
        DbObjectId::Constraint {
            schema,
            table,
            name,
        } => {
            let mut slots = vec![
                NamespaceSlot::Constraint {
                    schema: schema.clone(),
                    table: table.clone(),
                    name: name.clone(),
                },
                NamespaceSlot::Relation {
                    schema: schema.clone(),
                    name: name.clone(),
                },
            ];
            let constraint = catalog.find_constraint(schema, table, name);
            if constraint.is_some_and(Constraint::is_primary_key) {
                slots.push(NamespaceSlot::PrimaryKey {
                    schema: schema.clone(),
                    table: table.clone(),
                });
            }
            slots
        }
        DbObjectId::Type { schema, name } | DbObjectId::Domain { schema, name } => {
            vec![NamespaceSlot::Type {
                schema: schema.clone(),
                name: name.clone(),
            }]
        }
        DbObjectId::Function { schema, name, .. }
        | DbObjectId::Procedure { schema, name, .. } => vec![NamespaceSlot::Routine {
            schema: schema.clone(),
            name: name.clone(),
        }],
        // Aggregates also live in `pg_proc`, but only their own identity orders
        // them.
        DbObjectId::Aggregate { .. } => vec![],
        // No relevant shared name-space, or not a creatable relation. Triggers
        // and policies are per-table and their names do not collide with any
        // other object type, so same-name conflicts are already covered by the
        // exact-identity drop-before-create rule.
        DbObjectId::Schema { .. }
        | DbObjectId::Trigger { .. }
        | DbObjectId::Policy { .. }
        | DbObjectId::Grant { .. }
        | DbObjectId::Comment { .. }
        | DbObjectId::Extension { .. }
        // Operators live in the `pg_operator` namespace, keyed by
        // (schema, name, argtypes); they do not collide with any other object
        // kind, so same-name conflicts are covered by the exact-identity rule.
        | DbObjectId::Operator { .. }
        // Casts are keyed by (source, target) and share no name-space with any
        // other object kind.
        | DbObjectId::Cast { .. }
        // Collations live in the `pg_collation` namespace, keyed by
        // (schema, name, encoding); they do not collide with any other object
        // kind, so same-name conflicts are covered by the exact-identity rule.
        | DbObjectId::Collation { .. } => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slots(id: &DbObjectId) -> Vec<NamespaceSlot> {
        namespace_slots(id, &Catalog::empty())
    }

    #[test]
    fn table_and_index_share_relation_slot() {
        let table = slots(&DbObjectId::Table {
            schema: "public".into(),
            name: "foo".into(),
        });
        let index = slots(&DbObjectId::Index {
            schema: "public".into(),
            name: "foo".into(),
        });
        assert_eq!(
            table,
            vec![NamespaceSlot::Relation {
                schema: "public".into(),
                name: "foo".into()
            }]
        );
        assert_eq!(table, index, "table and index of same name must collide");
    }

    #[test]
    fn constraint_occupies_constraint_and_relation_slots() {
        let slots = slots(&DbObjectId::Constraint {
            schema: "public".into(),
            table: "orders".into(),
            name: "foo".into(),
        });
        assert_eq!(
            slots,
            vec![
                NamespaceSlot::Constraint {
                    schema: "public".into(),
                    table: "orders".into(),
                    name: "foo".into()
                },
                NamespaceSlot::Relation {
                    schema: "public".into(),
                    name: "foo".into()
                },
            ]
        );
    }

    #[test]
    fn constraint_and_index_collide_on_relation_slot() {
        let constraint = slots(&DbObjectId::Constraint {
            schema: "public".into(),
            table: "orders".into(),
            name: "foo".into(),
        });
        let index = slots(&DbObjectId::Index {
            schema: "public".into(),
            name: "foo".into(),
        });
        let shared = NamespaceSlot::Relation {
            schema: "public".into(),
            name: "foo".into(),
        };
        assert!(constraint.contains(&shared));
        assert!(index.contains(&shared));
    }

    #[test]
    fn type_and_domain_share_type_slot() {
        let ty = slots(&DbObjectId::Type {
            schema: "public".into(),
            name: "foo".into(),
        });
        let domain = slots(&DbObjectId::Domain {
            schema: "public".into(),
            name: "foo".into(),
        });
        assert_eq!(ty, domain);
    }

    #[test]
    fn differing_names_do_not_collide() {
        let a = slots(&DbObjectId::Constraint {
            schema: "public".into(),
            table: "orders".into(),
            name: "foo".into(),
        });
        let b = slots(&DbObjectId::Index {
            schema: "public".into(),
            name: "bar".into(),
        });
        assert!(a.iter().all(|s| !b.contains(s)));
    }

    #[test]
    fn slotless_objects_return_empty() {
        assert!(
            slots(&DbObjectId::Schema {
                name: "public".into()
            })
            .is_empty()
        );
        assert!(
            slots(&DbObjectId::Extension {
                name: "citext".into()
            })
            .is_empty()
        );
        assert!(
            slots(&DbObjectId::Aggregate {
                schema: "public".into(),
                name: "a".into(),
                arguments: "integer".into()
            })
            .is_empty()
        );
    }

    #[test]
    fn routine_overloads_share_a_slot() {
        let func = slots(&DbObjectId::Function {
            schema: "public".into(),
            name: "foo".into(),
            arguments: "integer".into(),
        });
        let proc = slots(&DbObjectId::Procedure {
            schema: "public".into(),
            name: "foo".into(),
            arguments: "integer, boolean".into(),
        });
        assert_eq!(
            func,
            vec![NamespaceSlot::Routine {
                schema: "public".into(),
                name: "foo".into(),
            }]
        );
        assert_eq!(func, proc, "routines of one name must collide");
    }
}
