//! Diff constraints between database states

use crate::catalog::constraint::{Constraint, Validity};
use crate::diff::operations::{ConstraintIdentifier, ConstraintOperation, MigrationStep};

/// Diff a single constraint
pub fn diff(old: Option<&Constraint>, new: Option<&Constraint>) -> Vec<MigrationStep> {
    match (old, new) {
        // CREATE new constraint
        (None, Some(n)) => {
            vec![MigrationStep::Constraint(ConstraintOperation::Create(
                Box::new(n.clone()),
            ))]
        }
        // DROP removed constraint
        (Some(o), None) => {
            vec![MigrationStep::Constraint(ConstraintOperation::Drop(
                ConstraintIdentifier::from_constraint(o),
            ))]
        }
        (Some(o), Some(n)) => {
            let enforced = |c: &Constraint| c.validity != Validity::NotEnforced;
            let id = ConstraintIdentifier::from_constraint(n);
            if o.constraint_type != n.constraint_type || enforced(o) != enforced(n) {
                vec![
                    MigrationStep::Constraint(ConstraintOperation::Drop(id)),
                    MigrationStep::Constraint(ConstraintOperation::Create(Box::new(n.clone()))),
                ]
            } else if (o.validity, n.validity) == (Validity::NotValid, Validity::Valid) {
                vec![MigrationStep::Constraint(ConstraintOperation::Validate(id))]
            } else {
                // One declared `NOT VALID` can have been validated since, and
                // there is no reason to undo that.
                Vec::new()
            }
        }
        (None, None) => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::constraint::{ConstraintType, Deferral};
    use crate::catalog::id::DbObjectId;
    use crate::catalog::target::AttrTarget;

    #[test]
    fn test_foreign_key_diff() {
        let old_fk = Constraint {
            schema: "public".to_string(),
            table_name: "orders".to_string(),
            name: "orders_user_id_fkey".to_string(),
            constraint_type: ConstraintType::ForeignKey {
                columns: vec!["user_id".to_string()],
                referenced_schema: "public".to_string(),
                referenced_table: "users".to_string(),
                referenced_columns: vec!["id".to_string()],
                on_delete: None,
                on_update: None,
                period: false,
                match_full: false,
                on_delete_columns: vec![],
                deferral: Deferral::NotDeferrable,
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![
                AttrTarget::object(DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "orders".to_string(),
                }),
                AttrTarget::object(DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "users".to_string(),
                }),
            ],
        };

        let new_fk = Constraint {
            schema: "public".to_string(),
            table_name: "orders".to_string(),
            name: "orders_user_id_fkey".to_string(),
            constraint_type: ConstraintType::ForeignKey {
                columns: vec!["user_id".to_string()],
                referenced_schema: "public".to_string(),
                referenced_table: "users".to_string(),
                referenced_columns: vec!["id".to_string()],
                on_delete: Some("CASCADE".to_string()),
                on_update: None,
                period: false,
                match_full: false,
                on_delete_columns: vec![],
                deferral: Deferral::NotDeferrable,
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![
                AttrTarget::object(DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "orders".to_string(),
                }),
                AttrTarget::object(DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "users".to_string(),
                }),
            ],
        };

        let steps = diff(Some(&old_fk), Some(&new_fk));
        assert_eq!(steps.len(), 2); // Drop + Create for CASCADE change
    }

    #[test]
    fn test_validated_constraint_is_kept_where_not_valid_is_asked_for() {
        let check = |validity| Constraint {
            schema: "public".to_string(),
            table_name: "orders".to_string(),
            name: "total_is_positive".to_string(),
            constraint_type: ConstraintType::Check {
                expression: "total > 0".to_string(),
                no_inherit: false,
            },
            validity,
            comment: None,
            depends_on: vec![],
        };
        let steps = diff(
            Some(&check(Validity::Valid)),
            Some(&check(Validity::NotValid)),
        );
        assert!(steps.is_empty(), "{steps:?}");
    }
}
