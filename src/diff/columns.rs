use crate::catalog::table::{Column, GeneratedStorage};
use crate::diff::operations::ColumnAction;

/// Diff a single column
pub fn diff(old: Option<&Column>, new: Option<&Column>) -> Vec<ColumnAction> {
    match (old, new) {
        // 1) brand-new column
        (None, Some(n)) => {
            vec![ColumnAction::Add { column: n.clone() }]
        }
        // 2) dropped column
        (Some(o), None) => {
            vec![ColumnAction::Drop {
                name: o.name.clone(),
            }]
        }
        // 3) existed in both →  type, default, or not null changed?
        (Some(o), Some(n)) => {
            // PostgreSQL can't make an existing column generated, nor change its
            // expression before version 17, nor make a virtual one ordinary, so
            // the column is dropped and added in its new form.
            let was_virtual = o
                .generated
                .as_ref()
                .is_some_and(|g| g.storage == GeneratedStorage::Virtual);
            if (n.generated.is_some() || was_virtual) && o.generated != n.generated {
                return vec![
                    ColumnAction::Drop {
                        name: o.name.clone(),
                    },
                    ColumnAction::Add { column: n.clone() },
                ];
            }

            let mut changes = Vec::new();
            // The old default can use the old type, so it goes before the type
            // changes.
            if o.default.is_some() && n.default.is_none() {
                changes.push(ColumnAction::DropDefault {
                    name: n.name.clone(),
                });
            }
            // Collation is structural and rides the TYPE clause: ALTER TYPE
            // recomputes the column's collation, so a collation-only change
            // (add, change, or remove back to the type default) re-states the
            // existing type with the new COLLATE clause.
            if o.data_type != n.data_type || o.collation != n.collation {
                changes.push(ColumnAction::AlterType {
                    name: n.name.clone(),
                    new_type: n.data_type.clone(),
                    new_collation: n.collation.clone(),
                });
            }

            if o.generated.is_some() && n.generated.is_none() {
                changes.push(ColumnAction::DropGenerated {
                    name: n.name.clone(),
                });
            }

            // Check for changes in IDENTITY
            match (o.identity, n.identity) {
                (None, Some(kind)) => {
                    changes.push(ColumnAction::AddIdentity {
                        name: n.name.clone(),
                        kind,
                    });
                }
                (Some(_), None) => {
                    changes.push(ColumnAction::DropIdentity {
                        name: n.name.clone(),
                    });
                }
                (Some(old_kind), Some(new_kind)) if old_kind != new_kind => {
                    changes.push(ColumnAction::SetIdentityKind {
                        name: n.name.clone(),
                        kind: new_kind,
                    });
                }
                _ => {}
            }

            // Check for changes in DEFAULT
            match (&o.default, &n.default) {
                (None, Some(d)) => {
                    changes.push(ColumnAction::SetDefault {
                        name: n.name.clone(),
                        default: d.clone(),
                    });
                }
                (Some(old_default), Some(d)) if old_default != d => {
                    changes.push(ColumnAction::SetDefault {
                        name: n.name.clone(),
                        default: d.clone(),
                    });
                }
                _ => {}
            }

            // Check for changes in NOT NULL constraint
            match (o.not_null, n.not_null) {
                (false, true) => {
                    changes.push(ColumnAction::SetNotNull {
                        name: n.name.clone(),
                    });
                }
                (true, false) => {
                    changes.push(ColumnAction::DropNotNull {
                        name: n.name.clone(),
                    });
                }
                _ => {}
            }

            // Note: Column comments are handled separately in the table diff
            // since they require schema/table context for the CommentOperation

            changes
        }
        // (None, None) impossible
        _ => Vec::new(),
    }
}
