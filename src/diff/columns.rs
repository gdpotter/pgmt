use crate::catalog::table::{Column, GeneratedStorage};
use crate::diff::conversions::Conversions;
use crate::diff::operations::ColumnAction;

/// Diff a single column
pub(super) fn diff(
    old: Option<&Column>,
    new: Option<&Column>,
    conversions: &Conversions,
) -> Vec<ColumnAction> {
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
            // PostgreSQL doesn't cast the default along with the values, so it is
            // dropped and set again. The cast can give NULL, so NOT NULL goes first.
            let cast = conversions.using(&o.data_type, &n.data_type);
            let using = cast.is_some();
            let drops_not_null = o.not_null && !n.not_null;
            if using && drops_not_null {
                changes.push(ColumnAction::DropNotNull {
                    name: n.name.clone(),
                });
            }
            // The old default can use the old type, so it goes before the type
            // changes.
            if o.default.is_some() && (n.default.is_none() || using) {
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
                    using: cast,
                });
            }

            if o.generated.is_some() && n.generated.is_none() {
                changes.push(ColumnAction::DropGenerated {
                    name: n.name.clone(),
                });
            }

            // An identity can only be added to a NOT NULL column.
            if !o.not_null && n.not_null {
                changes.push(ColumnAction::SetNotNull {
                    name: n.name.clone(),
                });
            }

            match (&o.identity, &n.identity) {
                (None, Some(identity)) => {
                    changes.push(ColumnAction::AddIdentity {
                        name: n.name.clone(),
                        identity: identity.clone(),
                    });
                }
                (Some(_), None) => {
                    changes.push(ColumnAction::DropIdentity {
                        name: n.name.clone(),
                    });
                }
                (Some(old), Some(new)) => {
                    if old.kind != new.kind {
                        changes.push(ColumnAction::SetIdentityKind {
                            name: n.name.clone(),
                            kind: new.kind,
                        });
                    }
                    if old.sequence.retyped(&new.sequence.data_type) != new.sequence {
                        changes.push(ColumnAction::SetIdentityOptions {
                            name: n.name.clone(),
                            old: old.sequence.clone(),
                            new: new.sequence.clone(),
                        });
                    }
                }
                (None, None) => {}
            }

            match (&o.default, &n.default) {
                (None, Some(d)) => {
                    changes.push(ColumnAction::SetDefault {
                        name: n.name.clone(),
                        default: d.clone(),
                    });
                }
                (Some(old_default), Some(d)) if old_default != d || using => {
                    changes.push(ColumnAction::SetDefault {
                        name: n.name.clone(),
                        default: d.clone(),
                    });
                }
                _ => {}
            }

            if drops_not_null && !using {
                changes.push(ColumnAction::DropNotNull {
                    name: n.name.clone(),
                });
            }

            // Note: Column comments are handled separately in the table diff
            // since they require schema/table context for the CommentOperation

            changes
        }
        // (None, None) impossible
        _ => Vec::new(),
    }
}
