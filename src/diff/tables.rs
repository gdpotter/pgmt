use crate::catalog::table::{Table, TableSettings};
use crate::diff::operations::{ColumnAction, MigrationStep, TableOperation};
use crate::diff::{columns, diff_list};
use std::collections::BTreeMap;

pub fn diff(old: Option<&Table>, new: Option<&Table>) -> Vec<MigrationStep> {
    match (old, new) {
        (None, Some(n)) => {
            let mut steps = vec![MigrationStep::Table(TableOperation::Create {
                schema: n.schema.clone(),
                name: n.name.clone(),
                columns: n.columns.clone(),
                primary_key: n.primary_key.clone(),
                settings: n.settings.clone(),
            })];

            // Add RLS settings if enabled
            if n.rls_enabled {
                steps.push(MigrationStep::Table(TableOperation::Alter {
                    schema: n.schema.clone(),
                    name: n.name.clone(),
                    actions: vec![ColumnAction::EnableRls],
                }));
            }

            if n.rls_forced {
                steps.push(MigrationStep::Table(TableOperation::Alter {
                    schema: n.schema.clone(),
                    name: n.name.clone(),
                    actions: vec![ColumnAction::ForceRls],
                }));
            }

            steps
        }
        (Some(o), None) => {
            vec![MigrationStep::Table(TableOperation::Drop {
                schema: o.schema.clone(),
                name: o.name.clone(),
            })]
        }
        (Some(o), Some(n)) => {
            // The old PK must drop before any column action: PostgreSQL silently
            // drops a constraint when one of its columns is dropped, so an explicit
            // DROP CONSTRAINT emitted afterwards fails. The new PK goes after the
            // column actions so it can reference freshly added columns.
            let (drop_pk, add_pk) = match (&o.primary_key, &n.primary_key) {
                (None, None) => (None, None),
                (Some(o_pk), Some(n_pk)) if o_pk == n_pk => (None, None),
                (None, Some(pk)) => (None, Some(pk.clone())),
                (Some(pk), None) => (Some(pk.clone()), None),
                (Some(o_pk), Some(n_pk)) => {
                    let structure_same = o_pk.name == n_pk.name && o_pk.key == n_pk.key;
                    if structure_same && o_pk.comment != n_pk.comment {
                        // Only the comment changed — keep the PK; its comment is
                        // handled centrally by `crate::diff::comments`.
                        (None, None)
                    } else {
                        (Some(o_pk.clone()), Some(n_pk.clone()))
                    }
                }
            };

            let mut actions: Vec<ColumnAction> = Vec::new();

            if let Some(constraint) = drop_pk {
                actions.push(ColumnAction::DropPrimaryKey { constraint });
            }

            actions.extend(diff_list(
                &o.columns,
                &n.columns,
                |c| c.name.clone(),
                columns::diff,
            ));

            if let Some(constraint) = add_pk {
                actions.push(ColumnAction::AddPrimaryKey { constraint });
            }

            // Check RLS settings changes
            if o.rls_enabled != n.rls_enabled {
                if n.rls_enabled {
                    actions.push(ColumnAction::EnableRls);
                } else {
                    actions.push(ColumnAction::DisableRls);
                }
            }

            if o.rls_forced != n.rls_forced {
                if n.rls_forced {
                    actions.push(ColumnAction::ForceRls);
                } else {
                    actions.push(ColumnAction::NoForceRls);
                }
            }

            actions.extend(diff_settings(&o.settings, &n.settings));

            let mut steps = Vec::new();

            if !actions.is_empty() {
                steps.push(MigrationStep::Table(TableOperation::Alter {
                    schema: n.schema.clone(),
                    name: n.name.clone(),
                    actions,
                }));
            }

            steps
        }
        _ => Vec::new(),
    }
}

fn diff_settings(old: &TableSettings, new: &TableSettings) -> Vec<ColumnAction> {
    let TableSettings {
        unlogged,
        storage_parameters,
    } = new;
    let mut actions = Vec::new();
    if old.unlogged != *unlogged {
        actions.push(ColumnAction::SetUnlogged(*unlogged));
    }
    let removed: Vec<String> = old
        .storage_parameters
        .keys()
        .filter(|name| !storage_parameters.contains_key(*name))
        .cloned()
        .collect();
    if !removed.is_empty() {
        actions.push(ColumnAction::ResetStorageParameters(removed));
    }
    let changed: BTreeMap<String, String> = storage_parameters
        .iter()
        .filter(|(name, value)| old.storage_parameters.get(*name) != Some(*value))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    if !changed.is_empty() {
        actions.push(ColumnAction::SetStorageParameters(changed));
    }
    actions
}
