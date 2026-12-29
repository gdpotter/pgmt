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
                settings: n.settings.clone(),
                constraints: Vec::new(),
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
            let mut actions = diff_list(&o.columns, &n.columns, |c| c.name.clone(), columns::diff);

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
