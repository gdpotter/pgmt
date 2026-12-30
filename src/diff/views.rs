use super::tables::diff_storage_parameters;
use crate::catalog::view::{Materialized, View, ViewKind, ViewOptions};
use crate::diff::operations::{
    MaterializedViewOperation, MigrationStep, ViewOperation, ViewOption,
};

/// Diff a single view's structure. Comments (on the view and its columns) are
/// handled centrally by [`crate::diff::comments`], not here.
pub fn diff(old: Option<&View>, new: Option<&View>) -> Vec<MigrationStep> {
    match (old, new) {
        (None, Some(n)) => vec![create_step(n)],
        (Some(o), None) => vec![drop_step(o)],
        (Some(o), Some(n)) => match (&o.kind, &n.kind) {
            // A comment on a column is diffed separately, so a change to only
            // that never lands here.
            _ if columns_changed(o, n) => vec![drop_step(o), create_step(n)],
            (ViewKind::Plain(old), ViewKind::Plain(new)) => diff_plain(o, n, old, new),
            (ViewKind::Materialized(old), ViewKind::Materialized(new))
                if o.definition == n.definition =>
            {
                diff_materialized(n, old, new)
            }
            _ => vec![drop_step(o), create_step(n)],
        },
        (None, None) => Vec::new(),
    }
}

fn create_step(view: &View) -> MigrationStep {
    let (schema, name) = (view.schema.clone(), view.name.clone());
    let definition = view.definition.clone();
    match &view.kind {
        ViewKind::Plain(options) => MigrationStep::View(ViewOperation::Create {
            schema,
            name,
            definition,
            options: *options,
        }),
        ViewKind::Materialized(materialized) => {
            MigrationStep::MaterializedView(MaterializedViewOperation::Create {
                schema,
                name,
                definition,
                storage_parameters: materialized.storage_parameters.clone(),
                populated: materialized.populated,
            })
        }
    }
}

fn drop_step(view: &View) -> MigrationStep {
    let (schema, name) = (view.schema.clone(), view.name.clone());
    match view.kind {
        ViewKind::Plain(_) => MigrationStep::View(ViewOperation::Drop { schema, name }),
        ViewKind::Materialized(_) => {
            MigrationStep::MaterializedView(MaterializedViewOperation::Drop { schema, name })
        }
    }
}

fn columns_changed(old: &View, new: &View) -> bool {
    old.columns.len() != new.columns.len()
        || old
            .columns
            .iter()
            .zip(&new.columns)
            .any(|(a, b)| a.name != b.name || a.type_ != b.type_)
}

fn diff_plain(
    old_view: &View,
    view: &View,
    old: &ViewOptions,
    new: &ViewOptions,
) -> Vec<MigrationStep> {
    if old_view.definition != view.definition {
        return vec![MigrationStep::View(ViewOperation::Replace {
            schema: view.schema.clone(),
            name: view.name.clone(),
            definition: view.definition.clone(),
            options: *new,
        })];
    }
    ViewOption::all(old)
        .into_iter()
        .zip(ViewOption::all(new))
        .filter(|(old, new)| old != new)
        .map(|(_, option)| {
            MigrationStep::View(ViewOperation::SetOption {
                schema: view.schema.clone(),
                name: view.name.clone(),
                option,
            })
        })
        .collect()
}

fn diff_materialized(view: &View, old: &Materialized, new: &Materialized) -> Vec<MigrationStep> {
    let Materialized {
        storage_parameters,
        populated,
    } = new;
    let (schema, name) = (&view.schema, &view.name);
    let mut operations = Vec::new();
    let (removed, changed) = diff_storage_parameters(&old.storage_parameters, storage_parameters);
    if !removed.is_empty() {
        operations.push(MaterializedViewOperation::ResetStorageParameters {
            schema: schema.clone(),
            name: name.clone(),
            parameters: removed,
        });
    }
    if !changed.is_empty() {
        operations.push(MaterializedViewOperation::SetStorageParameters {
            schema: schema.clone(),
            name: name.clone(),
            parameters: changed,
        });
    }
    // One declared `WITH NO DATA` can have been refreshed since, and there is no
    // reason to undo that.
    if *populated && !old.populated {
        operations.push(MaterializedViewOperation::Refresh {
            schema: schema.clone(),
            name: name.clone(),
        });
    }
    operations
        .into_iter()
        .map(MigrationStep::MaterializedView)
        .collect()
}
