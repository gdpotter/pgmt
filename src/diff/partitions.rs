//! How partitions are compared.
//!
//! PostgreSQL makes every change to a partitioned table on its partitions too. So
//! a partition is compared as the changes to its parent leave it, and what is
//! left is what it has of its own.
//!
//! A table that changes parent, or bounds, is detached before anything else and
//! attached after everything else. In between it is an ordinary table, which has
//! what it got from its parent as its own, so that is how it is compared.

use crate::catalog::Catalog;
use crate::catalog::dependency::{Dependency, Hold};
use crate::catalog::id::DbObjectId;
use crate::catalog::table::{Column, PartitionOf, Table};
use crate::diff::conversions::Conversions;
use crate::diff::operations::{ColumnAction, MigrationStep, TableOperation};
use crate::diff::{columns, diff_list};
use anyhow::{Result, bail};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

/// PostgreSQL can't change how a table is partitioned, and recreating the table
/// would lose its rows.
pub fn refuse_changed_keys(old: &Catalog, new: &Catalog) -> Result<()> {
    let old_keys: BTreeMap<DbObjectId, &Option<String>> = old
        .tables
        .iter()
        .map(|t| (t.id(), &t.settings.partition_key))
        .collect();
    for table in &new.tables {
        let new_key = &table.settings.partition_key;
        let Some(old_key) = old_keys.get(&table.id()).filter(|key| **key != new_key) else {
            continue;
        };
        let name = format!("{}.{}", table.schema, table.name);
        let describe = |key: &Option<String>| match key {
            Some(key) => format!("partitioned by {key}"),
            None => "not partitioned".to_string(),
        };
        bail!(
            "Table {name} is {}, and your schema files have it {}. PostgreSQL can't change how \
             an existing table is partitioned, and pgmt won't recreate the table because that \
             would lose its rows.\n\nTo keep them, write the change yourself: create the new \
             table under another name, copy the rows, drop the old table, and rename the new one.",
            describe(old_key),
            describe(new_key)
        );
    }
    Ok(())
}

/// A plan's two catalogs, and the tables that it moves in between: those that
/// change parent or bounds, become a partition, or stop being one. A partition
/// that is dropped stops being one first if a foreign key to its parent stays.
/// PostgreSQL would refuse to drop it, but detaches it once it has checked that
/// no row in it is referenced.
pub struct Moves<'a> {
    /// The old catalog as it is once they are detached.
    pub old: Cow<'a, Catalog>,
    /// The new catalog as it is before they are attached.
    pub new: Cow<'a, Catalog>,
    /// What detaches and attaches them. [`ordering_edges`] puts these steps around
    /// the others.
    pub steps: Vec<MigrationStep>,
}

impl<'a> Moves<'a> {
    pub fn between(old: &'a Catalog, new: &'a Catalog) -> Self {
        let old_tables: BTreeMap<DbObjectId, &Table> =
            old.tables.iter().map(|t| (t.id(), t)).collect();
        let mut moved = BTreeSet::new();
        let mut steps = Vec::new();
        for table in &new.tables {
            let new_parent = &table.settings.partition_of;
            let Some(old_parent) = old_tables
                .get(&table.id())
                .map(|old| &old.settings.partition_of)
                .filter(|old_parent| *old_parent != new_parent)
            else {
                continue;
            };
            let detach = old_parent.clone().map(ColumnAction::DetachFrom);
            let attach = new_parent.clone().map(ColumnAction::AttachTo);
            steps.push(MigrationStep::Table(TableOperation::Alter {
                schema: table.schema.clone(),
                name: table.name.clone(),
                actions: detach.into_iter().chain(attach).collect(),
            }));
            moved.insert(table.id());
        }
        for table in &old.tables {
            if let Some(parent) = &table.settings.partition_of
                && new.find_table(&table.schema, &table.name).is_none()
                && new.find_table(&parent.schema, &parent.name).is_some()
                && foreign_key_stays(&old.parents_of(&table.id()), old, new)
            {
                steps.push(MigrationStep::Table(TableOperation::Alter {
                    schema: table.schema.clone(),
                    name: table.name.clone(),
                    actions: vec![ColumnAction::DetachFrom(parent.clone())],
                }));
                moved.insert(table.id());
            }
        }
        let detached = |catalog: &'a Catalog| match moved.is_empty() {
            true => Cow::Borrowed(catalog),
            false => Cow::Owned(detached(catalog, &moved)),
        };
        Self {
            old: detached(old),
            new: detached(new),
            steps,
        }
    }
}

/// Whether both catalogs have a foreign key that references one of `tables`.
fn foreign_key_stays(tables: &[DbObjectId], old: &Catalog, new: &Catalog) -> bool {
    old.constraints.iter().any(|constraint| {
        constraint
            .references()
            .is_some_and(|referenced| tables.contains(&referenced))
            && new
                .find_constraint(&constraint.schema, &constraint.table_name, &constraint.name)
                .is_some()
    })
}

/// The catalog with these tables on their own, having kept what they got from
/// their parents. A foreign key to a parent no longer uses them.
fn detached(catalog: &Catalog, moved: &BTreeSet<DbObjectId>) -> Catalog {
    let with_partitions: BTreeSet<DbObjectId> = catalog
        .tables
        .iter()
        .map(|table| table.id())
        .filter(|id| moved.contains(id) || catalog.parents_of(id).iter().any(|p| moved.contains(p)))
        .collect();
    let mut catalog = catalog.clone();
    let tables = catalog.tables.iter();
    let tables = tables.filter(|table| with_partitions.contains(&table.id()));
    let mut on_their_own: BTreeSet<DbObjectId> = with_partitions.clone();
    on_their_own.extend(tables.flat_map(|t| t.from_parent.dependencies().map(|(id, _)| id)));
    for constraint in &mut catalog.constraints {
        let to_parent = constraint
            .references()
            .is_some_and(|referenced| !with_partitions.contains(&referenced));
        if to_parent {
            constraint
                .depends_on
                .retain(|d| d.hold != Hold::Blocks || !on_their_own.contains(&d.on.object));
            let uses = constraint.depends_on.clone();
            catalog.forward_deps.insert(constraint.id(), uses);
        }
    }
    for table in &mut catalog.tables {
        let id = table.id();
        if !moved.contains(&id) {
            continue;
        }
        let Some(partition_of) = table.settings.partition_of.take() else {
            continue;
        };
        let parent = partition_of.parent();
        table.depends_on.retain(|d| d.on.object != parent);
        if let Some(uses) = catalog.forward_deps.get_mut(&id) {
            uses.retain(|d| d.on.object != parent);
        }
        let from_parent = std::mem::take(&mut table.from_parent);
        for mut constraint in from_parent.constraints {
            constraint.depends_on.retain(|d| !is_on_parent(d));
            let uses = constraint.depends_on.clone();
            catalog.forward_deps.insert(constraint.id(), uses);
            catalog.constraints.push(constraint);
        }
        for mut index in from_parent.indexes {
            index.depends_on.retain(|d| !is_on_parent(d));
            let uses = index.depends_on.clone();
            catalog.forward_deps.insert(index.id(), uses);
            catalog.indexes.push(index);
        }
    }
    catalog.rebuild_reverse_deps();
    catalog
}

/// Whether it is what ties a partition's constraint or index to its parent's.
fn is_on_parent(dependency: &Dependency) -> bool {
    dependency.hold == Hold::GoesWith
        && matches!(
            dependency.on.object,
            DbObjectId::Constraint { .. } | DbObjectId::Index { .. }
        )
}

/// The tables of two catalogs, to work out the columns that a table has when its
/// own steps start.
pub(super) struct Followed<'a> {
    old: BTreeMap<DbObjectId, &'a Table>,
    new: BTreeMap<DbObjectId, &'a Table>,
    conversions: &'a Conversions<'a>,
}

impl<'a> Followed<'a> {
    pub fn new(old: &'a Catalog, new: &'a Catalog, conversions: &'a Conversions) -> Self {
        let by_id = |catalog: &'a Catalog| catalog.tables.iter().map(|t| (t.id(), t)).collect();
        Self {
            old: by_id(old),
            new: by_id(new),
            conversions,
        }
    }

    /// The columns of `new` once its parent has changed, or once it is created if
    /// it is a new partition. `None` for a new table that isn't one.
    pub fn columns_before(&self, new: &Table) -> Option<Vec<Column>> {
        let parent = new.settings.partition_of.as_ref();
        let new_parent = parent.and_then(|p| self.new.get(&p.parent()));
        let Some(old) = self.old.get(&new.id()) else {
            return Some(new_parent?.columns.iter().map(on_partition).collect());
        };
        let mut columns = old.columns.clone();
        if let Some(parent) = new_parent {
            for action in self.actions_reaching_partitions(parent) {
                follow(&action, &mut columns);
            }
        }
        Some(columns)
    }

    /// The changes to the columns of a table, and before them the ones to its own
    /// parent, which reach its partitions as well.
    fn actions_reaching_partitions(&self, new: &Table) -> Vec<ColumnAction> {
        if !self.old.contains_key(&new.id()) {
            return Vec::new();
        }
        let mut actions = Vec::new();
        if let Some(parent) = &new.settings.partition_of
            && let Some(parent) = self.new.get(&parent.parent())
        {
            actions = self.actions_reaching_partitions(parent);
        }
        let before = self.columns_before(new).unwrap_or_default();
        actions.extend(diff_columns(&before, &new.columns, self.conversions));
        actions
    }
}

pub(super) fn diff_columns(
    old: &[Column],
    new: &[Column],
    conversions: &Conversions,
) -> Vec<ColumnAction> {
    diff_list(
        old,
        new,
        |c| c.name.clone(),
        |old, new| columns::diff(old, new, conversions),
    )
}

/// A column of a partitioned table as a partition gets it.
fn on_partition(column: &Column) -> Column {
    Column {
        identity: None,
        comment: None,
        ..column.clone()
    }
}

/// Do to a partition's columns what the change to its parent's does.
fn follow(action: &ColumnAction, columns: &mut Vec<Column>) {
    if let ColumnAction::Add { column } = action {
        columns.push(on_partition(column));
    }
    let Some(position) = action
        .column_name()
        .and_then(|name| columns.iter().position(|c| c.name == name))
    else {
        return;
    };
    let column = &mut columns[position];
    match action {
        ColumnAction::Drop { .. } => {
            columns.remove(position);
        }
        ColumnAction::SetNotNull { .. } => column.not_null = true,
        ColumnAction::DropNotNull { .. } => column.not_null = false,
        ColumnAction::SetDefault { default, .. } => column.default = Some(default.clone()),
        ColumnAction::DropDefault { .. } => column.default = None,
        ColumnAction::DropGenerated { .. } => column.generated = None,
        ColumnAction::AlterType {
            new_type,
            new_collation,
            ..
        } => {
            column.data_type = new_type.clone();
            column.collation = new_collation.clone();
        }
        // The column was added above.
        ColumnAction::Add { .. } => {}
        // The parent's identity is the only one there is.
        ColumnAction::AddIdentity { .. }
        | ColumnAction::SetIdentityKind { .. }
        | ColumnAction::SetIdentityOptions { .. }
        | ColumnAction::DropIdentity { .. } => {}
        ColumnAction::AttachTo(_)
        | ColumnAction::DetachFrom(_)
        | ColumnAction::EnableRls
        | ColumnAction::DisableRls
        | ColumnAction::ForceRls
        | ColumnAction::NoForceRls
        | ColumnAction::SetUnlogged(_)
        | ColumnAction::SetStorageParameters(_)
        | ColumnAction::ResetStorageParameters(_) => {}
    }
}

/// The orders between a table's steps and its partitions'. A partition's own
/// columns are changed after its parent's, which would undo the change. A table
/// is detached before anything else is done to it or its parents, and attached
/// after.
pub(super) fn ordering_edges(
    steps: &[(DbObjectId, Vec<&ColumnAction>)],
    old: &Catalog,
    new: &Catalog,
) -> Vec<(usize, usize)> {
    let mut on_table: BTreeMap<&DbObjectId, Vec<usize>> = BTreeMap::new();
    let mut on_column: BTreeMap<(&DbObjectId, &str), Vec<usize>> = BTreeMap::new();
    for (i, (table, actions)) in steps.iter().enumerate() {
        on_table.entry(table).or_default().push(i);
        for column in actions.iter().filter_map(|a| a.column_name()) {
            on_column.entry((table, column)).or_default().push(i);
        }
    }

    let mut edges = Vec::new();
    for (i, (table, actions)) in steps.iter().enumerate() {
        for action in actions {
            let around = |parent: &PartitionOf, catalog: &Catalog| -> Vec<usize> {
                let parent = parent.parent();
                let parents = catalog.parents_of(&parent);
                let tables = parents.iter().chain([table, &parent]);
                let steps = tables.filter_map(|table| on_table.get(table)).flatten();
                steps.copied().filter(|&step| step != i).collect()
            };
            match action {
                ColumnAction::DetachFrom(parent) => {
                    edges.extend(around(parent, old).into_iter().map(|j| (i, j)));
                }
                ColumnAction::AttachTo(parent) => {
                    edges.extend(around(parent, new).into_iter().map(|j| (j, i)));
                }
                _ => {
                    let Some(column) = action.column_name() else {
                        continue;
                    };
                    for parent in new.parents_of(table) {
                        let earlier = on_column.get(&(&parent, column)).into_iter().flatten();
                        edges.extend(earlier.map(|&j| (j, i)));
                    }
                }
            }
        }
    }
    edges
}

/// The table that a step is about: the one it changes, or the one that what it
/// changes is on.
pub(super) fn table_of(step: &MigrationStep, old: &Catalog, new: &Catalog) -> Option<DbObjectId> {
    match step.id() {
        id @ DbObjectId::Table { .. } => Some(id),
        DbObjectId::Constraint { schema, table, .. }
        | DbObjectId::Trigger { schema, table, .. }
        | DbObjectId::Policy { schema, table, .. } => Some(DbObjectId::Table {
            schema,
            name: table,
        }),
        DbObjectId::Index { schema, name } => old
            .find_index(&schema, &name)
            .or_else(|| new.find_index(&schema, &name))
            .map(|index| index.table()),
        _ => None,
    }
}

/// The partitions of a table that are in both catalogs, and theirs in turn. These
/// are what a change to the table reaches.
pub(super) fn partitions_of(table: &DbObjectId, old: &Catalog, new: &Catalog) -> Vec<DbObjectId> {
    let mut found = vec![table.clone()];
    let mut next = 0;
    while let Some(parent) = found.get(next).cloned() {
        next += 1;
        for table in &new.tables {
            if let Some(of) = &table.settings.partition_of
                && of.parent() == parent
                && old.find_table(&table.schema, &table.name).is_some()
            {
                found.push(table.id());
            }
        }
    }
    found.split_off(1)
}
