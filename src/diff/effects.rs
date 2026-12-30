//! What a step does to the objects around it, and the order that follows.
//!
//! A step stops using some things, removes or changes some, creates some, and
//! uses some. Two steps have to run in a certain order only when those overlap,
//! so [`ordering_edges`] derives every dependency edge of a plan from the
//! [`Effects`] of its steps:
//!
//! 1. a step that stops using something runs before the one that removes it;
//! 2. something is removed before it is created again;
//! 3. something is created before a step that uses it.
//!
//! What a step releases or removes is read from the old catalog, and what it
//! provides or requires from the new one.
//!
//! What a step removes or changes is also what the cascade starts from (see
//! [`super::cascade`]).

use crate::catalog::Catalog;
use crate::catalog::constraint::ConstraintType;
use crate::catalog::dependency::Hold;
use crate::catalog::id::DbObjectId;
use crate::catalog::target::{AttrTarget, SubObject};
use crate::diff::operations::{
    ColumnAction, DomainOperation, ExtensionOperation, GrantOperation, IndexOperation,
    MigrationStep, OperationKind, SequenceOperation, SqlRenderer, TableOperation, TypeOperation,
};
use crate::diff::partitions;
use std::collections::{BTreeMap, BTreeSet, HashSet};

#[derive(Debug, Default)]
pub struct Effects {
    /// What the step stops using.
    releases: BTreeSet<AttrTarget>,
    /// What the step removes, with what goes with it.
    pub(super) removes: BTreeSet<AttrTarget>,
    /// What the step changes in a way PostgreSQL refuses while something uses it.
    pub(super) changes: BTreeSet<AttrTarget>,
    /// What is no longer as it was once the step has run, though what uses it can
    /// stay. This only orders the step.
    replaces: BTreeSet<AttrTarget>,
    /// What exists, in its new form, once the step has run.
    provides: BTreeSet<AttrTarget>,
    /// What has to exist in its new form for the step to run.
    requires: BTreeSet<AttrTarget>,
}

impl Effects {
    /// `new_ids` are the [`Catalog::object_ids`] of `new`.
    pub(super) fn of(
        step: &MigrationStep,
        old: &Catalog,
        new: &Catalog,
        new_ids: &HashSet<DbObjectId>,
    ) -> Self {
        match step {
            MigrationStep::Table(TableOperation::Alter {
                schema,
                name,
                actions,
            }) => {
                let id = DbObjectId::Table {
                    schema: schema.clone(),
                    name: name.clone(),
                };
                // A change to a column is made on every partition too.
                let on_columns = actions.iter().any(|action| action.column_name().is_some());
                let partitions = match on_columns {
                    true => partitions::partitions_of(&id, old, new),
                    false => Vec::new(),
                };
                let table = |id| AlteredTable {
                    id,
                    old,
                    new,
                    new_ids,
                };
                let mut effects = Self::default();
                let changed = table(id);
                for action in actions {
                    changed.apply(action, &mut effects);
                }
                for partition in partitions.into_iter().map(table) {
                    for action in actions.iter().filter(|a| a.column_name().is_some()) {
                        partition.apply(action, &mut effects);
                    }
                    effects.requires.remove(&AttrTarget::object(partition.id));
                }
                // A partition uses its parent, but that is what is being altered.
                effects.requires.remove(&AttrTarget::object(step.id()));
                effects
            }
            MigrationStep::Comment(op) => Self {
                requires: BTreeSet::from([op.target().clone()]),
                ..Self::default()
            },
            MigrationStep::Grant(op) => Self::of_grant(op, step.id(), new, new_ids),
            MigrationStep::Sequence(SequenceOperation::AlterOwnership {
                schema,
                name,
                owned_by,
            }) => {
                let previous = old
                    .sequences
                    .iter()
                    .find(|s| &s.schema == schema && &s.name == name)
                    .and_then(|s| s.owned_by.clone())
                    .filter(|previous| Some(previous) != owned_by.as_ref());
                Self {
                    releases: previous.into_iter().collect(),
                    requires: owned_by
                        .iter()
                        .cloned()
                        .chain([AttrTarget::object(step.id())])
                        .collect(),
                    ..Self::default()
                }
            }
            // The owner is set by the step above. A sequence is created before
            // it, since the column's DEFAULT usually uses the sequence, and for
            // the same reason doesn't have to be dropped before it.
            MigrationStep::Sequence(_) => {
                let mut effects = Self::of_object(step, old, new, new_ids);
                let owner = |catalog: &Catalog| -> BTreeSet<AttrTarget> {
                    let dependencies = catalog.dependencies_of(&step.id()).iter();
                    let owner = dependencies.filter(|d| d.hold == Hold::GoesWith);
                    owner.map(|d| d.on.clone()).collect()
                };
                effects.releases = &effects.releases - &owner(old);
                effects.requires = &effects.requires - &owner(new);
                effects
            }
            MigrationStep::Index(IndexOperation::SetWithoutCluster { .. }) => Self {
                requires: BTreeSet::from([AttrTarget::object(step.id())]),
                ..Self::default()
            },
            MigrationStep::Domain(op) if op.operation_kind() == OperationKind::Alter => {
                Self::of_domain_alter(op, old, new)
            }
            MigrationStep::Type(TypeOperation::DropAttribute { attribute, .. }) => {
                let part = SubObject::Column {
                    name: attribute.clone(),
                };
                let removed = AttrTarget::part(step.id(), part.clone());
                Self {
                    releases: uses(&step.id(), Some(&part), old),
                    removes: along_with(removed, old, new_ids),
                    provides: BTreeSet::from([AttrTarget::object(step.id())]),
                    ..Self::default()
                }
            }
            MigrationStep::Type(TypeOperation::AddAttribute { attribute, .. }) => {
                let part = SubObject::Column {
                    name: attribute.clone(),
                };
                let mut requires = uses(&step.id(), Some(&part), new);
                requires.extend(uses(&step.id(), None, new));
                Self {
                    requires,
                    provides: BTreeSet::from([AttrTarget::object(step.id())]),
                    ..Self::default()
                }
            }
            MigrationStep::MaterializedView(op) if op.runs_query() => {
                let mut effects = Self::of_object(step, old, new, new_ids);
                effects.requires.extend(reached_by_query(&step.id(), new));
                effects
            }
            // The objects of the extension lose their old names.
            MigrationStep::Extension(ExtensionOperation::SetSchema { .. }) => Self {
                replaces: BTreeSet::from([AttrTarget::object(step.id())]),
                ..Self::of_object(step, old, new, new_ids)
            },
            _ => Self::of_object(step, old, new, new_ids),
        }
    }

    /// Something that uses the domain waits for what is set on it, and nothing
    /// waits for what is only taken away.
    fn of_domain_alter(op: &DomainOperation, old: &Catalog, new: &Catalog) -> Self {
        let id = op.db_object_id();
        let set = |part: SubObject| {
            let mut requires = uses(&id, Some(&part), new);
            requires.extend(uses(&id, None, new));
            Self {
                requires,
                provides: BTreeSet::from([AttrTarget::object(id.clone())]),
                ..Self::default()
            }
        };
        let take_away = |part: SubObject| Self {
            releases: uses(&id, Some(&part), old),
            ..Self::default()
        };
        let check = |name: &String| SubObject::DomainCheck { name: name.clone() };
        match op {
            // As with a column's, the cascade drops an old default first if it
            // uses something the plan drops.
            DomainOperation::AlterSetDefault { .. } => set(SubObject::DomainDefault),
            DomainOperation::AddConstraint {
                constraint_name, ..
            } => set(check(constraint_name)),
            DomainOperation::AlterDropDefault { .. } => take_away(SubObject::DomainDefault),
            DomainOperation::DropConstraint {
                constraint_name, ..
            } => take_away(check(constraint_name)),
            DomainOperation::AlterSetNotNull { .. }
            | DomainOperation::AlterDropNotNull { .. }
            | DomainOperation::Create { .. }
            | DomainOperation::Drop { .. } => Self::default(),
        }
    }

    /// A step that creates, drops or changes one whole object.
    fn of_object(
        step: &MigrationStep,
        old: &Catalog,
        new: &Catalog,
        new_ids: &HashSet<DbObjectId>,
    ) -> Self {
        let id = step.id();
        let object = AttrTarget::object(id.clone());
        match step.operation_kind() {
            OperationKind::Create => Self {
                requires: recorded_dependencies(&id, new),
                provides: along_with(object, new, new_ids),
                ..Self::default()
            },
            OperationKind::Drop => Self {
                releases: recorded_dependencies(&id, old),
                removes: along_with(object, old, new_ids),
                ..Self::default()
            },
            OperationKind::Alter => {
                let requires = recorded_dependencies(&id, new);
                Self {
                    releases: recorded_dependencies(&id, old)
                        .difference(&requires)
                        .cloned()
                        .collect(),
                    provides: BTreeSet::from([object]),
                    requires,
                    ..Self::default()
                }
            }
        }
    }

    /// A privilege on something the plan keeps is changed once that is in its
    /// final form. One on something the plan removes is revoked first.
    fn of_grant(
        op: &GrantOperation,
        id: DbObjectId,
        new: &Catalog,
        new_ids: &HashSet<DbObjectId>,
    ) -> Self {
        let targets: BTreeSet<AttrTarget> = match op {
            GrantOperation::Grant { grant } | GrantOperation::Revoke { grant } => {
                BTreeSet::from([grant.target.clone()])
            }
            GrantOperation::GrantColumns(grants) | GrantOperation::RevokeColumns(grants) => grants
                .privilege_columns
                .values()
                .flatten()
                .map(|column| AttrTarget::column(grants.relation.clone(), column))
                .collect(),
        };
        let grant = BTreeSet::from([AttrTarget::object(id.clone())]);
        if op.operation_kind() == OperationKind::Drop {
            let (requires, releases) = targets.into_iter().partition(|t| exists(t, new, new_ids));
            Self {
                releases,
                requires,
                removes: grant,
                ..Self::default()
            }
        } else {
            let mut requires = recorded_dependencies(&id, new);
            requires.extend(targets);
            Self {
                requires,
                provides: grant,
                ..Self::default()
            }
        }
    }
}

/// A table being altered.
struct AlteredTable<'a> {
    id: DbObjectId,
    old: &'a Catalog,
    new: &'a Catalog,
    new_ids: &'a HashSet<DbObjectId>,
}

impl AlteredTable<'_> {
    fn is(&self, schema: &str, name: &str) -> bool {
        matches!(&self.id, DbObjectId::Table { schema: s, name: n } if s == schema && n == name)
    }

    fn column(&self, name: &str) -> AttrTarget {
        AttrTarget::column(self.id.clone(), name)
    }

    /// What the column's type, DEFAULT and generation expression use.
    fn column_uses(&self, name: &str, catalog: &Catalog) -> BTreeSet<AttrTarget> {
        let dependencies = catalog.dependencies_of(&self.id).iter();
        dependencies
            .filter(|d| d.part.as_ref().and_then(SubObject::column) == Some(name))
            .map(|d| d.on.clone())
            .collect()
    }

    /// Adds what `action` does to `effects`. Actions on the same column keep the
    /// diff's order whatever they do, so nothing here has to express it.
    fn apply(&self, action: &ColumnAction, effects: &mut Effects) {
        match action {
            ColumnAction::Add { column } => {
                effects.provides.insert(self.column(&column.name));
                let requires = self.column_uses(&column.name, self.new);
                effects.requires.extend(requires);
                effects.requires.extend(uses(&self.id, None, self.new));
            }
            ColumnAction::Drop { name } => {
                let removed = along_with(self.column(name), self.old, self.new_ids);
                effects.removes.extend(removed);
                effects.releases.extend(self.column_uses(name, self.old));
            }
            ColumnAction::AlterType { name, .. } => {
                effects.changes.insert(self.column(name));
                effects.provides.insert(self.column(name));
                let part = SubObject::Column { name: name.clone() };
                let requires = uses(&self.id, Some(&part), self.new);
                let before = uses(&self.id, Some(&part), self.old);
                effects
                    .releases
                    .extend(before.difference(&requires).cloned());
                effects.requires.extend(requires);
                effects.requires.extend(uses(&self.id, None, self.new));
            }
            // Releases nothing: when the plan drops something the old default
            // uses, the cascade adds a DROP DEFAULT ahead of this.
            ColumnAction::SetDefault { name, .. } => {
                let part = SubObject::ColumnDefault {
                    column: name.clone(),
                };
                effects
                    .requires
                    .extend(uses(&self.id, Some(&part), self.new));
                effects.requires.extend(uses(&self.id, None, self.new));
            }
            ColumnAction::DropDefault { name } => {
                let part = SubObject::ColumnDefault {
                    column: name.clone(),
                };
                effects
                    .releases
                    .extend(uses(&self.id, Some(&part), self.old));
            }
            ColumnAction::DropGenerated { name } => {
                let part = SubObject::GeneratedExpression {
                    column: name.clone(),
                };
                effects
                    .releases
                    .extend(uses(&self.id, Some(&part), self.old));
            }
            // PostgreSQL keeps the columns of a primary key NOT NULL, so one the
            // plan drops goes first.
            ColumnAction::DropNotNull { name } => {
                for constraint in &self.old.constraints {
                    if let ConstraintType::PrimaryKey { key } = &constraint.constraint_type
                        && key.columns.contains(name)
                        && self.is(&constraint.schema, &constraint.table_name)
                    {
                        let key = AttrTarget::object(constraint.id());
                        effects.provides.insert(key);
                    }
                }
            }
            ColumnAction::SetNotNull { .. }
            | ColumnAction::AddIdentity { .. }
            | ColumnAction::SetIdentityKind { .. }
            | ColumnAction::SetIdentityOptions { .. }
            | ColumnAction::DropIdentity { .. }
            | ColumnAction::EnableRls
            | ColumnAction::DisableRls
            | ColumnAction::ForceRls
            | ColumnAction::NoForceRls
            | ColumnAction::SetStorageParameters(_)
            | ColumnAction::ResetStorageParameters(_) => {}
            // Everything else that is done to either table comes before or after.
            ColumnAction::AttachTo(_) | ColumnAction::DetachFrom(_) => {}
            ColumnAction::SetUnlogged(unlogged) => self.set_unlogged(*unlogged, effects),
        }
    }

    /// PostgreSQL refuses a foreign key from a logged table to an unlogged one.
    /// So of two tables that change, the one with the key becomes unlogged
    /// first, and logged last. A key the plan drops goes before the last change,
    /// and one it adds comes after both.
    fn set_unlogged(&self, unlogged: bool, effects: &mut Effects) {
        for constraint in self.old.constraints.iter().chain(&self.new.constraints) {
            let ConstraintType::ForeignKey {
                referenced_schema,
                referenced_table,
                ..
            } = &constraint.constraint_type
            else {
                continue;
            };
            let has_key = self.is(&constraint.schema, &constraint.table_name);
            let is_referenced = self.is(referenced_schema, referenced_table);
            if !has_key && !is_referenced {
                continue;
            }
            let key = AttrTarget::object(constraint.id());
            let is_last = if unlogged { is_referenced } else { has_key };
            if is_last {
                effects.provides.insert(key.clone());
            }
            effects.replaces.insert(key);
        }
    }
}

/// What is created or removed with `target`: also what goes with it, and with
/// that in turn. Something the new catalog has isn't in here, since a step of its
/// own creates it, or takes it out of the way first.
fn along_with(
    target: AttrTarget,
    catalog: &Catalog,
    new_ids: &HashSet<DbObjectId>,
) -> BTreeSet<AttrTarget> {
    let mut along = BTreeSet::new();
    let mut to_visit = vec![target];
    while let Some(target) = to_visit.pop() {
        for (dependent, hold) in catalog.reverse_deps.get(&target).into_iter().flatten() {
            if *hold == Hold::GoesWith
                && !new_ids.contains(&dependent.object)
                && !along.contains(dependent)
            {
                to_visit.push(dependent.clone());
            }
        }
        along.insert(target);
    }
    along
}

/// Everything an object uses.
fn recorded_dependencies(id: &DbObjectId, catalog: &Catalog) -> BTreeSet<AttrTarget> {
    let dependencies = catalog.dependencies_of(id).iter();
    dependencies.map(|d| d.on.clone()).collect()
}

/// Everything that running the query of `id` uses, also through the views and
/// functions in it. Creating something that isn't run only needs what it names,
/// but one of these in its old form would give the wrong rows. Reading a table
/// runs nothing of the table's.
fn reached_by_query(id: &DbObjectId, catalog: &Catalog) -> BTreeSet<AttrTarget> {
    let mut reached = BTreeSet::new();
    let mut to_visit = vec![id.clone()];
    while let Some(id) = to_visit.pop() {
        for target in recorded_dependencies(&id, catalog) {
            if !matches!(target.object, DbObjectId::Table { .. }) && !reached.contains(&target) {
                to_visit.push(target.object.clone());
            }
            reached.insert(target);
        }
    }
    reached
}

/// What one part of an object uses, or what the object uses as a whole. The last
/// includes what a `-- require:` header says, so any change that adds something
/// to the object may be what needs it.
fn uses(id: &DbObjectId, part: Option<&SubObject>, catalog: &Catalog) -> BTreeSet<AttrTarget> {
    let dependencies = catalog.dependencies_of(id).iter();
    dependencies
        .filter(|d| d.part.as_ref() == part)
        .map(|d| d.on.clone())
        .collect()
}

/// Whether `catalog`, whose objects are `ids`, has the target.
fn exists(target: &AttrTarget, catalog: &Catalog, ids: &HashSet<DbObjectId>) -> bool {
    match (&target.object, target.column_name()) {
        (DbObjectId::Table { schema, name }, Some(column)) => catalog
            .find_table(schema, name)
            .is_some_and(|t| t.columns.iter().any(|c| c.name == column)),
        (
            DbObjectId::View { schema, name } | DbObjectId::MaterializedView { schema, name },
            Some(column),
        ) => catalog
            .find_view(schema, name)
            .is_some_and(|v| v.columns.iter().any(|c| c.name == column)),
        (object, _) => Catalog::id_present_in(ids, object),
    }
}

/// The `(before, after)` pairs of step positions the module's three rules give.
pub fn ordering_edges(
    steps: &[MigrationStep],
    old: &Catalog,
    new: &Catalog,
) -> Vec<(usize, usize)> {
    type ByObject = BTreeMap<DbObjectId, Vec<(AttrTarget, usize)>>;
    let mut releases = ByObject::new();
    let mut removes = ByObject::new();
    let mut provides = ByObject::new();
    let mut requires = ByObject::new();
    let new_ids = new.object_ids();
    for (i, step) in steps.iter().enumerate() {
        let effects = Effects::of(step, old, new, &new_ids);
        let mut removed = effects.removes;
        removed.extend(effects.changes);
        removed.extend(effects.replaces);
        for (targets, by_object) in [
            (effects.releases, &mut releases),
            (removed, &mut removes),
            (effects.provides, &mut provides),
            (effects.requires, &mut requires),
        ] {
            for target in targets {
                by_object
                    .entry(target.object.clone())
                    .or_default()
                    .push((target, i));
            }
        }
    }

    let mut edges = Vec::new();
    for (earlier, later) in [
        (&releases, &removes),
        (&removes, &provides),
        (&provides, &requires),
    ] {
        for (object, befores) in earlier {
            let Some(afters) = later.get(object) else {
                continue;
            };
            for (before, i) in befores {
                for (after, j) in afters {
                    if i != j && before.overlaps(after) {
                        edges.push((*i, *j));
                    }
                }
            }
        }
    }
    edges
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::target::SubObject;

    /// Changing one column has nothing to do with another, but something that
    /// uses the whole table waits for both.
    #[test]
    fn a_part_overlaps_its_whole_and_not_its_siblings() {
        let table = DbObjectId::Table {
            schema: "public".to_string(),
            name: "t".to_string(),
        };
        let a = AttrTarget::column(table.clone(), "a");
        let b = AttrTarget::column(table.clone(), "b");
        let whole = AttrTarget::object(table);
        assert!(a.overlaps(&whole) && whole.overlaps(&a));
        assert!(!a.overlaps(&b));

        let default = |column: &str| {
            let column = column.to_string();
            AttrTarget::part(whole.object.clone(), SubObject::ColumnDefault { column })
        };
        assert!(default("a").overlaps(&a) && whole.overlaps(&default("a")));
        assert!(!default("a").overlaps(&b) && !default("a").overlaps(&default("b")));
    }
}
