//! What a step does to the objects around it, and the order that follows.
//!
//! A step stops using some things, removes some, creates some, and uses some.
//! Two steps have to run in a certain order only when those overlap, so
//! [`ordering_edges`] derives every dependency edge of a plan from the
//! [`Effects`] of its steps:
//!
//! 1. a step that stops using something runs before the one that removes it;
//! 2. something is removed before it is created again;
//! 3. something is created before a step that uses it.
//!
//! What a step releases or destroys is read from the old catalog, and what it
//! provides or requires from the new one.

use crate::catalog::Catalog;
use crate::catalog::constraint::ConstraintType;
use crate::catalog::domain::Domain;
use crate::catalog::id::DbObjectId;
use crate::catalog::table::{Column, Table};
use crate::catalog::target::AttrTarget;
use crate::diff::operations::{
    ColumnAction, DomainOperation, ExtensionOperation, GrantOperation, IndexOperation,
    MigrationStep, OperationKind, SequenceOperation, SqlRenderer, TableOperation,
};
use std::collections::{BTreeMap, BTreeSet, HashSet};

#[derive(Debug, Default)]
pub struct Effects {
    /// What the step stops using.
    releases: BTreeSet<AttrTarget>,
    /// What the step removes, or changes in a way PostgreSQL refuses while
    /// something uses it.
    destroys: BTreeSet<AttrTarget>,
    /// What exists, in its new form, once the step has run.
    provides: BTreeSet<AttrTarget>,
    /// What has to exist in its new form for the step to run.
    requires: BTreeSet<AttrTarget>,
}

impl Effects {
    /// `new_ids` are the [`Catalog::object_ids`] of `new`.
    fn of(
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
                let table = AlteredTable::new(schema, name, old, new);
                let mut effects = Self::default();
                for action in actions {
                    table.apply(action, &mut effects);
                }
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
            MigrationStep::Index(IndexOperation::SetWithoutCluster { .. }) => Self {
                requires: BTreeSet::from([AttrTarget::object(step.id())]),
                ..Self::default()
            },
            MigrationStep::Domain(op) if op.operation_kind() == OperationKind::Alter => {
                Self::of_domain_alter(op, old, new)
            }
            // The objects of the extension lose their old names.
            MigrationStep::Extension(ExtensionOperation::SetSchema { .. }) => Self {
                destroys: BTreeSet::from([AttrTarget::object(step.id())]),
                ..Self::of_object(step, old, new)
            },
            _ => Self::of_object(step, old, new),
        }
    }

    /// Something that uses the domain waits for what is set on it, and nothing
    /// waits for what is only taken away.
    fn of_domain_alter(op: &DomainOperation, old: &Catalog, new: &Catalog) -> Self {
        let id = op.db_object_id();
        let DbObjectId::Domain { schema, name } = &id else {
            return Self::default();
        };
        let before = old.find_domain(schema, name);
        let after = new.find_domain(schema, name);
        let check = |domain: Option<&Domain>, name: &str| -> Vec<DbObjectId> {
            domain
                .into_iter()
                .flat_map(|d| &d.check_constraints)
                .filter(|c| c.name == name)
                .flat_map(|c| c.depends_on.iter().cloned())
                .collect()
        };
        let set = |dependencies: &[DbObjectId]| {
            let known = after.map_or(&[][..], |d| &d.depends_on);
            let mut requires = targets(dependencies, new);
            requires.extend(unattributed_dependencies(&id, known, new));
            Self {
                requires,
                provides: BTreeSet::from([AttrTarget::object(id.clone())]),
                ..Self::default()
            }
        };
        let take_away = |dependencies: &[DbObjectId]| Self {
            releases: targets(dependencies, old),
            ..Self::default()
        };
        match op {
            // As with a column's, the cascade drops an old default first if it
            // uses something the plan drops.
            DomainOperation::AlterSetDefault { .. } => {
                set(after.map_or(&[][..], |d| &d.default_depends_on))
            }
            DomainOperation::AddConstraint {
                constraint_name, ..
            } => set(&check(after, constraint_name)),
            DomainOperation::AlterDropDefault { .. } => {
                take_away(before.map_or(&[][..], |d| &d.default_depends_on))
            }
            DomainOperation::DropConstraint {
                constraint_name, ..
            } => take_away(&check(before, constraint_name)),
            DomainOperation::AlterSetNotNull { .. }
            | DomainOperation::AlterDropNotNull { .. }
            | DomainOperation::Create { .. }
            | DomainOperation::Drop { .. } => Self::default(),
        }
    }

    /// A step that creates, drops or changes one whole object.
    fn of_object(step: &MigrationStep, old: &Catalog, new: &Catalog) -> Self {
        let id = step.id();
        let object = AttrTarget::object(id.clone());
        match step.operation_kind() {
            OperationKind::Create => Self {
                requires: recorded_dependencies(&id, new),
                provides: [object]
                    .into_iter()
                    .chain(inline_primary_key(&id, new))
                    .collect(),
                ..Self::default()
            },
            OperationKind::Drop => Self {
                releases: recorded_dependencies(&id, old),
                destroys: [object]
                    .into_iter()
                    .chain(inline_primary_key(&id, old))
                    .collect(),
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
                destroys: grant,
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

/// A table being altered, as each of the two catalogs has it.
struct AlteredTable<'a> {
    id: DbObjectId,
    old_table: Option<&'a Table>,
    new_table: Option<&'a Table>,
    old: &'a Catalog,
    new: &'a Catalog,
}

impl<'a> AlteredTable<'a> {
    fn new(schema: &str, name: &str, old: &'a Catalog, new: &'a Catalog) -> Self {
        Self {
            id: DbObjectId::Table {
                schema: schema.to_string(),
                name: name.to_string(),
            },
            old_table: old.find_table(schema, name),
            new_table: new.find_table(schema, name),
            old,
            new,
        }
    }

    fn column(&self, name: &str) -> AttrTarget {
        AttrTarget::column(self.id.clone(), name)
    }

    fn old_column(&self, name: &str) -> Option<&'a Column> {
        self.old_table?.columns.iter().find(|c| c.name == name)
    }

    fn new_column(&self, name: &str) -> Option<&'a Column> {
        self.new_table?.columns.iter().find(|c| c.name == name)
    }

    fn unattributed_dependencies(&self) -> BTreeSet<AttrTarget> {
        let columns = self.new_table.map_or(&[][..], |t| &t.columns);
        let known = columns
            .iter()
            .flat_map(|c| c.depends_on.iter().chain(&c.expression_depends_on));
        unattributed_dependencies(&self.id, known, self.new)
    }

    /// Adds what `action` does to `effects`. Actions on the same column keep the
    /// diff's order whatever they do, so nothing here has to express it.
    fn apply(&self, action: &ColumnAction, effects: &mut Effects) {
        match action {
            ColumnAction::Add { column } => {
                effects.provides.insert(self.column(&column.name));
                effects
                    .requires
                    .extend(targets(&column.depends_on, self.new));
                effects
                    .requires
                    .extend(targets(&column.expression_depends_on, self.new));
                effects.requires.extend(self.unattributed_dependencies());
            }
            ColumnAction::Drop { name } => {
                effects.destroys.insert(self.column(name));
                if let Some(column) = self.old_column(name) {
                    effects
                        .releases
                        .extend(targets(&column.depends_on, self.old));
                    effects
                        .releases
                        .extend(targets(&column.expression_depends_on, self.old));
                }
            }
            ColumnAction::AlterType { name, .. } => {
                effects.destroys.insert(self.column(name));
                effects.provides.insert(self.column(name));
                let new = self
                    .new_column(name)
                    .map(|c| targets(&c.depends_on, self.new))
                    .unwrap_or_default();
                if let Some(column) = self.old_column(name) {
                    let old = targets(&column.depends_on, self.old);
                    effects.releases.extend(old.difference(&new).cloned());
                }
                effects.requires.extend(new);
                effects.requires.extend(self.unattributed_dependencies());
            }
            // Releases nothing: when the plan drops something the old default
            // uses, the cascade adds a DROP DEFAULT ahead of this.
            ColumnAction::SetDefault { name, .. } => {
                if let Some(column) = self.new_column(name) {
                    effects
                        .requires
                        .extend(targets(&column.expression_depends_on, self.new));
                }
                effects.requires.extend(self.unattributed_dependencies());
            }
            ColumnAction::DropDefault { name } | ColumnAction::DropGenerated { name } => {
                if let Some(column) = self.old_column(name) {
                    effects
                        .releases
                        .extend(targets(&column.expression_depends_on, self.old));
                }
            }
            // What depends on a key, such as a foreign key or a view grouping by
            // it, is recorded as using its columns. So adding or dropping one
            // changes them. A comment on the key names the constraint.
            ColumnAction::AddPrimaryKey { constraint } => {
                effects
                    .provides
                    .extend(constraint.key.columns.iter().map(|c| self.column(c)));
                effects
                    .provides
                    .extend(inline_primary_key(&self.id, self.new));
            }
            ColumnAction::DropPrimaryKey { constraint } => {
                effects
                    .destroys
                    .extend(constraint.key.columns.iter().map(|c| self.column(c)));
                effects
                    .destroys
                    .extend(inline_primary_key(&self.id, self.old));
            }
            ColumnAction::SetNotNull { .. }
            | ColumnAction::DropNotNull { .. }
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
            let is = |schema: &str, name: &str| matches!(&self.id, DbObjectId::Table { schema: s, name: n } if s == schema && n == name);
            let has_key = is(&constraint.schema, &constraint.table_name);
            let is_referenced = is(referenced_schema, referenced_table);
            if !has_key && !is_referenced {
                continue;
            }
            let key = AttrTarget::object(constraint.id());
            let is_last = if unlogged { is_referenced } else { has_key };
            if is_last {
                effects.provides.insert(key.clone());
            }
            effects.destroys.insert(key);
        }
    }
}

/// What a recorded dependency points at. A column's owner is a table or a view,
/// which the recorded id doesn't say.
fn target(dependency: &DbObjectId, catalog: &Catalog) -> AttrTarget {
    let DbObjectId::Column {
        schema,
        table,
        column,
    } = dependency
    else {
        return AttrTarget::object(dependency.clone());
    };
    let (schema, name) = (schema.clone(), table.clone());
    let owner = if catalog.find_view(&schema, &name).is_some() {
        DbObjectId::View { schema, name }
    } else {
        DbObjectId::Table { schema, name }
    };
    AttrTarget::column(owner, column)
}

fn targets<'a>(
    dependencies: impl IntoIterator<Item = &'a DbObjectId>,
    catalog: &Catalog,
) -> BTreeSet<AttrTarget> {
    dependencies
        .into_iter()
        .map(|dependency| target(dependency, catalog))
        .collect()
}

fn recorded_dependencies(id: &DbObjectId, catalog: &Catalog) -> BTreeSet<AttrTarget> {
    targets(catalog.forward_deps.get(id).into_iter().flatten(), catalog)
}

/// Dependencies recorded for an object that aren't among those `known` to come
/// from one of its parts, such as a `-- require:` header. Any change that adds
/// something to the object may be what needs them.
fn unattributed_dependencies<'a>(
    id: &DbObjectId,
    known: impl IntoIterator<Item = &'a DbObjectId>,
    catalog: &Catalog,
) -> BTreeSet<AttrTarget> {
    let known: BTreeSet<&DbObjectId> = known.into_iter().collect();
    let recorded = catalog.forward_deps.get(id).into_iter().flatten();
    targets(recorded.filter(|dep| !known.contains(dep)), catalog)
}

/// A table's primary key, which is part of the table's own steps but is a
/// constraint to anything that names it, such as a comment.
fn inline_primary_key(id: &DbObjectId, catalog: &Catalog) -> Option<AttrTarget> {
    let DbObjectId::Table { schema, name } = id else {
        return None;
    };
    let key = catalog.find_table(schema, name)?.primary_key.as_ref()?;
    Some(AttrTarget::object(DbObjectId::Constraint {
        schema: schema.clone(),
        table: name.clone(),
        name: key.name.clone(),
    }))
}

/// Whether `catalog`, whose objects are `ids`, has the target.
fn exists(target: &AttrTarget, catalog: &Catalog, ids: &HashSet<DbObjectId>) -> bool {
    match (&target.object, target.column_name()) {
        (DbObjectId::Table { schema, name }, Some(column)) => catalog
            .find_table(schema, name)
            .is_some_and(|t| t.columns.iter().any(|c| c.name == column)),
        (DbObjectId::View { schema, name }, Some(column)) => catalog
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
    let mut destroys = ByObject::new();
    let mut provides = ByObject::new();
    let mut requires = ByObject::new();
    let new_ids = new.object_ids();
    for (i, step) in steps.iter().enumerate() {
        let effects = Effects::of(step, old, new, &new_ids);
        for (targets, by_object) in [
            (effects.releases, &mut releases),
            (effects.destroys, &mut destroys),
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
        (&releases, &destroys),
        (&destroys, &provides),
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
    use crate::catalog::constraint::Key;
    use crate::catalog::table::PrimaryKey;
    use crate::diff::operations::{ConstraintIdentifier, ConstraintOperation};

    fn key_step(action: fn(PrimaryKey) -> ColumnAction) -> MigrationStep {
        MigrationStep::Table(TableOperation::Alter {
            schema: "public".to_string(),
            name: "parent".to_string(),
            actions: vec![action(PrimaryKey {
                name: "parent_pkey".to_string(),
                key: Key {
                    columns: vec!["id".to_string()],
                    ..Default::default()
                },
                comment: None,
            })],
        })
    }

    /// A catalog in which the foreign key `child.fk` uses `parent.id`.
    fn catalog_with_foreign_key() -> (Catalog, DbObjectId) {
        let foreign_key = DbObjectId::Constraint {
            schema: "public".to_string(),
            table: "child".to_string(),
            name: "fk".to_string(),
        };
        let mut catalog = Catalog::empty();
        catalog.forward_deps.insert(
            foreign_key.clone(),
            vec![DbObjectId::Column {
                schema: "public".to_string(),
                table: "parent".to_string(),
                column: "id".to_string(),
            }],
        );
        (catalog, foreign_key)
    }

    /// A foreign key is recorded as using the key's column, not the key.
    #[test]
    fn foreign_key_is_dropped_before_the_primary_key() {
        let (old, _) = catalog_with_foreign_key();
        let steps = [
            key_step(|constraint| ColumnAction::DropPrimaryKey { constraint }),
            MigrationStep::Constraint(ConstraintOperation::Drop(ConstraintIdentifier {
                schema: "public".to_string(),
                table_name: "child".to_string(),
                name: "fk".to_string(),
            })),
        ];
        assert_eq!(ordering_edges(&steps, &old, &Catalog::empty()), [(1, 0)]);
    }

    #[test]
    fn primary_key_is_provided_to_what_uses_its_column() {
        let (new, foreign_key) = catalog_with_foreign_key();
        let add = key_step(|constraint| ColumnAction::AddPrimaryKey { constraint });
        let provided = Effects::of(&add, &Catalog::empty(), &new, &new.object_ids()).provides;
        let required = recorded_dependencies(&foreign_key, &new);
        assert!(
            required
                .iter()
                .all(|r| provided.iter().any(|p| p.overlaps(r)))
        );
    }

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
    }
}
