//! What a plan has to recreate around what it removes or changes.

use crate::catalog::dependency::Hold;
use crate::catalog::target::{AttrTarget, SubObject};
use crate::catalog::{Catalog, id::DbObjectId};
use crate::diff;
use crate::diff::conversions::Conversions;
use crate::diff::effects::Effects;
use crate::diff::operations::MigrationStep;
use std::collections::BTreeSet;
use std::iter::successors;

/// Adds what a plan has to drop and create again because of what it removes or
/// changes.
///
/// PostgreSQL refuses to drop something, or to change a column's type, while
/// something else uses it. Whatever that is has to go first and come back after,
/// and so does whatever uses that: a view calling a dropped function, a view on
/// that view, a policy calling it. This covers something recreated under the same
/// identity, such as a view whose columns change, and something replaced under
/// another, such as a function whose arguments change.
///
/// Only what uses the changed column itself is in the way of a type change. A
/// function that takes or returns the table's row type isn't, nor is a trigger
/// that names no column.
pub fn expand(
    steps: Vec<MigrationStep>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> Vec<MigrationStep> {
    let new_ids = new_catalog.object_ids();
    let (mut removed, mut changed) = (BTreeSet::new(), BTreeSet::new());
    for step in &steps {
        let effects = Effects::of(step, old_catalog, new_catalog, &new_ids);
        removed.extend(effects.removes);
        changed.extend(effects.changes);
    }

    let dependents =
        |target: &AttrTarget| old_catalog.reverse_deps.get(target).into_iter().flatten();
    // What a removed column has, such as its DEFAULT, goes with the column.
    let is_removed = |target: &AttrTarget| {
        successors(Some(target.clone()), AttrTarget::parent).any(|t| removed.contains(&t))
    };
    let steps_aside = |target: &AttrTarget| match is_removed(target) {
        true => None,
        false => what_steps_aside(target),
    };

    let mut to_visit: Vec<AttrTarget> = removed.iter().cloned().collect();
    for target in &changed {
        // PostgreSQL rebuilds an index or a constraint on the column by itself.
        let in_the_way = dependents(target).filter(|(_, hold)| *hold == Hold::Blocks);
        let in_the_way = in_the_way.map(|(dependent, _)| dependent);
        to_visit.extend(in_the_way.filter_map(steps_aside));
    }
    let mut gone: BTreeSet<AttrTarget> = BTreeSet::new();
    while let Some(target) = to_visit.pop() {
        if gone.contains(&target) {
            continue;
        }
        let dependents = dependents(&target).map(|(dependent, _)| dependent);
        to_visit.extend(dependents.filter_map(steps_aside));
        gone.insert(target);
    }
    if gone.is_empty() {
        return steps;
    }

    // One diff takes away what has to go, and another builds the rest on what is
    // kept. Something recreated is new to the second one, so its privileges and
    // comments follow as they do for any new object.
    let kept = old_catalog.without(&gone);
    let conversions = Conversions::new(old_catalog, &kept, new_catalog);
    let mut steps = diff::diff_objects(old_catalog, &kept, &conversions);
    steps.extend(diff::diff_all_with(&kept, new_catalog, &conversions));
    steps
}

/// What the plan takes away and puts back when something `target` uses has to be
/// dropped, or `None` if it can't.
///
/// Recreating a table would lose its rows, and a domain can't be dropped while a
/// column has it as its type. So a DEFAULT or a domain's CHECK goes alone when it
/// is the part that uses what is dropped. A generated column goes as a whole,
/// since PostgreSQL computes its values again. Nothing can be done about a
/// column's type, and PostgreSQL rejects the drop, naming the column.
///
/// An attribute of a composite type put back alone would come after the others,
/// so the whole type goes.
///
/// Dropping and setting a default only changes the catalog, so each takes an
/// instant `ACCESS EXCLUSIVE` lock with no rewrite or scan, but the lock is held
/// until the section commits. Adding a CHECK to a domain also scans the tables
/// that use it.
fn what_steps_aside(target: &AttrTarget) -> Option<AttrTarget> {
    match &target.sub {
        Some(
            SubObject::ColumnDefault { .. }
            | SubObject::DomainDefault
            | SubObject::DomainCheck { .. },
        ) => return Some(target.clone()),
        Some(SubObject::GeneratedExpression { column }) => {
            return Some(AttrTarget::column(target.object.clone(), column));
        }
        Some(SubObject::Column { .. }) if !matches!(target.object, DbObjectId::Type { .. }) => {
            return None;
        }
        Some(SubObject::Column { .. }) | None => {}
    }
    let can_go = match &target.object {
        DbObjectId::View { .. }
        | DbObjectId::MaterializedView { .. }
        | DbObjectId::Type { .. }
        | DbObjectId::Domain { .. }
        | DbObjectId::Collation { .. }
        | DbObjectId::Function { .. }
        | DbObjectId::Procedure { .. }
        | DbObjectId::Aggregate { .. }
        | DbObjectId::Operator { .. }
        | DbObjectId::Cast { .. }
        | DbObjectId::Index { .. }
        | DbObjectId::Constraint { .. }
        | DbObjectId::Trigger { .. }
        | DbObjectId::Policy { .. } => true,
        // Dropping one of these loses data: rows, a sequence's position, or
        // everything inside a schema or extension.
        DbObjectId::Table { .. }
        | DbObjectId::Sequence { .. }
        | DbObjectId::Schema { .. }
        | DbObjectId::Extension { .. } => false,
        // Not objects of their own. They go with what they are on.
        DbObjectId::Grant { .. } | DbObjectId::Comment { .. } => false,
    };
    can_go.then(|| target.object.clone().into())
}
