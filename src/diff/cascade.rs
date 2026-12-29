//! What a plan has to recreate around what it removes or changes.

use crate::catalog::dependency::Hold;
use crate::catalog::target::{AttrTarget, SubObject};
use crate::catalog::{Catalog, id::DbObjectId};
use crate::diff;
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
    let may_go = |target: &AttrTarget| can_step_aside(target) && !is_removed(target);

    let mut to_visit: Vec<AttrTarget> = removed.iter().cloned().collect();
    for target in &changed {
        // PostgreSQL rebuilds an index or a constraint on the column by itself.
        let in_the_way = dependents(target).filter(|(_, hold)| *hold == Hold::Blocks);
        let in_the_way = in_the_way.map(|(dependent, _)| dependent);
        to_visit.extend(in_the_way.filter(|d| may_go(d)).cloned());
    }
    let mut gone: BTreeSet<AttrTarget> = BTreeSet::new();
    while let Some(target) = to_visit.pop() {
        if gone.contains(&target) {
            continue;
        }
        let dependents = dependents(&target).map(|(dependent, _)| dependent);
        to_visit.extend(dependents.filter(|d| may_go(d)).cloned());
        gone.insert(target);
    }
    if gone.is_empty() {
        return steps;
    }

    // One diff takes away what has to go, and another builds the rest on what is
    // kept. Something recreated is new to the second one, so its privileges and
    // comments follow as they do for any new object.
    let kept = old_catalog.without(&gone);
    let mut steps = diff::diff_objects(old_catalog, &kept);
    steps.extend(diff::diff_all(&kept, new_catalog));
    steps
}

/// Whether the plan may take away something it keeps and put it back, because
/// something it uses has to be dropped.
///
/// Recreating a table would lose its rows, and a domain can't be dropped while a
/// column has it as its type. So a DEFAULT or a domain's CHECK goes alone when it
/// is the part that uses what is dropped. Nothing can be done about a column's
/// type or generation expression, and PostgreSQL rejects the drop, naming the
/// column.
///
/// Dropping and setting a default only changes the catalog, so each takes an
/// instant `ACCESS EXCLUSIVE` lock with no rewrite or scan, but the lock is held
/// until the section commits. Adding a CHECK to a domain also scans the tables
/// that use it.
fn can_step_aside(target: &AttrTarget) -> bool {
    if let Some(part) = &target.sub {
        return match part {
            SubObject::ColumnDefault { .. }
            | SubObject::DomainDefault
            | SubObject::DomainCheck { .. } => true,
            SubObject::Column { .. } | SubObject::GeneratedExpression { .. } => false,
        };
    }
    match &target.object {
        DbObjectId::View { .. }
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
    }
}
