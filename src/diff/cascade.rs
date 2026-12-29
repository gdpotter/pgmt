use crate::catalog::constraint::ConstraintType;
use crate::catalog::dependency::Hold;
use crate::catalog::target::{AttrTarget, SubObject};
use crate::catalog::{Catalog, id::DbObjectId};
use crate::diff;
use crate::diff::operations::{
    ColumnAction, MigrationStep, OperationKind, SequenceOperation, TableOperation,
};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Given a base list of steps, adds drop/recreate steps for dependent objects that must cascade.
/// Also filters out a DROP SEQUENCE for an owned sequence when the owning table is also being
/// dropped, since dropping the table drops it.
pub fn expand(
    steps: Vec<MigrationStep>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> Vec<MigrationStep> {
    // What the plan already drops. CREATE OR REPLACE doesn't drop, so an object
    // only replaced in place is not in here and still needs a cascaded DROP.
    let dropped: BTreeSet<DbObjectId> = steps
        .iter()
        .filter(|step| step.operation_kind() == OperationKind::Drop)
        .map(|step| step.id())
        .collect();

    // Objects PostgreSQL refuses to keep across an `ALTER COLUMN ... TYPE` or
    // `DROP COLUMN` have to go too.
    //
    // PostgreSQL refuses a column type change only for objects that depend on that
    // column itself (`pg_depend.refobjsubid = attnum`): views, BEGIN ATOMIC
    // routines, policies, triggers naming the column in `UPDATE OF` or WHEN, plus
    // FK constraints on either side. An object that depends on the table as a
    // whole does not block it. That covers routines that take, return or declare
    // the table's row type (`%ROWTYPE`, `RETURNS ledger`), non-ATOMIC SQL bodies,
    // and triggers that name no column. None of those are dropped here.
    let dropped_columns = altered_columns(&steps, |action| match action {
        ColumnAction::Drop { name } => Some(name),
        _ => None,
    });
    let retyped_columns = altered_columns(&steps, |action| match action {
        ColumnAction::AlterType { name, .. } => Some(name),
        _ => None,
    });
    let mut in_the_way = foreign_keys_on(&retyped_columns, old_catalog);
    for column in dropped_columns.iter().chain(&retyped_columns) {
        let dependents = old_catalog.reverse_deps.get(column).into_iter().flatten();
        let blocking = dependents.filter(|(_, hold)| *hold == Hold::Blocks);
        in_the_way.extend(blocking.map(|(dependent, _)| dependent.clone()));
    }

    // Everything built on what goes has to go before it and come back after (a
    // view calling a dropped function, a view on that view, a policy calling it).
    // That covers both a recreate (the same object dropped and created, e.g. a
    // view whose columns change) and an identity change (e.g. a function whose
    // signature changes, so the old and new functions have different ids).
    //
    // What a dropped column has, such as its DEFAULT, goes with the column.
    let may_go = |target: &AttrTarget| {
        can_step_aside(target) && !dropped_columns.iter().any(|c| c.overlaps(target))
    };
    let mut gone: BTreeSet<AttrTarget> = BTreeSet::new();
    let mut to_visit: Vec<AttrTarget> = in_the_way.into_iter().filter(may_go).collect();
    to_visit.extend(dropped.into_iter().map(AttrTarget::object));
    while let Some(target) = to_visit.pop() {
        if gone.contains(&target) {
            continue;
        }
        let dependents = old_catalog.reverse_deps.get(&target).into_iter().flatten();
        let dependents = dependents.map(|(dependent, _)| dependent);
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
    filter_owned_sequence_drops(steps, old_catalog)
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

/// Filter out DROP SEQUENCE steps for sequences that are owned by tables that are also
/// being dropped. When a table with a SERIAL column is dropped, PostgreSQL automatically
/// drops the owned sequence, so an explicit DROP SEQUENCE would fail.
fn filter_owned_sequence_drops(
    steps: Vec<MigrationStep>,
    old_catalog: &Catalog,
) -> Vec<MigrationStep> {
    let tables_being_dropped: HashSet<(String, String)> = steps
        .iter()
        .filter_map(|step| {
            if let MigrationStep::Table(TableOperation::Drop { schema, name }) = step {
                Some((schema.clone(), name.clone()))
            } else {
                None
            }
        })
        .collect();

    if tables_being_dropped.is_empty() {
        return steps;
    }

    let sequence_owners: HashMap<(String, String), (String, String)> = old_catalog
        .sequences
        .iter()
        .filter_map(|seq| {
            let owner = seq.owned_by.as_ref()?;
            Some((
                (seq.schema.clone(), seq.name.clone()),
                owner.schema_and_name(),
            ))
        })
        .collect();

    steps
        .into_iter()
        .filter(|step| {
            if let MigrationStep::Sequence(SequenceOperation::Drop { schema, name }) = step
                && let Some((owner_schema, owner_table)) =
                    sequence_owners.get(&(schema.clone(), name.clone()))
                && tables_being_dropped.contains(&(owner_schema.clone(), owner_table.clone()))
            {
                return false;
            }
            true
        })
        .collect()
}

/// The columns of tables that the plan alters with an action `column` accepts,
/// by the name it returns.
fn altered_columns(
    steps: &[MigrationStep],
    column: impl Fn(&ColumnAction) -> Option<&String>,
) -> BTreeSet<AttrTarget> {
    let mut columns = BTreeSet::new();
    for step in steps {
        if let MigrationStep::Table(TableOperation::Alter { actions, .. }) = step {
            let names = actions.iter().filter_map(&column);
            columns.extend(names.map(|name| AttrTarget::column(step.id(), name)));
        }
    }
    columns
}

/// The foreign keys from or to one of `columns`. The two sides of a foreign key
/// have to be comparable, also while only one of them has its new type.
fn foreign_keys_on(columns: &BTreeSet<AttrTarget>, catalog: &Catalog) -> Vec<AttrTarget> {
    let any_in = |schema: &str, table: &str, names: &[String]| {
        let table = DbObjectId::Table {
            schema: schema.to_string(),
            name: table.to_string(),
        };
        let mut names = names.iter();
        names.any(|name| columns.contains(&AttrTarget::column(table.clone(), name)))
    };
    let foreign_keys = catalog.constraints.iter().filter(|constraint| {
        let ConstraintType::ForeignKey {
            columns: referencing,
            referenced_schema,
            referenced_table,
            referenced_columns,
            ..
        } = &constraint.constraint_type
        else {
            return false;
        };
        any_in(&constraint.schema, &constraint.table_name, referencing)
            || any_in(referenced_schema, referenced_table, referenced_columns)
    });
    foreign_keys
        .map(|constraint| constraint.id().into())
        .collect()
}
