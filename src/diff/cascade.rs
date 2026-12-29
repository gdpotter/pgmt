use crate::catalog::constraint::ConstraintType;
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

    // Every object the plan drops is a root: its dependents must be dropped
    // before it and recreated after. That covers both a recreate (the same object
    // dropped and created, e.g. a view whose columns change) and an identity
    // change (e.g. a function whose signature changes, so the old and new
    // functions have different ids).
    let mut roots: BTreeSet<DbObjectId> = dropped.clone();

    // Objects PostgreSQL refuses to keep across an `ALTER COLUMN ... TYPE` or
    // `DROP COLUMN` are roots too.
    //
    // PostgreSQL refuses a column type change only for objects that depend on that
    // column itself (`pg_depend.refobjsubid = attnum`): views, BEGIN ATOMIC
    // routines, policies, triggers naming the column in `UPDATE OF` or WHEN, plus
    // FK constraints on either side. An object that depends on the table as a
    // whole does not block it. That covers routines that take, return or declare
    // the table's row type (`%ROWTYPE`, `RETURNS ledger`), non-ATOMIC SQL bodies,
    // and triggers that name no column. None of those are dropped here.
    roots.extend(fk_constraints_affected_by_type_changes(&steps, old_catalog));
    let affected_columns = columns_being_dropped(&steps)
        .into_iter()
        .chain(columns_with_type_changes_ids(&steps));
    for column_id in affected_columns {
        if let Some(deps) = old_catalog.reverse_deps.get(&column_id) {
            roots.extend(deps.iter().cloned());
        }
    }

    // Dropping a root drops everything built on it, so every root's dependents are
    // recreated too (a view calling a cascaded function, a view on that view, a
    // policy calling it).
    //
    // [`can_recreate`] says which kinds of object that applies to. A domain is
    // recreated only with its base type or collation, since a column may be using
    // it: [`kept`] takes its DEFAULT and CHECKs off instead.
    let mut reached: BTreeSet<DbObjectId> = BTreeSet::new();
    for root in &roots {
        collect_dependents(root, old_catalog, &mut reached, &|dependent, on| {
            dropped.contains(dependent)
                || match dependent {
                    DbObjectId::Domain { schema, name } => old_catalog
                        .find_domain(schema, name)
                        .is_some_and(|d| d.type_depends_on.contains(on)),
                    _ => can_recreate(dependent),
                }
        });
    }
    let gone: BTreeSet<DbObjectId> = reached
        .into_iter()
        .filter(can_recreate)
        .chain(dropped)
        .collect();
    if gone.is_empty() {
        return steps;
    }

    // One diff takes away what has to go, and another builds the rest on what is
    // kept. Something recreated is new to the second one, so its privileges and
    // comments follow as they do for any new object.
    let kept = kept(old_catalog, new_catalog, &gone);
    let mut steps = diff::diff_objects(old_catalog, &kept);
    steps.extend(diff::diff_all(&kept, new_catalog));
    filter_owned_sequence_drops(steps, old_catalog)
}

/// What the plan keeps of `old` when it drops the objects in `gone`.
///
/// A kept table or domain loses the DEFAULTs and CHECKs that use one of them.
/// PostgreSQL refuses to drop an object while such an expression uses it, and
/// the table can't be recreated without losing its rows, nor the domain while a
/// column has it as its type.
///
/// Dropping and setting a default only changes the catalog, so each takes an
/// instant `ACCESS EXCLUSIVE` lock with no rewrite or scan, but the lock is held
/// until the section commits. Adding a CHECK to a domain also scans the tables
/// that use it.
///
/// A generated column is left alone: its expression can't be taken off, so
/// PostgreSQL rejects the drop.
fn kept(old: &Catalog, new: &Catalog, gone: &BTreeSet<DbObjectId>) -> Catalog {
    let uses_gone = |dependencies: &[DbObjectId]| dependencies.iter().any(|d| gone.contains(d));
    let mut kept = old.without(gone);
    for table in &mut kept.tables {
        let new_table = new.find_table(&table.schema, &table.name);
        for column in &mut table.columns {
            // A column the plan drops takes its default with it.
            let stays = new_table.is_some_and(|t| t.columns.iter().any(|c| c.name == column.name));
            if stays && uses_gone(&column.expression_depends_on) {
                column.default = None;
            }
        }
    }
    for domain in &mut kept.domains {
        if uses_gone(&domain.default_depends_on) {
            domain.default = None;
        }
        domain
            .check_constraints
            .retain(|check| !uses_gone(&check.depends_on));
    }
    kept
}

/// Whether the plan may drop an object it keeps and create it again, because
/// something the object uses has to be dropped.
///
/// A table depends on what is dropped through a column, so the column changes
/// instead: [`kept`] takes a DEFAULT off for the time being. A column's type or
/// generation expression can't be taken off, and PostgreSQL rejects the drop,
/// naming the column.
fn can_recreate(id: &DbObjectId) -> bool {
    match id {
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
        DbObjectId::Grant { .. } | DbObjectId::Comment { .. } | DbObjectId::Column { .. } => false,
    }
}

/// Collect `root` and everything that transitively depends on it, following an
/// edge only if `follow` accepts it, given the dependent and what it depends on.
fn collect_dependents(
    root: &DbObjectId,
    catalog: &Catalog,
    out: &mut BTreeSet<DbObjectId>,
    follow: &dyn Fn(&DbObjectId, &DbObjectId) -> bool,
) {
    if !out.insert(root.clone()) {
        return;
    }
    for dependent in catalog.reverse_deps.get(root).into_iter().flatten() {
        if follow(dependent, root) {
            collect_dependents(dependent, catalog, out, follow);
        }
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

/// Returns a map of (schema, table) -> set of column names being type-changed.
/// Used to determine which FK constraints are affected by column type changes.
fn columns_with_type_changes(
    steps: &[MigrationStep],
) -> HashMap<(String, String), HashSet<String>> {
    let mut result: HashMap<(String, String), HashSet<String>> = HashMap::new();

    for step in steps {
        if let MigrationStep::Table(TableOperation::Alter {
            schema,
            name,
            actions,
        }) = step
        {
            for action in actions {
                if let ColumnAction::AlterType { name: col_name, .. } = action {
                    result
                        .entry((schema.clone(), name.clone()))
                        .or_default()
                        .insert(col_name.clone());
                }
            }
        }
    }

    result
}

/// Finds FK constraints that need to be cascaded due to column type changes.
///
/// PostgreSQL limitation: ALTER COLUMN TYPE fails if the column is part of a
/// foreign key constraint. This applies to both the referencing column AND
/// the referenced column - both must have compatible types.
///
/// We check both sides of the FK constraint:
/// 1. If any column in the FK's column list is being type-changed
/// 2. If any column in the FK's referenced column list is being type-changed
fn fk_constraints_affected_by_type_changes(
    steps: &[MigrationStep],
    old_catalog: &Catalog,
) -> HashSet<DbObjectId> {
    let columns_changing = columns_with_type_changes(steps);

    if columns_changing.is_empty() {
        return HashSet::new();
    }

    let mut affected = HashSet::new();

    for constraint in &old_catalog.constraints {
        if let ConstraintType::ForeignKey {
            columns,
            referenced_schema,
            referenced_table,
            referenced_columns,
            ..
        } = &constraint.constraint_type
        {
            // Check if any referencing column is being type-changed
            let table_key = (constraint.schema.clone(), constraint.table_name.clone());
            if let Some(changing_cols) = columns_changing.get(&table_key)
                && columns.iter().any(|col| changing_cols.contains(col))
            {
                affected.insert(constraint.id());
                continue;
            }

            // Check if any referenced column is being type-changed
            let ref_table_key = (referenced_schema.clone(), referenced_table.clone());
            if let Some(changing_cols) = columns_changing.get(&ref_table_key)
                && referenced_columns
                    .iter()
                    .any(|col| changing_cols.contains(col))
            {
                affected.insert(constraint.id());
            }
        }
    }

    affected
}

/// Returns a set of DbObjectId::Column for columns being dropped.
///
/// This enables cascade handling for objects that depend on specific columns,
/// such as BEGIN ATOMIC functions in PostgreSQL 14+.
fn columns_being_dropped(steps: &[MigrationStep]) -> HashSet<DbObjectId> {
    let mut result = HashSet::new();

    for step in steps {
        if let MigrationStep::Table(TableOperation::Alter {
            schema,
            name,
            actions,
        }) = step
        {
            for action in actions {
                if let ColumnAction::Drop { name: col_name } = action {
                    result.insert(DbObjectId::Column {
                        schema: schema.clone(),
                        table: name.clone(),
                        column: col_name.clone(),
                    });
                }
            }
        }
    }

    result
}

/// Returns a set of DbObjectId::Column for columns whose types are being changed.
///
/// This enables precise cascade handling for objects that depend on specific columns,
/// such as RLS policies, triggers and BEGIN ATOMIC functions. PostgreSQL tracks
/// column-level dependencies via pg_depend with refobjsubid > 0.
fn columns_with_type_changes_ids(steps: &[MigrationStep]) -> HashSet<DbObjectId> {
    let mut result = HashSet::new();

    for step in steps {
        if let MigrationStep::Table(TableOperation::Alter {
            schema,
            name,
            actions,
        }) = step
        {
            for action in actions {
                if let ColumnAction::AlterType { name: col_name, .. } = action {
                    result.insert(DbObjectId::Column {
                        schema: schema.clone(),
                        table: name.clone(),
                        column: col_name.clone(),
                    });
                }
            }
        }
    }

    result
}
