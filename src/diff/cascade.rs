use crate::catalog::constraint::ConstraintType;
use crate::catalog::object::CatalogObject;
use crate::catalog::target::AttrTarget;
use crate::catalog::{Catalog, id::DbObjectId};
use crate::diff;
use crate::diff::comments::desired_comment_steps;
use crate::diff::grants::{desired_acl_steps, grant_target_object};
use crate::diff::operations::{
    ColumnAction, DomainOperation, MigrationStep, OperationKind, SequenceOperation, TableOperation,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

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
    // it: [`lift_expressions`] takes its DEFAULT and CHECKs off instead.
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
    // What the plan doesn't drop is in both catalogs.
    let recreated: BTreeSet<DbObjectId> = reached
        .into_iter()
        .filter(|id| can_recreate(id) && !dropped.contains(id))
        .collect();
    let extra_steps = diff::recreate(&recreated, old_catalog, new_catalog);

    let mut all = steps;
    all.extend(extra_steps);

    // Filter out ALTER operations for objects that we're cascading with DROP+CREATE
    let all = filter_cascaded_alters(all, &recreated);

    // Filter out redundant owned sequence drops
    let filtered = filter_owned_sequence_drops(all, old_catalog);

    // What a kept table or domain uses is taken off it around the drop instead.
    let filtered = lift_expressions(filtered, old_catalog, new_catalog);

    // A DROP discards attached state, so re-state it for recreated objects.
    reapply_attached_state_for_recreated_objects(filtered, new_catalog)
}

/// Whether the plan may drop an object it keeps and create it again, because
/// something the object uses has to be dropped.
///
/// A table depends on what is dropped through a column, so the column changes
/// instead: [`lift_expressions`] takes a
/// DEFAULT off for the time being. A column's type or generation expression
/// can't be taken off, and PostgreSQL rejects the drop, naming the column.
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

/// Take every expression that uses something the plan drops off the table or
/// domain it is on, and put it back after: `DROP DEFAULT` before the plan's
/// drops and `SET DEFAULT` after, and the same with a domain's CHECKs.
///
/// PostgreSQL refuses to drop an object while such an expression uses it (a
/// function it calls, a type it casts through). The plan can't recreate the
/// table around it without losing the table's rows, nor the domain while a
/// column has it as its type.
///
/// Dropping and setting a default only changes the catalog, so each takes an
/// instant `ACCESS EXCLUSIVE` lock with no rewrite or scan, but the lock is held
/// until the section commits. Adding a CHECK to a domain also scans the tables
/// that use it.
///
/// An expression the diff replaces is dropped first too, and what the diff sets
/// follows. Setting a new default directly would be a statement shorter, but
/// isn't always possible: it can need something that is only created after the
/// drop, such as another overload of the function.
///
/// A generated column is left alone: its expression can't be lifted, so
/// PostgreSQL rejects the drop.
fn lift_expressions(
    steps: Vec<MigrationStep>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> Vec<MigrationStep> {
    let dropped: BTreeSet<DbObjectId> = steps
        .iter()
        .filter(|step| !step.is_grant() && step.operation_kind() == OperationKind::Drop)
        .map(|step| step.id())
        .collect();
    if dropped.is_empty() {
        return steps;
    }

    let mut lifts = Vec::new();
    let mut restores = Vec::new();
    for (lift, restore) in [
        lift_column_defaults(&steps, &dropped, old_catalog, new_catalog),
        lift_domain_expressions(&steps, &dropped, old_catalog, new_catalog),
    ] {
        lifts.extend(lift);
        restores.extend(restore);
    }

    // The changes to one column, default or CHECK run in the order they are
    // listed, so a lift goes ahead of what the diff does to it and a restore
    // after.
    lifts.into_iter().chain(steps).chain(restores).collect()
}

/// The steps that drop, and those that set again, the DEFAULT of every kept
/// column that uses something in `dropped`.
fn lift_column_defaults(
    steps: &[MigrationStep],
    dropped: &BTreeSet<DbObjectId>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> (Vec<MigrationStep>, Vec<MigrationStep>) {
    // Columns whose DEFAULT the diff removes, and those it sets a new one on.
    let mut removed: BTreeSet<(&str, &str, &str)> = BTreeSet::new();
    let mut replaced: BTreeSet<(&str, &str, &str)> = BTreeSet::new();
    for step in steps {
        if let MigrationStep::Table(TableOperation::Alter {
            schema,
            name,
            actions,
        }) = step
        {
            for action in actions {
                match action {
                    ColumnAction::Drop { name: column }
                    | ColumnAction::DropDefault { name: column } => {
                        removed.insert((schema, name, column));
                    }
                    ColumnAction::SetDefault { name: column, .. } => {
                        replaced.insert((schema, name, column));
                    }
                    _ => {}
                }
            }
        }
    }

    let mut lifts: Vec<MigrationStep> = Vec::new();
    let mut restores: Vec<MigrationStep> = Vec::new();
    for table in &old_catalog.tables {
        if dropped.contains(&table.id()) {
            continue;
        }
        let Some(new_table) = new_catalog.find_table(&table.schema, &table.name) else {
            continue;
        };

        let mut drop_actions = Vec::new();
        let mut set_actions = Vec::new();
        for column in &table.columns {
            let references_dropped = column
                .expression_depends_on
                .iter()
                .any(|dep| dropped.contains(dep));
            if column.default.is_none() || !references_dropped {
                continue;
            }

            let key = (
                table.schema.as_str(),
                table.name.as_str(),
                column.name.as_str(),
            );
            if removed.contains(&key) {
                continue;
            }

            drop_actions.push(ColumnAction::DropDefault {
                name: column.name.clone(),
            });
            let new_column = new_table.columns.iter().find(|c| c.name == column.name);
            if !replaced.contains(&key)
                && let Some(default) = new_column.and_then(|c| c.default.as_ref())
            {
                set_actions.push(ColumnAction::SetDefault {
                    name: column.name.clone(),
                    default: default.clone(),
                });
            }
        }

        if !drop_actions.is_empty() {
            lifts.push(MigrationStep::Table(TableOperation::Alter {
                schema: table.schema.clone(),
                name: table.name.clone(),
                actions: drop_actions,
            }));
        }
        if !set_actions.is_empty() {
            restores.push(MigrationStep::Table(TableOperation::Alter {
                schema: table.schema.clone(),
                name: table.name.clone(),
                actions: set_actions,
            }));
        }
    }
    (lifts, restores)
}

/// The steps that drop, and those that add again, the DEFAULT and CHECKs of
/// every kept domain that use something in `dropped`.
fn lift_domain_expressions(
    steps: &[MigrationStep],
    dropped: &BTreeSet<DbObjectId>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> (Vec<MigrationStep>, Vec<MigrationStep>) {
    let uses_dropped = |deps: &[DbObjectId]| deps.iter().any(|dep| dropped.contains(dep));
    let mut changes_by_domain: BTreeMap<DbObjectId, Vec<&DomainOperation>> = BTreeMap::new();
    for step in steps {
        if let MigrationStep::Domain(op) = step {
            changes_by_domain.entry(step.id()).or_default().push(op);
        }
    }
    let mut lifts = Vec::new();
    let mut restores = Vec::new();
    for old in &old_catalog.domains {
        let id = old.id();
        let Some(new) = new_catalog.find_domain(&old.schema, &old.name) else {
            continue;
        };
        if dropped.contains(&id) {
            continue;
        }
        let (schema, name) = (&old.schema, &old.name);
        let changes = changes_by_domain.get(&id).map_or(&[][..], Vec::as_slice);

        if old.default.is_some() && uses_dropped(&old.default_depends_on) {
            let removed = changes
                .iter()
                .any(|op| matches!(op, DomainOperation::AlterDropDefault { .. }));
            let replaced = changes
                .iter()
                .any(|op| matches!(op, DomainOperation::AlterSetDefault { .. }));
            if !removed {
                lifts.push(MigrationStep::Domain(DomainOperation::AlterDropDefault {
                    schema: schema.clone(),
                    name: name.clone(),
                }));
            }
            if !replaced && let Some(default) = &new.default {
                restores.push(MigrationStep::Domain(DomainOperation::AlterSetDefault {
                    schema: schema.clone(),
                    name: name.clone(),
                    default: default.clone(),
                }));
            }
        }

        // The diff drops every CHECK it removes or changes, so only one that
        // stays the same is lifted.
        for check in &old.check_constraints {
            let changed = changes.iter().any(|op| {
                matches!(op, DomainOperation::DropConstraint { constraint_name, .. }
                    if constraint_name == &check.name)
            });
            if changed || !uses_dropped(&check.depends_on) {
                continue;
            }
            lifts.push(MigrationStep::Domain(DomainOperation::DropConstraint {
                schema: schema.clone(),
                name: name.clone(),
                constraint_name: check.name.clone(),
            }));
            restores.push(MigrationStep::Domain(DomainOperation::AddConstraint {
                schema: schema.clone(),
                name: name.clone(),
                constraint_name: check.name.clone(),
                expression: check.expression.clone(),
            }));
        }
    }
    (lifts, restores)
}

/// Re-state the attached state (ACL, comments) of every object recreated via
/// DROP+CREATE in this plan.
///
/// The global grant/comment diffs compare against the pre-drop object and see no
/// change — but a DROP discards every privilege and comment and the CREATE resets
/// the object to PostgreSQL's defaults. So for any object being recreated we strip
/// whatever attached-state steps the diff produced for it (typically none) and
/// re-emit it in full: every GRANT plus any REVOKE … FROM PUBLIC, and every
/// comment. Brand-new objects are already handled correctly by the global diffs
/// and are intentionally left untouched.
fn reapply_attached_state_for_recreated_objects(
    steps: Vec<MigrationStep>,
    new_catalog: &Catalog,
) -> Vec<MigrationStep> {
    // An object with a structural DROP step that still exists in the desired
    // catalog is being recreated, not removed. Grant/comment steps are excluded:
    // their id() is synthetic, never an object being recreated.
    let new_ids = new_catalog.object_ids();
    let recreated: BTreeSet<DbObjectId> = steps
        .iter()
        .filter(|step| {
            !step.is_grant()
                && step.operation_kind() == OperationKind::Drop
                && Catalog::id_present_in(&new_ids, &step.id())
        })
        .map(|step| step.id())
        .collect();

    if recreated.is_empty() {
        return steps;
    }

    let recreated_objects: Vec<&dyn CatalogObject> = new_catalog
        .objects()
        .into_iter()
        .filter(|o| recreated.contains(&o.id()))
        .collect();

    // Their comment targets. We strip by exact target, not object id, because a
    // sub-object's target can be a different id than the object — e.g. a table's
    // primary-key comment targets the PK constraint, not the table.
    let recreated_comment_targets: BTreeSet<AttrTarget> = recreated_objects
        .iter()
        .flat_map(|o| o.comment_targets().into_iter().map(|(t, _)| t))
        .collect();

    // Drop the attached-state steps the diff produced for these objects; we
    // re-emit them in full below.
    let mut result: Vec<MigrationStep> = steps
        .into_iter()
        .filter(|step| match step {
            MigrationStep::Grant(op) => !recreated.contains(&grant_target_object(op)),
            MigrationStep::Comment(op) => !recreated_comment_targets.contains(op.target()),
            _ => true,
        })
        .collect();

    for id in &recreated {
        result.extend(desired_acl_steps(id, new_catalog));
    }
    for obj in &recreated_objects {
        result.extend(desired_comment_steps(*obj));
    }

    result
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
    // Collect all tables being dropped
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

    // If no tables are being dropped, no filtering needed
    if tables_being_dropped.is_empty() {
        return steps;
    }

    // Build a map of sequence -> owning table from the old catalog
    let mut sequence_owners: HashMap<(String, String), (String, String)> = HashMap::new();
    for seq in &old_catalog.sequences {
        if let Some(owned_by) = &seq.owned_by {
            // owned_by format is "schema.table.column"
            let parts: Vec<&str> = owned_by.splitn(3, '.').collect();
            if parts.len() >= 2 {
                let owner_schema = parts[0].to_string();
                let owner_table = parts[1].to_string();
                sequence_owners.insert(
                    (seq.schema.clone(), seq.name.clone()),
                    (owner_schema, owner_table),
                );
            }
        }
    }

    // Filter out DROP SEQUENCE for owned sequences whose tables are also being dropped
    steps
        .into_iter()
        .filter(|step| {
            if let MigrationStep::Sequence(SequenceOperation::Drop { schema, name }) = step
                && let Some((owner_schema, owner_table)) =
                    sequence_owners.get(&(schema.clone(), name.clone()))
                && tables_being_dropped.contains(&(owner_schema.clone(), owner_table.clone()))
            {
                // If the owning table is being dropped, filter out this sequence drop
                return false;
            }
            true
        })
        .collect()
}

/// Filter out ALTER operations for objects that are being cascaded with DROP+CREATE.
/// When a column type changes, ALTER operations on dependent objects may fail,
/// so we replace them with a full DROP+CREATE cycle.
fn filter_cascaded_alters(
    steps: Vec<MigrationStep>,
    cascaded_ids: &BTreeSet<DbObjectId>,
) -> Vec<MigrationStep> {
    if cascaded_ids.is_empty() {
        return steps;
    }

    steps
        .into_iter()
        .filter(|step| {
            // Filter out ALTER operations for objects being cascaded with DROP+CREATE
            if step.operation_kind() == OperationKind::Alter {
                let step_id = step.id();
                if cascaded_ids.contains(&step_id) {
                    return false;
                }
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
