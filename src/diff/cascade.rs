use crate::catalog::attached::Attached;
use crate::catalog::constraint::ConstraintType;
use crate::catalog::target::AttrTarget;
use crate::catalog::{Catalog, id::DbObjectId};
use crate::diff::comments::desired_comment_steps;
use crate::diff::grants::{desired_acl_steps, grant_target_object};
use crate::diff::operations::{
    ColumnAction, MigrationStep, OperationKind, PolicyOperation, SequenceOperation, TableOperation,
};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Given a base list of steps, adds drop/recreate steps for dependent objects that must cascade.
/// Also filters out redundant steps (e.g., DROP SEQUENCE for owned sequences when the owning
/// table is also being dropped, DROP POLICY when the owning table is being dropped).
pub fn expand(
    steps: Vec<MigrationStep>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> Vec<MigrationStep> {
    let mut extra_steps: Vec<MigrationStep> = Vec::new();
    let mut cascaded_ids: HashSet<DbObjectId> = HashSet::new();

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
    // column itself (`pg_depend.refobjsubid = attnum`): BEGIN ATOMIC routines,
    // policies, triggers naming the column in `UPDATE OF` or WHEN, plus FK
    // constraints on either side. An object that depends on the table as a whole
    // does not block it. That covers routines that take, return or declare the
    // table's row type (`%ROWTYPE`, `RETURNS ledger`), non-ATOMIC SQL bodies, and
    // triggers that name no column. None of those are dropped here.
    //
    // Views record no column-level dependencies, so they are not roots here. A
    // view that outputs a retyped column changes its own column types, and the
    // regular view diff recreates it.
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
    // The walk never recreates a table the plan keeps: that would discard its
    // rows. A table depends on a root through a column, and the column is what
    // changes instead: [`release_column_defaults`] lifts a DEFAULT across the
    // root's recreate. A column whose type or generation expression depends on
    // the root is left as it is, and PostgreSQL rejects the root's DROP with an
    // error naming the column.
    let mut reached: BTreeSet<DbObjectId> = BTreeSet::new();
    for root in &roots {
        collect_dependents(root, old_catalog, &mut reached, &|id| {
            !matches!(id, DbObjectId::Table { .. }) || dropped.contains(id)
        });
    }
    for id in reached {
        if dropped.contains(&id) {
            continue;
        }
        if let Some(steps) = old_catalog.synthesize_drop_create(&id, new_catalog) {
            extra_steps.extend(steps);
            cascaded_ids.insert(id);
        }
    }

    let mut all = steps;
    all.extend(extra_steps);

    // Filter out ALTER operations for objects that we're cascading with DROP+CREATE
    let all = filter_cascaded_alters(all, &cascaded_ids);

    // Filter out redundant owned sequence drops
    let filtered = filter_owned_sequence_drops(all, old_catalog);

    // Filter out redundant policy drops when table is being dropped
    let filtered = filter_policy_drops(filtered, old_catalog);

    // A kept table can't be recreated, so its DEFAULTs are lifted instead.
    let filtered = release_column_defaults(filtered, old_catalog, new_catalog);

    // A DROP discards attached state, so re-state it for recreated objects.
    reapply_attached_state_for_recreated_objects(filtered, new_catalog)
}

/// Whether `dep`, one of a column's dependencies, is one its DEFAULT expression
/// can hold: a routine the expression calls or a sequence it draws from. A
/// column's other dependencies come from its type and collation.
pub(crate) fn is_default_dependency(dep: &DbObjectId) -> bool {
    matches!(
        dep,
        DbObjectId::Function { .. } | DbObjectId::Procedure { .. } | DbObjectId::Sequence { .. }
    )
}

/// Lift the DEFAULT of every kept column across the drop of something it
/// references: `DROP DEFAULT` before the plan's drops, `SET DEFAULT` after.
///
/// PostgreSQL refuses to drop a routine or sequence while a column DEFAULT
/// references it, and the plan can't recreate the table around it without
/// losing the table's rows. Both statements only change the catalog, so they
/// take an instant `ACCESS EXCLUSIVE` lock with no rewrite or scan, but the lock
/// is held until the section commits.
///
/// The planner orders a `DROP DEFAULT` before the drops of what the default
/// referenced, and a `SET DEFAULT` after the creates of what the new default
/// references. A column whose diff already drops it or its default needs
/// nothing more, and neither does one whose diff sets a new default that uses
/// none of the dropped objects: that SET DEFAULT is ordered before the drops
/// itself. A generated column is left alone: its expression can't be lifted,
/// so PostgreSQL rejects the drop.
fn release_column_defaults(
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

    // Columns whose default the plan already removes, and columns it already
    // sets a default on, keyed by (schema, table, column).
    let mut released: BTreeSet<(&str, &str, &str)> = BTreeSet::new();
    let mut restated: BTreeSet<(&str, &str, &str)> = BTreeSet::new();
    for step in &steps {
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
                        released.insert((schema, name, column));
                    }
                    ColumnAction::SetDefault { name: column, .. } => {
                        restated.insert((schema, name, column));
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
                .depends_on
                .iter()
                .any(|dep| is_default_dependency(dep) && dropped.contains(dep));
            if column.default.is_none() || !references_dropped {
                continue;
            }

            let key = (
                table.schema.as_str(),
                table.name.as_str(),
                column.name.as_str(),
            );
            if released.contains(&key) {
                continue;
            }
            let new_column = new_table.columns.iter().find(|c| c.name == column.name);

            // A SET DEFAULT the diff already makes releases what the old default
            // used, unless the new default uses a dropped object too (the same
            // routine, recreated). Only then does it need lifting first.
            if restated.contains(&key) {
                let new_uses_dropped = new_column.is_some_and(|c| {
                    c.depends_on
                        .iter()
                        .any(|dep| is_default_dependency(dep) && dropped.contains(dep))
                });
                if new_uses_dropped {
                    drop_actions.push(ColumnAction::DropDefault {
                        name: column.name.clone(),
                    });
                }
                continue;
            }

            drop_actions.push(ColumnAction::DropDefault {
                name: column.name.clone(),
            });
            if let Some(default) = new_column.and_then(|c| c.default.as_ref()) {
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

    if lifts.is_empty() {
        return steps;
    }

    // Same-table ALTERs keep their emission order, so the lift goes first and
    // the restore last: neither then waits on an ALTER the diff made.
    lifts.into_iter().chain(steps).chain(restores).collect()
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
///
/// Comments are only re-stated for objects routed through the central comment
/// pass ([`Attached`]); the rest still carry their comments in their per-object
/// diff (via [`Catalog::synthesize_drop_create`]) and are left untouched here.
fn reapply_attached_state_for_recreated_objects(
    steps: Vec<MigrationStep>,
    new_catalog: &Catalog,
) -> Vec<MigrationStep> {
    // An object with a structural DROP step that still exists in the desired
    // catalog is being recreated, not removed. Grant/comment steps are excluded:
    // their id() is synthetic, never an object being recreated.
    let recreated: BTreeSet<DbObjectId> = steps
        .iter()
        .filter(|step| {
            !step.is_grant()
                && step.operation_kind() == OperationKind::Drop
                && new_catalog.contains_id(&step.id())
        })
        .map(|step| step.id())
        .collect();

    if recreated.is_empty() {
        return steps;
    }

    // The recreated objects whose comments are centrally managed.
    let recreated_attached: Vec<&dyn Attached> = new_catalog
        .attached_objects()
        .into_iter()
        .filter(|o| recreated.contains(&o.object_id()))
        .collect();

    // Their comment targets. We strip by exact target, not object id, because a
    // sub-object's target can be a different id than the object — e.g. a table's
    // primary-key comment targets the PK constraint, not the table.
    let recreated_comment_targets: BTreeSet<AttrTarget> = recreated_attached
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
    for obj in &recreated_attached {
        result.extend(desired_comment_steps(*obj));
    }

    result
}

/// Collect `id` and everything that transitively depends on it, visiting only
/// objects `include` accepts. A rejected object is neither collected nor walked
/// through.
fn collect_dependents(
    id: &DbObjectId,
    catalog: &Catalog,
    out: &mut BTreeSet<DbObjectId>,
    include: &dyn Fn(&DbObjectId) -> bool,
) {
    if include(id)
        && out.insert(id.clone())
        && let Some(deps) = catalog.reverse_deps.get(id)
    {
        for dep in deps {
            collect_dependents(dep, catalog, out, include);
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

/// Filter out DROP POLICY steps for policies on tables that are also being dropped.
/// When a table is dropped, PostgreSQL automatically drops all its policies,
/// so an explicit DROP POLICY would fail.
fn filter_policy_drops(steps: Vec<MigrationStep>, _old_catalog: &Catalog) -> Vec<MigrationStep> {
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

    // Filter out DROP POLICY for policies whose tables are also being dropped
    steps
        .into_iter()
        .filter(|step| {
            if let MigrationStep::Policy(PolicyOperation::Drop { identifier }) = step
                && tables_being_dropped
                    .contains(&(identifier.schema.clone(), identifier.table.clone()))
            {
                // If the owning table is being dropped, filter out this policy drop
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
    cascaded_ids: &HashSet<DbObjectId>,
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
