//! Finds what a finished plan drops while something still uses it.
//!
//! PostgreSQL rejects such a DROP. This replays the plan against the catalogs on
//! its own, without what the planner worked out, so the two check each other.

use pgmt::catalog::Catalog;
use pgmt::catalog::id::{DbObjectId, ObjectName};
use pgmt::catalog::target::{AttrTarget, SubObject};
use pgmt::diff::operations::{
    ColumnAction, DomainOperation, MigrationStep, OperationKind, TableOperation, TypeOperation,
    ViewOperation,
};

/// Something the plan drops or retypes, and an object that uses it at the time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StillInUse {
    pub dropped: AttrTarget,
    pub by: DbObjectId,
}

/// One dependency an object has.
#[derive(Clone)]
struct Use {
    by: DbObjectId,
    /// The table or view `by` is part of, for an index, constraint, trigger,
    /// policy, owned sequence or partition, and then what that is part of.
    on: Vec<DbObjectId>,
    /// The part of `by` that has the dependency.
    part: Option<SubObject>,
    used: AttrTarget,
    /// For a foreign key that uses a partition because it references a parent of
    /// it: the tables that are attached for that to be so.
    while_attached: Vec<DbObjectId>,
}

/// What a step does to the dependencies of one part of an object.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    Unchanged,
    Ends,
    Starts,
    /// Ends the old ones and starts the new ones.
    Replaces,
}

/// What `steps`, in order, drop while something uses it.
pub fn still_in_use(steps: &[MigrationStep], old: &Catalog, new: &Catalog) -> Vec<StillInUse> {
    let mut uses = all_uses(old);
    let new_uses = all_uses(new);
    let mut found = Vec::new();
    for step in steps {
        uses.retain(|u| !matches!(change(step, u), Change::Ends | Change::Replaces));
        for dropped in drops(step, old) {
            for u in &uses {
                // Using a table as a whole doesn't hold on to each column.
                let holds = match dropped.sub {
                    Some(_) => u.used == dropped,
                    None => u.used.object == dropped.object,
                };
                if holds && !goes_along(u, &dropped) {
                    found.push(StillInUse {
                        dropped: dropped.clone(),
                        by: u.by.clone(),
                    });
                }
            }
        }
        let started = new_uses
            .iter()
            .filter(|u| matches!(change(step, u), Change::Starts | Change::Replaces));
        uses.extend(started.cloned());
    }
    found
}

fn all_uses(catalog: &Catalog) -> Vec<Use> {
    let mut uses = Vec::new();
    for object in catalog.objects() {
        let by = object.id();
        let constraint = match &by {
            DbObjectId::Constraint {
                schema,
                table,
                name,
            } => catalog.find_constraint(schema, table, name),
            _ => None,
        };
        let referenced = constraint.and_then(|constraint| constraint.references());
        uses.extend(object.depends_on().iter().map(|dependency| {
            Use {
                by: by.clone(),
                on: std::iter::successors(relation_of(&by, catalog), |on| relation_of(on, catalog))
                    .collect(),
                part: dependency.part.clone(),
                used: dependency.on.clone(),
                while_attached: referenced.as_ref().map_or_else(Vec::new, |referenced| {
                    attached_below(referenced, &dependency.on.object, catalog)
                }),
            }
        }));
    }
    uses
}

/// The table that `used` is or is on, and its parents up to `table`. None if it
/// isn't in a partition of `table`.
fn attached_below(table: &DbObjectId, used: &DbObjectId, catalog: &Catalog) -> Vec<DbObjectId> {
    let used = match used {
        DbObjectId::Table { .. } => Some(used.clone()),
        _ => relation_of(used, catalog),
    };
    let tables: Vec<DbObjectId> =
        std::iter::successors(used, |table| relation_of(table, catalog)).collect();
    match tables.iter().position(|parent| parent == table) {
        Some(position) => tables[..position].to_vec(),
        None => vec![],
    }
}

/// What a step removes, or changes in a way PostgreSQL refuses while it is used.
fn drops(step: &MigrationStep, old: &Catalog) -> Vec<AttrTarget> {
    let id = step.id();
    match step {
        MigrationStep::Grant(_) | MigrationStep::Comment(_) => vec![],
        MigrationStep::Table(TableOperation::Alter { actions, .. }) => actions
            .iter()
            .filter_map(|action| match action {
                ColumnAction::Drop { name } | ColumnAction::AlterType { name, .. } => Some(name),
                _ => None,
            })
            .flat_map(|name| {
                let tables = [id.clone()].into_iter().chain(partitions(&id, old));
                tables.map(move |table| AttrTarget::column(table, name))
            })
            .collect(),
        MigrationStep::Type(TypeOperation::DropAttribute { attribute, .. }) => {
            vec![AttrTarget::column(id, attribute)]
        }
        _ if step.operation_kind() == OperationKind::Drop => vec![AttrTarget::object(id)],
        _ => vec![],
    }
}

fn change(step: &MigrationStep, u: &Use) -> Change {
    let id = step.id();
    if matches!(step, MigrationStep::Grant(_) | MigrationStep::Comment(_)) {
        return Change::Unchanged;
    }
    // What is on a table goes with it.
    if step.operation_kind() == OperationKind::Drop && u.on.contains(&id) {
        return Change::Ends;
    }
    if u.while_attached.contains(&id)
        && let MigrationStep::Table(TableOperation::Alter { actions, .. }) = step
    {
        let detaches = |a: &ColumnAction| matches!(a, ColumnAction::DetachFrom(_));
        let attaches = |a: &ColumnAction| matches!(a, ColumnAction::AttachTo(_));
        match (actions.iter().any(detaches), actions.iter().any(attaches)) {
            (true, true) => return Change::Replaces,
            (true, false) => return Change::Ends,
            (false, true) => return Change::Starts,
            (false, false) => {}
        }
    }
    // What is done to a table's columns is done to its partitions'.
    let through_parent = matches!(step, MigrationStep::Table(TableOperation::Alter { .. }))
        && matches!(u.by, DbObjectId::Table { .. })
        && u.on.contains(&id);
    if u.by != id && !through_parent {
        return Change::Unchanged;
    }
    match step {
        MigrationStep::Table(TableOperation::Alter { actions, .. }) => actions
            .iter()
            .map(|action| change_column(action, &u.part))
            .find(|change| *change != Change::Unchanged)
            .unwrap_or(Change::Unchanged),
        MigrationStep::Domain(DomainOperation::AlterSetDefault { .. })
            if u.part == Some(SubObject::DomainDefault) =>
        {
            Change::Replaces
        }
        MigrationStep::Domain(DomainOperation::AlterDropDefault { .. })
            if u.part == Some(SubObject::DomainDefault) =>
        {
            Change::Ends
        }
        MigrationStep::Domain(DomainOperation::AddConstraint {
            constraint_name, ..
        }) if is_check(&u.part, constraint_name) => Change::Starts,
        MigrationStep::Domain(DomainOperation::DropConstraint {
            constraint_name, ..
        }) if is_check(&u.part, constraint_name) => Change::Ends,
        MigrationStep::Type(TypeOperation::AddAttribute { attribute, .. })
            if u.part.as_ref().and_then(SubObject::column) == Some(attribute) =>
        {
            Change::Starts
        }
        MigrationStep::Type(TypeOperation::DropAttribute { attribute, .. })
            if u.part.as_ref().and_then(SubObject::column) == Some(attribute) =>
        {
            Change::Ends
        }
        MigrationStep::Type(
            TypeOperation::AddAttribute { .. } | TypeOperation::DropAttribute { .. },
        ) => Change::Unchanged,
        MigrationStep::View(ViewOperation::SetOption { .. }) => Change::Unchanged,
        _ => match step.operation_kind() {
            OperationKind::Create => Change::Starts,
            OperationKind::Drop => Change::Ends,
            OperationKind::Alter if matches!(step, MigrationStep::Domain(_)) => Change::Unchanged,
            OperationKind::Alter => Change::Replaces,
        },
    }
}

fn is_check(part: &Option<SubObject>, check: &str) -> bool {
    matches!(part, Some(SubObject::DomainCheck { name }) if name == check)
}

fn change_column(action: &ColumnAction, part: &Option<SubObject>) -> Change {
    let is_in = |name: &str| part.as_ref().and_then(SubObject::column) == Some(name);
    let is_type = |name: &str| is_in(name) && matches!(part, Some(SubObject::Column { .. }));
    let is_expression = |name: &str| is_in(name) && !is_type(name);
    match action {
        ColumnAction::Add { column } if is_in(&column.name) => Change::Starts,
        ColumnAction::Drop { name } if is_in(name) => Change::Ends,
        ColumnAction::AlterType { name, .. } if is_type(name) => Change::Replaces,
        ColumnAction::SetDefault { name, .. } if is_expression(name) => Change::Replaces,
        ColumnAction::DropDefault { name } | ColumnAction::DropGenerated { name }
            if is_expression(name) =>
        {
            Change::Ends
        }
        ColumnAction::DetachFrom(_) if part.is_none() => Change::Replaces,
        ColumnAction::AttachTo(_) if part.is_none() => Change::Starts,
        _ => Change::Unchanged,
    }
}

/// The partitions of a table, and theirs.
fn partitions(table: &DbObjectId, catalog: &Catalog) -> Vec<DbObjectId> {
    let ids = catalog.tables.iter().map(|t| t.id());
    let is_in = |id: &DbObjectId| {
        std::iter::successors(relation_of(id, catalog), |on| relation_of(on, catalog))
            .any(|on| on == *table)
    };
    ids.filter(is_in).collect()
}

/// Whether PostgreSQL drops or rebuilds the user along with what is dropped,
/// instead of refusing.
fn goes_along(u: &Use, dropped: &AttrTarget) -> bool {
    if u.by == dropped.object {
        // A column can't go while another column of the table is generated from
        // it. Nothing else a table has gets in the way of its own DROP.
        return dropped.sub.is_none()
            || !matches!(u.part, Some(SubObject::GeneratedExpression { .. }));
    }
    // An index or constraint goes with a column it covers, and is rebuilt when
    // the column's type changes. A sequence goes with the column that owns it,
    // and doesn't care about its type. A trigger or policy stands in the way.
    let goes_with_column = matches!(
        u.by,
        DbObjectId::Index { .. } | DbObjectId::Constraint { .. } | DbObjectId::Sequence { .. }
    );
    u.on.contains(&dropped.object) && (dropped.sub.is_none() || goes_with_column)
}

/// The table or view an object is part of. A sequence is part of the one whose
/// column owns it.
fn relation_of(object: &DbObjectId, catalog: &Catalog) -> Option<DbObjectId> {
    if let DbObjectId::Table { schema, name } = object {
        let table = catalog.find_table(schema, name)?;
        return Some(table.settings.partition_of.as_ref()?.parent());
    }
    if let DbObjectId::Index { schema, name } = object {
        let index = catalog.find_index(schema, name)?;
        return Some(relation(&index.table_schema, &index.table_name, catalog));
    }
    if let DbObjectId::Sequence { schema, name } = object {
        let owner = catalog.find_sequence(schema, name)?.owned_by.as_ref()?;
        return Some(owner.object.clone());
    }
    match object.object_name() {
        ObjectName::OnTable { schema, table, .. } => Some(relation(schema, table, catalog)),
        _ => None,
    }
}

fn relation(schema: &str, name: &str, catalog: &Catalog) -> DbObjectId {
    let (schema, name) = (schema.to_string(), name.to_string());
    match catalog.find_view(&schema, &name) {
        Some(view) => view.id(),
        None => DbObjectId::Table { schema, name },
    }
}
