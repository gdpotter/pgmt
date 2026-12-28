//! Finds what a finished plan drops while something still uses it.
//!
//! PostgreSQL rejects such a DROP. This replays the plan against the catalogs on
//! its own, without what the planner worked out, so the two check each other.

use pgmt::catalog::Catalog;
use pgmt::catalog::id::{DbObjectId, ObjectName};
use pgmt::catalog::target::AttrTarget;
use pgmt::diff::operations::{
    ColumnAction, DomainOperation, MigrationStep, OperationKind, TableOperation, ViewOperation,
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
    /// policy or owned sequence.
    on: Option<DbObjectId>,
    part: Part,
    used: AttrTarget,
}

/// The part of an object a dependency comes from, for the kinds whose parts can
/// change on their own.
#[derive(Clone, PartialEq, Eq)]
enum Part {
    Whole,
    ColumnType(String),
    ColumnExpression(String),
    DomainDefault,
    DomainCheck(String),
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
        for dropped in drops(step) {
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
    let mut add = |by: &DbObjectId, part: Part, dependencies: &[DbObjectId]| {
        uses.extend(dependencies.iter().map(|dependency| Use {
            by: by.clone(),
            on: relation_of(by, catalog),
            part: part.clone(),
            used: target(dependency, catalog),
        }));
    };
    for object in catalog.objects() {
        let id = object.id();
        if !matches!(id, DbObjectId::Table { .. } | DbObjectId::Domain { .. }) {
            add(&id, Part::Whole, object.depends_on());
        }
    }
    for table in &catalog.tables {
        let id = DbObjectId::Table {
            schema: table.schema.clone(),
            name: table.name.clone(),
        };
        for column in &table.columns {
            let name = &column.name;
            add(&id, Part::ColumnType(name.clone()), &column.depends_on);
            add(
                &id,
                Part::ColumnExpression(name.clone()),
                &column.expression_depends_on,
            );
        }
    }
    for domain in &catalog.domains {
        let id = DbObjectId::Domain {
            schema: domain.schema.clone(),
            name: domain.name.clone(),
        };
        add(&id, Part::Whole, &domain.type_depends_on);
        add(&id, Part::DomainDefault, &domain.default_depends_on);
        for check in &domain.check_constraints {
            add(
                &id,
                Part::DomainCheck(check.name.clone()),
                &check.depends_on,
            );
        }
    }
    uses
}

/// What a step removes, or changes in a way PostgreSQL refuses while it is used.
fn drops(step: &MigrationStep) -> Vec<AttrTarget> {
    let id = step.id();
    match step {
        MigrationStep::Grant(_) | MigrationStep::Comment(_) => vec![],
        MigrationStep::Table(TableOperation::Alter { actions, .. }) => actions
            .iter()
            .filter_map(|action| match action {
                ColumnAction::Drop { name } | ColumnAction::AlterType { name, .. } => {
                    Some(AttrTarget::column(id.clone(), name))
                }
                _ => None,
            })
            .collect(),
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
    if step.operation_kind() == OperationKind::Drop && u.on.as_ref() == Some(&id) {
        return Change::Ends;
    }
    if u.by != id {
        return Change::Unchanged;
    }
    match step {
        MigrationStep::Table(TableOperation::Alter { actions, .. }) => actions
            .iter()
            .map(|action| change_column(action, &u.part))
            .find(|change| *change != Change::Unchanged)
            .unwrap_or(Change::Unchanged),
        MigrationStep::Domain(DomainOperation::AlterSetDefault { .. })
            if u.part == Part::DomainDefault =>
        {
            Change::Replaces
        }
        MigrationStep::Domain(DomainOperation::AlterDropDefault { .. })
            if u.part == Part::DomainDefault =>
        {
            Change::Ends
        }
        MigrationStep::Domain(DomainOperation::AddConstraint {
            constraint_name, ..
        }) if u.part == Part::DomainCheck(constraint_name.clone()) => Change::Starts,
        MigrationStep::Domain(DomainOperation::DropConstraint {
            constraint_name, ..
        }) if u.part == Part::DomainCheck(constraint_name.clone()) => Change::Ends,
        MigrationStep::View(ViewOperation::SetOption { .. }) => Change::Unchanged,
        _ => match step.operation_kind() {
            OperationKind::Create => Change::Starts,
            OperationKind::Drop => Change::Ends,
            OperationKind::Alter if matches!(step, MigrationStep::Domain(_)) => Change::Unchanged,
            OperationKind::Alter => Change::Replaces,
        },
    }
}

fn change_column(action: &ColumnAction, part: &Part) -> Change {
    let is_type = |name: &String| *part == Part::ColumnType(name.clone());
    let is_expression = |name: &String| *part == Part::ColumnExpression(name.clone());
    match action {
        ColumnAction::Add { column } if is_type(&column.name) || is_expression(&column.name) => {
            Change::Starts
        }
        ColumnAction::Drop { name } if is_type(name) || is_expression(name) => Change::Ends,
        ColumnAction::AlterType { name, .. } if is_type(name) => Change::Replaces,
        ColumnAction::SetDefault { name, .. } if is_expression(name) => Change::Replaces,
        ColumnAction::DropDefault { name } | ColumnAction::DropGenerated { name }
            if is_expression(name) =>
        {
            Change::Ends
        }
        _ => Change::Unchanged,
    }
}

/// Whether PostgreSQL drops or rebuilds the user along with what is dropped,
/// instead of refusing.
fn goes_along(u: &Use, dropped: &AttrTarget) -> bool {
    if u.by == dropped.object {
        // A column can't go while another column of the table is generated from
        // it. Nothing else a table has gets in the way of its own DROP.
        return dropped.sub.is_none() || !matches!(u.part, Part::ColumnExpression(_));
    }
    // An index or constraint goes with a column it covers, and is rebuilt when
    // the column's type changes. A trigger or policy stands in the way.
    let rebuilt = matches!(
        u.by,
        DbObjectId::Index { .. } | DbObjectId::Constraint { .. }
    );
    u.on.as_ref() == Some(&dropped.object) && (dropped.sub.is_none() || rebuilt)
}

/// The object or column a dependency is on.
fn target(dependency: &DbObjectId, catalog: &Catalog) -> AttrTarget {
    match dependency {
        DbObjectId::Column {
            schema,
            table,
            column,
        } => AttrTarget::column(relation(schema, table, catalog), column),
        _ => AttrTarget::object(dependency.clone()),
    }
}

/// The table or view an object is part of. A sequence is part of the one whose
/// column owns it.
fn relation_of(object: &DbObjectId, catalog: &Catalog) -> Option<DbObjectId> {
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
        Some(_) => DbObjectId::View { schema, name },
        None => DbObjectId::Table { schema, name },
    }
}
