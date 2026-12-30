//! Step-graph planning: turn diffed steps into an executable order.
//!
//! One path for everyone. Each step is annotated into a single [`PlannedStep`]
//! graph — the step, its owning module (`None` = the unmoduled base), what it
//! needs from its transaction, and its explicit dependency edges — and that
//! graph is traversed once with section affinity ([`affinity_order`]) to
//! produce the final execution order. A non-module plan with no transaction
//! requirements is the degenerate case: nothing forces a section boundary, and
//! the traversal reduces to a deterministic Kahn topological sort.
//!
//! The edges come from [`collect_edges`]: what each step does to the objects
//! around it ([`effects`]), plus the orders PostgreSQL needs that no dependency
//! expresses.

use crate::catalog::Catalog;
use crate::catalog::id::DbObjectId;
use crate::catalog::target::AttrTarget;
use crate::catalog::utils::is_system_schema;
use crate::diff::effects::Effects;
use crate::diff::operations::{
    ColumnAction, ConstraintOperation, DomainOperation, MigrationStep, OperationKind,
    TableOperation,
};
use crate::diff::{effects, grants, namespace, partitions};
use crate::render::TxRequirement;
use std::collections::{BTreeMap, BTreeSet};
use std::iter::successors;
use tracing::warn;

/// Coalesce column grants, annotate the steps into one graph, and traverse it
/// with section affinity — the ordering, shared by every caller.
///
/// `module_of` attributes each step to its owning module (`None` = the
/// unmoduled base). A non-module plan passes an all-`None` closure, so affinity
/// groups by transaction requirements alone. Column-grant coalescing runs here
/// (after diff + cascade expansion, before ordering) so it sees every producer
/// of column-grant steps; see [`grants::coalesce_column_grants`].
pub fn order_planned(
    steps: Vec<MigrationStep>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
    module_of: &mut dyn FnMut(&MigrationStep) -> anyhow::Result<Option<String>>,
) -> anyhow::Result<Vec<PlannedStep>> {
    let mut steps = split_table_alters(grants::coalesce_column_grants(steps));
    // The traversal keeps this order where no edge decides. PostgreSQL doesn't
    // record everything an object uses, such as what a function's body calls,
    // but the new catalog's objects were created in an order that works.
    steps.sort_by_key(|step| new_catalog.creation_order.get(&step.id()).copied());
    let planned = annotate(steps, old_catalog, new_catalog, module_of)?;
    let ordered = affinity_order(planned)?;
    Ok(join_table_alters(fold_into_owners(
        ordered,
        old_catalog,
        new_catalog,
    )))
}

/// One step per `ALTER TABLE` action. Each action renders as a statement of its
/// own, and one may have to run before another object's step and the next after
/// it.
fn split_table_alters(steps: Vec<MigrationStep>) -> Vec<MigrationStep> {
    let mut split = Vec::with_capacity(steps.len());
    for step in steps {
        match step {
            MigrationStep::Table(TableOperation::Alter {
                schema,
                name,
                actions,
            }) => split.extend(actions.into_iter().map(|action| {
                MigrationStep::Table(TableOperation::Alter {
                    schema: schema.clone(),
                    name: name.clone(),
                    actions: vec![action],
                })
            })),
            other => split.push(other),
        }
    }
    split
}

/// Creating a table creates its primary key, and a step that removes something
/// removes what goes with it, so neither needs a statement of its own.
///
/// What goes with a dropped object is left out where it can be. What goes with a
/// dropped column is only left out if the column goes first, since nothing about
/// dropping a column says that an index on it and another column goes too.
///
/// A step can only become part of another if nothing it has to wait for, or that
/// waits for it, is in between.
fn fold_into_owners(
    ordered: Vec<PlannedStep>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> Vec<PlannedStep> {
    let new_ids = new_catalog.object_ids();
    let mut created: BTreeMap<DbObjectId, usize> = BTreeMap::new();
    let mut removed: BTreeMap<AttrTarget, usize> = BTreeMap::new();
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); ordered.len()];
    for (i, planned) in ordered.iter().enumerate() {
        let id = planned.step.id();
        let effects = Effects::of(&planned.step, old_catalog, new_catalog, &new_ids);
        for target in effects.removes {
            if target != id.clone().into() {
                removed.entry(target).or_insert(i);
            }
        }
        if planned.step.operation_kind() == OperationKind::Create {
            created.insert(id, i);
        }
        for &dep in &planned.deps {
            dependents[dep].push(i);
        }
    }
    let can_join = |i: usize, at: usize| {
        let (step, other) = (&ordered[i], &ordered[at]);
        step.module == other.module && step.tx == other.tx
    };

    let mut into: Vec<usize> = (0..ordered.len()).collect();
    for (i, planned) in ordered.iter().enumerate() {
        if let MigrationStep::Constraint(ConstraintOperation::Create(constraint)) = &planned.step
            && constraint.is_primary_key()
            && let Some(&create) = created.get(&DbObjectId::Table {
                schema: constraint.schema.clone(),
                name: constraint.table_name.clone(),
            })
            && can_join(i, create)
            && planned.deps.iter().all(|&dep| dep <= create)
        {
            into[i] = create;
        }
    }
    // Last to first, so that where a dependent ends up is known.
    for (i, planned) in ordered.iter().enumerate().rev() {
        if planned.step.operation_kind() == OperationKind::Drop
            && let Some(&at) = removed.get(&planned.step.id().into())
            && (at < i
                || (ordered[at].step.operation_kind() == OperationKind::Drop && can_join(i, at)))
            && planned.deps.iter().all(|&dep| dep <= at)
            && dependents[i].iter().all(|&dependent| into[dependent] >= at)
        {
            into[i] = at;
        }
    }
    fold(ordered, &into)
}

/// Undo [`split_table_alters`] for the actions the order left next to each
/// other, so a table's changes read as one step.
fn join_table_alters(ordered: Vec<PlannedStep>) -> Vec<PlannedStep> {
    let is_alter = |planned: &PlannedStep| {
        matches!(
            planned.step,
            MigrationStep::Table(TableOperation::Alter { .. })
        )
    };
    let mut into: Vec<usize> = (0..ordered.len()).collect();
    for (i, pair) in ordered.windows(2).enumerate() {
        let [previous, next] = pair else { continue };
        if is_alter(previous)
            && is_alter(next)
            && previous.module == next.module
            && previous.tx == next.tx
            && previous.step.id() == next.step.id()
        {
            into[i + 1] = into[i];
        }
    }
    fold(ordered, &into)
}

/// Make each step part of the one at `into`, which is its own position for a
/// step that stays. What a step waited for, the one it is now part of does.
fn fold(ordered: Vec<PlannedStep>, into: &[usize]) -> Vec<PlannedStep> {
    // The step at `into` can itself be part of another.
    let part_of = |i: usize| successors(Some(i), |&i| Some(into[i]).filter(|&at| at != i)).last();
    let into: Vec<usize> = (0..ordered.len()).filter_map(part_of).collect();
    let mut position = vec![0; ordered.len()];
    let mut kept = 0;
    for (i, &target) in into.iter().enumerate() {
        if target == i {
            position[i] = kept;
            kept += 1;
        }
    }
    let mut deps: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); kept];
    for (planned, &target) in ordered.iter().zip(&into) {
        for &dep in &planned.deps {
            if into[dep] != target {
                deps[position[target]].insert(position[into[dep]]);
            }
        }
    }

    let mut folded: Vec<PlannedStep> = Vec::with_capacity(kept);
    let mut parts: Vec<(usize, MigrationStep)> = Vec::new();
    for (i, mut planned) in ordered.into_iter().enumerate() {
        if into[i] == i {
            planned.deps = std::mem::take(&mut deps[position[i]]).into_iter().collect();
            folded.push(planned);
        } else {
            parts.push((position[into[i]], planned.step));
        }
    }
    for (at, part) in parts {
        match (&mut folded[at].step, part) {
            (
                MigrationStep::Table(TableOperation::Alter { actions, .. }),
                MigrationStep::Table(TableOperation::Alter { actions: next, .. }),
            ) => actions.extend(next),
            (
                MigrationStep::Table(TableOperation::Create { constraints, .. }),
                MigrationStep::Constraint(ConstraintOperation::Create(constraint)),
            ) => constraints.push(*constraint),
            (_, part) if part.operation_kind() == OperationKind::Drop => {}
            (step, part) => unreachable!("{} can't be part of {}", part.id(), step.id()),
        }
    }
    folded
}

/// Dependencies that are in neither the plan nor the catalog the step works
/// against, as `(object, dependency)`.
fn missing_dependencies(
    steps: &[MigrationStep],
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> BTreeSet<(DbObjectId, AttrTarget)> {
    let ids = |catalog: &Catalog| {
        let mut ids = catalog.object_ids();
        ids.extend(catalog.partition_parts().map(|(id, _)| id));
        ids
    };
    let (old_ids, new_ids) = (ids(old_catalog), ids(new_catalog));
    let mut missing = BTreeSet::new();
    for step in steps {
        let (catalog, ids) = if step.operation_kind() == OperationKind::Drop {
            (old_catalog, &old_ids)
        } else {
            (new_catalog, &new_ids)
        };
        let id = step.id();
        for dep in catalog.dependencies_of(&id) {
            if !Catalog::id_present_in(ids, &dep.on.object) {
                missing.insert((id.clone(), dep.on.clone()));
            }
        }
    }
    missing
}

/// Every ordering edge of a plan, as `(before, after)` pairs of step positions.
///
/// Dependencies between objects come from what the steps do
/// ([`effects::ordering_edges`]). The rest are orders PostgreSQL needs and no
/// dependency expresses: one object's own steps, names that can't be taken
/// until they are free, and extensions before what may use them.
fn collect_edges(
    steps: &[MigrationStep],
    old_catalog: &Catalog,
    new_catalog: &Catalog,
) -> Vec<(usize, usize)> {
    let mut edges = effects::ordering_edges(steps, old_catalog, new_catalog);
    edges.extend(same_object_edges(steps));
    let (positions, on_tables): (Vec<usize>, Vec<_>) = steps
        .iter()
        .enumerate()
        .filter_map(|(i, step)| {
            let table = partitions::table_of(step, old_catalog, new_catalog)?;
            let actions = match step {
                MigrationStep::Table(TableOperation::Alter { actions, .. }) => {
                    actions.iter().collect()
                }
                _ => Vec::new(),
            };
            Some((i, (table, actions)))
        })
        .unzip();
    let between = partitions::ordering_edges(&on_tables, old_catalog, new_catalog).into_iter();
    edges.extend(between.map(|(before, after)| (positions[before], positions[after])));

    // Same-slot DROP-before-CREATE across object types. PostgreSQL enforces name
    // uniqueness over a coarser key than identity (e.g. a CONSTRAINT and an INDEX
    // of the same name collide in pg_class), and there is no pg_depend edge
    // between such pairs. Force the drop ahead of the create whenever two steps
    // occupy the same NamespaceSlot. Edges only ever point drop -> create, so
    // they cannot by themselves introduce a cycle.
    {
        let mut slot_drops: BTreeMap<namespace::NamespaceSlot, Vec<usize>> = BTreeMap::new();
        let mut slot_creates: BTreeMap<namespace::NamespaceSlot, Vec<usize>> = BTreeMap::new();

        for (i, step) in steps.iter().enumerate() {
            let slots = |catalog| namespace::namespace_slots(&step.id(), catalog);
            match step.operation_kind() {
                OperationKind::Drop => {
                    for slot in slots(old_catalog) {
                        slot_drops.entry(slot).or_default().push(i);
                    }
                }
                OperationKind::Create => {
                    for slot in slots(new_catalog) {
                        slot_creates.entry(slot).or_default().push(i);
                    }
                }
                OperationKind::Alter => {}
            }
        }

        for (slot, drops) in &slot_drops {
            if let Some(creates) = slot_creates.get(slot) {
                for &drop_i in drops {
                    for &create_i in creates {
                        if drop_i != create_i {
                            edges.push((drop_i, create_i));
                        }
                    }
                }
            }
        }
    }

    // Special rule: All extension creations must come before all non-extension object creations
    // (except schemas, which extensions may depend on)
    // This ensures extensions are available before any objects that might use them
    let extension_create_indices: Vec<usize> = steps
        .iter()
        .enumerate()
        .filter_map(|(i, step)| {
            if matches!(step, MigrationStep::Extension(_))
                && step.operation_kind() == OperationKind::Create
            {
                Some(i)
            } else {
                None
            }
        })
        .collect();

    let non_extension_create_indices: Vec<usize> = steps
        .iter()
        .enumerate()
        .filter_map(|(i, step)| {
            // Exclude schemas from this rule - extensions can depend on schemas
            if !matches!(step, MigrationStep::Extension(_) | MigrationStep::Schema(_))
                && step.operation_kind() == OperationKind::Create
            {
                Some(i)
            } else {
                None
            }
        })
        .collect();

    for &ext_i in &extension_create_indices {
        for &obj_i in &non_extension_create_indices {
            edges.push((ext_i, obj_i));
        }
    }

    edges
}

/// An object is created before it is altered, and its ALTERs keep the order the
/// diff made them in.
///
/// The ALTERs of a table or a domain keep their order only where it matters. In
/// a domain, that is among the changes to its default, or to one CHECK. In a
/// table, it is among the changes to one column, and among added columns, which
/// end up in that order in the table. The rest can move apart, as when one column's default has to go
/// before a function's DROP and another's has to wait for its CREATE.
fn same_object_edges(steps: &[MigrationStep]) -> Vec<(usize, usize)> {
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    enum Sequence<'a> {
        Object(DbObjectId),
        DomainDefault(DbObjectId),
        DomainCheck(DbObjectId, &'a str),
        Column(DbObjectId, &'a str),
        AddedColumns(DbObjectId),
    }

    let mut creates: BTreeMap<DbObjectId, usize> = BTreeMap::new();
    for (i, step) in steps.iter().enumerate() {
        if step.operation_kind() == OperationKind::Create {
            creates.insert(step.id(), i);
        }
    }

    let mut edges = Vec::new();
    let mut previous: BTreeMap<Sequence, usize> = BTreeMap::new();
    for (i, step) in steps.iter().enumerate() {
        if step.operation_kind() != OperationKind::Alter {
            continue;
        }
        let id = step.id();
        if let Some(&create) = creates.get(&id) {
            edges.push((create, i));
        }

        let mut sequences = Vec::new();
        match step {
            MigrationStep::Domain(
                DomainOperation::AlterSetDefault { .. } | DomainOperation::AlterDropDefault { .. },
            ) => sequences.push(Sequence::DomainDefault(id)),
            MigrationStep::Domain(
                DomainOperation::AddConstraint {
                    constraint_name, ..
                }
                | DomainOperation::DropConstraint {
                    constraint_name, ..
                },
            ) => sequences.push(Sequence::DomainCheck(id, constraint_name)),
            MigrationStep::Table(TableOperation::Alter { actions, .. }) => {
                for action in actions {
                    if let Some(column) = action.column_name() {
                        sequences.push(Sequence::Column(id.clone(), column));
                    }
                    if let ColumnAction::Add { .. } = action {
                        sequences.push(Sequence::AddedColumns(id.clone()));
                    }
                }
            }
            _ => sequences.push(Sequence::Object(id)),
        }
        for sequence in sequences {
            if let Some(before) = previous.insert(sequence, i)
                && before != i
            {
                edges.push((before, i));
            }
        }
    }
    edges
}

// ---------------------------------------------------------------------------
// Annotated step graph (PlannedStep) + module-affinity traversal
// ---------------------------------------------------------------------------

/// A migration step annotated with everything placement needs: its owning
/// module and its explicit dependency edges (indices into the same vec,
/// drops pre-reversed). Consumers order and section by shaking this graph —
/// nothing downstream re-derives ownership or edges.
#[derive(Debug, Clone)]
pub struct PlannedStep {
    pub step: MigrationStep,
    /// Owning module (`None` = the unmoduled base).
    pub module: Option<String>,
    /// What the step needs from the transaction it runs in.
    pub tx: TxRequirement,
    /// Indices of steps that must run before this one, in the same vec as
    /// this step (re-pointed at the new positions once the vec is ordered).
    pub deps: Vec<usize>,
}

/// Where a section must end, decided one step at a time over a plan walked in
/// execution order. A section is one module's steps run in one transaction (or
/// one non-transactional step on its own), so a step forces a boundary when:
///
/// - it belongs to a different module than the open section,
/// - it or the open section's step is `NonTransactional` (nothing can share
///   its section, so it forces one even as the first step), or
/// - it depends on a `CommitBeforeDependents` step in the open section.
///
/// The traversal consults it to avoid forcing a boundary, and
/// `modules::sectioning` cuts wherever it reports one, so the order and the
/// cuts cannot disagree.
#[derive(Debug, Default)]
pub struct SectionBoundaries {
    /// The open section's module and whether it is non-transactional; `None`
    /// before the first step.
    open: Option<(Option<String>, bool)>,
    /// Steps in the open section whose dependents must wait for it to commit,
    /// by the same indices the steps' `deps` use.
    uncommitted: BTreeSet<usize>,
}

impl SectionBoundaries {
    /// Whether emitting `step` next would force a section boundary.
    pub fn forces_boundary(&self, step: &PlannedStep) -> bool {
        match &self.open {
            None => step.tx == TxRequirement::NonTransactional,
            Some((module, non_transactional)) => {
                *non_transactional
                    || step.tx == TxRequirement::NonTransactional
                    || *module != step.module
                    || step.deps.iter().any(|d| self.uncommitted.contains(d))
            }
        }
    }

    /// Emit `step`, known by `index`, and return whether it forced a section
    /// boundary.
    pub fn push(&mut self, index: usize, step: &PlannedStep) -> bool {
        let forced = self.forces_boundary(step);
        if forced {
            self.uncommitted.clear();
        }
        self.open = Some((
            step.module.clone(),
            step.tx == TxRequirement::NonTransactional,
        ));
        if step.tx == TxRequirement::CommitBeforeDependents {
            self.uncommitted.insert(index);
        }
        forced
    }
}

/// Build the single annotated graph over `steps`.
///
/// The edges are [`collect_edges`]'s. A dependency on something in neither the
/// plan nor the catalog can't order anything, so it is only warned about.
pub fn annotate(
    steps: Vec<MigrationStep>,
    old_catalog: &Catalog,
    new_catalog: &Catalog,
    module_of: &mut dyn FnMut(&MigrationStep) -> anyhow::Result<Option<String>>,
) -> anyhow::Result<Vec<PlannedStep>> {
    let edges = collect_edges(&steps, old_catalog, new_catalog);

    // Warn about catalog dependencies that aren't present (excluding system
    // schemas, which are expected to be missing — they may be filtered by
    // config).
    for (object_id, missing_dep) in missing_dependencies(&steps, old_catalog, new_catalog) {
        if let Some(schema) = missing_dep.object.schema()
            && is_system_schema(schema)
        {
            continue;
        }
        warn!(
            "{} depends on {} which is not in the catalog (may be filtered by config)",
            object_id, missing_dep
        );
    }

    let mut deps: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); steps.len()];
    for (before, after) in edges {
        if before != after {
            deps[after].insert(before);
        }
    }

    steps
        .into_iter()
        .enumerate()
        .map(|(i, step)| {
            let module = module_of(&step)?;
            Ok(PlannedStep {
                tx: step.tx_requirement(),
                step,
                module,
                deps: deps[i].iter().copied().collect(),
            })
        })
        .collect()
}

/// Order the annotated graph with section affinity: of the ready steps, emit
/// one that continues the open section (see [`SectionBoundaries`]), and start a
/// new section only when no ready step can continue it. So a module's steps
/// stay contiguous whenever the graph allows, and interleaving (billing → core
/// → billing) appears exactly when real cross-module coupling exists; a step
/// that must wait for a commit runs after everything that can share the
/// transaction; and a non-transactional step runs once nothing else can.
/// Deterministic: ties break by original index.
pub fn affinity_order(planned: Vec<PlannedStep>) -> anyhow::Result<Vec<PlannedStep>> {
    let n = planned.len();
    let mut indegree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (i, node) in planned.iter().enumerate() {
        indegree[i] = node.deps.len();
        for &d in &node.deps {
            dependents[d].push(i);
        }
    }

    let mut ready: BTreeSet<usize> = (0..n).filter(|&i| indegree[i] == 0).collect();
    let mut order: Vec<usize> = Vec::with_capacity(n);
    let mut boundaries = SectionBoundaries::default();

    while let Some(next) = ready
        .iter()
        .copied()
        .find(|&i| !boundaries.forces_boundary(&planned[i]))
        .or_else(|| ready.iter().next().copied())
    {
        ready.remove(&next);
        boundaries.push(next, &planned[next]);
        order.push(next);
        for &dep in &dependents[next] {
            indegree[dep] -= 1;
            if indegree[dep] == 0 {
                ready.insert(dep);
            }
        }
    }

    if order.len() != n {
        let emitted: BTreeSet<usize> = order.iter().copied().collect();
        let stuck: Vec<String> = (0..n)
            .filter(|i| !emitted.contains(i))
            .take(6)
            .map(|i| {
                let unmet: Vec<String> = planned[i]
                    .deps
                    .iter()
                    .filter(|d| !emitted.contains(d))
                    .map(|&d| format!("{}", planned[d].step.id()))
                    .collect();
                format!("{} <- [{}]", planned[i].step.id(), unmet.join(", "))
            })
            .collect();
        anyhow::bail!(
            "Dependency cycle detected in migration ordering; steps stuck waiting on each \
             other:\n  {}",
            stuck.join("\n  ")
        );
    }

    // Reorder by taking ownership (indices are a permutation), re-pointing
    // each step's deps at the new positions.
    let mut position = vec![0usize; n];
    for (new, &old) in order.iter().enumerate() {
        position[old] = new;
    }
    let mut slots: Vec<Option<PlannedStep>> = planned.into_iter().map(Some).collect();
    Ok(order
        .into_iter()
        .map(|i| {
            let mut node = slots[i].take().expect("permutation");
            for dep in &mut node.deps {
                *dep = position[*dep];
            }
            node
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::constraint::{Constraint, ConstraintType, Key, Validity};
    use crate::catalog::dependency::{Dependency, Hold};
    use crate::catalog::target::AttrTarget;
    use crate::diff::operations::{ConstraintIdentifier, SchemaOperation, SequenceOperation};

    fn schema_step(name: &str) -> MigrationStep {
        MigrationStep::Schema(SchemaOperation::Create {
            name: name.to_string(),
        })
    }

    fn node(name: &str, module: Option<&str>, deps: &[usize]) -> PlannedStep {
        PlannedStep {
            step: schema_step(name),
            module: module.map(str::to_string),
            tx: TxRequirement::Transactional,
            deps: deps.to_vec(),
        }
    }

    fn modules_of(order: &[PlannedStep]) -> Vec<Option<&str>> {
        order.iter().map(|n| n.module.as_deref()).collect()
    }

    /// Independent modules come out contiguous even when the input order
    /// interleaves them (the exact artifact the type-grouped emission order
    /// produced).
    #[test]
    fn test_affinity_keeps_independent_modules_contiguous() {
        // Input order: a1, b1, a2, b2 — no cross-module deps.
        let planned = vec![
            node("a1", Some("a"), &[]),
            node("b1", Some("b"), &[]),
            node("a2", Some("a"), &[0]),
            node("b2", Some("b"), &[1]),
        ];
        let ordered = affinity_order(planned).unwrap();
        assert_eq!(
            modules_of(&ordered),
            vec![Some("a"), Some("a"), Some("b"), Some("b")],
            "modules must not interleave without a forcing dependency"
        );
    }

    /// Real cross-module coupling forces exactly the minimal interleave:
    /// billing's drop unblocks core's drop, which unblocks billing's create
    /// (the drop-FK / drop-table / re-add-FK shape).
    #[test]
    fn test_affinity_interleaves_only_when_forced() {
        let planned = vec![
            node("core_create", Some("core"), &[2]), // needs billing_drop→core_drop chain
            node("billing_drop", Some("billing"), &[]),
            node("core_drop", Some("core"), &[1]),
            node("billing_create", Some("billing"), &[0]),
        ];
        let ordered = affinity_order(planned).unwrap();
        assert_eq!(
            modules_of(&ordered),
            vec![Some("billing"), Some("core"), Some("core"), Some("billing")],
            "forced coupling yields billing → core → billing"
        );
    }

    /// Deterministic: ties break by original index, so the base (None) and
    /// modules emit in first-appearance order.
    #[test]
    fn test_affinity_is_deterministic_and_base_first() {
        let planned = vec![
            node("base", None, &[]),
            node("m1", Some("m"), &[]),
            node("base2", None, &[]),
        ];
        let ordered = affinity_order(planned).unwrap();
        assert_eq!(modules_of(&ordered), vec![None, None, Some("m")]);
    }

    fn with_tx(mut node: PlannedStep, tx: TxRequirement) -> PlannedStep {
        node.tx = tx;
        node
    }

    fn names_of(order: &[PlannedStep]) -> Vec<String> {
        order
            .iter()
            .map(|n| match n.step.id() {
                DbObjectId::Schema { name } => name,
                other => panic!("expected a schema step, got {other}"),
            })
            .collect()
    }

    /// Steps that must wait for a commit run after everything that can share
    /// the transaction, so two enums' new values commit together even when
    /// a use of the first comes before the second in the input.
    #[test]
    fn test_affinity_defers_steps_waiting_for_a_commit() {
        let planned = vec![
            with_tx(
                node("add_a", None, &[]),
                TxRequirement::CommitBeforeDependents,
            ),
            node("use_a", None, &[0]),
            with_tx(
                node("add_b", None, &[]),
                TxRequirement::CommitBeforeDependents,
            ),
            node("use_b", None, &[2]),
            node("unrelated", None, &[]),
        ];
        let ordered = affinity_order(planned).unwrap();
        assert_eq!(
            names_of(&ordered),
            ["add_a", "add_b", "unrelated", "use_a", "use_b"]
        );
    }

    /// A non-transactional step waits until nothing else can continue the
    /// open section.
    #[test]
    fn test_affinity_defers_non_transactional_steps() {
        let planned = vec![
            with_tx(
                node("concurrent", None, &[]),
                TxRequirement::NonTransactional,
            ),
            node("a", None, &[]),
            node("b", None, &[1]),
        ];
        let ordered = affinity_order(planned).unwrap();
        assert_eq!(names_of(&ordered), ["a", "b", "concurrent"]);
    }

    /// Ordered steps' deps name positions in the ordered vec.
    #[test]
    fn test_affinity_repoints_deps_at_ordered_positions() {
        let planned = vec![node("late", None, &[1]), node("early", None, &[])];
        let ordered = affinity_order(planned).unwrap();
        assert_eq!(ordered[1].deps, vec![0]);
    }

    /// A cycle is reported, not silently dropped.
    #[test]
    fn test_affinity_detects_cycles() {
        let planned = vec![node("x", None, &[1]), node("y", None, &[0])];
        assert!(affinity_order(planned).is_err());
    }

    /// The `owned_by` edge: in the single annotated graph, ALTER SEQUENCE ...
    /// OWNED BY must depend on its owning table's create step even though no
    /// catalog edge records it.
    #[test]
    fn test_annotate_adds_owned_by_edge() {
        let table_step = MigrationStep::Table(crate::diff::operations::TableOperation::Create {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns: vec![],
            settings: Default::default(),
            constraints: vec![],
        });
        let owned_by_step = MigrationStep::Sequence(SequenceOperation::AlterOwnership {
            schema: "public".to_string(),
            name: "users_id_seq".to_string(),
            owned_by: Some(AttrTarget::column(
                DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "users".to_string(),
                },
                "id",
            )),
        });

        // Input order puts the ownership ALTER first; the edge must reorder it.
        let steps = vec![owned_by_step, table_step];
        let empty = Catalog::empty();
        let planned = annotate(steps, &empty, &empty, &mut |_| Ok(None)).unwrap();
        assert!(
            planned[0].deps.contains(&1),
            "OWNED BY must carry an explicit edge to its owning table"
        );
        let ordered = affinity_order(planned).unwrap();
        assert!(
            matches!(ordered[0].step, MigrationStep::Table(_)),
            "table create must precede sequence ownership"
        );
    }

    // -----------------------------------------------------------------------
    // Direct `collect_edges` pins — one per synthetic edge rule.
    //
    // These exercise the edge derivation itself (not the affinity traversal on
    // top of it). Each fabricates a minimal step list in an order that TEMPTS
    // the rule into being wrong, and asserts the required `(before, after)`
    // pair is present. Every case is isolated so exactly one rule can produce
    // the asserted edge — a mutation that deletes that rule fails the pin.
    // -----------------------------------------------------------------------

    fn table_create(schema: &str, name: &str) -> MigrationStep {
        MigrationStep::Table(crate::diff::operations::TableOperation::Create {
            schema: schema.to_string(),
            name: name.to_string(),
            columns: vec![],
            settings: Default::default(),
            constraints: vec![],
        })
    }

    fn table_drop(schema: &str, name: &str) -> MigrationStep {
        MigrationStep::Table(crate::diff::operations::TableOperation::Drop {
            schema: schema.to_string(),
            name: name.to_string(),
        })
    }

    fn table_alter(schema: &str, name: &str) -> MigrationStep {
        MigrationStep::Table(crate::diff::operations::TableOperation::Alter {
            schema: schema.to_string(),
            name: name.to_string(),
            actions: vec![],
        })
    }

    /// The same-id drop→create rule, ISOLATED. Schemas have no namespace slot
    /// and no catalog deps, so the only edge that can order a same-named
    /// create/drop is the same-id rule. Fed create-first (the order the mutation
    /// audit found unpinned) — the edge must still force drop (idx 1) before
    /// create (idx 0).
    #[test]
    fn test_collect_edges_same_id_drop_before_create() {
        let steps = vec![
            MigrationStep::Schema(SchemaOperation::Create {
                name: "s".to_string(),
            }),
            MigrationStep::Schema(SchemaOperation::Drop {
                name: "s".to_string(),
            }),
        ];
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &empty, &empty);
        assert!(
            edges.contains(&(1, 0)),
            "drop must precede create for the same id; edges={edges:?}"
        );
    }

    /// Create-before-alter: an ALTER on an object must follow its CREATE. Fed
    /// alter-first to tempt a flip. Table create (idx 1) → table alter (idx 0).
    #[test]
    fn test_collect_edges_create_before_alter() {
        let steps = vec![table_alter("public", "t"), table_create("public", "t")];
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &empty, &empty);
        assert!(
            edges.contains(&(1, 0)),
            "create must precede alter for the same id; edges={edges:?}"
        );
    }

    fn alter_columns(actions: Vec<ColumnAction>) -> Vec<MigrationStep> {
        split_table_alters(vec![MigrationStep::Table(TableOperation::Alter {
            schema: "public".to_string(),
            name: "t".to_string(),
            actions,
        })])
    }

    fn drop_default(column: &str) -> ColumnAction {
        ColumnAction::DropDefault {
            name: column.to_string(),
        }
    }

    fn set_not_null(column: &str) -> ColumnAction {
        ColumnAction::SetNotNull {
            name: column.to_string(),
        }
    }

    /// An object's ALTERs keep the order the diff made them in.
    #[test]
    fn test_collect_edges_same_object_alters_keep_their_order() {
        use crate::diff::operations::DomainOperation;
        let steps = vec![
            MigrationStep::Domain(DomainOperation::DropConstraint {
                schema: "public".to_string(),
                name: "d".to_string(),
                constraint_name: "c".to_string(),
            }),
            MigrationStep::Domain(DomainOperation::AddConstraint {
                schema: "public".to_string(),
                name: "d".to_string(),
                constraint_name: "c".to_string(),
                expression: "CHECK (VALUE > 0)".to_string(),
            }),
        ];
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &empty, &empty);
        assert!(edges.contains(&(0, 1)), "edges={edges:?}");
    }

    /// The changes to one column keep their order, and those to different
    /// columns are free to move apart.
    #[test]
    fn test_collect_edges_only_one_columns_alters_keep_their_order() {
        let steps = alter_columns(vec![
            drop_default("a"),
            drop_default("b"),
            set_not_null("a"),
        ]);
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &empty, &empty);
        assert_eq!(edges, vec![(0, 2)]);
    }

    /// Actions that end up next to each other become one step again, and what
    /// depended on any of them depends on that step.
    #[test]
    fn test_join_table_alters_repoints_deps() {
        let mut steps = alter_columns(vec![drop_default("a"), drop_default("b")]);
        steps.push(table_create("public", "other"));
        steps.extend(alter_columns(vec![set_not_null("a")]));
        let deps = [vec![], vec![0], vec![1], vec![0, 2]];
        let planned = steps
            .into_iter()
            .zip(deps)
            .map(|(step, deps)| PlannedStep {
                step,
                module: None,
                tx: TxRequirement::Transactional,
                deps,
            })
            .collect();

        let joined = join_table_alters(planned);

        let deps: Vec<_> = joined.iter().map(|p| p.deps.clone()).collect();
        assert_eq!(deps, vec![vec![], vec![0], vec![0, 1]]);
        assert!(matches!(
            &joined[0].step,
            MigrationStep::Table(TableOperation::Alter { actions, .. }) if actions.len() == 2
        ));
    }

    fn primary_key(table: &str, name: &str) -> Constraint {
        Constraint {
            schema: "public".to_string(),
            table_name: table.to_string(),
            name: name.to_string(),
            constraint_type: ConstraintType::PrimaryKey {
                key: Key::default(),
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        }
    }

    fn add_key(table: &str, name: &str) -> MigrationStep {
        let constraint = Box::new(primary_key(table, name));
        MigrationStep::Constraint(ConstraintOperation::Create(constraint))
    }

    fn drop_key(table: &str, name: &str) -> MigrationStep {
        let identifier = ConstraintIdentifier::from_constraint(&primary_key(table, name));
        MigrationStep::Constraint(ConstraintOperation::Drop(identifier))
    }

    fn drop_column(table: &str, column: &str) -> MigrationStep {
        MigrationStep::Table(TableOperation::Alter {
            schema: "public".to_string(),
            name: table.to_string(),
            actions: vec![ColumnAction::Drop {
                name: column.to_string(),
            }],
        })
    }

    fn drop_sequence(name: &str) -> MigrationStep {
        MigrationStep::Sequence(SequenceOperation::Drop {
            schema: "public".to_string(),
            name: name.to_string(),
        })
    }

    /// The steps left after folding, with what each depends on. A constraint
    /// goes with its table, and the sequence `s` with the column `t.a`.
    fn folded(steps: Vec<(MigrationStep, Vec<usize>)>) -> Vec<(OperationKind, String, Vec<usize>)> {
        let goes_with = |on: AttrTarget| Dependency {
            hold: Hold::GoesWith,
            ..Dependency::on(on)
        };
        let table = |name: &str| table_drop("public", name).id();
        let mut old = Catalog::empty();
        old.forward_deps = BTreeMap::from([
            (drop_key("t", "k").id(), vec![goes_with(table("t").into())]),
            (
                drop_key("old", "k").id(),
                vec![goes_with(table("old").into())],
            ),
            (
                drop_sequence("s").id(),
                vec![goes_with(AttrTarget::column(table("t"), "a"))],
            ),
        ]);
        old.rebuild_reverse_deps();

        let planned = steps.into_iter().map(|(step, deps)| PlannedStep {
            step,
            module: None,
            tx: TxRequirement::Transactional,
            deps,
        });
        let folded = fold_into_owners(planned.collect(), &old, &Catalog::empty());
        let summary = folded.into_iter().map(|planned| {
            let kind = planned.step.operation_kind();
            (kind, planned.step.id().to_string(), planned.deps)
        });
        summary.collect()
    }

    /// What uses the key then depends on the table's step.
    #[test]
    fn test_primary_key_is_created_with_its_table() {
        let folded = folded(vec![
            (table_create("public", "t"), vec![]),
            (table_create("public", "other"), vec![]),
            (add_key("t", "k"), vec![0]),
            (schema_step("uses_the_key"), vec![2]),
        ]);
        let deps: Vec<_> = folded.iter().map(|(_, _, deps)| deps.clone()).collect();
        assert_eq!(deps, [vec![], vec![], vec![0]], "{folded:?}");
    }

    #[test]
    fn test_primary_key_waiting_for_a_later_step_stays() {
        let folded = folded(vec![
            (table_create("public", "t"), vec![]),
            (schema_step("used_by_the_key"), vec![]),
            (add_key("t", "k"), vec![0, 1]),
        ]);
        assert_eq!(folded.len(), 3, "{folded:?}");
    }

    /// The table's DROP then waits for what the constraint's did.
    #[test]
    fn test_constraint_is_dropped_with_its_table() {
        let folded = folded(vec![
            (schema_step("used_the_key"), vec![]),
            (drop_key("t", "k"), vec![0]),
            (table_drop("public", "t"), vec![1]),
            (table_drop("public", "other"), vec![1]),
        ]);
        let deps: Vec<_> = folded.iter().map(|(_, _, deps)| deps.clone()).collect();
        assert_eq!(deps, [vec![], vec![0], vec![1]], "{folded:?}");
    }

    /// The new table's key has the name of the old table's, so the old key has to
    /// go before the new table is created, and the old table goes after that.
    #[test]
    fn test_constraint_something_waits_for_stays() {
        let folded = folded(vec![
            (drop_key("old", "k"), vec![]),
            (table_create("public", "new"), vec![]),
            (add_key("new", "k"), vec![0, 1]),
            (table_drop("public", "old"), vec![0]),
        ]);
        let kinds: Vec<_> = folded.iter().map(|(kind, _, _)| *kind).collect();
        assert_eq!(
            kinds,
            [
                OperationKind::Drop,
                OperationKind::Create,
                OperationKind::Drop
            ],
            "{folded:?}"
        );
    }

    /// The sequence is gone with the column, so dropping it would fail. What
    /// waited for its DROP waits for the column's.
    #[test]
    fn test_nothing_is_dropped_after_what_it_goes_with() {
        let folded = folded(vec![
            (table_create("public", "other"), vec![]),
            (drop_column("t", "a"), vec![]),
            (drop_sequence("s"), vec![1]),
            (schema_step("takes_its_place"), vec![2]),
        ]);
        let deps: Vec<_> = folded.iter().map(|(_, _, deps)| deps.clone()).collect();
        assert_eq!(deps, [vec![], vec![], vec![1]], "{folded:?}");
    }

    #[test]
    fn test_what_goes_with_a_column_is_shown_if_dropped_first() {
        let folded = folded(vec![
            (drop_sequence("s"), vec![]),
            (drop_column("t", "a"), vec![0]),
        ]);
        assert_eq!(folded.len(), 2, "{folded:?}");
    }

    /// A table has one primary key, so the old one goes first though the two have
    /// nothing else in common.
    #[test]
    fn test_collect_edges_old_primary_key_goes_before_the_new_one() {
        let steps = vec![add_key("t", "new"), drop_key("t", "old")];
        let catalog = |name| Catalog {
            constraints: vec![primary_key("t", name)],
            ..Catalog::empty()
        };
        let edges = collect_edges(&steps, &catalog("old"), &catalog("new"));
        assert_eq!(edges, [(1, 0)]);
    }

    /// Namespace-slot drop-before-create across object types. A CONSTRAINT and a
    /// TABLE of the same name collide in `pg_class` (the Relation slot) with no
    /// pg_depend edge and distinct DbObjectIds, so only the namespace rule can
    /// order them. Constraint drop (idx 1) must precede the colliding table
    /// create (idx 0).
    #[test]
    fn test_collect_edges_namespace_slot_drop_before_create() {
        let steps = vec![
            table_create("public", "foo"),
            MigrationStep::Constraint(ConstraintOperation::Drop(ConstraintIdentifier {
                schema: "public".to_string(),
                table_name: "orders".to_string(),
                name: "foo".to_string(),
            })),
        ];
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &empty, &empty);
        // Distinct ids, so the same-id rule cannot apply.
        assert_ne!(steps[0].id(), steps[1].id());
        assert!(
            edges.contains(&(1, 0)),
            "same-slot drop must precede the colliding create; edges={edges:?}"
        );
    }

    /// Extensions-first: every extension CREATE precedes every non-extension,
    /// non-schema CREATE. Fed table-first. Extension create (idx 1) → table
    /// create (idx 0).
    #[test]
    fn test_collect_edges_extensions_created_first() {
        use crate::catalog::extension::Extension;
        use crate::diff::operations::ExtensionOperation;
        let steps = vec![
            table_create("public", "t"),
            MigrationStep::Extension(ExtensionOperation::Create {
                extension: Extension {
                    name: "citext".to_string(),
                    schema: "public".to_string(),
                    version: "1.0".to_string(),
                    relocatable: false,
                    comment: None,
                    default_comment: None,
                    depends_on: vec![],
                },
            }),
        ];
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &empty, &empty);
        assert!(
            edges.contains(&(1, 0)),
            "extension create must precede non-extension creates; edges={edges:?}"
        );
    }

    /// Comment attachment: a comment step follows the step that
    /// creates/alters its object. Comment on schema `s` (idx 0) must follow the
    /// schema create (idx 1) → edge (1, 0).
    #[test]
    fn test_collect_edges_comment_follows_its_object() {
        use crate::catalog::target::AttrTarget;
        use crate::diff::operations::CommentOperation;
        let steps = vec![
            MigrationStep::Comment(CommentOperation::Set {
                target: AttrTarget::object(DbObjectId::Schema {
                    name: "s".to_string(),
                }),
                comment: "hi".to_string(),
            }),
            MigrationStep::Schema(SchemaOperation::Create {
                name: "s".to_string(),
            }),
        ];
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &empty, &empty);
        assert!(
            edges.contains(&(1, 0)),
            "comment must follow the step that creates its object; edges={edges:?}"
        );
    }

    /// Catalog `forward_deps`, create direction: an object follows the objects
    /// it depends on. new_catalog records `a depends on b`; both are creates, so
    /// b (idx 1) → a (idx 0).
    #[test]
    fn test_collect_edges_forward_deps_create_direction() {
        let a = DbObjectId::Table {
            schema: "public".to_string(),
            name: "a".to_string(),
        };
        let b = DbObjectId::Table {
            schema: "public".to_string(),
            name: "b".to_string(),
        };
        let steps = vec![table_create("public", "a"), table_create("public", "b")];
        let mut new_catalog = Catalog::empty();
        new_catalog.forward_deps.insert(a, vec![Dependency::on(b)]);
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &empty, &new_catalog);
        assert!(
            edges.contains(&(1, 0)),
            "a create must follow its dependency b; edges={edges:?}"
        );
    }

    /// Catalog `forward_deps`, drop direction (REVERSED): a dependent object is
    /// dropped before the object it depends on. old_catalog records `a depends
    /// on b`; both are drops, so a (idx 0) → b (idx 1).
    #[test]
    fn test_collect_edges_forward_deps_drop_direction_reversed() {
        let a = DbObjectId::Table {
            schema: "public".to_string(),
            name: "a".to_string(),
        };
        let b = DbObjectId::Table {
            schema: "public".to_string(),
            name: "b".to_string(),
        };
        let steps = vec![table_drop("public", "a"), table_drop("public", "b")];
        let mut old_catalog = Catalog::empty();
        old_catalog.forward_deps.insert(a, vec![Dependency::on(b)]);
        let empty = Catalog::empty();
        let edges = collect_edges(&steps, &old_catalog, &empty);
        assert!(
            edges.contains(&(0, 1)),
            "dependent a must be dropped before its dependency b; edges={edges:?}"
        );
    }

    /// A REVOKE that no catalog records, such as one removing PostgreSQL's
    /// default privileges, still follows the CREATE of the object it is on.
    #[test]
    fn test_collect_edges_unrecorded_revoke_follows_its_object() {
        use crate::catalog::grant::{Grant, GranteeType};
        use crate::catalog::target::AttrTarget;
        use crate::diff::operations::GrantOperation;
        let schema = DbObjectId::Schema {
            name: "s".to_string(),
        };
        let grant = Grant {
            grantee: GranteeType::Public,
            target: AttrTarget::object(schema.clone()),
            privileges: vec!["USAGE".to_string()],
            with_grant_option: false,
            depends_on: vec![Dependency::on(schema)],
            object_owner: "owner".to_string(),
            is_default_acl: false,
        };
        let steps = vec![
            MigrationStep::Grant(GrantOperation::Revoke { grant }),
            MigrationStep::Schema(SchemaOperation::Create {
                name: "s".to_string(),
            }),
        ];
        let empty = Catalog::empty();
        let mut new_catalog = Catalog::empty();
        new_catalog.schemas.push(crate::catalog::schema::Schema {
            name: "s".to_string(),
            comment: None,
        });
        let edges = collect_edges(&steps, &empty, &new_catalog);
        assert!(edges.contains(&(1, 0)), "edges={edges:?}");
    }

    /// Routine overload rule: a new overload's CREATE must not run before the
    /// old overload's DROP. The two steps share schema+name but carry distinct
    /// DbObjectIds (their arguments differ), so the same-id drop-before-create
    /// rule can't catch them; the (schema, name) overload rule must. Attributed
    /// to different modules and fed in create-first order so affinity ordering
    /// is tempted to emit the CREATE first.
    #[test]
    fn test_annotate_orders_routine_overload_drop_before_create() {
        use crate::diff::operations::FunctionOperation;

        // New overload calc(integer, boolean) — different signature/id.
        let create_new = MigrationStep::Function(FunctionOperation::Create {
            schema: "public".to_string(),
            name: "calc".to_string(),
            arguments: "integer, boolean".to_string(),
            kind: "FUNCTION".to_string(),
            parameters: "integer, boolean".to_string(),
            returns: "integer".to_string(),
            attributes: "".to_string(),
            definition:
                "CREATE FUNCTION public.calc(integer, boolean) RETURNS integer AS $$ SELECT 1 $$ \
                 LANGUAGE sql"
                    .to_string(),
        });
        // Old overload calc(integer) being dropped.
        let drop_old = MigrationStep::Function(FunctionOperation::Drop {
            schema: "public".to_string(),
            name: "calc".to_string(),
            arguments: "integer".to_string(),
            kind: "FUNCTION".to_string(),
            parameter_types: "integer".to_string(),
        });

        // Distinct ids, so the same-id rule doesn't apply.
        assert_ne!(create_new.id(), drop_old.id());

        // Input order: CREATE first (index 0), DROP second (index 1).
        let steps = vec![create_new, drop_old];
        let empty = Catalog::empty();
        let planned = annotate(steps, &empty, &empty, &mut |step: &MigrationStep| {
            // Put the two steps in different modules so affinity ordering has
            // an incentive to keep each module's step where it fell.
            Ok(Some(
                match step.operation_kind() {
                    OperationKind::Drop => "old_mod",
                    _ => "new_mod",
                }
                .to_string(),
            ))
        })
        .unwrap();

        // The overload rule must record drop(index 1) -> create(index 0).
        assert!(
            planned[0].deps.contains(&1),
            "new overload CREATE must depend on old overload DROP"
        );

        let ordered = affinity_order(planned).unwrap();
        let drop_pos = ordered
            .iter()
            .position(|p| p.step.operation_kind() == OperationKind::Drop)
            .unwrap();
        let create_pos = ordered
            .iter()
            .position(|p| p.step.operation_kind() == OperationKind::Create)
            .unwrap();
        assert!(
            drop_pos < create_pos,
            "old overload must be dropped before the new overload is created"
        );
    }
}
