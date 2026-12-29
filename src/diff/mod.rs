pub mod aggregates;
pub mod cascade;
pub mod casts;
pub mod collations;
pub mod columns;
pub mod comments;
pub mod constraints;
pub mod custom_types;
pub mod domains;
pub mod effects;
pub mod extensions;
pub mod functions;
pub mod grants;
pub mod indexes;
pub mod namespace;
pub mod operations;
pub mod operators;
pub mod planning;
pub mod policies;
pub mod schemas;
pub mod sequences;
pub mod tables;
pub mod triggers;
pub mod views;

use crate::catalog::Catalog;
use crate::catalog::id::DbObjectId;
use crate::catalog::object::CatalogObject;
use crate::diff::operations::MigrationStep;
pub use planning::PlannedStep;
use std::collections::{BTreeMap, BTreeSet};
use tracing::info;

/// The engine: diff two catalogs, expand cascades, and order the steps — with
/// module attribution.
///
/// This is THE planning pipeline: `diff_all` → `cascade::expand` →
/// `order_planned` (coalesce grants → annotate one edge graph → traverse with
/// module affinity). Exactly one ordering per plan. `module_of` attributes each
/// step to its owning module (`None` = the unmoduled base); the returned
/// [`PlannedStep`]s carry that attribution so a downstream consumer (module
/// sectioning) can CUT the already-ordered stream at module boundaries without
/// ever re-ordering.
pub fn plan_annotated(
    old: &Catalog,
    new: &Catalog,
    module_of: &mut dyn FnMut(&MigrationStep) -> anyhow::Result<Option<String>>,
) -> anyhow::Result<Vec<PlannedStep>> {
    // Both sides must describe the same world. A physical side paired with a
    // managed one turns image-provided substrate into steps: drops when the
    // managed side omits it, creates when the physical side carries it.
    debug_assert!(
        old.scope.comparable_with(new.scope),
        "cannot diff a {:?} catalog against a {:?} one",
        old.scope,
        new.scope
    );

    let steps = diff_all(old, new);
    let expanded = cascade::expand(steps, old, new);
    planning::order_planned(expanded, old, new, module_of)
}

/// The engine for non-module callers: diff two catalogs and return the ordered
/// steps. Every step is the unmoduled base, so module affinity degenerates to a
/// deterministic topological sort.
///
/// Every command's migration plan comes from here — apply, diff, migrate
/// new/update/validate/diff, baseline rendering, and validation all diff two
/// managed catalogs through this one path.
pub fn plan(old: &Catalog, new: &Catalog) -> anyhow::Result<Vec<MigrationStep>> {
    Ok(plan_annotated(old, new, &mut |_| Ok(None))?
        .into_iter()
        .map(|planned| planned.step)
        .collect())
}

pub fn diff_all(old: &Catalog, new: &Catalog) -> Vec<MigrationStep> {
    info!("Diffing catalogs...");
    let mut out = diff_objects(old, new, &|_| true);
    out.extend(grants::diff_grants(&old.grants, &new.grants));
    // Comments for every object, in one place (the analog of diff_grants).
    out.extend(comments::diff_comments(old, new));
    info!("Diff complete");
    out
}

/// The steps that drop the objects in `ids` and create them again, for objects
/// that are in both catalogs. Their grants and comments aren't included.
pub fn recreate(ids: &BTreeSet<DbObjectId>, old: &Catalog, new: &Catalog) -> Vec<MigrationStep> {
    let empty = Catalog::empty();
    let selected = |id: &DbObjectId| ids.contains(id);
    let mut steps = diff_objects(old, &empty, &selected);
    steps.extend(diff_objects(&empty, new, &selected));
    steps
}

/// Diff the objects `selected` accepts, without their grants and comments.
///
/// Destructured so that adding a kind of object fails to compile here until it
/// is diffed.
fn diff_objects(
    old: &Catalog,
    new: &Catalog,
    selected: &dyn Fn(&DbObjectId) -> bool,
) -> Vec<MigrationStep> {
    fn diff<T: CatalogObject>(
        old: &[T],
        new: &[T],
        selected: &dyn Fn(&DbObjectId) -> bool,
        diff_one: fn(Option<&T>, Option<&T>) -> Vec<MigrationStep>,
    ) -> Vec<MigrationStep> {
        let select = |object: &&T| selected(&object.id());
        diff_list(
            old.iter().filter(select),
            new.iter().filter(select),
            T::id,
            diff_one,
        )
    }

    let Catalog {
        scope: _,
        schemas,
        extensions,
        types,
        collations,
        domains,
        sequences,
        tables,
        indexes,
        constraints,
        triggers,
        policies,
        views,
        functions,
        aggregates,
        operators,
        casts,
        grants: _,
        forward_deps: _,
        reverse_deps: _,
        creation_order: _,
        unmanaged: _,
    } = new;
    [
        diff(&old.schemas, schemas, selected, schemas::diff),
        diff(&old.extensions, extensions, selected, extensions::diff),
        diff(&old.types, types, selected, custom_types::diff),
        diff(&old.collations, collations, selected, collations::diff),
        diff(&old.domains, domains, selected, domains::diff),
        diff(&old.sequences, sequences, selected, sequences::diff),
        diff(&old.tables, tables, selected, tables::diff),
        diff(&old.indexes, indexes, selected, indexes::diff),
        diff(&old.constraints, constraints, selected, constraints::diff),
        diff(&old.triggers, triggers, selected, triggers::diff),
        diff(&old.policies, policies, selected, policies::diff),
        diff(&old.views, views, selected, views::diff),
        diff(&old.functions, functions, selected, functions::diff),
        diff(&old.aggregates, aggregates, selected, aggregates::diff),
        diff(&old.operators, operators, selected, operators::diff),
        diff(&old.casts, casts, selected, casts::diff),
    ]
    .concat()
}

pub fn diff_list<'a, T: 'a, I: Ord, R>(
    old: impl IntoIterator<Item = &'a T>,
    new: impl IntoIterator<Item = &'a T>,
    id_of: impl Fn(&T) -> I,
    diff_fn: impl Fn(Option<&T>, Option<&T>) -> Vec<R>,
) -> Vec<R> {
    let old: Vec<(I, &T)> = old.into_iter().map(|o| (id_of(o), o)).collect();
    let new: Vec<(I, &T)> = new.into_iter().map(|n| (id_of(n), n)).collect();
    let old_by_id: BTreeMap<&I, &T> = old.iter().map(|(id, o)| (id, *o)).collect();
    let new_ids: BTreeSet<&I> = new.iter().map(|(id, _)| id).collect();

    let mut results = Vec::new();

    // Drops first: items in old but not in new, preserving old-list order
    for (id, o) in &old {
        if !new_ids.contains(id) {
            results.extend(diff_fn(Some(o), None));
        }
    }

    // Modifications and additions: iterate new list to preserve positional order.
    // This is critical for columns — ADD COLUMN always appends in PostgreSQL,
    // so the order of ADD COLUMN statements determines physical column order.
    for (id, n) in &new {
        results.extend(diff_fn(old_by_id.get(id).copied(), Some(n)));
    }

    results
}

#[cfg(test)]
mod scope_tests {
    use super::*;
    use crate::catalog::CatalogScope;

    fn catalog(scope: CatalogScope) -> Catalog {
        Catalog {
            scope,
            ..Catalog::empty()
        }
    }

    /// A catalog assembled in memory makes no claim about a world, so it pairs
    /// with either one — that is what lets an empty catalog stand in as the
    /// base for a project with no prior state.
    #[test]
    fn synthetic_pairs_with_either_world() {
        for other in [
            CatalogScope::Physical,
            CatalogScope::Managed,
            CatalogScope::Synthetic,
        ] {
            assert!(CatalogScope::Synthetic.comparable_with(other));
            assert!(other.comparable_with(CatalogScope::Synthetic));
        }
    }

    #[test]
    fn same_world_is_comparable() {
        assert!(CatalogScope::Managed.comparable_with(CatalogScope::Managed));
        assert!(CatalogScope::Physical.comparable_with(CatalogScope::Physical));
    }

    /// Diffing the physical catalog against the managed one would turn
    /// image-provided substrate into migration steps. The debug assertion in
    /// the planner rejects the pair instead — and is compiled out of release
    /// builds, so the test only means anything where it is enabled.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "cannot diff")]
    fn planning_across_worlds_panics() {
        let physical = catalog(CatalogScope::Physical);
        let managed = catalog(CatalogScope::Managed);
        let _ = plan(&physical, &managed);
    }
}
