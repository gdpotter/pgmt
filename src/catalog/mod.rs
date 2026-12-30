use crate::catalog::dependency::{Dependency, Hold};
use crate::catalog::file_dependencies::FileDependencyAugmentation;
use crate::catalog::id::{DbObjectId, DependsOn};
use crate::catalog::object::CatalogObject;
use crate::catalog::target::{AttrTarget, SubObject};
use sqlx::{Acquire, PgPool};
use std::collections::{BTreeMap, BTreeSet, HashSet};

pub mod aggregate;
pub mod cast;
pub mod collation;
pub mod constraint;
pub mod custom_type;
pub mod dependency;
pub mod domain;
pub mod extension;
pub mod file_dependencies;
pub mod function;
pub mod grant;
pub mod id;
pub mod identity;
pub mod index;
pub mod object;
pub mod operator;
pub mod policy;
pub mod raw;
pub mod schema;
pub mod sequence;
pub mod settings;
pub mod table;
pub mod target;
pub mod triggers;
pub mod unmanaged;
pub mod utils;
pub mod view;

/// Which of the two catalog worlds a [`Catalog`] holds.
///
/// pgmt reads two views of a database: the **physical** catalog (everything the
/// server has, including image-provided substrate) and the **managed** universe
/// (the physical catalog scoped by the `objects` config). Comparing across the
/// two silently mixes worlds — a managed side that legitimately omits substrate
/// reads as a pile of drops, and a physical side re-creates substrate the
/// target already has.
///
/// The scope travels with the catalog so a mismatched pair trips a debug
/// assertion in [`crate::diff::plan_annotated`] — the bug class fails in tests
/// rather than surviving into a generated migration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CatalogScope {
    /// Loaded from a server without scoping: includes image-provided substrate.
    Physical,
    /// Scoped by the `objects` config. What diff, render and validation consume.
    Managed,
    /// Assembled in memory rather than loaded — an empty catalog, a test
    /// fixture. It makes no claim about a world, so it pairs with either.
    #[default]
    Synthetic,
}

impl CatalogScope {
    /// Whether two catalogs describe the same world closely enough to diff.
    /// `Synthetic` makes no claim, so it pairs with anything.
    pub fn comparable_with(self, other: Self) -> bool {
        self == other || self == Self::Synthetic || other == Self::Synthetic
    }
}

#[derive(Debug, Clone, Default)]
pub struct Catalog {
    /// Which world this catalog describes. Set by whatever produced it; see
    /// [`CatalogScope`].
    pub scope: CatalogScope,

    pub schemas: Vec<schema::Schema>,
    pub tables: Vec<table::Table>,
    pub views: Vec<view::View>,
    pub types: Vec<custom_type::CustomType>,
    pub domains: Vec<domain::Domain>,
    pub collations: Vec<collation::Collation>,
    pub functions: Vec<function::Function>,
    pub aggregates: Vec<aggregate::Aggregate>,
    pub operators: Vec<operator::Operator>,
    pub casts: Vec<cast::Cast>,
    pub sequences: Vec<sequence::Sequence>,
    pub indexes: Vec<index::Index>,
    pub constraints: Vec<constraint::Constraint>,
    pub triggers: Vec<triggers::Trigger>,
    pub policies: Vec<policy::Policy>,
    pub extensions: Vec<extension::Extension>,
    pub grants: Vec<grant::Grant>,

    /// What each object uses.
    pub forward_deps: BTreeMap<DbObjectId, Vec<Dependency>>,
    /// What uses each object or column.
    pub reverse_deps: BTreeMap<AttrTarget, Vec<(AttrTarget, Hold)>>,

    /// Each object's place in the order this database created them. Two
    /// databases with the same schema can differ here, so it orders a plan and
    /// is never compared.
    pub creation_order: BTreeMap<DbObjectId, usize>,

    /// What else is in the database, that no field here holds.
    pub unmanaged: Vec<unmanaged::Unmanaged>,

    /// The types, without modifiers, that this server converts from and to by
    /// itself when it stores a value.
    pub conversions: BTreeSet<(String, String)>,
}

impl Catalog {
    /// Load only the objects pgmt manages: the physical catalog scoped by the
    /// objects config. This is what diff/render/validate consumers should
    /// use — comparing or rendering an unfiltered catalog leaks image-provided
    /// substrate (the shadow branch legitimately contains it).
    pub async fn load_managed(
        pool: &PgPool,
        filter: &crate::config::filter::ObjectFilter,
    ) -> anyhow::Result<Self> {
        Ok(filter.filter_catalog(Self::load_unfiltered(pool).await?))
    }

    /// Load the raw physical catalog, including objects outside pgmt's managed
    /// universe. Only for callers that genuinely need the physical world
    /// (substrate detection, init import before scoping is decided) or that
    /// provably filter downstream.
    pub async fn load_unfiltered(pool: &PgPool) -> anyhow::Result<Self> {
        Self::load_with_file_dependencies(pool, None).await
    }

    /// Load catalog with optional file-based dependency augmentation
    #[allow(clippy::explicit_auto_deref)] // Required for PoolConnection -> PgConnection deref
    pub async fn load_with_file_dependencies(
        pool: &PgPool,
        file_augmentation: Option<&FileDependencyAugmentation>,
    ) -> anyhow::Result<Self> {
        // Acquire a single connection to ensure consistent search_path across all fetches.
        // This is critical because pg_get_function_identity_arguments() output depends on
        // the connection's search_path, and we need functions and grants to match.
        let mut conn = pool.acquire().await?;

        sqlx::query("SET search_path = public, pg_catalog")
            .execute(&mut *conn)
            .await?;

        // A load is many queries, and its results are cross-referenced: a raw row
        // resolves its schema and its types through the shared maps fetched
        // separately, so a namespace created or dropped between two of the
        // queries yields a row whose namespace cannot be resolved — a failure of
        // the whole load. A read-only REPEATABLE READ transaction gives every
        // fetch one snapshot, so concurrent DDL is invisible for the sequence.
        // `search_path` is set outside it, where the whole session sees it.
        //
        // The transaction rolls back if a fetch fails (the guard is dropped
        // unfinished); it is only committed once every fetch has succeeded.
        let mut tx = conn.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        // The fetches join catalogs large enough to pass `jit_above_cost` on a
        // big schema, and compiling them costs far more than it saves on a few
        // thousand rows: with JIT on, a load of a 1,000-table schema spends
        // about 40% of its time compiling.
        sqlx::query("SET LOCAL jit = off").execute(&mut *tx).await?;

        // The cross-cutting state (namespace map, extension ownership,
        // comments) every converted kind resolves against. It must be fetched
        // on this connection: identity-argument strings are rendered relative
        // to its search_path.
        let shared = raw::shared::fetch(&mut tx).await?;

        // Each kind hands over the addresses it indexed, so the whole load ends
        // with one index rather than fifteen that expire inside their converter.
        let mut oid_indexes = Vec::new();

        let schemas =
            raw::schema::load_with_exclusions(&shared)?.collect_into("schema", &mut oid_indexes);
        let mut tables = raw::table::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("table", &mut oid_indexes);
        let views = raw::view::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("view", &mut oid_indexes);
        let types = raw::custom_type::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("type", &mut oid_indexes);
        let domains = raw::domain::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("domain", &mut oid_indexes);
        let collations = raw::collation::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("collation", &mut oid_indexes);
        let functions = raw::function::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("function", &mut oid_indexes);
        let aggregates = raw::aggregate::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("aggregate", &mut oid_indexes);
        let operators = raw::operator::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("operator", &mut oid_indexes);
        let casts = raw::cast::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("cast", &mut oid_indexes);
        let sequences = raw::sequence::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("sequence", &mut oid_indexes);
        let mut indexes = raw::index::load_with_exclusions(&mut tx, &shared).await?;
        let mut constraints = raw::constraint::load_with_exclusions(&mut tx, &shared).await?;
        table::add_from_parent(
            &mut tables,
            std::mem::take(&mut constraints.from_parent),
            std::mem::take(&mut indexes.from_parent),
        );
        let indexes = indexes.collect_into("index", &mut oid_indexes);
        let constraints = constraints.collect_into("constraint", &mut oid_indexes);
        let triggers = raw::trigger::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("trigger", &mut oid_indexes);
        let policies = raw::policy::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("policy", &mut oid_indexes);
        let extensions = raw::extension::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("extension", &mut oid_indexes);

        // The whole load's OID → identity index. Grants are loaded through it
        // rather than through filters of their own: an ACL row on an OID no
        // converter registered is on an object the catalog does not hold, and
        // is dropped for that one reason. The index is deliberately not stored
        // on `Catalog` — an OID reaching a logical struct is what breaks
        // cross-database comparison, so it dies here, at the firewall.
        let oid_index = raw::merge_indexes(oid_indexes)?;
        let grants = raw::grant::load(&mut tx, &oid_index).await?;
        let unmanaged = raw::unmanaged::load(&mut tx, &oid_index).await?;
        let conversions = raw::cast::fetch_conversions(&mut tx).await?;

        tx.commit().await?;

        let mut catalog = Self {
            scope: CatalogScope::Physical,
            schemas,
            tables,
            views,
            types,
            domains,
            collations,
            functions,
            aggregates,
            operators,
            casts,
            sequences,
            indexes,
            constraints,
            triggers,
            policies,
            extensions,
            grants,
            forward_deps: BTreeMap::new(),
            reverse_deps: BTreeMap::new(),
            creation_order: oid_index.creation_order(),
            unmanaged,
            conversions,
        };
        catalog.rebuild_dependencies();

        // Insert function-based casts as intermediates between their function and
        // anything that depends on that function (closes the view->cast ordering
        // gap that pg_depend can't express). Run before file augmentation so
        // user-declared `-- require:` edges layer on top.
        catalog.apply_cast_function_routing();

        if let Some(augmentation) = file_augmentation {
            catalog.apply_file_augmentation(augmentation);
        }

        Ok(catalog)
    }

    /// Create a new catalog with file-based dependencies augmented
    pub fn with_file_dependencies_augmented(
        mut self,
        augmentation: FileDependencyAugmentation,
    ) -> Self {
        self.apply_file_augmentation(&augmentation);
        self
    }

    fn apply_file_augmentation(&mut self, augmentation: &FileDependencyAugmentation) {
        for (object_id, additional_deps) in &augmentation.additional_dependencies {
            let existing_deps = self.forward_deps.entry(object_id.clone()).or_default();

            for additional_dep in additional_deps {
                let additional_dep = AttrTarget::object(additional_dep.clone());
                if !existing_deps.iter().any(|dep| dep.on == additional_dep) {
                    existing_deps.push(Dependency::on(additional_dep));
                }
            }
        }

        self.rebuild_reverse_deps();
    }

    /// Set both dependency maps to what the objects themselves record. A schema
    /// uses nothing, so it has no entry.
    fn rebuild_dependencies(&mut self) {
        let recorded = self.with_identity().into_iter();
        self.forward_deps = recorded
            .map(|object| (object.id(), object.depends_on().to_vec()))
            .filter(|(id, _)| !matches!(id, DbObjectId::Schema { .. }))
            .collect();
        self.rebuild_reverse_deps();
    }

    /// What partitions have from their parents, with what each depends on. These
    /// aren't objects of the catalog, but something can use one: a view that
    /// groups by a partition's primary key.
    pub(crate) fn partition_parts(&self) -> impl Iterator<Item = (DbObjectId, &[Dependency])> {
        let tables = self.tables.iter();
        tables.flat_map(|table| table.from_parent.dependencies())
    }

    /// Rebuild `reverse_deps` from the current `forward_deps`.
    pub(crate) fn rebuild_reverse_deps(&mut self) {
        self.reverse_deps.clear();
        let objects = self.forward_deps.iter();
        let objects = objects.map(|(id, deps)| (id.clone(), deps.as_slice()));
        let from_parents = self
            .tables
            .iter()
            .flat_map(|t| t.from_parent.dependencies());
        for (object_id, deps) in objects.chain(from_parents) {
            for dep in deps {
                let dependent = AttrTarget {
                    object: object_id.clone(),
                    sub: dep.part.clone(),
                };
                self.reverse_deps
                    .entry(dep.on.clone())
                    .or_default()
                    .push((dependent, dep.hold));
            }
        }
    }

    /// Route function-based casts so anything that depends on a cast's
    /// implementing function also depends on the cast itself.
    ///
    /// PostgreSQL records no `view -> cast` edge in `pg_depend`: a query that
    /// applies a function-based cast records a dependency on the cast's
    /// *function*, not on the `pg_cast` entry (see `diff::casts` and the cast
    /// catalog docs). But the cast must exist before such a view/function is
    /// created, or `CREATE` fails to resolve the cast. Since we *do* know the
    /// `consumer -> function` edge, we insert the cast as an intermediate:
    /// `consumer -> cast -> function`.
    ///
    /// This over-connects: a consumer that calls the function *directly* (not via
    /// the cast) also gains the edge. That is harmless for create-ordering (the
    /// cast is simply created a little early) and only costs an extra
    /// drop/recreate if the cast itself changes. We never attach a cast to
    /// another cast (or to itself), which keeps the rule cycle-free in practice;
    /// any pathological cycle (e.g. a cast's operand type whose CHECK calls the
    /// cast's function) is still caught by the ordering cycle detector.
    fn apply_cast_function_routing(&mut self) {
        let mut casts_by_function: BTreeMap<AttrTarget, Vec<DbObjectId>> = BTreeMap::new();
        for cast in &self.casts {
            for dep in &cast.depends_on {
                if matches!(dep.on.object, DbObjectId::Function { .. }) {
                    let casts = casts_by_function.entry(dep.on.clone()).or_default();
                    casts.push(cast.id());
                }
            }
        }

        for (consumer, deps) in &mut self.forward_deps {
            if matches!(consumer, DbObjectId::Cast { .. }) {
                continue;
            }
            let through_casts: Vec<Dependency> = deps
                .iter()
                .flat_map(|dep| {
                    let casts = casts_by_function.get(&dep.on).into_iter().flatten();
                    casts.map(|cast| Dependency {
                        on: cast.clone().into(),
                        ..dep.clone()
                    })
                })
                .collect();
            for dep in through_casts {
                if !deps.contains(&dep) {
                    deps.push(dep);
                }
            }
        }

        self.rebuild_reverse_deps();
    }

    /// What an object depends on.
    pub fn dependencies_of(&self, id: &DbObjectId) -> &[Dependency] {
        self.forward_deps.get(id).map_or(&[], Vec::as_slice)
    }

    pub fn find_view(&self, schema: &str, name: &str) -> Option<&view::View> {
        self.views
            .iter()
            .find(|v| v.schema == schema && v.name == name)
    }

    pub fn find_table(&self, schema: &str, name: &str) -> Option<&table::Table> {
        self.tables
            .iter()
            .find(|t| t.schema == schema && t.name == name)
    }

    /// The table that this one is a partition of, the one that is a partition of,
    /// and so on.
    pub fn parents_of(&self, table: &DbObjectId) -> Vec<DbObjectId> {
        let parent = |id: &DbObjectId| match id {
            DbObjectId::Table { schema, name } => {
                let table = self.find_table(schema, name)?;
                table.settings.partition_of.as_ref().map(|of| of.parent())
            }
            _ => None,
        };
        std::iter::successors(parent(table), parent).collect()
    }

    pub fn find_index(&self, schema: &str, name: &str) -> Option<&index::Index> {
        self.indexes
            .iter()
            .find(|i| i.schema == schema && i.name == name)
    }

    pub fn find_constraint(
        &self,
        schema: &str,
        table: &str,
        name: &str,
    ) -> Option<&constraint::Constraint> {
        self.constraints
            .iter()
            .find(|c| c.schema == schema && c.table_name == table && c.name == name)
    }

    pub fn find_domain(&self, schema: &str, name: &str) -> Option<&domain::Domain> {
        self.domains
            .iter()
            .find(|d| d.schema == schema && d.name == name)
    }

    pub fn find_sequence(&self, schema: &str, name: &str) -> Option<&sequence::Sequence> {
        self.sequences
            .iter()
            .find(|s| s.schema == schema && s.name == name)
    }

    /// Every object that is created and dropped on its own, which leaves out
    /// grants.
    ///
    /// Destructured so that adding a kind of object fails to compile here until
    /// it is listed. Prefer this to going through the fields one by one.
    pub fn objects(&self) -> Vec<&dyn CatalogObject> {
        let Catalog {
            scope: _,
            schemas,
            tables,
            views,
            types,
            domains,
            collations,
            functions,
            aggregates,
            operators,
            casts,
            sequences,
            indexes,
            constraints,
            triggers,
            policies,
            extensions,
            grants: _,
            forward_deps: _,
            reverse_deps: _,
            creation_order: _,
            unmanaged: _,
            conversions: _,
        } = self;

        fn list<T: CatalogObject>(objects: &[T]) -> impl Iterator<Item = &dyn CatalogObject> {
            objects.iter().map(|object| object as &dyn CatalogObject)
        }
        list(schemas)
            .chain(list(tables))
            .chain(list(views))
            .chain(list(types))
            .chain(list(domains))
            .chain(list(collations))
            .chain(list(functions))
            .chain(list(aggregates))
            .chain(list(operators))
            .chain(list(casts))
            .chain(list(sequences))
            .chain(list(indexes))
            .chain(list(constraints))
            .chain(list(triggers))
            .chain(list(policies))
            .chain(list(extensions))
            .collect()
    }

    /// This catalog without `removed`, which can be objects and parts of objects,
    /// with the grants on them.
    ///
    /// Destructured so that adding a kind of object fails to compile here until
    /// it is listed.
    pub fn without(&self, removed: &BTreeSet<AttrTarget>) -> Self {
        let (objects, parts): (Vec<_>, Vec<_>) = removed.iter().partition(|r| r.sub.is_none());
        let ids: &BTreeSet<&DbObjectId> = &objects.into_iter().map(|r| &r.object).collect();
        let mut rest = self.clone();
        let Catalog {
            scope: _,
            schemas,
            tables,
            views,
            types,
            domains,
            collations,
            functions,
            aggregates,
            operators,
            casts,
            sequences,
            indexes,
            constraints,
            triggers,
            policies,
            extensions,
            grants,
            forward_deps,
            reverse_deps: _,
            creation_order: _,
            unmanaged: _,
            conversions: _,
        } = &mut rest;

        fn remove<T: DependsOn>(objects: &mut Vec<T>, ids: &BTreeSet<&DbObjectId>) {
            objects.retain(|object| !ids.contains(&object.id()));
        }
        remove(schemas, ids);
        remove(tables, ids);
        remove(views, ids);
        remove(types, ids);
        remove(domains, ids);
        remove(collations, ids);
        remove(functions, ids);
        remove(aggregates, ids);
        remove(operators, ids);
        remove(casts, ids);
        remove(sequences, ids);
        remove(indexes, ids);
        remove(constraints, ids);
        remove(triggers, ids);
        remove(policies, ids);
        remove(extensions, ids);
        grants.retain(|g| !ids.contains(&g.target.object) && !removed.contains(&g.target));
        forward_deps.retain(|id, _| !ids.contains(id));
        rest.rebuild_reverse_deps();

        for part in parts {
            rest.remove_part(part);
        }
        rest
    }

    fn remove_part(&mut self, part: &AttrTarget) {
        let Some(sub) = &part.sub else { return };
        let table = self.tables.iter_mut().find(|t| t.id() == part.object);
        let domain = self.domains.iter_mut().find(|d| d.id() == part.object);
        let custom_type = self.types.iter_mut().find(|t| t.id() == part.object);
        match sub {
            SubObject::Column { name } => {
                if let Some(table) = table {
                    table.columns.retain(|c| &c.name != name);
                }
                if let Some(custom_type) = custom_type {
                    let attributes = &mut custom_type.composite_attributes;
                    attributes.retain(|a| &a.name != name);
                }
            }
            SubObject::ColumnDefault { column } => {
                let columns = table.into_iter().flat_map(|t| &mut t.columns);
                for column in columns.filter(|c| &c.name == column) {
                    column.default = None;
                }
            }
            SubObject::GeneratedExpression { column } => {
                let columns = table.into_iter().flat_map(|t| &mut t.columns);
                for column in columns.filter(|c| &c.name == column) {
                    column.generated = None;
                }
            }
            SubObject::DomainDefault => {
                if let Some(domain) = domain {
                    domain.default = None;
                }
            }
            SubObject::DomainCheck { name } => {
                if let Some(domain) = domain {
                    domain.check_constraints.retain(|c| &c.name != name);
                }
            }
        }
    }

    /// Everything stored under an identity of its own: the objects and grants.
    fn with_identity(&self) -> Vec<&dyn DependsOn> {
        let objects = self.objects().into_iter().map(|o| o as &dyn DependsOn);
        let grants = self.grants.iter().map(|g| g as &dyn DependsOn);
        objects.chain(grants).collect()
    }

    /// How many objects and grants there are, not counting schemas.
    pub fn object_count(&self) -> usize {
        self.with_identity().len() - self.schemas.len()
    }

    /// Create an empty catalog for baseline generation
    pub fn empty() -> Self {
        Self::default()
    }

    /// The identity of every object and grant the catalog stores.
    ///
    /// Comments aren't in it, since they aren't stored under an identity of their
    /// own. [`Self::id_present_in`] looks up any identity.
    pub fn object_ids(&self) -> HashSet<DbObjectId> {
        self.with_identity().iter().map(|o| o.id()).collect()
    }

    /// Whether `id` is in a set from [`Self::object_ids`]. A comment is if the
    /// object it is on is.
    pub fn id_present_in(ids: &HashSet<DbObjectId>, id: &DbObjectId) -> bool {
        match id {
            DbObjectId::Comment { object_id } => Self::id_present_in(ids, object_id),
            other => ids.contains(other),
        }
    }
}
