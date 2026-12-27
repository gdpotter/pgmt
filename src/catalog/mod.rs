use crate::catalog::file_dependencies::FileDependencyAugmentation;
use crate::catalog::id::{DbObjectId, DependsOn};
use crate::diff::operations::MigrationStep;
use crate::diff::{
    aggregates as aggregates_diff, casts as casts_diff, collations as collations_diff,
    constraints as constraints_diff, custom_types as custom_types_diff, domains as domains_diff,
    functions as functions_diff, indexes as indexes_diff, operators as operators_diff,
    policies as policies_diff, sequences as sequences_diff, triggers as triggers_diff,
    views as views_diff,
};
use sqlx::{Acquire, PgPool};
use std::collections::{BTreeMap, HashSet};

pub mod aggregate;
pub mod attached;
pub mod cast;
pub mod collation;
pub mod constraint;
pub mod custom_type;
pub mod domain;
pub mod extension;
pub mod file_dependencies;
pub mod function;
pub mod grant;
pub mod id;
pub mod identity;
pub mod index;
pub mod operator;
pub mod policy;
pub mod raw;
pub mod schema;
pub mod sequence;
pub mod table;
pub mod target;
pub mod triggers;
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogScope {
    /// Loaded from a server without scoping: includes image-provided substrate.
    Physical,
    /// Scoped by the `objects` config. What diff, render and validation consume.
    Managed,
    /// Assembled in memory rather than loaded — an empty catalog, a test
    /// fixture. It makes no claim about a world, so it pairs with either.
    Synthetic,
}

impl CatalogScope {
    /// Whether two catalogs describe the same world closely enough to diff.
    /// `Synthetic` makes no claim, so it pairs with anything.
    pub fn comparable_with(self, other: Self) -> bool {
        self == other || self == Self::Synthetic || other == Self::Synthetic
    }
}

#[derive(Debug, Clone)]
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

    pub forward_deps: BTreeMap<DbObjectId, Vec<DbObjectId>>,
    pub reverse_deps: BTreeMap<DbObjectId, Vec<DbObjectId>>,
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

        // Set consistent search_path for all queries on this connection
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
        let tables = raw::table::load_with_exclusions(&mut tx, &shared)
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
        let indexes = raw::index::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("index", &mut oid_indexes);
        let constraints = raw::constraint::load_with_exclusions(&mut tx, &shared)
            .await?
            .collect_into("constraint", &mut oid_indexes);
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

        tx.commit().await?;

        let mut forward = BTreeMap::new();
        let mut reverse = BTreeMap::new();

        fn insert_deps<T: DependsOn>(
            items: &[T],
            fwd: &mut BTreeMap<DbObjectId, Vec<DbObjectId>>,
            rev: &mut BTreeMap<DbObjectId, Vec<DbObjectId>>,
        ) {
            for item in items {
                let id = item.id();
                let deps = item.depends_on();
                fwd.insert(id.clone(), deps.to_vec());

                for dep in deps {
                    rev.entry(dep.clone()).or_default().push(id.clone());
                }
            }
        }

        insert_deps(&tables, &mut forward, &mut reverse);
        insert_deps(&views, &mut forward, &mut reverse);
        insert_deps(&types, &mut forward, &mut reverse);
        insert_deps(&domains, &mut forward, &mut reverse);
        insert_deps(&collations, &mut forward, &mut reverse);
        insert_deps(&functions, &mut forward, &mut reverse);
        insert_deps(&aggregates, &mut forward, &mut reverse);
        insert_deps(&operators, &mut forward, &mut reverse);
        insert_deps(&casts, &mut forward, &mut reverse);
        insert_deps(&sequences, &mut forward, &mut reverse);
        insert_deps(&indexes, &mut forward, &mut reverse);
        insert_deps(&constraints, &mut forward, &mut reverse);
        insert_deps(&triggers, &mut forward, &mut reverse);
        insert_deps(&policies, &mut forward, &mut reverse);
        insert_deps(&extensions, &mut forward, &mut reverse);
        insert_deps(&grants, &mut forward, &mut reverse);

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
            forward_deps: forward,
            reverse_deps: reverse,
        };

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
                if !existing_deps.contains(additional_dep) {
                    existing_deps.push(additional_dep.clone());
                }
            }
        }

        self.rebuild_reverse_deps();
    }

    /// Rebuild `reverse_deps` from the current `forward_deps`.
    pub(crate) fn rebuild_reverse_deps(&mut self) {
        self.reverse_deps.clear();
        for (object_id, deps) in &self.forward_deps {
            for dep in deps {
                self.reverse_deps
                    .entry(dep.clone())
                    .or_default()
                    .push(object_id.clone());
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
        // Collect (consumer -> cast) edges first; we mutate forward_deps after.
        let mut new_edges: Vec<(DbObjectId, DbObjectId)> = Vec::new();
        for cast in &self.casts {
            let cast_id = cast.id();
            for dep in &cast.depends_on {
                if !matches!(dep, DbObjectId::Function { .. }) {
                    continue;
                }
                if let Some(consumers) = self.reverse_deps.get(dep) {
                    for consumer in consumers {
                        if consumer != &cast_id && !matches!(consumer, DbObjectId::Cast { .. }) {
                            new_edges.push((consumer.clone(), cast_id.clone()));
                        }
                    }
                }
            }
        }

        if new_edges.is_empty() {
            return;
        }

        for (consumer, cast_id) in new_edges {
            let deps = self.forward_deps.entry(consumer).or_default();
            if !deps.contains(&cast_id) {
                deps.push(cast_id);
            }
        }

        self.rebuild_reverse_deps();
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

    pub fn find_policy(&self, schema: &str, table: &str, name: &str) -> Option<&policy::Policy> {
        self.policies
            .iter()
            .find(|p| p.schema == schema && p.table_name == table && p.name == name)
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

    pub fn find_function(
        &self,
        schema: &str,
        name: &str,
        arguments: &str,
    ) -> Option<&function::Function> {
        self.functions
            .iter()
            .find(|f| f.schema == schema && f.name == name && f.arguments == arguments)
    }

    /// Find a function by signature (schema, name, and parameter types).
    /// Unlike `find_function`, this ignores parameter names and only matches on types.
    /// This is needed because PostgreSQL considers functions with the same parameter
    /// types but different parameter names to be the same function.
    pub fn find_function_by_signature(
        &self,
        reference: &function::Function,
    ) -> Option<&function::Function> {
        self.functions.iter().find(|f| {
            f.schema == reference.schema
                && f.name == reference.name
                && f.return_type == reference.return_type
                && f.parameters.len() == reference.parameters.len()
                && f.parameters
                    .iter()
                    .zip(reference.parameters.iter())
                    .all(|(a, b)| a.data_type == b.data_type && a.mode == b.mode)
        })
    }

    pub fn find_custom_type(&self, schema: &str, name: &str) -> Option<&custom_type::CustomType> {
        self.types
            .iter()
            .find(|t| t.schema == schema && t.name == name)
    }

    pub fn find_trigger(
        &self,
        schema: &str,
        table: &str,
        name: &str,
    ) -> Option<&triggers::Trigger> {
        self.triggers
            .iter()
            .find(|t| t.schema == schema && t.table_name == table && t.name == name)
    }

    pub fn find_index(&self, schema: &str, name: &str) -> Option<&index::Index> {
        self.indexes
            .iter()
            .find(|i| i.schema == schema && i.name == name)
    }

    pub fn find_domain(&self, schema: &str, name: &str) -> Option<&domain::Domain> {
        self.domains
            .iter()
            .find(|d| d.schema == schema && d.name == name)
    }

    pub fn find_collation(&self, schema: &str, name: &str) -> Option<&collation::Collation> {
        self.collations
            .iter()
            .find(|c| c.schema == schema && c.name == name)
    }

    pub fn find_sequence(&self, schema: &str, name: &str) -> Option<&sequence::Sequence> {
        self.sequences
            .iter()
            .find(|s| s.schema == schema && s.name == name)
    }

    pub fn find_aggregate(
        &self,
        schema: &str,
        name: &str,
        arguments: &str,
    ) -> Option<&aggregate::Aggregate> {
        self.aggregates
            .iter()
            .find(|a| a.schema == schema && a.name == name && a.arguments == arguments)
    }

    pub fn find_operator(
        &self,
        schema: &str,
        name: &str,
        arguments: &str,
    ) -> Option<&operator::Operator> {
        self.operators
            .iter()
            .find(|o| o.schema == schema && o.name == name && o.arguments == arguments)
    }

    pub fn find_cast(&self, source: &str, target: &str) -> Option<&cast::Cast> {
        self.casts
            .iter()
            .find(|c| c.source == source && c.target == target)
    }

    /// Every object that carries attached state (comments). Enumerated in ONE
    /// place via an exhaustive destructure: adding a field to `Catalog` fails to
    /// compile here until you decide whether the new object type is `Attached`.
    pub fn attached_objects(&self) -> Vec<&dyn crate::catalog::attached::Attached> {
        use crate::catalog::attached::Attached;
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
            // Not object-attached comment state: grants are their own diff, and
            // the dep maps are derived. A new object field belongs above, not here.
            grants: _,
            forward_deps: _,
            reverse_deps: _,
        } = self;

        let mut out: Vec<&dyn Attached> = Vec::new();
        out.extend(schemas.iter().map(|x| x as &dyn Attached));
        out.extend(tables.iter().map(|x| x as &dyn Attached));
        out.extend(views.iter().map(|x| x as &dyn Attached));
        out.extend(types.iter().map(|x| x as &dyn Attached));
        out.extend(domains.iter().map(|x| x as &dyn Attached));
        out.extend(collations.iter().map(|x| x as &dyn Attached));
        out.extend(functions.iter().map(|x| x as &dyn Attached));
        out.extend(aggregates.iter().map(|x| x as &dyn Attached));
        out.extend(operators.iter().map(|x| x as &dyn Attached));
        out.extend(casts.iter().map(|x| x as &dyn Attached));
        out.extend(sequences.iter().map(|x| x as &dyn Attached));
        out.extend(indexes.iter().map(|x| x as &dyn Attached));
        out.extend(constraints.iter().map(|x| x as &dyn Attached));
        out.extend(triggers.iter().map(|x| x as &dyn Attached));
        out.extend(policies.iter().map(|x| x as &dyn Attached));
        out.extend(extensions.iter().map(|x| x as &dyn Attached));
        out
    }

    /// Synthesize DROP + CREATE steps for cascading a dependent object.
    ///
    /// Returns `None` if the object type doesn't support cascading or doesn't
    /// exist in both catalogs. Only the structural DROP/CREATE (and comments) are
    /// emitted here — the object's ACL is reapplied centrally for every recreated
    /// object by `crate::diff::cascade::reapply_acl_for_recreated_objects`, since
    /// a DROP discards all privileges regardless of what triggered the recreate.
    pub fn synthesize_drop_create(
        &self,
        id: &DbObjectId,
        new_catalog: &Catalog,
    ) -> Option<Vec<MigrationStep>> {
        let mut steps = Vec::new();

        match id {
            DbObjectId::View { schema, name } => {
                let old_view = self.find_view(schema, name)?;
                let new_view = new_catalog.find_view(schema, name)?;

                // Use diff functions for DROP and CREATE+COMMENT
                steps.extend(views_diff::diff(Some(old_view), None));
                steps.extend(views_diff::diff(None, Some(new_view)));
            }

            DbObjectId::Policy {
                schema,
                table,
                name,
            } => {
                let old_policy = self.find_policy(schema, table, name)?;
                let new_policy = new_catalog.find_policy(schema, table, name)?;

                steps.extend(policies_diff::diff(Some(old_policy), None));
                steps.extend(policies_diff::diff(None, Some(new_policy)));
            }

            DbObjectId::Constraint {
                schema,
                table,
                name,
            } => {
                let old_constraint = self.find_constraint(schema, table, name)?;
                let new_constraint = new_catalog.find_constraint(schema, table, name)?;

                steps.extend(constraints_diff::diff(Some(old_constraint), None));
                steps.extend(constraints_diff::diff(None, Some(new_constraint)));
            }

            DbObjectId::Function {
                schema,
                name,
                arguments,
            }
            | DbObjectId::Procedure {
                schema,
                name,
                arguments,
            } => {
                let old_func = self.find_function(schema, name, arguments)?;
                // Use signature matching for new catalog lookup - parameter names may have
                // changed even though it's the same function (PostgreSQL identifies functions
                // by parameter types, not names)
                let new_func = new_catalog.find_function_by_signature(old_func)?;

                steps.extend(functions_diff::diff(Some(old_func), None));
                steps.extend(functions_diff::diff(None, Some(new_func)));
            }

            DbObjectId::Trigger {
                schema,
                table,
                name,
            } => {
                let old_trigger = self.find_trigger(schema, table, name)?;
                let new_trigger = new_catalog.find_trigger(schema, table, name)?;

                steps.extend(triggers_diff::diff(Some(old_trigger), None));
                steps.extend(triggers_diff::diff(None, Some(new_trigger)));
            }

            DbObjectId::Type { schema, name } => {
                let old_type = self.find_custom_type(schema, name)?;
                let new_type = new_catalog.find_custom_type(schema, name)?;

                steps.extend(custom_types_diff::diff(Some(old_type), None));
                steps.extend(custom_types_diff::diff(None, Some(new_type)));
            }

            DbObjectId::Domain { schema, name } => {
                let old = self.find_domain(schema, name)?;
                let new = new_catalog.find_domain(schema, name)?;
                steps.extend(domains_diff::diff(Some(old), None));
                steps.extend(domains_diff::diff(None, Some(new)));
            }

            DbObjectId::Index { schema, name } => {
                let old = self.find_index(schema, name)?;
                let new = new_catalog.find_index(schema, name)?;
                steps.extend(indexes_diff::diff(Some(old), None));
                steps.extend(indexes_diff::diff(None, Some(new)));
            }

            DbObjectId::Sequence { schema, name } => {
                let old = self.find_sequence(schema, name)?;
                let new = new_catalog.find_sequence(schema, name)?;
                steps.extend(sequences_diff::diff(Some(old), None));
                steps.extend(sequences_diff::diff(None, Some(new)));
            }

            DbObjectId::Aggregate {
                schema,
                name,
                arguments,
            } => {
                let old = self.find_aggregate(schema, name, arguments)?;
                let new = new_catalog.find_aggregate(schema, name, arguments)?;
                steps.extend(aggregates_diff::diff(Some(old), None));
                steps.extend(aggregates_diff::diff(None, Some(new)));
            }

            DbObjectId::Operator {
                schema,
                name,
                arguments,
            } => {
                let old = self.find_operator(schema, name, arguments)?;
                let new = new_catalog.find_operator(schema, name, arguments)?;
                steps.extend(operators_diff::diff(Some(old), None));
                steps.extend(operators_diff::diff(None, Some(new)));
            }

            DbObjectId::Cast { source, target } => {
                let old = self.find_cast(source, target)?;
                let new = new_catalog.find_cast(source, target)?;
                steps.extend(casts_diff::diff(Some(old), None));
                steps.extend(casts_diff::diff(None, Some(new)));
            }

            DbObjectId::Collation { schema, name } => {
                let old = self.find_collation(schema, name)?;
                let new = new_catalog.find_collation(schema, name)?;
                steps.extend(collations_diff::diff(Some(old), None));
                steps.extend(collations_diff::diff(None, Some(new)));
            }

            // Recreating a table would discard its rows, so the cascade changes
            // the column that holds the dependency instead.
            DbObjectId::Table { .. }
            | DbObjectId::Schema { .. }
            | DbObjectId::Extension { .. }
            | DbObjectId::Grant { .. }
            | DbObjectId::Comment { .. }
            | DbObjectId::Column { .. } => return None,
        }

        // No ACL here — it's re-stated centrally for every recreated object; see
        // the method doc and `cascade::reapply_acl_for_recreated_objects`.
        Some(steps)
    }

    /// Create an empty catalog for baseline generation
    pub fn empty() -> Self {
        Self {
            scope: CatalogScope::Synthetic,
            schemas: Vec::new(),
            tables: Vec::new(),
            views: Vec::new(),
            types: Vec::new(),
            domains: Vec::new(),
            collations: Vec::new(),
            functions: Vec::new(),
            aggregates: Vec::new(),
            operators: Vec::new(),
            casts: Vec::new(),
            sequences: Vec::new(),
            indexes: Vec::new(),
            constraints: Vec::new(),
            triggers: Vec::new(),
            policies: Vec::new(),
            extensions: Vec::new(),
            grants: Vec::new(),
            forward_deps: BTreeMap::new(),
            reverse_deps: BTreeMap::new(),
        }
    }

    /// Check if the catalog contains an object with the given ID
    pub fn contains_id(&self, id: &DbObjectId) -> bool {
        match id {
            DbObjectId::Schema { name } => self.schemas.iter().any(|s| &s.name == name),
            DbObjectId::Table { schema, name } => self.find_table(schema, name).is_some(),
            DbObjectId::View { schema, name } => self.find_view(schema, name).is_some(),
            DbObjectId::Type { schema, name } => self.find_custom_type(schema, name).is_some(),
            DbObjectId::Domain { schema, name } => self.find_domain(schema, name).is_some(),
            DbObjectId::Collation { schema, name } => self.find_collation(schema, name).is_some(),
            DbObjectId::Function {
                schema,
                name,
                arguments,
            }
            | DbObjectId::Procedure {
                schema,
                name,
                arguments,
            } => self.find_function(schema, name, arguments).is_some(),
            DbObjectId::Aggregate {
                schema,
                name,
                arguments,
            } => self.find_aggregate(schema, name, arguments).is_some(),
            DbObjectId::Operator {
                schema,
                name,
                arguments,
            } => self.find_operator(schema, name, arguments).is_some(),
            DbObjectId::Cast { source, target } => self.find_cast(source, target).is_some(),
            DbObjectId::Sequence { schema, name } => self.find_sequence(schema, name).is_some(),
            DbObjectId::Index { schema, name } => self.find_index(schema, name).is_some(),
            DbObjectId::Constraint {
                schema,
                table,
                name,
            } => self.find_constraint(schema, table, name).is_some(),
            DbObjectId::Trigger {
                schema,
                table,
                name,
            } => self.find_trigger(schema, table, name).is_some(),
            DbObjectId::Policy {
                schema,
                table,
                name,
            } => self.find_policy(schema, table, name).is_some(),
            DbObjectId::Extension { name } => self.extensions.iter().any(|e| &e.name == name),
            DbObjectId::Grant { id } => self.grants.iter().any(|g| &g.id() == id),
            DbObjectId::Comment { object_id } => self.contains_id(object_id),
            // Column resolves to its parent table for containment checks
            DbObjectId::Column { schema, table, .. } => {
                self.find_table(schema, table).is_some() || self.find_view(schema, table).is_some()
            }
        }
    }

    /// The identity of every object the catalog stores.
    ///
    /// [`Self::contains_id`] answers one containment question by scanning the
    /// matching vector, so a caller asking it once per element of another
    /// collection is quadratic. Such a caller builds this set once and asks
    /// [`Self::id_present_in`] instead.
    ///
    /// Sub-object ids (comments, columns) are NOT members: they have no stored
    /// object of their own and resolve through their parent, which is
    /// `id_present_in`'s job.
    pub fn object_ids(&self) -> HashSet<DbObjectId> {
        let mut ids = HashSet::new();
        // Every kind the catalog stores, by the same `DependsOn::id()` the rest
        // of the system identifies objects with.
        // A schema depends on nothing, so it carries no `DependsOn` impl to
        // borrow an identity from; `contains_id` matches it by name alone.
        ids.extend(self.schemas.iter().map(|s| DbObjectId::Schema {
            name: s.name.clone(),
        }));
        ids.extend(self.tables.iter().map(DependsOn::id));
        ids.extend(self.views.iter().map(DependsOn::id));
        ids.extend(self.types.iter().map(DependsOn::id));
        ids.extend(self.domains.iter().map(DependsOn::id));
        ids.extend(self.collations.iter().map(DependsOn::id));
        ids.extend(self.functions.iter().map(DependsOn::id));
        ids.extend(self.aggregates.iter().map(DependsOn::id));
        ids.extend(self.operators.iter().map(DependsOn::id));
        ids.extend(self.casts.iter().map(DependsOn::id));
        ids.extend(self.sequences.iter().map(DependsOn::id));
        ids.extend(self.indexes.iter().map(DependsOn::id));
        ids.extend(self.constraints.iter().map(DependsOn::id));
        ids.extend(self.triggers.iter().map(DependsOn::id));
        ids.extend(self.policies.iter().map(DependsOn::id));
        ids.extend(self.extensions.iter().map(DependsOn::id));
        ids.extend(self.grants.iter().map(DependsOn::id));
        ids
    }

    /// [`Self::contains_id`]'s verdict, answered against a set from
    /// [`Self::object_ids`].
    ///
    /// The two MUST agree for every id — sub-object resolution is spelled out
    /// in both places (a comment is present iff its target is; a column iff its
    /// table or view is), and `test_id_present_in_agrees_with_contains_id` pins that.
    pub fn id_present_in(ids: &HashSet<DbObjectId>, id: &DbObjectId) -> bool {
        match id {
            DbObjectId::Comment { object_id } => Self::id_present_in(ids, object_id),
            DbObjectId::Column { schema, table, .. } => {
                let (schema, name) = (schema.clone(), table.clone());
                ids.contains(&DbObjectId::Table {
                    schema: schema.clone(),
                    name: name.clone(),
                }) || ids.contains(&DbObjectId::View { schema, name })
            }
            other => ids.contains(other),
        }
    }
}
