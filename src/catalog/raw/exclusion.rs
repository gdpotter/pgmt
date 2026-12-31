//! Named reasons a raw row does not become a logical object.
//!
//! Dropping a row is a decision, and a converter that drops it silently cannot
//! be audited: "excluded on purpose" and "lost by accident" look identical from
//! the outside. Every drop therefore carries a reason from [`ExclusionReason`],
//! and a converter reports the excluded rows alongside the converted ones, so
//! that raw rows = converted + excluded with nothing unaccounted for. PostgreSQL's
//! own objects are not among them: no fetch reads below [`FIRST_USER_OID`].
//!
//! One rule therefore has three faces here, and they are kept in one module so
//! that changing it means changing them together: the [`ExclusionReason`] a
//! converter records, the Rust predicate it decides with, and the SQL spelling
//! in [`sql`] that the identity snapshot filters with. [`Converted`] is the
//! accounting they add up to.
//!
//! These are *physical-layer* exclusions: rows that are not user schema at all.
//! They are not the managed-universe scoping that
//! `ObjectFilter::from_config` applies — that is config-driven, name-based, and
//! belongs after the conversion boundary. Conversion still yields the physical
//! logical catalog.

use sqlx::postgres::types::Oid;
use tracing::{debug, trace};

use super::oid_index::OidIndex;

/// The first OID that PostgreSQL gives to something created after `initdb`, its
/// `FirstNormalObjectId`. An extension's objects are above it too.
///
/// What is below it is the same in every database and never pgmt's, so every
/// fetch of objects starts here and [`Converted`] doesn't account for the rest.
/// What a user's object can refer to is still fetched whole: namespaces, types,
/// extensions and the conversions between types. So are the comments on
/// namespaces, because `public` is below it and its comment is the user's.
pub const FIRST_USER_OID: Oid = Oid(16384);

/// The fixed schemas PostgreSQL owns, which no schema file creates or drops.
///
/// The full rule is [`is_system_schema`]: beyond these three, every backend that
/// creates a temporary object gets a `pg_temp_N` namespace and its
/// `pg_toast_temp_N` companion, numbered by backend slot.
const SYSTEM_SCHEMAS: [&str; 3] = ["pg_catalog", "information_schema", "pg_toast"];

/// Whether a namespace belongs to PostgreSQL rather than to a schema file.
///
/// This is the one Rust definition of [`ExclusionReason::SystemSchema`]; every
/// converter applies it, and [`sql::not_a_system_namespace`] is its SQL mirror
/// for the identity snapshot. Two spellings of "system schema" — one temp-aware,
/// one not — mean an object excluded by a converter is still reported by the
/// snapshot, which is exactly the `CatalogIdentity` ≡ `Catalog` divergence the
/// snapshot exists to avoid.
pub fn is_system_schema(schema: &str) -> bool {
    SYSTEM_SCHEMAS.contains(&schema)
        || schema.starts_with("pg_temp_")
        || schema.starts_with("pg_toast_temp_")
}

/// The extension `initdb` installs into every database from `template1`.
pub const BUILT_IN_EXTENSIONS: [&str; 1] = ["plpgsql"];

/// Why a raw row did not become a logical object.
///
/// A converter applies the reasons in a fixed precedence, and a row that would
/// match several is recorded under the first that matches: [`SystemSchema`] —
/// nothing PostgreSQL owns is looked at further — then [`ExtensionOwned`], then
/// whatever kind-specific reason the converter has ([`ConstraintBackingIndex`],
/// [`InternalTrigger`], [`IdentityOwnedSequence`], [`BuiltInExtension`],
/// [`FromParent`], [`PartOfForeignKey`]). The order is what makes a reason
/// stable to assert on: an extension's primary-key index is `ExtensionOwned`,
/// never `ConstraintBackingIndex`.
///
/// [`SystemSchema`]: ExclusionReason::SystemSchema
/// [`ExtensionOwned`]: ExclusionReason::ExtensionOwned
/// [`ConstraintBackingIndex`]: ExclusionReason::ConstraintBackingIndex
/// [`InternalTrigger`]: ExclusionReason::InternalTrigger
/// [`IdentityOwnedSequence`]: ExclusionReason::IdentityOwnedSequence
/// [`BuiltInExtension`]: ExclusionReason::BuiltInExtension
/// [`FromParent`]: ExclusionReason::FromParent
/// [`PartOfForeignKey`]: ExclusionReason::PartOfForeignKey
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExclusionReason {
    /// The object lives in a schema PostgreSQL owns (`pg_catalog`,
    /// `information_schema`, `pg_toast`), so it is never pgmt's to manage.
    SystemSchema,
    /// The object was installed by an extension, recorded as a `pg_depend` row
    /// with `deptype = 'e'`. Its lifecycle belongs to `CREATE EXTENSION`, not to
    /// a schema file.
    ///
    /// For a sub-object of a relation — a constraint, index, trigger or policy —
    /// the extension is the one owning the *parent table*: such sub-objects never
    /// get a `deptype = 'e'` row of their own.
    ExtensionOwned { extension: String },
    /// The index implements a primary-key, unique or exclusion constraint, so
    /// the constraint catalog reports it and `ADD CONSTRAINT` creates it. A
    /// foreign key's `conindid` merely points at the *referenced* table's index,
    /// which stays a user index of its own.
    ConstraintBackingIndex { constraint: String },
    /// The trigger is PostgreSQL's own (`pg_trigger.tgisinternal`): it enforces a
    /// foreign key or a deferred unique constraint, and the constraint that owns
    /// it is what creates and drops it. A `CREATE CONSTRAINT TRIGGER` a user
    /// wrote is not internal and stays in the catalog.
    InternalTrigger,
    /// The extension ships enabled in every database created from `template1`
    /// (`plpgsql`), so no schema file creates or drops it.
    BuiltInExtension,
    /// The sequence backs a `GENERATED ... AS IDENTITY` column (`pg_depend`
    /// `deptype = 'i'`): it is internal to the column and has no lifecycle of its
    /// own. A `SERIAL` column's sequence is *not* this — it is a standalone
    /// sequence the column merely defaults from, and it stays in the catalog.
    IdentityOwnedSequence { table: String, column: String },
    /// The function or cast was created with a range type (`pg_depend`
    /// `deptype = 'i'`): its constructors, and from PostgreSQL 14 on those of its
    /// multirange type and the cast between the two. `CREATE TYPE` and
    /// `DROP TYPE` take care of them.
    PartOfType,
    /// The constraint, index or trigger is on a partition because the
    /// partitioned table has it, and is created, changed and dropped with that
    /// one. Constraints and indexes are kept in [`Converted::from_parent`].
    FromParent,
    /// A foreign key that references a partitioned table has one of these for
    /// each partition of it. What it uses, the foreign key does.
    PartOfForeignKey,
}

impl ExclusionReason {
    /// A stable identifier for the reason, independent of its payload.
    pub fn name(&self) -> &'static str {
        match self {
            ExclusionReason::SystemSchema => "SystemSchema",
            ExclusionReason::ExtensionOwned { .. } => "ExtensionOwned",
            ExclusionReason::ConstraintBackingIndex { .. } => "ConstraintBackingIndex",
            ExclusionReason::InternalTrigger => "InternalTrigger",
            ExclusionReason::BuiltInExtension => "BuiltInExtension",
            ExclusionReason::IdentityOwnedSequence { .. } => "IdentityOwnedSequence",
            ExclusionReason::PartOfType => "PartOfType",
            ExclusionReason::FromParent => "FromParent",
            ExclusionReason::PartOfForeignKey => "PartOfForeignKey",
        }
    }
}

/// One raw row that a converter dropped, named the way the row itself names the
/// object.
///
/// The OID is kept because this is raw-side state: it is what lets an excluded
/// row be reconciled against a catalog enumeration without re-deriving an
/// identity for an object that deliberately has none.
#[derive(Debug, Clone)]
pub struct Excluded {
    pub oid: Oid,
    /// The kind of raw row, in the singular ("table", "operator").
    pub kind: &'static str,
    pub schema: String,
    pub name: String,
    pub reason: ExclusionReason,
}

impl Excluded {
    pub fn new(
        oid: Oid,
        kind: &'static str,
        schema: &str,
        name: &str,
        reason: ExclusionReason,
    ) -> Self {
        Self {
            oid,
            kind,
            schema: schema.to_string(),
            name: name.to_string(),
            reason,
        }
    }

    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }
}

/// What a converter produces: the objects that crossed into the logical world,
/// and the rows that did not, each with its reason.
///
/// The accounting covers object rows: every raw row that could have become an
/// object is either converted or listed with its reason. Rows derived from an
/// object row — a table's columns, an enum's labels — are not listed separately;
/// they are carried by the object they belong to. Dependency edges are outside
/// the accounting entirely: an edge whose referent cannot be named (an
/// unresolvable namespace, a system schema, an opclass with no logical identity)
/// is dropped without a reason being recorded, and the object it would have
/// pointed from is still converted.
#[derive(Debug, Clone)]
pub struct Converted<T> {
    pub objects: Vec<T>,
    pub excluded: Vec<Excluded>,
    /// The rows excluded as [`ExclusionReason::FromParent`], for the partitions
    /// they are on.
    pub from_parent: Vec<T>,
    /// The addresses of the objects this kind's load indexed, which is where any
    /// OID-addressed state beyond comments is resolved from. A bare `convert`
    /// leaves it empty: the index exists only once identities do, which is a
    /// `load`'s job.
    pub index: OidIndex,
}

impl<T> Converted<T> {
    pub fn new() -> Self {
        Self {
            objects: Vec::new(),
            excluded: Vec::new(),
            from_parent: Vec::new(),
            index: OidIndex::new(),
        }
    }

    /// Replace the converted objects, keeping the exclusions and the index — for
    /// a `load` that maps its converter's output (dropping the OIDs it carried)
    /// without losing the accounting.
    pub fn map<U>(self, mut f: impl FnMut(T) -> U) -> Converted<U> {
        Converted {
            objects: self.objects.into_iter().map(&mut f).collect(),
            excluded: self.excluded,
            from_parent: self.from_parent.into_iter().map(f).collect(),
            index: self.index,
        }
    }

    /// Report what this conversion did with its raw rows, and yield the objects.
    ///
    /// The counts go to debug, one line per kind. The excluded rows themselves go
    /// to trace: a converter drops thousands of `pg_catalog` rows on every load,
    /// which would bury everything else a debug log is read for. The reason is
    /// printed with its payload, so an unexpected drop names the extension or
    /// constraint that claimed the row.
    pub fn log_and_take_objects(self, kind: &str) -> Vec<T> {
        self.log(kind);
        self.objects
    }

    /// The same, keeping this kind's OID index for the catalog-wide merge.
    pub fn collect_into(
        mut self,
        kind: &'static str,
        indexes: &mut Vec<(&'static str, OidIndex)>,
    ) -> Vec<T> {
        self.log(kind);
        indexes.push((kind, std::mem::take(&mut self.index)));
        self.objects
    }

    fn log(&self, kind: &str) {
        debug!(
            "Converted {} {kind} rows, excluded {}",
            self.objects.len(),
            self.excluded.len()
        );
        for row in &self.excluded {
            trace!("Excluded {kind} {}: {:?}", row.qualified_name(), row.reason);
        }
    }

    /// The excluded rows carrying one reason, by the reason's name.
    pub fn excluded_for(&self, reason: &str) -> impl Iterator<Item = &Excluded> {
        self.excluded
            .iter()
            .filter(move |row| row.reason.name() == reason)
    }
}

impl<T> Default for Converted<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// The exclusion rules above, spelled as SQL predicates.
///
/// A converter applies its rules in Rust, over the shared state
/// (`ExtensionOwnership`, the namespace map); the identity snapshot applies the
/// same rules inside one query, where none of that state is available. The two
/// worlds cannot share code, so they share these spellings: every rule has one
/// authoritative SQL form here, next to the [`ExclusionReason`] it mirrors, and
/// the snapshot composes its branches out of them.
///
/// The sharing only flows this way. A raw fetch's own query is compile-time
/// checked by `sqlx::query!`, whose SQL must be a literal, so a fragment cannot
/// be interpolated back into it; where a raw fetch carries a rule in SQL (the
/// constraint-backing subquery in `raw::index`, the relation-row-type test in
/// `raw::custom_type`), the two spellings are bound by comment.
pub mod sql {
    use super::{BUILT_IN_EXTENSIONS, SYSTEM_SCHEMAS};

    /// The system-schema names as an `IN` list, parenthesised.
    fn system_schema_list() -> String {
        let names: Vec<String> = SYSTEM_SCHEMAS
            .iter()
            .map(|name| format!("'{name}'"))
            .collect();
        format!("({})", names.join(", "))
    }

    /// The namespace named by `nspname_expr` is not PostgreSQL's own — the three
    /// fixed catalog schemas and the per-backend temporary namespaces, which
    /// exist for as long as a session holds a temporary object.
    ///
    /// Mirrors [`super::is_system_schema`], negated. It is also the spelling the
    /// raw fetches of `raw::function`, `raw::view` and `raw::index` duplicate as
    /// a literal, to skip rendering definitions for rows their converter
    /// excludes; [`tests::test_system_namespace_predicate_is_stable`] pins the
    /// text those literals must match.
    pub fn not_a_system_namespace(nspname_expr: &str) -> String {
        format!(
            "{nspname_expr} NOT IN {} AND {nspname_expr} NOT LIKE 'pg_temp_%' AND {nspname_expr} NOT LIKE 'pg_toast_temp_%'",
            system_schema_list()
        )
    }

    /// No extension owns the object addressed by `(class, oid_expr)`.
    ///
    /// Mirrors `ExtensionOwnership::owner`, including its qualification by
    /// catalog table: an OID identifies a row within one catalog, so an
    /// unqualified test could match a row of another catalog that happens to
    /// carry the same OID.
    ///
    /// `raw::function` duplicates this as a literal for `pg_proc`, to skip
    /// rendering definitions for routines its converter excludes.
    pub fn not_extension_owned(class: &str, oid_expr: &str) -> String {
        format!(
            "NOT EXISTS (\n    SELECT 1 FROM pg_depend dep\n    \
             WHERE dep.objid = {oid_expr}\n      \
             AND dep.classid = '{class}'::regclass\n      \
             AND dep.refclassid = 'pg_extension'::regclass\n      \
             AND dep.deptype = 'e'\n)"
        )
    }

    /// No extension owns the relation named by `parent_oid_expr`, and therefore
    /// none owns the constraint, index, trigger or policy hanging off it.
    ///
    /// Mirrors `ExtensionOwnership::owner_of_relation_subobject`: a sub-object of
    /// a relation never gets a `deptype = 'e'` row of its own, so asking about
    /// its own OID always answers "not owned" and leaks it.
    pub fn parent_relation_not_extension_owned(parent_oid_expr: &str) -> String {
        not_extension_owned("pg_class", parent_oid_expr)
    }

    /// The index named by `index_oid_expr` does not implement a constraint.
    ///
    /// Mirrors [`super::ExclusionReason::ConstraintBackingIndex`], and the
    /// `backing_constraint` subquery `raw::index` fetches it with: only primary
    /// key, unique and exclusion constraints own their index. A foreign key's
    /// `conindid` merely points at the *referenced* table's index, which stays a
    /// user index of its own.
    pub fn not_a_constraint_backing_index(index_oid_expr: &str) -> String {
        format!(
            "NOT EXISTS (\n    SELECT 1 FROM pg_constraint con\n    \
             WHERE con.conindid = {index_oid_expr}\n      \
             AND con.contype IN ('p', 'u', 'x')\n)"
        )
    }

    /// The sequence named by `sequence_oid_expr` does not back a
    /// `GENERATED ... AS IDENTITY` column.
    ///
    /// Mirrors [`super::ExclusionReason::IdentityOwnedSequence`] and the
    /// `deptype` split in `raw::sequence`: `'i'` is an identity column's
    /// sequence, internal to the column; `'a'` is a `SERIAL` column's, a
    /// standalone sequence the column merely defaults from.
    pub fn not_an_identity_sequence(sequence_oid_expr: &str) -> String {
        format!(
            "NOT EXISTS (\n    SELECT 1 FROM pg_depend dep\n    \
             WHERE dep.objid = {sequence_oid_expr}\n      \
             AND dep.classid = 'pg_class'::regclass\n      \
             AND dep.deptype = 'i'\n)"
        )
    }

    /// The function or cast addressed by `(class, oid_expr)` was not created with
    /// a range type.
    ///
    /// Mirrors [`super::ExclusionReason::PartOfType`].
    pub fn not_part_of_a_type(class: &str, oid_expr: &str) -> String {
        format!(
            "NOT EXISTS (\n    SELECT 1 FROM pg_depend dep\n    \
             WHERE dep.objid = {oid_expr}\n      \
             AND dep.classid = '{class}'::regclass\n      \
             AND dep.refclassid = 'pg_type'::regclass\n      \
             AND dep.deptype = 'i'\n)"
        )
    }

    /// The constraint on a partition isn't one its parent has.
    ///
    /// Mirrors [`super::ExclusionReason::FromParent`] for constraints.
    pub fn not_a_constraint_from_parent(constraint: &str, relation: &str) -> String {
        format!("NOT ({relation}.relispartition AND {constraint}.coninhcount > 0)")
    }

    /// The foreign key isn't the part of another one, on the same table, that is
    /// for one partition of the referenced table.
    ///
    /// Mirrors [`super::ExclusionReason::PartOfForeignKey`].
    pub fn not_part_of_a_foreign_key(constraint: &str) -> String {
        format!(
            "NOT EXISTS (\n    SELECT 1 FROM pg_constraint whole\n    \
             WHERE whole.oid = {constraint}.conparentid\n      \
             AND whole.conrelid = {constraint}.conrelid\n)"
        )
    }

    /// The extension named by `extname_expr` is not one every database ships
    /// with.
    ///
    /// Mirrors [`super::ExclusionReason::BuiltInExtension`].
    pub fn not_a_built_in_extension(extname_expr: &str) -> String {
        let names: Vec<String> = BUILT_IN_EXTENSIONS
            .iter()
            .map(|name| format!("'{name}'"))
            .collect();
        format!("{extname_expr} NOT IN ({})", names.join(", "))
    }

    #[cfg(test)]
    mod tests {
        use super::not_a_system_namespace;

        /// `sqlx::query!` needs a string literal, so the raw fetches that skip
        /// rendering a definition for a system-schema row cannot interpolate this
        /// fragment and spell it out instead. This pins the spelling those
        /// literals are bound to.
        #[test]
        fn test_system_namespace_predicate_is_stable() {
            assert_eq!(
                not_a_system_namespace("n.nspname"),
                "n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') \
                 AND n.nspname NOT LIKE 'pg_temp_%' AND n.nspname NOT LIKE 'pg_toast_temp_%'"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::is_system_schema;

    #[test]
    fn test_temporary_namespaces_belong_to_postgres() {
        assert!(is_system_schema("pg_catalog"));
        assert!(is_system_schema("information_schema"));
        assert!(is_system_schema("pg_toast"));
        assert!(is_system_schema("pg_temp_3"));
        assert!(is_system_schema("pg_toast_temp_3"));

        assert!(!is_system_schema("public"));
        assert!(!is_system_schema("app"));
        // A user schema whose name merely starts the same way is the user's.
        assert!(!is_system_schema("pg_temporary_data"));
    }
}
