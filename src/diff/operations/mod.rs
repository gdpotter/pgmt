//! Hierarchical and scalable migration operations
//!
//! This module provides a more maintainable approach to migration steps
//! using hierarchical enums and trait-based rendering.

use crate::catalog::id::DbObjectId;
use crate::render::{RenderedSql, Safety, TxRequirement};

// Re-export SqlRenderer from render module
pub use crate::render::SqlRenderer;

/// The kind of operation being performed, used for ordering migrations.
/// This is separate from Safety - OperationKind is about ordering (drops before creates),
/// while Safety is about data loss risk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum OperationKind {
    /// Creates a new database object
    Create,
    /// Drops an existing database object
    Drop,
    /// Modifies an existing database object (ALTER, COMMENT, GRANT, etc.)
    Alter,
}

pub use aggregate::*;
pub use cast::*;
pub use collation::*;
pub use comments::*;
pub use constraint::*;
pub use domain::*;
pub use extension::*;
pub use function::*;
pub use grant::*;
pub use index::*;
pub use materialized_view::*;
pub use operator::*;
pub use policy::*;
pub use schema::*;
pub use sequence::*;
pub use table::*;
pub use trigger::*;
pub use types::*;
pub use view::*;

pub mod aggregate;
pub mod cast;
pub mod collation;
pub mod comments;
pub mod constraint;
pub mod domain;
pub mod extension;
pub mod function;
pub mod grant;
pub mod index;
pub mod materialized_view;
pub mod operator;
pub mod policy;
pub mod schema;
pub mod sequence;
pub mod table;
pub mod trigger;
pub mod types;
pub mod view;

/// Main migration step - hierarchical structure for scalability
#[derive(Debug, Clone)]
pub enum MigrationStep {
    Schema(SchemaOperation),
    Table(TableOperation),
    View(ViewOperation),
    MaterializedView(MaterializedViewOperation),
    Type(TypeOperation),
    Domain(DomainOperation),
    Collation(CollationOperation),
    Sequence(SequenceOperation),
    Function(FunctionOperation),
    Aggregate(AggregateOperation),
    Operator(OperatorOperation),
    Cast(CastOperation),
    Index(IndexOperation),
    Constraint(ConstraintOperation),
    Trigger(TriggerOperation),
    Policy(PolicyOperation),
    Extension(ExtensionOperation),
    Grant(GrantOperation),
    /// A comment on any object or sub-object. Flat (not nested under each object
    /// type) because a comment renders and routes purely from its `AttrTarget` —
    /// the object kind is carried in the target, exactly like a grant.
    Comment(CommentOperation),
}

/// Runs the same code on a step's operation, whichever kind it is.
macro_rules! for_operation {
    ($step:expr, $op:ident => $result:expr) => {
        match $step {
            MigrationStep::Schema($op) => $result,
            MigrationStep::Table($op) => $result,
            MigrationStep::View($op) => $result,
            MigrationStep::MaterializedView($op) => $result,
            MigrationStep::Type($op) => $result,
            MigrationStep::Domain($op) => $result,
            MigrationStep::Collation($op) => $result,
            MigrationStep::Sequence($op) => $result,
            MigrationStep::Function($op) => $result,
            MigrationStep::Aggregate($op) => $result,
            MigrationStep::Operator($op) => $result,
            MigrationStep::Cast($op) => $result,
            MigrationStep::Index($op) => $result,
            MigrationStep::Constraint($op) => $result,
            MigrationStep::Trigger($op) => $result,
            MigrationStep::Policy($op) => $result,
            MigrationStep::Extension($op) => $result,
            MigrationStep::Grant($op) => $result,
            MigrationStep::Comment($op) => $result,
        }
    };
}

impl SqlRenderer for MigrationStep {
    fn to_sql(&self) -> Vec<RenderedSql> {
        for_operation!(self, op => op.to_sql())
    }

    fn db_object_id(&self) -> DbObjectId {
        for_operation!(self, op => op.db_object_id())
    }
}

impl MigrationStep {
    /// Returns the database object ID for this migration step
    pub fn id(&self) -> DbObjectId {
        self.db_object_id()
    }

    /// Returns the kind of operation (Create, Drop, or Alter).
    /// Used for ordering migrations - drops should happen before creates for the same object.
    pub fn operation_kind(&self) -> OperationKind {
        for_operation!(self, op => op.operation_kind())
    }

    /// Returns true if any of the rendered SQL statements are destructive (risk data loss).
    /// This checks the Safety of each RenderedSql produced by to_sql().
    pub fn has_destructive_sql(&self) -> bool {
        self.to_sql()
            .iter()
            .any(|s| s.safety == Safety::Destructive)
    }

    /// What this step needs from the transaction it runs in: the most
    /// restrictive requirement among its statements. A statement needing more
    /// than `Transactional` is the only one its step renders, so a section
    /// boundary always falls between steps.
    pub fn tx_requirement(&self) -> TxRequirement {
        let rendered = self.to_sql();
        let requirement = rendered
            .iter()
            .map(|s| s.tx)
            .max()
            .unwrap_or(TxRequirement::Transactional);
        debug_assert!(
            requirement == TxRequirement::Transactional || rendered.len() == 1,
            "{} renders a {:?} statement alongside others",
            self.summary(),
            requirement
        );
        requirement
    }

    /// Returns a human-readable one-line summary like "Create view public.user_rankings"
    pub fn summary(&self) -> String {
        let verb = match self.operation_kind() {
            OperationKind::Create => "Create",
            OperationKind::Drop => "Drop",
            OperationKind::Alter => "Update",
        };
        format!("{} {}", verb, self.id())
    }

    /// Returns true if this step is a grant operation
    pub fn is_grant(&self) -> bool {
        matches!(self, MigrationStep::Grant(_))
    }
}
