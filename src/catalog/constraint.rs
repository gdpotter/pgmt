//! The logical constraint: what a primary key, or a unique, foreign-key, check or
//! exclusion constraint is once names are resolved and OIDs are gone.
//!
//! Loading lives in `catalog::raw::constraint`.

use super::id::{DbObjectId, DependsOn};
use super::index::IndexColumn;
use crate::catalog::dependency::Dependency;

/* ---------- Data structures ---------- */

/// Whether a constraint can be checked at the end of a transaction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Deferral {
    #[default]
    NotDeferrable,
    InitiallyImmediate,
    InitiallyDeferred,
}

impl Deferral {
    /// From `condeferrable` and `condeferred`.
    pub fn new(deferrable: bool, deferred: bool) -> Self {
        match (deferrable, deferred) {
            (false, _) => Self::NotDeferrable,
            (true, false) => Self::InitiallyImmediate,
            (true, true) => Self::InitiallyDeferred,
        }
    }
}

/// Which rows a constraint is known to hold for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Validity {
    #[default]
    Valid,
    /// `NOT VALID`: rows from before the constraint were never checked.
    NotValid,
    /// `NOT ENFORCED`, which PostgreSQL 18 added: no row is checked.
    NotEnforced,
}

/// What a primary key or a unique constraint is on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Key {
    pub columns: Vec<String>,
    /// `INCLUDE` columns, which the index carries but don't have to be unique.
    pub include: Vec<String>,
    /// The last column is `WITHOUT OVERLAPS`, which PostgreSQL 18 added.
    pub without_overlaps: bool,
    pub deferral: Deferral,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExclusionElement {
    pub column: IndexColumn,
    /// As SQL, with its schema unless it is PostgreSQL's own.
    pub operator: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConstraintType {
    PrimaryKey {
        key: Key,
    },
    Unique {
        key: Key,
        nulls_not_distinct: bool,
    },
    ForeignKey {
        columns: Vec<String>,
        referenced_schema: String,
        referenced_table: String,
        referenced_columns: Vec<String>,
        /// The last column of each side is a `PERIOD`, which PostgreSQL 18 added.
        period: bool,
        match_full: bool,
        on_delete: Option<String>,
        /// The columns `ON DELETE SET NULL` or `SET DEFAULT` is limited to; none
        /// for all of them.
        on_delete_columns: Vec<String>,
        on_update: Option<String>,
        deferral: Deferral,
    },
    Check {
        /// Without the `CHECK` and its parentheses.
        expression: String,
        no_inherit: bool,
    },
    Exclusion {
        elements: Vec<ExclusionElement>,
        /// As SQL, already quoted.
        include: Vec<String>,
        index_method: String,
        predicate: Option<String>,
        deferral: Deferral,
    },
}

#[derive(Debug, Clone)]
pub struct Constraint {
    pub schema: String,
    pub table_name: String,
    pub name: String,
    pub constraint_type: ConstraintType,
    pub validity: Validity,
    pub comment: Option<String>,
    pub depends_on: Vec<Dependency>,
}

impl Constraint {
    pub fn id(&self) -> DbObjectId {
        DbObjectId::Constraint {
            schema: self.schema.clone(),
            table: self.table_name.clone(),
            name: self.name.clone(),
        }
    }

    pub fn table(&self) -> DbObjectId {
        DbObjectId::Table {
            schema: self.schema.clone(),
            name: self.table_name.clone(),
        }
    }

    /// The table that a foreign key references.
    pub fn references(&self) -> Option<DbObjectId> {
        match &self.constraint_type {
            ConstraintType::ForeignKey {
                referenced_schema,
                referenced_table,
                ..
            } => Some(DbObjectId::Table {
                schema: referenced_schema.clone(),
                name: referenced_table.clone(),
            }),
            _ => None,
        }
    }

    pub fn is_primary_key(&self) -> bool {
        matches!(self.constraint_type, ConstraintType::PrimaryKey { .. })
    }
}

impl DependsOn for Constraint {
    fn id(&self) -> DbObjectId {
        self.id()
    }

    fn depends_on(&self) -> &[Dependency] {
        &self.depends_on
    }
}
