//! The logical domain: what a domain is once names are resolved and OIDs are
//! gone.
//!
//! Domains are read through `catalog::raw::domain`, which fetches the OID-keyed
//! rows and converts them into these structs.

use super::collation::CollationRef;
use super::id::{DbObjectId, DependsOn};
use crate::catalog::target::AttrTarget;

/// A CHECK constraint on a domain
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainCheckConstraint {
    pub name: String,
    pub expression: String,
    /// What the expression depends on.
    pub depends_on: Vec<AttrTarget>,
}

/// Represents a PostgreSQL domain
#[derive(Debug, Clone)]
pub struct Domain {
    pub schema: String,
    pub name: String,
    pub base_type: String,
    pub not_null: bool,
    pub default: Option<String>,
    /// Non-default collation, schema-qualified. Same-named collations can
    /// exist in different schemas, so the bare name is not a usable identity.
    pub collation: Option<CollationRef>,
    pub check_constraints: Vec<DomainCheckConstraint>,
    pub comment: Option<String>,
    /// Everything the domain depends on, including what the lists below and the
    /// CHECK constraints' own say about its parts.
    pub depends_on: Vec<AttrTarget>,
    /// What the base type and collation depend on. Changing one of these takes
    /// a recreate of the domain. A DEFAULT or CHECK can be dropped and added
    /// back instead, with the domain still in use.
    pub type_depends_on: Vec<AttrTarget>,
    /// What the DEFAULT depends on.
    pub default_depends_on: Vec<AttrTarget>,
}

impl Domain {
    pub fn id(&self) -> DbObjectId {
        DbObjectId::Domain {
            schema: self.schema.clone(),
            name: self.name.clone(),
        }
    }
}

impl DependsOn for Domain {
    fn id(&self) -> DbObjectId {
        DbObjectId::Domain {
            schema: self.schema.clone(),
            name: self.name.clone(),
        }
    }

    fn depends_on(&self) -> &[AttrTarget] {
        &self.depends_on
    }
}
