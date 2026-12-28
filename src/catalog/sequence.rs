//! The logical sequence: what a sequence is once names are resolved and OIDs
//! are gone.
//!
//! Loading lives in `catalog::raw::sequence`.

use crate::catalog::id::{DbObjectId, DependsOn};
use crate::catalog::target::AttrTarget;

/// What `CREATE SEQUENCE` and `ALTER SEQUENCE` set, apart from the owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceSettings {
    /// `smallint`, `integer` or `bigint`.
    pub data_type: String,
    pub start_value: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub increment: i64,
    /// How many values a session takes at once.
    pub cache: i64,
    pub cycle: bool,
}

#[derive(Debug, Clone)]
pub struct Sequence {
    pub schema: String,
    pub name: String,
    pub settings: SequenceSettings,
    /// The column the sequence is dropped with, such as a SERIAL one.
    pub owned_by: Option<AttrTarget>,
    pub comment: Option<String>,
    pub depends_on: Vec<DbObjectId>,
}

impl Sequence {
    pub fn id(&self) -> DbObjectId {
        DbObjectId::Sequence {
            schema: self.schema.clone(),
            name: self.name.clone(),
        }
    }
}

impl DependsOn for Sequence {
    fn id(&self) -> DbObjectId {
        self.id()
    }

    fn depends_on(&self) -> &[DbObjectId] {
        &self.depends_on
    }
}
