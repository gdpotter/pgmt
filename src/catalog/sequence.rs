//! The logical sequence: what a sequence is once names are resolved and OIDs
//! are gone.
//!
//! Loading lives in `catalog::raw::sequence`.

use crate::catalog::id::{DbObjectId, DependsOn};
use crate::catalog::target::AttrTarget;

#[derive(Debug, Clone)]
pub struct Sequence {
    pub schema: String,
    pub name: String,
    pub data_type: String, // INTEGER, BIGINT, SMALLINT
    pub start_value: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub increment: i64,
    pub cycle: bool,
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
