//! The logical sequence: what a sequence is once names are resolved and OIDs
//! are gone.
//!
//! Loading lives in `catalog::raw::sequence`.

use crate::catalog::dependency::Dependency;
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

impl SequenceSettings {
    /// What PostgreSQL uses for each option when the others are stated: the
    /// bounds follow the type and the direction, and the start follows the
    /// bounds.
    pub fn unstated(&self) -> Self {
        let (min, max) = limits(&self.data_type);
        let ascending = self.increment > 0;
        Self {
            data_type: self.data_type.clone(),
            start_value: if ascending {
                self.min_value
            } else {
                self.max_value
            },
            min_value: if ascending { 1 } else { min },
            max_value: if ascending { max } else { -1 },
            increment: 1,
            cache: 1,
            cycle: false,
        }
    }

    /// What PostgreSQL makes of these when only the type changes: a bound that
    /// was the limit of the old type becomes the limit of the new one.
    pub fn retyped(&self, data_type: &str) -> Self {
        let (old_min, old_max) = limits(&self.data_type);
        let (min, max) = limits(data_type);
        Self {
            data_type: data_type.to_string(),
            min_value: if self.min_value == old_min {
                min
            } else {
                self.min_value
            },
            max_value: if self.max_value == old_max {
                max
            } else {
                self.max_value
            },
            ..self.clone()
        }
    }
}

/// The lowest and the highest value of a sequence's type.
fn limits(data_type: &str) -> (i64, i64) {
    match data_type {
        "smallint" => (i16::MIN.into(), i16::MAX.into()),
        "integer" => (i32::MIN.into(), i32::MAX.into()),
        _ => (i64::MIN, i64::MAX),
    }
}

#[derive(Debug, Clone)]
pub struct Sequence {
    pub schema: String,
    pub name: String,
    pub settings: SequenceSettings,
    /// The column the sequence is dropped with, such as a SERIAL one.
    pub owned_by: Option<AttrTarget>,
    pub comment: Option<String>,
    pub depends_on: Vec<Dependency>,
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

    fn depends_on(&self) -> &[Dependency] {
        &self.depends_on
    }
}
