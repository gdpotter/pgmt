//! Materialized view operations for schema migrations

use super::OperationKind;
use std::collections::BTreeMap;

/// PostgreSQL can't replace the query of one, so a new query is a drop and a
/// create.
#[derive(Debug, Clone)]
pub enum MaterializedViewOperation {
    Create {
        schema: String,
        name: String,
        definition: String,
        storage_parameters: BTreeMap<String, String>,
        /// Otherwise `WITH NO DATA`.
        populated: bool,
    },
    Drop {
        schema: String,
        name: String,
    },
    /// Runs the query of one that has no data yet.
    Refresh {
        schema: String,
        name: String,
    },
    SetStorageParameters {
        schema: String,
        name: String,
        parameters: BTreeMap<String, String>,
    },
    ResetStorageParameters {
        schema: String,
        name: String,
        parameters: Vec<String>,
    },
}

impl MaterializedViewOperation {
    pub fn operation_kind(&self) -> OperationKind {
        match self {
            Self::Create { .. } => OperationKind::Create,
            Self::Drop { .. } => OperationKind::Drop,
            Self::Refresh { .. }
            | Self::SetStorageParameters { .. }
            | Self::ResetStorageParameters { .. } => OperationKind::Alter,
        }
    }

    /// Whether it runs the query.
    pub fn runs_query(&self) -> bool {
        matches!(
            self,
            Self::Create {
                populated: true,
                ..
            } | Self::Refresh { .. }
        )
    }
}
