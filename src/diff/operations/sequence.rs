//! Sequence operations for schema migrations

use super::OperationKind;
use crate::catalog::sequence::SequenceSettings;
use crate::catalog::target::AttrTarget;

#[derive(Debug, Clone)]
pub enum SequenceOperation {
    Create {
        schema: String,
        name: String,
        settings: SequenceSettings,
    },
    /// Changes the settings that differ. The sequence keeps its position.
    Alter {
        schema: String,
        name: String,
        old: SequenceSettings,
        new: SequenceSettings,
    },
    Drop {
        schema: String,
        name: String,
    },
    AlterOwnership {
        schema: String,
        name: String,
        /// `None` for `OWNED BY NONE`.
        owned_by: Option<AttrTarget>,
    },
}

impl SequenceOperation {
    pub fn operation_kind(&self) -> OperationKind {
        match self {
            Self::Create { .. } => OperationKind::Create,
            Self::Drop { .. } => OperationKind::Drop,
            Self::Alter { .. } | Self::AlterOwnership { .. } => OperationKind::Alter,
        }
    }
}
