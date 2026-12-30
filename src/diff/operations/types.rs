//! Type operations for schema migrations

use super::OperationKind;

/// Where a new label of an enum goes, next to one it has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValuePosition {
    Before(String),
    After(String),
}

#[derive(Debug, Clone)]
pub enum TypeOperation {
    Create {
        schema: String,
        name: String,
        kind: String,
        definition: String,
    },
    Drop {
        schema: String,
        name: String,
    },
    /// `ALTER TYPE ... ADD VALUE`: Postgres adds one label per statement.
    AddValue {
        schema: String,
        name: String,
        value: String,
        /// `None` for the first label of an enum.
        position: Option<ValuePosition>,
    },
    /// `ALTER TYPE ... ADD ATTRIBUTE`, which puts it after the others.
    AddAttribute {
        schema: String,
        name: String,
        attribute: String,
        /// Its type and collation.
        definition: String,
    },
    DropAttribute {
        schema: String,
        name: String,
        attribute: String,
    },
}

impl TypeOperation {
    pub fn operation_kind(&self) -> OperationKind {
        match self {
            Self::Create { .. } => OperationKind::Create,
            Self::Drop { .. } => OperationKind::Drop,
            Self::AddValue { .. } | Self::AddAttribute { .. } | Self::DropAttribute { .. } => {
                OperationKind::Alter
            }
        }
    }
}
