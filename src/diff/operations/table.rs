//! Table operations

use super::OperationKind;
use crate::catalog::collation::CollationRef;
use crate::catalog::sequence::SequenceSettings;
use crate::catalog::table::{Column, Identity, IdentityKind, PrimaryKey, TableSettings};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub enum TableOperation {
    Create {
        schema: String,
        name: String,
        columns: Vec<Column>,
        primary_key: Option<PrimaryKey>,
        settings: TableSettings,
    },
    Drop {
        schema: String,
        name: String,
    },
    Alter {
        schema: String,
        name: String,
        actions: Vec<ColumnAction>,
    },
}

impl TableOperation {
    pub fn operation_kind(&self) -> OperationKind {
        match self {
            Self::Create { .. } => OperationKind::Create,
            Self::Drop { .. } => OperationKind::Drop,
            Self::Alter { .. } => OperationKind::Alter,
        }
    }
}

/// One action within ALTER TABLE
#[derive(Debug, Clone)]
pub enum ColumnAction {
    Add {
        column: Column,
    },
    Drop {
        name: String,
    },
    SetNotNull {
        name: String,
    },
    DropNotNull {
        name: String,
    },
    SetDefault {
        name: String,
        default: String,
    },
    DropDefault {
        name: String,
    },
    DropGenerated {
        name: String,
    },
    AddIdentity {
        name: String,
        identity: Identity,
    },
    SetIdentityKind {
        name: String,
        kind: IdentityKind,
    },
    /// Comes after `AlterType`, which changes the type of the sequence too.
    SetIdentityOptions {
        name: String,
        old: SequenceSettings,
        new: SequenceSettings,
    },
    DropIdentity {
        name: String,
    },
    /// `ALTER COLUMN ... TYPE ...`. Also carries the column's target collation:
    /// PostgreSQL recomputes a column's collation from the TYPE clause, so
    /// omitting COLLATE resets it to the type's default — which makes this the
    /// one action for type changes, collation changes, and collation removal.
    AlterType {
        name: String,
        new_type: String,
        new_collation: Option<CollationRef>,
    },
    AddPrimaryKey {
        constraint: PrimaryKey,
    },
    DropPrimaryKey {
        constraint: PrimaryKey,
    },
    EnableRls,
    DisableRls,
    ForceRls,
    NoForceRls,
    /// `SET UNLOGGED`, or `SET LOGGED` for `false`.
    SetUnlogged(bool),
    SetStorageParameters(BTreeMap<String, String>),
    ResetStorageParameters(Vec<String>),
}

impl ColumnAction {
    /// The columns the action changes. A primary key counts as a change to each
    /// of its columns: it makes them NOT NULL.
    pub fn column_names(&self) -> Vec<&str> {
        match self {
            Self::Add { column } => vec![&column.name],
            Self::Drop { name }
            | Self::SetNotNull { name }
            | Self::DropNotNull { name }
            | Self::SetDefault { name, .. }
            | Self::DropDefault { name }
            | Self::DropGenerated { name }
            | Self::AddIdentity { name, .. }
            | Self::SetIdentityKind { name, .. }
            | Self::SetIdentityOptions { name, .. }
            | Self::DropIdentity { name }
            | Self::AlterType { name, .. } => vec![name],
            Self::AddPrimaryKey { constraint } | Self::DropPrimaryKey { constraint } => {
                constraint.key.columns.iter().map(String::as_str).collect()
            }
            Self::EnableRls
            | Self::DisableRls
            | Self::ForceRls
            | Self::NoForceRls
            | Self::SetUnlogged(_)
            | Self::SetStorageParameters(_)
            | Self::ResetStorageParameters(_) => vec![],
        }
    }
}
