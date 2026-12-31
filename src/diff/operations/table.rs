//! Table operations

use super::OperationKind;
use crate::catalog::collation::CollationRef;
use crate::catalog::constraint::Constraint;
use crate::catalog::sequence::SequenceSettings;
use crate::catalog::table::{Column, Identity, IdentityKind, PartitionOf, TableSettings};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub enum TableOperation {
    Create {
        schema: String,
        name: String,
        columns: Vec<Column>,
        settings: TableSettings,
        /// The ones to create with the table. The diff makes a step of its own for
        /// every constraint, and the planner moves some of them here.
        constraints: Vec<Constraint>,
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
        /// The type to cast the values to, for a change that PostgreSQL doesn't
        /// make by itself. It can be two, as in `text::status`.
        using: Option<String>,
    },
    EnableRls,
    DisableRls,
    ForceRls,
    NoForceRls,
    /// `SET UNLOGGED`, or `SET LOGGED` for `false`.
    SetUnlogged(bool),
    SetStorageParameters(BTreeMap<String, String>),
    ResetStorageParameters(Vec<String>),
    /// `ALTER TABLE parent ATTACH PARTITION`, which is a change to the partition.
    AttachTo(PartitionOf),
    /// `ALTER TABLE parent DETACH PARTITION`.
    DetachFrom(PartitionOf),
}

impl ColumnAction {
    /// The column the action changes, if it is about one.
    pub fn column_name(&self) -> Option<&str> {
        match self {
            Self::Add { column } => Some(&column.name),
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
            | Self::AlterType { name, .. } => Some(name),
            Self::EnableRls
            | Self::DisableRls
            | Self::ForceRls
            | Self::NoForceRls
            | Self::SetUnlogged(_)
            | Self::SetStorageParameters(_)
            | Self::ResetStorageParameters(_)
            | Self::AttachTo(_)
            | Self::DetachFrom(_) => None,
        }
    }
}
