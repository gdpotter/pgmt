//! The logical trigger: what a trigger is once names are resolved and OIDs are
//! gone.
//!
//! Loading lives in `catalog::raw::trigger`.

use crate::catalog::dependency::Dependency;
use crate::catalog::{DependsOn, id::DbObjectId};
use anyhow::{Result, bail};

/// When a trigger fires, by `session_replication_role`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TriggerState {
    /// Unless the session is applying replicated changes.
    #[default]
    Enabled,
    Disabled,
    /// Only when the session is applying replicated changes.
    Replica,
    Always,
}

impl TriggerState {
    pub(crate) fn from_tgenabled(tgenabled: &str) -> Result<Self> {
        match tgenabled {
            "O" => Ok(Self::Enabled),
            "D" => Ok(Self::Disabled),
            "R" => Ok(Self::Replica),
            "A" => Ok(Self::Always),
            other => bail!("Unknown trigger state: {other}"),
        }
    }
}

/// Represents a PostgreSQL trigger
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trigger {
    pub schema: String,
    pub table_name: String,
    pub name: String,
    pub function_schema: String,
    pub function_name: String,
    pub function_args: String,
    pub comment: Option<String>,
    pub depends_on: Vec<Dependency>,

    /// Complete trigger definition from pg_get_triggerdef()
    /// This is the authoritative source for trigger recreation
    pub definition: String,
    /// Not part of the definition: `ALTER TABLE` sets it.
    pub state: TriggerState,
}

impl DependsOn for Trigger {
    fn id(&self) -> DbObjectId {
        DbObjectId::Trigger {
            schema: self.schema.clone(),
            table: self.table_name.clone(),
            name: self.name.clone(),
        }
    }

    fn depends_on(&self) -> &[Dependency] {
        &self.depends_on
    }
}
