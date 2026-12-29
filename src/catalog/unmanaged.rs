//! Objects that are in the database and that pgmt has no support for.

use super::id::DbObjectId;
use std::fmt;

/// An object no loader reads, as PostgreSQL describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unmanaged {
    /// Its kind and qualified name: `event trigger audit`.
    pub description: String,
    pub schema: Option<String>,
    /// The name of a table, view or the like, which `objects.exclude` can match.
    pub relation: Option<String>,
    /// The objects in the catalog that can't exist without it.
    pub needed_by: Vec<DbObjectId>,
}

impl fmt::Display for Unmanaged {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.description)?;
        if !self.needed_by.is_empty() {
            let users: Vec<String> = self.needed_by.iter().map(ToString::to_string).collect();
            write!(f, " (needed by {})", users.join(", "))?;
        }
        Ok(())
    }
}

/// One line each, for a message.
pub fn list(objects: &[Unmanaged]) -> String {
    let lines: Vec<String> = objects.iter().map(|o| format!("  - {o}")).collect();
    lines.join("\n")
}
