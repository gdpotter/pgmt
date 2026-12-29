use super::target::{AttrTarget, SubObject};

/// One thing an object depends on, as `pg_depend` records it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Dependency {
    /// The part of the object that has the dependency, or `None` when it is the
    /// object as a whole.
    pub part: Option<SubObject>,
    pub on: AttrTarget,
    pub hold: Hold,
}

/// What happens to a dependent when what it depends on is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Hold {
    /// PostgreSQL refuses the drop: a view on a table (`deptype` 'n').
    Blocks,
    /// It is dropped too: an index on a table (`deptype` 'a' or 'i').
    GoesWith,
}

impl Dependency {
    /// The object as a whole uses `on`, and stands in the way of dropping it.
    pub fn on(on: impl Into<AttrTarget>) -> Self {
        Self {
            part: None,
            on: on.into(),
            hold: Hold::Blocks,
        }
    }

    /// The same dependency, but one part of the object has it.
    pub fn of_part(self, part: SubObject) -> Self {
        Self {
            part: Some(part),
            ..self
        }
    }
}
