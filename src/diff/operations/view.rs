//! View operations for schema migrations

use super::OperationKind;
use crate::catalog::view::{CheckOption, ViewOptions};

/// One option of a view, with its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewOption {
    SecurityInvoker(bool),
    SecurityBarrier(bool),
    CheckOption(Option<CheckOption>),
}

impl ViewOption {
    pub fn all(options: &ViewOptions) -> [Self; 3] {
        let ViewOptions {
            security_invoker,
            security_barrier,
            check_option,
        } = *options;
        [
            Self::SecurityInvoker(security_invoker),
            Self::SecurityBarrier(security_barrier),
            Self::CheckOption(check_option),
        ]
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::SecurityInvoker(_) => "security_invoker",
            Self::SecurityBarrier(_) => "security_barrier",
            Self::CheckOption(_) => "check_option",
        }
    }

    /// `None` for the default, which is not to have the option.
    pub fn value(&self) -> Option<&'static str> {
        match self {
            Self::SecurityInvoker(on) | Self::SecurityBarrier(on) => on.then_some("true"),
            Self::CheckOption(None) => None,
            Self::CheckOption(Some(CheckOption::Local)) => Some("local"),
            Self::CheckOption(Some(CheckOption::Cascaded)) => Some("cascaded"),
        }
    }
}

#[derive(Debug, Clone)]
pub enum ViewOperation {
    Create {
        schema: String,
        name: String,
        definition: String,
        options: ViewOptions,
    },
    Drop {
        schema: String,
        name: String,
    },
    Replace {
        schema: String,
        name: String,
        definition: String,
        options: ViewOptions,
    },
    SetOption {
        schema: String,
        name: String,
        option: ViewOption,
    },
}

impl ViewOperation {
    pub fn operation_kind(&self) -> OperationKind {
        match self {
            Self::Create { .. } => OperationKind::Create,
            Self::Drop { .. } => OperationKind::Drop,
            Self::Replace { .. } => OperationKind::Alter,
            Self::SetOption { .. } => OperationKind::Alter,
        }
    }
}
