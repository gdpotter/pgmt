use crate::catalog::sequence::Sequence;
use crate::diff::operations::{MigrationStep, SequenceOperation};

/// Generate migration steps for sequence differences
pub fn diff(old: Option<&Sequence>, new: Option<&Sequence>) -> Vec<MigrationStep> {
    match (old, new) {
        (None, Some(new_seq)) => {
            // Create new sequence (primary phase) - always without ownership initially
            let mut steps = vec![MigrationStep::Sequence(SequenceOperation::Create {
                schema: new_seq.schema.clone(),
                name: new_seq.name.clone(),
                data_type: new_seq.data_type.clone(),
                start_value: new_seq.start_value,
                min_value: new_seq.min_value,
                max_value: new_seq.max_value,
                increment: new_seq.increment,
                cycle: new_seq.cycle,
            })];

            // A step of its own, since the owning column's DEFAULT can need the
            // sequence before the column exists.
            if new_seq.owned_by.is_some() {
                steps.push(MigrationStep::Sequence(SequenceOperation::AlterOwnership {
                    schema: new_seq.schema.clone(),
                    name: new_seq.name.clone(),
                    owned_by: new_seq.owned_by.clone(),
                }));
            }

            steps
        }

        (Some(old_seq), None) => {
            vec![MigrationStep::Sequence(SequenceOperation::Drop {
                schema: old_seq.schema.clone(),
                name: old_seq.name.clone(),
            })]
        }

        (Some(old_seq), Some(new_seq)) => {
            let mut steps = Vec::new();

            if old_seq.owned_by != new_seq.owned_by {
                steps.push(MigrationStep::Sequence(SequenceOperation::AlterOwnership {
                    schema: new_seq.schema.clone(),
                    name: new_seq.name.clone(),
                    owned_by: new_seq.owned_by.clone(),
                }));
            }

            // A change to any other setting, such as INCREMENT, isn't migrated.
            steps
        }

        (None, None) => vec![],
    }
}
