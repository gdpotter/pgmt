use crate::catalog::cast::Cast;
use crate::diff::operations::{CastIdentifier, CastOperation, MigrationStep};

/// Diff a single cast.
pub fn diff(old: Option<&Cast>, new: Option<&Cast>) -> Vec<MigrationStep> {
    match (old, new) {
        // CREATE new cast
        (None, Some(new_cast)) => {
            vec![MigrationStep::Cast(CastOperation::Create {
                cast: Box::new(new_cast.clone()),
            })]
        }

        // DROP removed cast
        (Some(old_cast), None) => {
            vec![MigrationStep::Cast(CastOperation::Drop {
                identifier: CastIdentifier::from_cast(old_cast),
            })]
        }

        // PostgreSQL has no ALTER CAST, so a structural change is a drop and a
        // create. They are separate steps so that the cascade recreates
        // whatever uses the cast around them. Comments are diffed centrally.
        (Some(old_cast), Some(new_cast)) => {
            if casts_differ_structurally(old_cast, new_cast) {
                [diff(Some(old_cast), None), diff(None, Some(new_cast))].concat()
            } else {
                Vec::new()
            }
        }

        // No change
        (None, None) => vec![],
    }
}

/// Two casts differ structurally if anything other than the comment changed.
/// The reconstructed `definition` captures method, context, and function.
fn casts_differ_structurally(old: &Cast, new: &Cast) -> bool {
    old.definition != new.definition
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::dependency::Dependency;
    use crate::catalog::id::DbObjectId;

    fn test_cast(target: &str) -> Cast {
        Cast {
            source: "celsius".to_string(),
            target: target.to_string(),
            definition: format!(
                "CREATE CAST (celsius AS {}) WITH FUNCTION public.c_to_x(celsius)",
                target
            ),
            comment: None,
            depends_on: vec![Dependency::on(DbObjectId::Type {
                schema: "public".to_string(),
                name: "celsius".to_string(),
            })],
        }
    }

    #[test]
    fn test_diff_no_changes() {
        let c = test_cast("fahrenheit");
        assert!(diff(Some(&c), Some(&c)).is_empty());
    }

    #[test]
    fn test_diff_create() {
        let c = test_cast("fahrenheit");
        let steps = diff(None, Some(&c));
        assert_eq!(steps.len(), 1);
        assert!(matches!(
            &steps[0],
            MigrationStep::Cast(CastOperation::Create { .. })
        ));
    }

    #[test]
    fn test_diff_drop() {
        let c = test_cast("fahrenheit");
        let steps = diff(Some(&c), None);
        assert_eq!(steps.len(), 1);
        match &steps[0] {
            MigrationStep::Cast(CastOperation::Drop { identifier }) => {
                assert_eq!(identifier.source, "celsius");
                assert_eq!(identifier.target, "fahrenheit");
            }
            _ => panic!("expected CastOperation::Drop"),
        }
    }

    #[test]
    fn test_diff_structural_change_drops_and_creates() {
        let old = test_cast("fahrenheit");
        let mut new = test_cast("fahrenheit");
        new.definition.push_str(" AS ASSIGNMENT");
        let steps = diff(Some(&old), Some(&new));
        assert!(matches!(
            steps.as_slice(),
            [
                MigrationStep::Cast(CastOperation::Drop { .. }),
                MigrationStep::Cast(CastOperation::Create { .. })
            ]
        ));
    }
}
