use crate::catalog::custom_type::{CustomType, RangeDefinition, TypeKind};
use crate::diff::operations::{MigrationStep, TypeOperation};
use crate::render::collation::collate_clause;
use crate::render::{escape_string, quote_ident};

/// Build the `CREATE TYPE` step for a custom type. Comments (on the type and its
/// composite attributes) are handled centrally by [`crate::diff::comments`].
fn create_step(n: &CustomType) -> MigrationStep {
    let (kind, definition) = match &n.kind {
        TypeKind::Enum => {
            let values: Vec<String> = n
                .enum_values
                .iter()
                .map(|v| escape_string(&v.name))
                .collect();
            ("ENUM".to_string(), format!("({})", values.join(", ")))
        }
        TypeKind::Composite => {
            let attributes: Vec<String> = n
                .composite_attributes
                .iter()
                .map(|attr| {
                    format!(
                        "{} {}{}",
                        quote_ident(&attr.name),
                        attr.type_name,
                        collate_clause(attr.collation.as_ref())
                    )
                })
                .collect();
            (
                "COMPOSITE".to_string(),
                format!("({})", attributes.join(", ")),
            )
        }
        TypeKind::Range(range) => ("RANGE".to_string(), range_definition(range)),
    };

    MigrationStep::Type(TypeOperation::Create {
        schema: n.schema.clone(),
        name: n.name.clone(),
        kind,
        definition,
    })
}

fn range_definition(range: &RangeDefinition) -> String {
    let collation = range
        .collation
        .as_ref()
        .map(|c| format!("{}.{}", quote_ident(&c.schema), quote_ident(&c.name)));
    let options = [
        ("SUBTYPE", Some(&range.subtype)),
        ("SUBTYPE_OPCLASS", range.operator_class.as_ref()),
        ("COLLATION", collation.as_ref()),
        ("CANONICAL", range.canonical.as_ref()),
        ("SUBTYPE_DIFF", range.difference.as_ref()),
        ("MULTIRANGE_TYPE_NAME", range.multirange_name.as_ref()),
    ];
    let options: Vec<String> = options
        .into_iter()
        .filter_map(|(option, value)| Some(format!("{option} = {}", value?)))
        .collect();
    format!("({})", options.join(", "))
}

fn drop_step(o: &CustomType) -> MigrationStep {
    MigrationStep::Type(TypeOperation::Drop {
        schema: o.schema.clone(),
        name: o.name.clone(),
    })
}

/// Diff a single custom type's structure.
pub fn diff(old: Option<&CustomType>, new: Option<&CustomType>) -> Vec<MigrationStep> {
    match (old, new) {
        (None, Some(n)) => vec![create_step(n)],
        (Some(o), None) => vec![drop_step(o)],
        (Some(o), Some(n)) => {
            // A change of kind or to a range requires drop + recreate.
            if o.kind != n.kind {
                return vec![drop_step(o), create_step(n)];
            }

            match n.kind {
                TypeKind::Enum => {
                    let old_values: Vec<&String> = o.enum_values.iter().map(|v| &v.name).collect();
                    let new_values: Vec<&String> = n.enum_values.iter().map(|v| &v.name).collect();

                    if old_values == new_values {
                        // Only comments could have changed — handled centrally.
                        Vec::new()
                    } else if old_values.iter().all(|v| new_values.contains(v)) {
                        // Only added values: emit one ALTER TYPE ADD VALUE per new value
                        // (PostgreSQL can't add several in one statement).
                        let added_values: Vec<String> = n
                            .enum_values
                            .iter()
                            .filter(|v| !old_values.contains(&&v.name))
                            .map(|v| v.name.clone())
                            .collect();

                        if added_values.is_empty() {
                            // No new values, but order changed: requires drop + recreate.
                            return vec![drop_step(o), create_step(n)];
                        }

                        // Add the first new value after the last existing one — the
                        // labels are carried in label order — and each subsequent
                        // value after the previous new one.
                        added_values
                            .iter()
                            .enumerate()
                            .map(|(i, value)| {
                                let after = match i {
                                    0 => old_values.last().map(|v| v.to_string()),
                                    _ => Some(added_values[i - 1].clone()),
                                };
                                MigrationStep::Type(TypeOperation::AddValue {
                                    schema: n.schema.clone(),
                                    name: n.name.clone(),
                                    value: value.clone(),
                                    after,
                                })
                            })
                            .collect()
                    } else {
                        // Values were removed (or added and removed): drop + recreate.
                        vec![drop_step(o), create_step(n)]
                    }
                }
                TypeKind::Composite => {
                    // Compare attribute structure (name + type + collation); comments
                    // are diffed centrally, so a comment-only change never lands here.
                    // Collation changes take the drop/recreate path: ALTER TYPE ...
                    // ALTER ATTRIBUTE ... TYPE resets the collation to the type's
                    // default unless COLLATE is restated, so recreating is the
                    // simplest correct move for this rare change.
                    let attr_key = |attr: &'_ crate::catalog::custom_type::CompositeAttribute| {
                        (
                            attr.name.clone(),
                            attr.type_name.clone(),
                            attr.collation.clone(),
                        )
                    };
                    let old_attrs: Vec<_> = o.composite_attributes.iter().map(attr_key).collect();
                    let new_attrs: Vec<_> = n.composite_attributes.iter().map(attr_key).collect();

                    if old_attrs != new_attrs {
                        vec![drop_step(o), create_step(n)]
                    } else {
                        Vec::new()
                    }
                }
                // The same range, or its kind would differ.
                TypeKind::Range(_) => Vec::new(),
            }
        }
        (None, None) => Vec::new(),
    }
}
