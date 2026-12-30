//! Domain diff logic for schema migrations

use crate::catalog::domain::{Domain, DomainCheckConstraint};
use crate::diff::operations::{DomainOperation, MigrationStep};
use crate::render::quote_ident;

/// Build the CREATE DOMAIN definition string
fn build_domain_definition(domain: &Domain) -> String {
    let mut parts = vec![format!("AS {}", domain.base_type)];

    if let Some(default) = &domain.default {
        parts.push(format!("DEFAULT {}", default));
    }

    if domain.not_null {
        parts.push("NOT NULL".to_string());
    }

    if let Some(collation) = &domain.collation {
        parts.push(format!(
            "COLLATE {}.{}",
            quote_ident(&collation.schema),
            quote_ident(&collation.name)
        ));
    }

    let checks = domain.check_constraints.iter();
    for constraint in checks.filter(|check| check.validated) {
        // pg_get_constraintdef returns the full CHECK clause
        parts.push(format!(
            "CONSTRAINT {} {}",
            quote_ident(&constraint.name),
            constraint.expression
        ));
    }

    parts.join(" ")
}

/// `CREATE DOMAIN` doesn't take a constraint that is `NOT VALID`, so those are
/// added to the domain afterwards.
fn create_steps(domain: &Domain) -> Vec<MigrationStep> {
    let create = MigrationStep::Domain(DomainOperation::Create {
        schema: domain.schema.clone(),
        name: domain.name.clone(),
        definition: build_domain_definition(domain),
    });
    let checks = domain.check_constraints.iter();
    let not_valid = checks.filter(|check| !check.validated);
    std::iter::once(create)
        .chain(not_valid.map(|check| add_constraint_step(domain, check)))
        .collect()
}

fn add_constraint_step(domain: &Domain, check: &DomainCheckConstraint) -> MigrationStep {
    MigrationStep::Domain(DomainOperation::AddConstraint {
        schema: domain.schema.clone(),
        name: domain.name.clone(),
        constraint_name: check.name.clone(),
        expression: check.expression.clone(),
    })
}

/// Diff a single domain
pub fn diff(old: Option<&Domain>, new: Option<&Domain>) -> Vec<MigrationStep> {
    match (old, new) {
        // CREATE new domain
        (None, Some(n)) => create_steps(n),

        // DROP removed domain
        (Some(o), None) => {
            vec![MigrationStep::Domain(DomainOperation::Drop {
                schema: o.schema.clone(),
                name: o.name.clone(),
            })]
        }

        // ALTER existing domain
        (Some(o), Some(n)) => {
            let mut steps = Vec::new();

            // Check if base type or collation changed - requires drop/recreate
            if o.base_type != n.base_type || o.collation != n.collation {
                steps.push(MigrationStep::Domain(DomainOperation::Drop {
                    schema: o.schema.clone(),
                    name: o.name.clone(),
                }));
                steps.extend(create_steps(n));

                return steps;
            }

            if o.not_null != n.not_null {
                if n.not_null {
                    steps.push(MigrationStep::Domain(DomainOperation::AlterSetNotNull {
                        schema: n.schema.clone(),
                        name: n.name.clone(),
                    }));
                } else {
                    steps.push(MigrationStep::Domain(DomainOperation::AlterDropNotNull {
                        schema: n.schema.clone(),
                        name: n.name.clone(),
                    }));
                }
            }

            match (&o.default, &n.default) {
                (None, Some(new_default)) => {
                    steps.push(MigrationStep::Domain(DomainOperation::AlterSetDefault {
                        schema: n.schema.clone(),
                        name: n.name.clone(),
                        default: new_default.clone(),
                    }));
                }
                (Some(_), None) => {
                    steps.push(MigrationStep::Domain(DomainOperation::AlterDropDefault {
                        schema: n.schema.clone(),
                        name: n.name.clone(),
                    }));
                }
                (Some(old_default), Some(new_default)) if old_default != new_default => {
                    steps.push(MigrationStep::Domain(DomainOperation::AlterSetDefault {
                        schema: n.schema.clone(),
                        name: n.name.clone(),
                        default: new_default.clone(),
                    }));
                }
                _ => {}
            }

            // Handle CHECK constraint changes
            // Build maps of constraints by name for comparison
            let old_constraints: std::collections::HashMap<&str, &str> = o
                .check_constraints
                .iter()
                .map(|c| (c.name.as_str(), c.expression.as_str()))
                .collect();
            let new_constraints: std::collections::HashMap<&str, &str> = n
                .check_constraints
                .iter()
                .map(|c| (c.name.as_str(), c.expression.as_str()))
                .collect();

            for constraint in &o.check_constraints {
                let name = constraint.name.as_str();
                let old_expr = constraint.expression.as_str();
                match new_constraints.get(name) {
                    None => {
                        // Constraint was removed
                        steps.push(MigrationStep::Domain(DomainOperation::DropConstraint {
                            schema: n.schema.clone(),
                            name: n.name.clone(),
                            constraint_name: name.to_string(),
                        }));
                    }
                    Some(new_expr) if old_expr != *new_expr => {
                        // Constraint expression changed - drop and re-add
                        steps.push(MigrationStep::Domain(DomainOperation::DropConstraint {
                            schema: n.schema.clone(),
                            name: n.name.clone(),
                            constraint_name: name.to_string(),
                        }));
                    }
                    _ => {}
                }
            }

            for constraint in &n.check_constraints {
                let name = constraint.name.as_str();
                match old_constraints.get(name) {
                    None => {
                        // New constraint
                        steps.push(add_constraint_step(n, constraint));
                    }
                    Some(old_expr) if *old_expr != constraint.expression.as_str() => {
                        // Changed constraint - re-add after drop
                        steps.push(add_constraint_step(n, constraint));
                    }
                    _ => {}
                }
            }

            steps
        }

        (None, None) => Vec::new(),
    }
}
