//! What `pgmt apply` prints about a plan before running it.

use crate::db::plan_executor::RenderedSection;
use crate::diff::operations::MigrationStep;
use crate::render::{RenderedSql, Safety};
use console::style;

/// "1 change", "2 changes"
pub fn count(n: usize, noun: &str) -> String {
    format!("{n} {noun}{}", if n == 1 { "" } else { "s" })
}

/// Print a plan: a line per step, or its statements when debugging.
pub fn print_plan(steps: &[&MigrationStep], sections: &[RenderedSection]) {
    let destructive = steps.iter().filter(|s| s.has_destructive_sql()).count();
    let changes = count(steps.len(), "change");
    if destructive > 0 {
        let safe = steps.len() - destructive;
        println!("\n📋 {changes} ({safe} safe, {destructive} destructive)");
    } else {
        println!("\n📋 {changes}");
    }

    if tracing::enabled!(tracing::Level::DEBUG) {
        print_statements(sections.iter().flat_map(|s| &s.statements));
    } else {
        print_steps(steps);
    }
    println!();
}

/// One line per step, with the grants collapsed into one.
fn print_steps(steps: &[&MigrationStep]) {
    let (grants, others): (Vec<&MigrationStep>, Vec<_>) = steps.iter().partition(|s| s.is_grant());
    for step in others {
        let icon = if step.has_destructive_sql() {
            "⚠"
        } else {
            "✓"
        };
        println!("  {icon} {}", step.summary());
    }
    if !grants.is_empty() {
        println!("  + {}", count(grants.len(), "grant change"));
    }
}

fn print_statements<'a>(statements: impl Iterator<Item = &'a RenderedSql>) {
    for (i, statement) in statements.enumerate() {
        let (icon, label) = match statement.safety {
            Safety::Safe => ("✅", style("SAFE").green()),
            Safety::Destructive => ("⚠️", style("DESTRUCTIVE").red()),
        };
        println!(
            "\n{icon} Statement {}: {label} {}",
            i + 1,
            style("─".repeat(50)).dim()
        );
        println!("{}", style(&statement.sql).dim());
    }
}

/// Print the first line of each destructive statement.
pub fn print_destructive<'a>(statements: impl IntoIterator<Item = &'a RenderedSql>) {
    let statements = statements.into_iter();
    for statement in statements.filter(|s| s.safety == Safety::Destructive) {
        println!("   • {}", statement.sql.lines().next().unwrap_or(""));
    }
}
