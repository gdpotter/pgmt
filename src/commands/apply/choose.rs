//! Deciding which statements of a plan to run.

use super::preview::{count, print_destructive};
use super::{ApplyOutcome, ExecutionMode};
use crate::db::plan_executor::{RenderedSection, retain_statements};
use crate::render::{RenderedSql, Safety};
use anyhow::Result;
use console::style;
use dialoguer::{Confirm, Select};
use std::io;

/// What to do with a plan.
pub enum Choice {
    /// Run these sections of it, which may leave statements out.
    Run(Vec<RenderedSection>),
    /// Run nothing.
    Stop(ApplyOutcome),
    /// Make a new plan, from the schema files and database as they are now.
    Refresh,
}

/// Decide what to do with a plan, asking the user if `mode` calls for it.
pub fn choose(mode: ExecutionMode, plan: &[RenderedSection]) -> Result<Choice> {
    let all_safe = plan.iter().flat_map(|s| &s.statements).all(is_safe);
    Ok(match mode {
        ExecutionMode::DryRun => {
            println!("✅ Dry run completed - no changes applied");
            Choice::Stop(ApplyOutcome::Previewed)
        }
        ExecutionMode::Force => Choice::Run(plan.to_vec()),
        _ if all_safe => Choice::Run(plan.to_vec()),
        ExecutionMode::SafeOnly => safe_only(plan),
        ExecutionMode::RequireApproval => {
            println!("⚠️  Destructive operations detected:");
            print_destructive(plan.iter().flat_map(|s| &s.statements));
            println!("\nRun with --force to apply, or resolve the schema changes.");
            Choice::Stop(ApplyOutcome::DestructiveRequired)
        }
        ExecutionMode::Interactive => return ask(plan).or_else(cancel_if_interrupted),
    })
}

fn is_safe(statement: &RenderedSql) -> bool {
    statement.safety == Safety::Safe
}

/// Leave the destructive statements out, naming them.
fn safe_only(plan: &[RenderedSection]) -> Choice {
    println!("⚠️  Skipping destructive operations:");
    print_destructive(plan.iter().flat_map(|s| &s.statements));
    run_or_skip_all(retain_statements(plan, is_safe))
}

fn run_or_skip_all(chosen: Vec<RenderedSection>) -> Choice {
    if chosen.is_empty() {
        println!("\nℹ️  Nothing else to apply");
        return Choice::Stop(ApplyOutcome::Skipped);
    }
    Choice::Run(chosen)
}

/// Ctrl+C at a prompt fails with an interrupted read. That is the user
/// cancelling, not an error.
fn cancel_if_interrupted(error: anyhow::Error) -> Result<Choice> {
    match error.downcast_ref::<dialoguer::Error>() {
        Some(dialoguer::Error::IO(e)) if e.kind() == io::ErrorKind::Interrupted => {
            Ok(Choice::Stop(ApplyOutcome::Cancelled))
        }
        _ => Err(error),
    }
}

fn cancelled() -> Choice {
    println!("❌ Migration cancelled by user");
    Choice::Stop(ApplyOutcome::Cancelled)
}

/// Ask what to do with a plan that has destructive statements.
fn ask(plan: &[RenderedSection]) -> Result<Choice> {
    loop {
        let selection = Select::new()
            .with_prompt("🤔 How would you like to proceed?")
            .items([
                "Apply all steps",
                "Apply only safe steps",
                "Review destructive steps",
                "Refresh (reload schema and re-analyze)",
                "Cancel",
            ])
            .default(0)
            .interact()?;

        match selection {
            0 => return Ok(Choice::Run(plan.to_vec())),
            1 => return Ok(safe_only(plan)),
            2 => return review(plan),
            3 => {
                println!("🔄 Refresh requested - you can now:");
                println!("   • Manually apply SQL changes to your dev database");
                println!("   • Modify your schema files");
                println!("   • Fix any conflicts or issues");
                println!();

                let ready = Confirm::new()
                    .with_prompt("Ready to refresh and re-analyze? (this will reload schema and recompute differences)")
                    .default(true)
                    .interact()?;
                if ready {
                    return Ok(Choice::Refresh);
                }
            }
            4 => return Ok(cancelled()),
            _ => unreachable!(),
        }
    }
}

/// Ask about each destructive statement. The safe ones run either way.
fn review(plan: &[RenderedSection]) -> Result<Choice> {
    let statements = plan.iter().flat_map(|s| &s.statements);
    let destructive: Vec<&RenderedSql> = statements.filter(|s| !is_safe(s)).collect();
    println!(
        "\n⚠️  Reviewing {}:",
        count(destructive.len(), "destructive operation")
    );

    let mut approvals = Vec::new();
    for (i, statement) in destructive.iter().enumerate() {
        println!(
            "\n⚠️  Destructive step {}/{}: {}",
            i + 1,
            destructive.len(),
            style("─".repeat(40)).dim()
        );
        println!("{}", statement.sql);
        println!("{}", style("─".repeat(60)).dim());

        let selection = Select::new()
            .with_prompt(format!("Action for destructive step {}?", i + 1))
            .items(["Approve", "Skip", "Cancel migration"])
            .default(0)
            .interact()?;
        match selection {
            0 => approvals.push(true),
            1 => approvals.push(false),
            2 => return Ok(cancelled()),
            _ => unreachable!(),
        }
    }

    let mut approvals = approvals.into_iter();
    Ok(run_or_skip_all(retain_statements(plan, |statement| {
        is_safe(statement) || approvals.next().unwrap_or(false)
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;

    fn prompt_error(kind: io::ErrorKind) -> anyhow::Error {
        dialoguer::Error::IO(io::Error::new(kind, "read")).into()
    }

    #[test]
    fn ctrl_c_at_a_prompt_cancels() {
        assert!(matches!(
            cancel_if_interrupted(prompt_error(io::ErrorKind::Interrupted)),
            Ok(Choice::Stop(ApplyOutcome::Cancelled))
        ));
    }

    #[test]
    fn other_errors_stay_errors() {
        assert!(cancel_if_interrupted(prompt_error(io::ErrorKind::UnexpectedEof)).is_err());
        assert!(cancel_if_interrupted(anyhow!("cancelled (interrupted)")).is_err());
    }
}
