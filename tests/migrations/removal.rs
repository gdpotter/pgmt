//! Removing anything takes what goes with it along, and nothing else.
//!
//! PostgreSQL works out what that is: for each object and column of a schema
//! that uses everything everywhere, the target is what `DROP ... CASCADE` leaves.

use crate::helpers::every_reference;
use crate::helpers::harness::{TestDatabase, with_test_db};
use crate::helpers::migration::definitions;
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use pgmt::catalog::Catalog;
use pgmt::catalog::target::AttrTarget;
use pgmt::db::plan_executor::{execute_sections, render_sections};
use pgmt::diff::operations::{MigrationStep, OperationKind, SqlRenderer};
use pgmt::diff::{PlannedStep, plan, plan_annotated};
use pgmt::modules::sectionize_unmoduled;
use sqlx::{Connection, PgConnection};
use std::collections::BTreeSet;

/// Where pgmt does more than PostgreSQL has to: a pattern for what the test
/// finds, and why. Each has to match something.
const KNOWN: &[(&str, &str)] = &[
    (
        "removing * recreates *as_attribute.c?",
        "a composite type is recreated when it loses an attribute",
    ),
    (
        "removing collation misc.c_att recreates *misc.comp*",
        "the same, with what uses the type",
    ),
];

/// Every object and every column of a table.
fn removable(catalog: &Catalog) -> Vec<AttrTarget> {
    let objects = catalog.objects().into_iter().map(|o| o.id().into());
    let columns = catalog.tables.iter().flat_map(|table| {
        let columns = table.columns.iter();
        columns.map(|column| AttrTarget::column(table.id(), &column.name))
    });
    let all = objects.chain(columns);
    all.filter(|target: &AttrTarget| target.to_string() != "schema public")
        .collect()
}

/// The statement pgmt drops `target` with, made to take everything along that
/// PostgreSQL would otherwise refuse to drop it for.
fn drop_cascade(target: &AttrTarget, catalog: &Catalog) -> Result<String> {
    let without = catalog.without(&BTreeSet::from([target.clone()]));
    let steps = pgmt::diff::diff_all(catalog, &without);
    let step = steps.iter().find(|step| step.id() == target.object);
    let rendered = step.context("nothing drops it")?.to_sql();
    let drop = rendered[0].sql.trim_end_matches(';');
    Ok(format!("{drop} CASCADE"))
}

/// The steps in the order furthest from the planned one that their dependencies
/// allow. It works unless one is missing, which the planned order can hide by
/// being right anyway.
fn reordered(planned: &[PlannedStep]) -> Vec<&MigrationStep> {
    let mut left: BTreeSet<usize> = (0..planned.len()).collect();
    let mut steps = Vec::new();
    while let Some(next) = left.iter().rev().copied().find(|&i| {
        let mut dependencies = planned[i].deps.iter();
        dependencies.all(|dependency| !left.contains(dependency))
    }) {
        left.remove(&next);
        steps.push(&planned[next].step);
    }
    steps
}

/// Migrate a copy of `db`, which `old` is the catalog of, to what a cascading
/// drop of `target` leaves. Returns what is wrong with the migration.
async fn check(
    target: &AttrTarget,
    old: &Catalog,
    db: &TestDatabase,
    admin: &mut PgConnection,
) -> Result<Vec<String>> {
    let cascaded = db.copy(admin).await;
    cascaded.execute(&drop_cascade(target, old)?).await;
    let new = Catalog::load_unfiltered(cascaded.pool()).await?;
    let expected = definitions(cascaded.pool()).await?;
    cascaded.discard_copy(admin).await;
    ensure!(!removable(&new).contains(target), "CASCADE left it");

    let mut wrong = Vec::new();
    let sections = sectionize_unmoduled(old, &new)?;
    for step in sections.iter().flat_map(|section| &section.steps) {
        if step.operation_kind() == OperationKind::Create {
            wrong.push(format!("recreates {}", step.id()));
        }
    }

    let migrated = db.copy(admin).await;
    match execute_sections(migrated.pool(), &render_sections(&sections), |_| {}).await {
        Err(error) => wrong.push(format!("fails: {error:#}")),
        Ok(()) => {
            let left = plan(&Catalog::load_unfiltered(migrated.pool()).await?, &new)?;
            if !left.is_empty() {
                wrong.push(format!("leaves a difference: {left:?}"));
            }
            if definitions(migrated.pool()).await? != expected {
                wrong.push("PostgreSQL has something else than the target".to_string());
            }
        }
    }
    migrated.discard_copy(admin).await;

    let planned = plan_annotated(old, &new, &mut |_| Ok(None))?;
    let steps = reordered(&planned).into_iter();
    let statements: Vec<String> = steps
        .flat_map(|step| step.to_sql())
        .map(|rendered| rendered.sql)
        .collect();
    let migrated = db.copy(admin).await;
    let result = sqlx::raw_sql(sqlx::AssertSqlSafe(statements.join("\n")))
        .execute(migrated.pool())
        .await;
    if let Err(error) = result {
        let statements = statements.join(" ");
        wrong.push(format!("fails in another order: {error}: {statements}"));
    }
    migrated.discard_copy(admin).await;
    Ok(wrong)
}

/// Removes everything `part` creates, one at a time, and returns what is wrong
/// with each migration.
async fn check_part(extensions: Vec<String>, part: Vec<String>) -> Result<BTreeSet<String>> {
    with_test_db(async |db| {
        for statement in extensions.iter().chain(&part) {
            db.execute(statement).await;
        }
        let old = Catalog::load_unfiltered(db.pool()).await?;
        db.pool().close().await;
        let mut admin = PgConnection::connect(db.base_url()).await?;

        let mut wrong = BTreeSet::new();
        for target in removable(&old) {
            let found = check(&target, &old, db, &mut admin).await;
            let found = found.with_context(|| format!("removing {target}"))?;
            wrong.extend(found.iter().map(|w| format!("removing {target} {w}")));
        }
        Ok(wrong)
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_removing_anything_leaves_what_a_cascading_drop_does() -> Result<()> {
    let version = with_test_db(async |db| db.pg_major_version().await).await;
    let mut parts = every_reference::parts(version);
    let extensions = parts.remove(0);
    let checks = parts
        .into_iter()
        .map(|part| tokio::spawn(check_part(extensions.clone(), part)));
    let mut checks = stream::iter(checks).buffer_unordered(8);
    let mut wrong = BTreeSet::new();
    while let Some(found) = checks.next().await {
        wrong.extend(found??);
    }

    for (pattern, why) in KNOWN {
        let pattern = glob::Pattern::new(pattern)?;
        let before = wrong.len();
        wrong.retain(|w| !pattern.matches(w));
        assert!(wrong.len() < before, "remove {pattern}: {why}");
    }
    let wrong: Vec<String> = wrong.into_iter().collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
