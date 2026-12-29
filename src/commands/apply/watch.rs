use anyhow::Result;
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{Instant, timeout_at};
use tracing::error;

use super::{Apply, ExecutionMode};
use crate::config::{Config, DevUrl, ShadowDatabase};
use crate::constants::WATCH_DEBOUNCE_DURATION;
use crate::db::schema_executor::RenderedSqlError;

/// Apply the schema files now and again each time one changes, until the
/// process is told to stop.
pub async fn cmd_apply_watch(
    config: &Config,
    root_dir: &Path,
    execution_mode: ExecutionMode,
    dev: &DevUrl,
    shadow: &ShadowDatabase,
) -> Result<()> {
    println!("👁️  Starting pgmt in watch mode...");
    println!("💡 Press Ctrl+C to stop watching");
    let apply = Apply::start(config, root_dir, execution_mode, dev, shadow).await?;

    // Watch before the initial apply, so a save made while it runs is queued
    // rather than missed.
    let schema_dir = root_dir.join(&config.directories.schema);
    // Event paths are absolute and resolved, so changed files are shown
    // relative to the resolved project root. `root_dir` is empty when the
    // config file is in the working directory.
    let project_root = std::env::current_dir()?.join(root_dir).canonicalize()?;
    let (tx, mut rx) = unbounded_channel();
    let mut watcher: RecommendedWatcher = Watcher::new(
        move |result: notify::Result<Event>| match result {
            // Nobody is left to receive it once the watch is over.
            Ok(event) => drop(tx.send(event)),
            Err(e) => error!("File watcher error: {}", e),
        },
        notify::Config::default(),
    )?;
    watcher.watch(&schema_dir, RecursiveMode::Recursive)?;
    println!("\n👁️  Watching for changes in: {}", schema_dir.display());

    println!("\n🚀 Performing initial schema apply...");
    report_failure(apply.run().await);
    while let Some(event) = rx.recv().await {
        let Some(first) = get_changed_sql_file(&event) else {
            continue;
        };
        let changed = collect_changes(first.to_path_buf(), &mut rx, WATCH_DEBOUNCE_DURATION).await;
        println!(
            "\n🔄 Change detected: {}",
            describe_changes(&changed, &project_root)
        );
        report_failure(apply.run().await);
    }
    Ok(())
}

/// Print why an apply failed. It ends with a one-line status, so the file, line
/// and error stay on screen however long the full error runs.
fn report_failure<T>(result: Result<T>) {
    if let Err(e) = result {
        let full = format!("{e:#}");
        let status = status_line(&e);
        if status != full {
            println!("{full}\n");
        }
        println!("❌ {status}");
    }
}

/// An apply failure in one line: where a SQL error happened and what
/// Postgres said, or the first line of any other error.
fn status_line(error: &anyhow::Error) -> String {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<RenderedSqlError>())
        .map(RenderedSqlError::summary)
        .unwrap_or_else(|| {
            format!("{error:#}")
                .lines()
                .next()
                .unwrap_or_default()
                .to_string()
        })
}

/// Wait out a burst of changes, starting from `first`: keep receiving until
/// no SQL file has changed for `quiet`, and return every file that did.
/// Editors emit several events per save, so one save becomes one apply.
/// Events that arrive after the burst stay queued, so a save made while an
/// apply runs triggers the next apply rather than being lost.
async fn collect_changes(
    first: PathBuf,
    rx: &mut UnboundedReceiver<Event>,
    quiet: Duration,
) -> BTreeSet<PathBuf> {
    let mut changed = BTreeSet::from([first]);
    let mut deadline = Instant::now() + quiet;
    // A timeout ends the burst; a closed channel ends it too, and the watch
    // loop sees that on its next receive.
    while let Ok(Some(event)) = timeout_at(deadline, rx.recv()).await {
        if let Some(path) = get_changed_sql_file(&event) {
            changed.insert(path.to_path_buf());
            deadline = Instant::now() + quiet;
        }
    }
    changed
}

/// "schema/a.sql", or "schema/a.sql and 2 more" for a burst across files
fn describe_changes(changed: &BTreeSet<PathBuf>, root_dir: &Path) -> String {
    let first = changed
        .first()
        .map(|path| {
            path.strip_prefix(root_dir)
                .unwrap_or(path)
                .display()
                .to_string()
        })
        .unwrap_or_default();
    match changed.len() {
        0 | 1 => first,
        n => format!("{first} and {} more", n - 1),
    }
}

/// Get the first changed SQL file from an event, if any
fn get_changed_sql_file(event: &Event) -> Option<&Path> {
    // Only care about write events and creation/deletion
    match event.kind {
        EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) => event
            .paths
            .iter()
            .find(|path| path.extension().is_some_and(|ext| ext == "sql"))
            .map(|p| p.as_path()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::schema_executor::{SourceContextStyle, SqlExecutionError};
    use anyhow::anyhow;
    use notify::event::ModifyKind;
    use tokio::time::sleep;

    fn save(path: &str) -> Event {
        Event::new(EventKind::Modify(ModifyKind::Any)).add_path(PathBuf::from(path))
    }

    #[tokio::test]
    async fn a_burst_of_events_is_one_change_set() {
        let (tx, mut rx) = unbounded_channel();
        // An editor's save: several events for the same file, plus a non-SQL file
        tx.send(save("/p/schema/a.sql")).unwrap();
        tx.send(save("/p/schema/a.sql")).unwrap();
        tx.send(save("/p/schema/a.sql.swp")).unwrap();
        tx.send(save("/p/schema/b.sql")).unwrap();

        let changed = collect_changes(
            PathBuf::from("/p/schema/a.sql"),
            &mut rx,
            Duration::from_millis(50),
        )
        .await;

        assert_eq!(
            changed,
            BTreeSet::from([
                PathBuf::from("/p/schema/a.sql"),
                PathBuf::from("/p/schema/b.sql")
            ])
        );
    }

    #[tokio::test]
    async fn a_change_inside_the_quiet_window_extends_it() {
        let (tx, mut rx) = unbounded_channel();
        let sender = tokio::spawn(async move {
            sleep(Duration::from_millis(20)).await;
            tx.send(save("/p/schema/b.sql")).unwrap();
        });

        let changed = collect_changes(
            PathBuf::from("/p/schema/a.sql"),
            &mut rx,
            Duration::from_millis(300),
        )
        .await;
        sender.await.unwrap();

        assert!(changed.contains(Path::new("/p/schema/b.sql")));
    }

    #[tokio::test]
    async fn a_change_after_the_quiet_window_stays_queued() {
        let (tx, mut rx) = unbounded_channel();
        let sender = tokio::spawn(async move {
            sleep(Duration::from_millis(300)).await;
            tx.send(save("/p/schema/b.sql")).unwrap();
        });

        let changed = collect_changes(
            PathBuf::from("/p/schema/a.sql"),
            &mut rx,
            Duration::from_millis(20),
        )
        .await;
        sender.await.unwrap();

        assert_eq!(changed, BTreeSet::from([PathBuf::from("/p/schema/a.sql")]));
        // Not dropped: the watch loop receives it and applies again
        let queued = rx.try_recv().unwrap();
        assert_eq!(
            get_changed_sql_file(&queued),
            Some(Path::new("/p/schema/b.sql"))
        );
    }

    #[test]
    fn describes_a_burst_by_its_first_file() {
        let root = Path::new("/p");
        let one = BTreeSet::from([PathBuf::from("/p/schema/a.sql")]);
        let three = BTreeSet::from([
            PathBuf::from("/p/schema/c.sql"),
            PathBuf::from("/p/schema/a.sql"),
            PathBuf::from("/p/schema/b.sql"),
        ]);

        assert_eq!(describe_changes(&one, root), "schema/a.sql");
        assert_eq!(describe_changes(&three, root), "schema/a.sql and 2 more");
    }

    fn sql_error(source: &str, style: SourceContextStyle) -> anyhow::Error {
        SqlExecutionError {
            source_context: source.to_string(),
            sql_content: "select null::text;".to_string(),
            line_number: Some(5),
            postgres_error: "UNION types jsonb and text cannot be matched".to_string(),
            pg_detail: None,
            pg_hint: None,
            pg_context: None,
            suggestion: None,
            dependencies_info: None,
        }
        .into_rendered(style, 400)
        .into()
    }

    #[test]
    fn status_line_names_the_file_and_line() {
        let error = sql_error("blog/index.sql", SourceContextStyle::File);
        assert_eq!(
            status_line(&error),
            "blog/index.sql:5: UNION types jsonb and text cannot be matched"
        );
        assert_eq!(
            status_line(&error.context("Failed to apply schema")),
            "blog/index.sql:5: UNION types jsonb and text cannot be matched"
        );
    }

    #[test]
    fn status_line_leaves_out_a_line_within_a_step() {
        let error = sql_error("step 3", SourceContextStyle::Step);
        assert_eq!(
            status_line(&error),
            "step 3: UNION types jsonb and text cannot be matched"
        );
    }

    #[test]
    fn status_line_of_a_one_line_error_is_the_error() {
        let error = anyhow!("Missing dependency 'nope.sql' required by 'blog/index.sql'");
        assert_eq!(status_line(&error), format!("{error:#}"));
    }
}
