---
title: Contributing
description: How to contribute to pgmt development.
---

## Setup

```bash
git clone https://github.com/gdpotter/pgmt.git
cd pgmt
./scripts/test-setup.sh    # Start PostgreSQL containers
cargo test                  # Run tests
```

**Prerequisites:** Rust 1.98+, Docker

## Code Style

- `cargo fmt` before committing
- `cargo clippy -- -D warnings` - no warnings
- Use `anyhow::Result` for errors
- All SQL queries use sqlx compile-time verification
- Tests required for new features

## Logging Guidelines

Correct logging is critical for UX. The default level is `warn`:

- `println!()`: User-facing output (commands, results, migration plans) — always visible
- `info!()`: Operational details (connection status, success messages) — visible with `--verbose`
- `debug!()`: Implementation details (timing, retries, temp schemas) — visible with `--debug`
- `warn!()`: Potential problems (not expected behaviors like "404 during cleanup")

**Rule of thumb:** Ask "Would this scare a first-time user?" If yes, use `debug!()` not `println!()`.

## Adding Database Object Support

Most of the work is in the type's own files:

1. **Catalog** (`src/catalog/raw/object.rs` and `src/catalog/object.rs`)
   - Raw fetch keeping OIDs, and a converter that resolves names, applies the
     named exclusions, derives dependencies, and attaches comments through the
     OID index
   - Logical struct with name-based identity (no OIDs) and a
     `comment: Option<String>` field
   - Implement `DependsOn`

2. **Diff** (`src/diff/object.rs`)
   - Compare old vs new states and generate CREATE, DROP, and ALTER operations
   - Leave out comments and grants, which are diffed for every type in one place

3. **Operations** (`src/diff/operations/object.rs` and `src/render/object.rs`)
   - Define the operation enum and implement `SqlRenderer`

4. **Tests** (`tests/catalog/` and `tests/migrations/`)

Then add a variant to `DbObjectId` and `MigrationStep`, and a field to
`Catalog`. The compiler points out the rest, each of which is a question about
the new type:

| Where                     | Question                                                   |
| ------------------------- | ---------------------------------------------------------- |
| `src/catalog/id.rs`       | What is it called, and which parts make up its name?       |
| `src/catalog/mod.rs`      | Where is it loaded? Add it to `objects()`                  |
| `src/catalog/object.rs`   | Can parts of it have comments of their own?                |
| `src/config/filter.rs`    | Which schema or table decides whether it is managed?       |
| `src/diff/mod.rs`         | Which function diffs it?                                   |
| `src/diff/grants.rs`      | Does it have privileges, and which does PUBLIC start with? |
| `src/diff/cascade.rs`     | Can it be dropped and created again without losing data?   |
| `src/diff/namespace.rs`   | Which other types can't share a name with it?              |
| `src/schema_generator.rs` | Which file does `pgmt init` write it to?                   |

The tests don't compile either until `tests/helpers/every_kind.rs` has the new
field, and fail until its schema has an object of the new type. The tests that
use that schema then fail for whatever is still missing: its comments, its
privileges, its dependencies, or its branch in `src/catalog/raw/snapshot.rs`.

Look at `src/catalog/raw/trigger.rs` and `src/catalog/triggers.rs` for a pattern
to follow.

## Testing

```rust
// Isolated test database
#[tokio::test]
async fn test_fetch() {
    with_test_db(async |db| {
        db.execute("CREATE TABLE users (id INT)").await;
        let tables = load_converted(&mut *db.conn().await, raw_table::load).await.unwrap();
        assert_eq!(tables.len(), 1);
    }).await;
}

// Migration testing
#[tokio::test]
async fn test_migration() {
    let helper = MigrationTestHelper::new().await;
    helper.run_migration_test(
        &[],  // Both databases
        &[],  // Initial only
        &["CREATE TABLE users (id INT)"],  // Target only
        |steps, _| {
            assert!(!steps.is_empty());
            Ok(())
        }
    ).await;
}
```

## Pull Requests

**Before submitting:**

```bash
cargo test
cargo fmt
cargo clippy -- -D warnings
SQLX_OFFLINE=true cargo build
```

**PR requirements:**

- Clear description of changes
- Tests pass
- No clippy warnings
- sqlx metadata committed (`.sqlx/` files)

## Releasing

Releases are automated with [git-cliff](https://git-cliff.org) for the changelog
and [cargo-release](https://github.com/crate-ci/cargo-release) for the version
bump and tag. Pushing a `vX.Y.Z` tag triggers `.github/workflows/release.yml`,
which builds the binaries and publishes to crates.io and npm — the local steps
deliberately do **not** publish.

**1. Curate the changelog.** `CHANGELOG.md` is user-facing, not a commit dump.
The `## Unreleased` section is maintained by hand; draft entries from recent
commits with:

```bash
git cliff --unreleased   # preview entries since the last tag
```

Move the genuinely user-facing items into `## Unreleased` under **Breaking
Changes / Features / Bug Fixes / Performance**, and drop noise (refactors,
tests, CI, dependency bumps) and fixes to still-unreleased work. Writing
[Conventional Commits](https://www.conventionalcommits.org) keeps the draft
clean — git-cliff groups by type and filters chores automatically.

**2. Cut the release** from a green `main`:

```bash
cargo release minor            # preview: patch | minor | major | X.Y.Z
cargo release minor --execute  # bump Cargo.toml + Cargo.lock, stamp the
                               # changelog, commit, tag vX.Y.Z, and push
```

cargo-release promotes `## Unreleased` into a dated version section, then the
pushed tag drives CI, which extracts that section for the GitHub release notes
and publishes everything.

Version bumps are explicit: `cargo release` does exactly the level you name
(pre-1.0, a feature release is `minor`, e.g. 0.4.x → 0.5.0). Configuration lives
in `cliff.toml` and `release.toml`.

## Reporting Issues

Include: pgmt version, PostgreSQL version, OS, full error messages, steps to reproduce.

## Code Organization

| Directory        | Purpose                   |
| ---------------- | ------------------------- |
| `catalog/`       | PostgreSQL introspection  |
| `diff/`          | Schema comparison         |
| `commands/`      | CLI implementations       |
| `config/`        | Configuration             |
| `schema_loader/` | Multi-file schema loading |
| `render/`        | SQL generation            |
