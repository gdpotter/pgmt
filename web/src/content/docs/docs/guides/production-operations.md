---
title: Production Operations
description: Handling migration failures, recovery, and operational concerns in production.
---

Things go wrong in production. Migrations fail, locks contend, schemas drift. This guide covers what to do when they do.

## When a Migration Fails

If `pgmt migrate apply` fails partway through, what happens next depends on whether you're using [sections](/docs/guides/multi-section-migrations).

### Single-Section Migrations

Single-section migrations run in a transaction by default. If the migration fails, the transaction rolls back and nothing changes. Fix the issue and run `pgmt migrate apply` again.

### Multi-Section Migrations

pgmt tracks section progress. If section 2 of 3 fails, sections that already completed stay completed:

```
✓ Section 1/3: add_column (completed)
✗ Section 2/3: create_index (failed)
⊘ Section 3/3: add_constraint (not started)
```

Run `pgmt migrate apply` again. pgmt skips completed sections and retries from the failure:

```
⊙ Section 1/3: add_column (skipping - already completed)
↻ Section 2/3: create_index (retrying)
```

This is safe because transactional sections roll back on failure - they either fully completed or didn't run. Non-transactional sections (like `CREATE INDEX CONCURRENTLY`) are different - see below.

### Non-Transactional Section Failures

`CREATE INDEX CONCURRENTLY` and similar operations can't run in a transaction. If they fail partway, partial state may be left behind. PostgreSQL marks a failed concurrent index as `INVALID`.

When a non-transactional section fails, pgmt checks for invalid indexes and names them in the error, along with the fix — so the failure output tells you exactly what's stranded. To check by hand:

```sql
-- Check for invalid indexes
SELECT indexname FROM pg_indexes
WHERE indexname = 'idx_users_status'
  AND NOT EXISTS (
    SELECT 1 FROM pg_index WHERE indexrelid = 'idx_users_status'::regclass AND indisvalid
  );
```

Drop the invalid index before retrying:

```sql
DROP INDEX CONCURRENTLY IF EXISTS idx_users_status;
```

Then run `pgmt migrate apply` again. The section will retry from scratch.

**Tip:** Use `retry_attempts` and `on_lock_timeout="retry"` in your section config to handle transient lock contention automatically. See [Multi-Section Migrations](/docs/guides/multi-section-migrations#retry-logic).

## Concurrent Deployments

Two deployers pointed at the same database — overlapping CI runs, a manual apply racing a pipeline — can't step on each other. `migrate apply` and `migrate provision` take a PostgreSQL advisory lock (scoped to the tracking table) for the duration of the run, with `--dry-run` too. The second runner prints a notice and waits:

```
Another pgmt operation is running against this database (advisory lock 4779231646775632092 held); waiting...
```

The lock is held on its own connection and released when the run finishes — including when it fails — so a failed deploy never leaves the lock stuck. No configuration is needed, and projects using different tracking tables in one database don't serialize against each other.

## Checksum Mismatches

pgmt records a checksum per **section**, not per whole file. What happens when you edit a migration depends on whether the section you touched has already completed.

**Editing a section that hasn't completed** (pending or failed) is allowed — this is the normal recovery path. pgmt updates its registration from the current file and re-runs the section on the next `pgmt migrate apply`. Fix the SQL in place and re-apply.

**Editing a section that has already completed** bails, naming the section:

```
section 'add_index' of migration 1734567890 was modified after it was applied.
Expected checksum: a1b2c3d4...
Actual checksum:   e5f6a7b8...

Applied sections are immutable. Create a new migration for further changes. If
the edit was conscious and its effects already match the database, re-stamp the
stored checksum: pgmt migrate resolve --restamp 1734567890/add_index.
```

A completed section represents what actually ran against your database, so pgmt won't silently accept a change to it.

**To fix:**

- If the edit was **accidental**, restore the original file from git.
- If you need to change what a completed section does, create a new migration instead.
- If the edit was **conscious** and the database already matches it (a manual hot-fix, say), accept it with `pgmt migrate resolve --restamp <version>` — see [Repairing Tracking State](#repairing-tracking-state).

## Repairing Tracking State

The normal recovery path is **fix-in-repo**: when a section fails or an unapplied section is wrong, edit it in the migration file and re-run `pgmt migrate apply`. Per-section checksums let pgmt resume from where it stopped — no special command needed. Reach for `pgmt migrate resolve` only when the tracking table itself is out of sync with what actually happened in the database, and fix-in-repo can't express the repair.

`resolve` is a **break-glass tool**. It operates on one section coordinate at a time (`<version>/<section>`), never in bulk, and prints the before/after state so the change is auditable. Because it mutates tracking state, prefer running it as a **manually-triggered CI job** against the target database rather than from a laptop with production access — the same place you run `migrate apply`. It takes the same advisory lock as apply/provision, so it can't race a deploy.

Re-arming a `failed` section to run again needs no special command: fix the section in the migration file and re-run `pgmt migrate apply`. Per-section checksums let pgmt pick up the corrected section and retry from where it stopped. Reach for `resolve` only for the two cases below, where the database and the tracking table have genuinely diverged.

There are two verbs (exactly one required):

### `--mark-completed <version>/<section>`

A section is `failed`/`running`/`pending`, but the database already has its effects — typically because a DBA hot-fixed it by hand. Record it as completed without re-running it. pgmt refuses if the section is already completed or if no row exists (it never invents rows). When the file and section still exist, it also re-stamps the row's checksum/mode/module from the current file so the state stays self-consistent.

```bash
pgmt migrate resolve --mark-completed 1734567890/add_index --target-url "$DATABASE_URL"
```

### `--restamp <version>[/<section>]`

You consciously edited an already-applied section and accept that the change won't re-run — you just need pgmt to stop failing the checksum comparison. Re-stamps the stored checksum(s) from the current file for a completed section (or every completed section of the version if you omit the section). This is the sanctioned path for editing an applied migration; it prints each section's old and new checksum. The file must be present. Checksums are recorded per target, so a conscious edit needs its own `--restamp` in **each** environment that has applied the section — every other target's next deploy bails on the same checksum mismatch until you restamp it there too.

```bash
pgmt migrate resolve --restamp 1734567890 --target-url "$DATABASE_URL"
```

Add `--baseline` to any verb to operate on a baseline row instead of a migration row.

## Migrations Are Append-Only

Once a migration is applied to any environment, treat it as permanent:

- **Don't delete it.** Other environments still need to apply it, and the tracking table expects it to exist.
- **Don't edit a section that's already completed.** Checksum validation catches the modification and blocks future deploys. (A section that hasn't run yet — pending or failed on every target — is still editable; pgmt picks up the change on the next apply.)
- **Don't reorder it.** Version numbers determine execution order.

If you need to undo a change, create a new migration that reverses it. See [Reverting a Change](/docs/guides/migration-workflow#reverting-a-change).

## Checking What's Applied

Before deploying, check the current state:

```bash
# Report on a deployment target directly (the triage tool for incidents)
pgmt migrate status --target-url postgres://prod/myapp

# With no target (flag / PGMT_TARGET_URL / yaml target), it falls back to
# reporting on the dev database
pgmt migrate status
```

To see what a deploy would do, preview it:

```bash
pgmt migrate apply --dry-run --target-url postgres://prod/myapp
```

The preview fails if the deploy would be refused, for example because of a [checksum mismatch](#checksum-mismatches), so it also works as a check in CI before you merge.

`status` is strictly read-only: it takes no lock and never creates or evolves the tracking tables on the reported database, so a stuck deploy stays diagnosable. Precedence for which database it reports on is `--target-url` flag > `PGMT_TARGET_URL` > yaml `databases.target_url` > dev fallback.

Migrations with pending or failed sections are flagged `INCOMPLETE` with the command to resume them (`pgmt migrate apply` for a migration, `pgmt migrate provision` for a half-applied baseline).

On a module project, a `Modules` summary follows the per-migration listing — one line per declared module plus the base — showing whether each is established, how many sections are applied, and the resume command for anything failed:

```
Modules:
  (unmoduled)  established — 4 section(s) applied
  core         established — 6 section(s) applied
  billing      incomplete — 0 applied, 1 pending/failed (resume with `pgmt migrate provision --modules billing`)
  analytics    not established (expected on subset targets)
```

A module declared in config but never established on this target prints as `not established (expected on subset targets)` — normal for subset deployments that don't carry every module.

## Drift Detection

Production databases can drift from expected schema - manual `ALTER TABLE` commands, direct grants, emergency hotfixes. Detect this before it causes problems:

```bash
pgmt migrate diff --target-url postgres://prod/myapp
```

This compares your schema files against what's actually in the database. Any differences show up as drift, including schema changes you haven't deployed there yet.

For automated drift detection in CI, see [CI/CD Integration](/docs/guides/ci-cd#drift-detection).

**If drift is detected:** Decide whether the drift should be kept or reverted. If kept, update your schema files to match and generate a new migration. If reverted, apply the remediation SQL that `pgmt migrate diff --format sql` generates.

## Spinning Up a New Environment

To stand up a new database from the repo — a fresh staging environment, a new region, or recovering after a disaster — use `pgmt migrate provision` rather than `migrate apply`. `apply` only maintains a database that's already established; `provision` applies the latest baseline and then the migrations after it, leaving the database ready for `migrate apply`:

```bash
pgmt migrate provision --target-url postgres://new-env/myapp
pgmt migrate provision --target-url postgres://new-env/myapp --dry-run   # preview first
```

provision expects a fresh database. If the baseline collides with objects already present, the apply fails atomically (Postgres reports `relation "x" already exists`) and nothing is left behind. To bring an _existing_ database under management instead, adopt it with `pgmt init`.
