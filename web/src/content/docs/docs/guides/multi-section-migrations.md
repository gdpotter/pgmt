---
title: Multi-Section Migrations
description: Handle complex production migrations with sections for transaction control, retry logic, and progress tracking.
---

Some migrations can't run in a single transaction. `CREATE INDEX CONCURRENTLY` can't be inside a transaction. Large data backfills shouldn't hold locks for minutes. A new enum value can't be used until the transaction that added it commits.

Sections let you handle these in a single migration file instead of splitting across multiple files. `pgmt migrate new` adds these sections itself when a generated migration needs a commit partway through, such as adding an enum value and then using it as a default.

## Why Sections?

**Without sections** - three files for one logical change:

```sql
-- 1734567890_add_status_column.sql
ALTER TABLE users ADD COLUMN status TEXT;

-- 1734567891_create_status_index.sql (separate file for CONCURRENTLY)
CREATE INDEX CONCURRENTLY idx_users_status ON users(status);

-- 1734567892_add_status_constraint.sql
ALTER TABLE users ALTER COLUMN status SET NOT NULL;
```

**With sections** - one file:

```sql
-- 1734567890_add_user_status.sql

-- pgmt:section name="add_column"
ALTER TABLE users ADD COLUMN status TEXT DEFAULT 'active';

-- pgmt:section name="create_index" mode="non-transactional" lock_timeout="2s" retry_attempts="10" retry_delay="5s" on_lock_timeout="retry"
CREATE INDEX CONCURRENTLY idx_users_status ON users(status);

-- pgmt:section name="add_constraint"
ALTER TABLE users ALTER COLUMN status SET NOT NULL;
```

Each section can have its own transaction mode, timeout, and retry logic. Sections execute in order. If one fails, pgmt tracks progress and resumes from where it left off.

## Section Syntax

```sql
-- Single line (common):
-- pgmt:section name="section_name" mode="transactional" timeout="30s"

-- Multi-line (for complex config):
-- pgmt:section name="section_name"
-- pgmt:  mode="transactional"
-- pgmt:  timeout="30s"
-- pgmt:  retry_attempts="10"
-- pgmt:  retry_delay="5s"
```

### Options

| Option            | Default         | Description                                           |
| ----------------- | --------------- | ----------------------------------------------------- |
| `name`            | required        | Section identifier                                    |
| `mode`            | `transactional` | `transactional`, `non-transactional`, or `autocommit` |
| `timeout`         | `600s`          | Max execution time (`statement_timeout`)              |
| `lock_timeout`    | none            | Max time to wait for locks (`lock_timeout`)           |
| `retry_attempts`  | `1`             | Number of attempts                                    |
| `retry_delay`     | `0s`            | Wait between retries                                  |
| `retry_backoff`   | `none`          | `none` or `exponential`                               |
| `on_lock_timeout` | `fail`          | `fail` or `retry`                                     |

Durations: `30s`, `5m`, `2h`, `500ms`, `1m30s`

## Transaction Modes

### `transactional` (default)

Wraps in a transaction. Rolls back on failure.

```sql
-- pgmt:section name="schema_changes" mode="transactional"
ALTER TABLE users ADD COLUMN verified BOOLEAN DEFAULT false;
ALTER TABLE users ADD COLUMN verified_at TIMESTAMP;
```

Use for: schema changes, data modifications that must be atomic.

Cannot use: `CREATE INDEX CONCURRENTLY`, or a new enum value added earlier in the same section

### `non-transactional`

No transaction wrapper. Required for concurrent operations.

```sql
-- pgmt:section name="concurrent_index" mode="non-transactional" retry_attempts="10" retry_delay="5s"
CREATE INDEX CONCURRENTLY idx_users_email ON users(email);
```

Use for: `CREATE INDEX CONCURRENTLY`, long-running operations.

Put each `CONCURRENTLY` statement in a section of its own. PostgreSQL runs statements that are sent together in one transaction, so a second statement in the section makes it fail with "cannot run inside a transaction block".

:::caution
A failed `CREATE INDEX CONCURRENTLY` can leave an **invalid index** behind, and creating it again then fails with "relation already exists". pgmt checks for one when a section fails and names it in the error. To recover, run `DROP INDEX CONCURRENTLY IF EXISTS <index_name>;` on that database and apply again, or add the `DROP` to the migration as a new `non-transactional` section before the failed one.
:::

### `autocommit`

Runs one statement, which commits on its own. Put each statement in a section of its own; a section with several fails.

```sql
-- pgmt:section name="backfill" mode="autocommit" timeout="30m"
UPDATE users SET status = 'active' WHERE status IS NULL;
```

Use for: large updates, operations where you don't need transactional atomicity.

## Retry Logic

Concurrent operations often fail due to lock contention. Add retry logic:

```sql
-- pgmt:section name="create_index"
-- pgmt:  mode="non-transactional"
-- pgmt:  lock_timeout="2s"
-- pgmt:  retry_attempts="10"
-- pgmt:  retry_delay="5s"
-- pgmt:  on_lock_timeout="retry"
CREATE INDEX CONCURRENTLY idx_users_status ON users(status);
```

Execution: Try with 2s lock timeout → if lock timeout, wait 5s → retry up to 10 times.

:::tip
`lock_timeout` controls how long to wait for a lock before giving up (PostgreSQL `lock_timeout`). This is different from `timeout` which controls total execution time (PostgreSQL `statement_timeout`). For lock-sensitive operations, use `lock_timeout` with `on_lock_timeout="retry"`.
:::

### Exponential Backoff

Increase delay between retries:

```sql
-- pgmt:  retry_delay="2s"
-- pgmt:  retry_backoff="exponential"
```

Delays: 2s → 4s → 8s → 16s → ...

## Progress and Resume

pgmt tracks section completion. If a migration fails partway:

```
✓ Section 1/3: add_column (completed)
✓ Section 2/3: backfill (completed)
✗ Section 3/3: create_index (failed after 10 attempts)
```

Run `pgmt migrate apply` again - it skips completed sections and retries from the failure:

```
⊙ Section 1/3: add_column (skipping - already completed)
⊙ Section 2/3: backfill (skipping - already completed)
↻ Section 3/3: create_index (retrying)
```

Check status — `pgmt migrate status` flags any migration with pending or failed sections as `INCOMPLETE`, with the count and the command to resume it:

```bash
pgmt migrate status --target-url "$DATABASE_URL"
```

## Common Patterns

### Zero-Downtime Column Addition

```sql
-- pgmt:section name="add_nullable_column" timeout="5s"
ALTER TABLE orders ADD COLUMN priority TEXT;

-- pgmt:section name="backfill" mode="autocommit" timeout="30m"
UPDATE orders SET priority = CASE
    WHEN total > 1000 THEN 'high'
    WHEN total > 100 THEN 'medium'
    ELSE 'low'
END WHERE priority IS NULL;

-- pgmt:section name="drop_old_index" mode="non-transactional" lock_timeout="2s" retry_attempts="15" retry_delay="10s" on_lock_timeout="retry"
DROP INDEX CONCURRENTLY IF EXISTS idx_orders_priority;

-- pgmt:section name="create_index" mode="non-transactional" lock_timeout="2s" retry_attempts="15" retry_delay="10s" on_lock_timeout="retry"
CREATE INDEX CONCURRENTLY idx_orders_priority ON orders(priority);

-- pgmt:section name="add_constraint" timeout="10s"
ALTER TABLE orders ALTER COLUMN priority SET NOT NULL;
```

Why: Add nullable first (fast), backfill data, create index without blocking writes, then add NOT NULL.

### Enum Value Addition

`ALTER TYPE ... ADD VALUE` runs in a transaction, but the new value can't be used until that transaction commits ("unsafe use of new value"). Anything that uses it goes in a later section:

```sql
-- pgmt:section name="add_enum_value" lock_timeout="2s" retry_attempts="5" retry_delay="3s" on_lock_timeout="retry"
ALTER TYPE user_role ADD VALUE 'moderator';

-- pgmt:section name="update_users" timeout="5m"
UPDATE users SET role = 'moderator' WHERE is_moderator = true;
```

`pgmt migrate new` splits generated migrations this way on its own.

## Validation

`pgmt migrate validate` reconstructs the schema from your migration chain and checks it against your schema files. It parses every section header along the way, so a malformed header or an invalid section option surfaces here:

```bash
pgmt migrate validate
```

To see which sections are still outstanding on a target before you deploy, use `pgmt migrate status` (it flags migrations with pending or failed sections). To check whether the target has drifted from what the migrations describe, use `pgmt migrate diff`.

## Troubleshooting

**Lock timeout after all retries:**

- Increase `retry_attempts` or `timeout`
- Add `retry_backoff="exponential"`
- Run during low-traffic window

**Section partially completed:**

- pgmt tracks progress - just run `migrate apply` again; it skips completed sections and re-runs from the first that isn't done
- A failed section re-runs automatically on the next apply. If the section's SQL was wrong, fix it in the migration file first — pgmt picks up the corrected section (its checksum only locks once the section completes)

**"relation already exists" on retry of `CREATE INDEX CONCURRENTLY`:**

- A failed `CREATE INDEX CONCURRENTLY` leaves an invalid index behind
- Run `DROP INDEX CONCURRENTLY IF EXISTS <index_name>;` on that database, then `migrate apply` again
- Or add the `DROP` to the migration as a new `non-transactional` section before the failed one, and apply again

**"Cannot use CONCURRENTLY in transaction":**

- Change `mode="transactional"` to `mode="non-transactional"`

## Sections in Baselines

Baseline files support the same section headers and execute section-by-section with the same modes — so a baseline containing `CREATE INDEX CONCURRENTLY` works (it gets its own `non-transactional` section instead of failing inside one big transaction). A baseline without headers runs as a single transactional section.

Projects using [modules](/docs/guides/modules) get sectioned files automatically: generated migrations and baselines are partitioned into module-tagged sections (`-- pgmt:section name="billing" module="billing"`).

## Best Practices

- Use descriptive section names (`add_priority_column` not `section1`)
- Always add retry logic for `CONCURRENTLY` operations
- Set short timeouts with many retries for lock-sensitive operations
- Use `autocommit` mode for large data updates
- Test multi-section migrations in staging with production-like data
