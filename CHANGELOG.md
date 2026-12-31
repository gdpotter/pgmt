# Changelog

All notable, user-facing changes to pgmt are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Added

- Materialized views. pgmt creates, changes, and drops them with their indexes, storage parameters, privileges, and comments. A changed query recreates the view, which runs the query during the migration; to do that in a section of its own, edit the migration to create the view `WITH NO DATA` and add a `REFRESH`. `pgmt migrate validate` fails if the `REFRESH` is missing, unless the schema file says `WITH NO DATA` too. **If you create materialized views outside your schema files, add them there or exclude them under `objects.exclude`**, or the next migration will drop them. See [Materialized Views](https://pgmt.dev/docs/reference/supported-features#materialized-views).
- Partitioned tables. pgmt creates, changes, and drops them and their partitions. Changing which values a partition holds detaches it and attaches it again, so it keeps its rows. Changing how a table is partitioned stops with an error, because that would mean recreating the table. **If you create partitioned tables or partitions outside your schema files, add them there or exclude them under `objects.exclude`**, or the next migration will drop them. If something else, such as `pg_partman`, creates the partitions in production, list the tables under the new setting `objects.allow_extra_partitions`. See [Partitioned Tables](https://pgmt.dev/docs/reference/supported-features#partitioned-tables).

### Changed

- pgmt now tells you when your schema files create something it doesn't support, such as a foreign table, an event trigger, or a publication. These were left out silently. It warns if nothing else needs the object, and stops if an object it manages does, such as a view on a foreign table. To manage such objects yourself, exclude their tables or schemas under `objects.exclude`. `pgmt init` lists what it can't import.
- pgmt now warns when your schema files set something it doesn't support on an object it does, such as `REPLICA IDENTITY`, `INHERITS`, or a column's `STORAGE`. It created the object without the setting, and `pgmt diff` reported no difference. The same goes for privileges it doesn't manage: a `GRANT` or `REVOKE` on something an extension created, such as `REVOKE EXECUTE ON FUNCTION dblink(text) FROM PUBLIC`, a `GRANT` or `REVOKE` on the `public` schema, and a `REVOKE` from an object's owner. This needs Postgres 14 or later in the shadow database.
- `pgmt migrate apply --dry-run` and `pgmt migrate provision --dry-run` now fail when the real command would refuse to run, with the same error. They used to report success even if an applied migration had been edited since, so a CI job that runs one can start failing. They also no longer create or upgrade pgmt's tracking tables in the target, and `provision --dry-run` lists the sections it would run. SQL that fails when it runs is still only found by the real command.
- `pgmt migrate new` and `pgmt migrate update` now name the statements in the migration that can lose data, such as a `DROP TABLE`. Only `apply` and `diff` pointed them out before.
- Generated migrations follow the order of your schema files wherever no dependency decides, so a new migration can list its statements in another order than before.
- Generated migrations leave out what Postgres does by itself. Dropping an object no longer revokes its privileges first, and dropping a table or view no longer drops its constraints, indexes, triggers, and policies one by one, unless something has to happen in between. Changing the type of a column no longer drops and creates its foreign key, unless the referenced column changes too.
- Dropping a primary key no longer counts as destructive, the same as any other constraint: it removes no data.

### Bug Fixes

- A function that calls another is now created after it, if your schema files create them in that order ([#7](https://github.com/gdpotter/pgmt/issues/7)). Postgres doesn't record which functions a function's body calls, so pgmt went by name, and the migration could fail with `function ... does not exist`.
- A primary key can now be changed or renamed while a foreign key references it or a view groups by it. The migration failed with `cannot drop constraint ... because other objects depend on it`. It now drops the foreign keys and views first and creates them again afterwards.
- A `serial` column can now be dropped, and so can a table whose sequence another table's default uses. The migration tried to drop the sequence again after it had gone with the column, and failed with `sequence ... does not exist`.
- Adding or dropping an attribute of a composite type now works while a table column uses the type. The migration tried to drop and create the type, which Postgres rejected with `cannot drop type ... because other objects depend on it`. It now uses `ALTER TYPE ... ADD ATTRIBUTE` and `DROP ATTRIBUTE`. Dropping one counts as destructive. Changing an attribute's type or the order still recreates the type.
- Removing a default from a function's parameter now works. The migration used `CREATE OR REPLACE FUNCTION`, which failed with `cannot remove parameter defaults from existing function`. It now drops and creates the function and what uses it.
- Aggregates over whole rows, such as `my_count(*)`, and ones with an `ORDER BY` between their arguments now work. pgmt wrote `my_count()` when creating, dropping, or commenting on the first kind, and left the `ORDER BY` in the `GRANT` for the second, which are both syntax errors.
- Changing a column to a type that Postgres doesn't convert to by itself, such as `text` to an enum or to `integer`, now works. The migration adds the `USING status::order_status` cast that Postgres asks for, and drops the column's default first and sets it again afterwards. A change from one enum to another goes through `text`, so values keep their labels. A value that doesn't fit the new type still stops the migration, such as a string that is too long or a label the enum doesn't have, but a number with too many decimals is rounded. To convert the values some other way, edit the `USING`.
- A column that is an array of an enum or another type of yours no longer loses its `[]` when the table was made with `CREATE TABLE AS`. Postgres records no number of dimensions for it there, and pgmt took the column for a single value.
- Changing the type of a column that a generated column reads now works, and so does a change to a function it calls that recreates the function. Postgres rejected both. The migration drops the generated column and adds it again, so Postgres computes its values again. This counts as destructive.
- Changing the expression of a generated column no longer loses the column's privileges and comment.
- `migrate new` now asks you to move a generated column to the end of the table in your schema file when the migration drops it and adds it again, since that is where Postgres puts it. The order was only checked by `migrate validate`, which failed once the migration existed.
- A value added to an enum now goes where your schema file has it. pgmt put it after all the existing ones, so `apply` reported a difference and the next migration tried to drop and create the type.
- A domain with a `CHECK` that is `NOT VALID` can now be created. The migration put `NOT VALID` in `CREATE DOMAIN`, which is a syntax error. It now adds that constraint with `ALTER DOMAIN`.
- A column can now be dropped together with a generated column that reads it. The migration could drop them in the wrong order and fail with `cannot drop column ... because other objects depend on it`.
- Objects that a migration drops and creates again keep what is attached to them. Views lost their `INSTEAD OF` triggers, and primary keys, triggers, and policies lost their comments.
- `pgmt init` on an existing project now follows the shadow settings in its `pgmt.yaml`. With `reset: branch`, it dropped schemas in the shadow database itself, which that setting promises never to write to. With `reset: clean`, it dropped schemas listed under `objects.exclude`.
- After a full `pgmt apply`, pgmt now names anything in the dev database that still differs from your schema files. It only compared the number of tables, views, and functions, so it missed other differences, and `--safe-only` warned about a `Table count mismatch` for changes it had skipped on purpose.
- `pgmt apply --watch` now keeps other applies out for as long as it runs, not just for the first ten minutes. An apply that was killed no longer blocks the next one.
- `pgmt migrate validate --format json` now names every object that differs. Only tables, views, functions, and indexes had a name; the others were all `unknown`.
- `pgmt migrate validate --format json` now prints only JSON on stdout, so it can be piped to `jq`. In every command, messages about replaying migrations and waiting for Docker go to stderr, and `--quiet` leaves out the replay ones.
- `retry_attempts`, `retry_delay`, `retry_backoff`, and `on_lock_timeout` now work in every section. They were ignored outside `non-transactional` sections, so an ordinary section with `on_lock_timeout="retry"` failed at the first lock timeout.
- A section that fails when its transaction commits, as it can with a deferred constraint, is now recorded as failed. It stayed marked as running.
- pgmt no longer leaves a shadow container running when it is interrupted, or fails, while the container starts. If the container stops right away, pgmt now shows its logs instead of `no 5432/tcp port mapping`.

## 0.6.8 - 2026-12-28

### Removed

- Options that never did anything: `migration.default_mode`, `schema.validate_file_dependencies`, the top-level `docker:` block, `databases.shadow.docker.volumes`, `databases.shadow.docker.network`, and `pgmt migrate validate --ignore-migrations`. A `pgmt.yaml` that still has one of the settings keeps working; the flag is now an error.

### Bug Fixes

- `objects.include` and `objects.exclude` now apply to domains, aggregates, operators, casts, and row-level security policies. pgmt treated those as managed whatever schema or table they were on, so a migration could drop them from a schema the project excludes.
- A migration no longer drops and recreates a table, losing its rows, because something one of its columns uses is recreated. This could happen when a function called by a column default changed its return type, or when a collation or type used by a column changed. A default is now dropped before the change and set again after it. When the column's type, collation, or generated expression is what depends on the object, pgmt leaves the table alone and Postgres rejects the migration instead. The exception is a generated column on Postgres 14 and earlier: there, Postgres drops the column along with a function it calls.
- Changing a column's type now recreates everything that blocks the change, and only that. A view built on a function that reads the column was left in place, so the `DROP FUNCTION` failed; a view that only filtered on the column blocked the change itself. Functions and triggers that use the table but don't name the column are no longer dropped and recreated.
- Changing an operator, aggregate, or cast now recreates the views, constraints, indexes, and other objects that use it. Postgres rejected the migration before if anything did. Changing an aggregate also no longer loses its grants.
- Objects are now created and dropped in the right order when an expression uses a collation, operator, sequence, type, aggregate, or extension function. pgmt tracked only some of these in each place an expression can appear (column defaults, generated columns, constraints, indexes, policies, triggers, domains, views, and functions), so a migration could create an object before something it needs, or drop something still in use.
- Dropping a column and updating a view to stop reading it now works in one migration. The column was dropped while the view still used it.
- Dropping a table together with something its row-level security policies use, such as a sequence, now works, as does dropping two tables whose policies read each other. The migration now includes a `DROP POLICY` for each policy on a dropped table.
- Changing a function, type, or other object that a domain's default or `CHECK` uses no longer fails while a table uses the domain. The migration tried to drop and recreate the domain, which Postgres rejected with `cannot drop type ... because other objects depend on it`. It now drops only the default or constraint and adds it again afterwards. Adding a constraint to a domain makes Postgres check the existing rows of every table that uses it.
- Turning a column that has a default into a generated column now works. The migration dropped and re-added the column, then tried to drop its old default, and Postgres rejected that with `column "..." of relation "..." is a generated column`.
- A migration no longer drops and recreates a sequence, losing its position, when the sequence's schema file has a `-- require:` for a file with a function that is recreated.
- pgmt no longer loses the settings below. It created the object without them and ignored a change to them, so `pgmt diff` can now report differences in a database that pgmt migrated before.
  - **Constraints:** `DEFERRABLE` and `INCLUDE` on primary keys, unique and exclusion constraints; `NULLS NOT DISTINCT` on unique constraints; `MATCH FULL`, `ON DELETE SET NULL (column)`, and `NOT VALID` on foreign keys; the operator class, collation, and order of an exclusion constraint's columns; and `WITHOUT OVERLAPS`, `PERIOD`, and `NOT ENFORCED` from Postgres 18. Changing any of these except `NOT VALID` drops the constraint and adds it again.
  - **Indexes:** `NULLS NOT DISTINCT`, and `DESC NULLS LAST`, which became plain `DESC` (nulls first). Changing either drops the index and builds it again.
  - **Views:** `WITH CHECK OPTION`. Without it, an update could write rows that the view leaves out.
  - **Tables:** `UNLOGGED` and storage parameters, such as `fillfactor` and `autovacuum_enabled`, including those for the TOAST table. Changing a table to or from `UNLOGGED` makes Postgres rewrite it.
  - **Identity columns:** the options of the sequence, as in `GENERATED ALWAYS AS IDENTITY (START WITH 1000 INCREMENT BY 10)`.
  - **Triggers:** whether the trigger is disabled, `ENABLE REPLICA`, or `ENABLE ALWAYS`.
- `pgmt apply` now resets storage parameters and enables triggers that were changed by hand in the database, if your schema files don't say the same. To keep such a change, add it to your schema files.
- A constraint that is `NOT VALID` in the database but not in your schema files is now fixed with `VALIDATE CONSTRAINT`. For a `CHECK`, pgmt dropped it and added it again, which locks the table while every row is checked; for a foreign key, it did nothing. A constraint that is already validated stays that way, even if your schema files say `NOT VALID`.
- Virtual generated columns now work. pgmt took one for a column with a default, and its migration failed or made an ordinary column. In Postgres 18, `GENERATED ALWAYS AS (...)` is virtual unless it says `STORED`.
- An extension that is in another schema than your schema files say is now moved, with `ALTER EXTENSION ... SET SCHEMA`. pgmt ignored the difference. Postgres can't move some extensions, such as PostGIS: for one of those, name the schema it is in, as in `CREATE EXTENSION postgis SCHEMA extensions`.
- Turning a nullable column into an identity column now works. The migration added the identity before `NOT NULL`, which Postgres rejects.
- An index that is invalid in the database, which a failed `CREATE INDEX CONCURRENTLY` leaves behind, is now rebuilt with `REINDEX INDEX CONCURRENTLY`. pgmt took it for a working index.
- Changing a sequence's type, `START`, `MINVALUE`, `MAXVALUE`, `INCREMENT`, `CACHE`, or `CYCLE` now generates an `ALTER SEQUENCE`. pgmt ignored the change, and `pgmt diff` reported no difference. Most notably, changing a column from `serial` to `bigserial` left its sequence an `integer`, which stops at 2,147,483,647. `pgmt diff` can now report such a sequence in a database that was migrated before. `CACHE` was also left out when creating a sequence.
- Range types now work. pgmt generated `CREATE TYPE ... AS RANGE ;` without the definition, which is a syntax error, and ignored changes to an existing range. It also treated the constructor functions Postgres creates with a range as functions of yours.
- Names that need quotes are now kept everywhere. The attributes of a composite type, the `CHECK` constraints of a domain, and the schemas, names, and functions of aggregates, operators, and casts were written without quotes. `CREATE TYPE t AS ("MixedCase" text)` created an attribute called `mixedcase`, without an error, and a keyword such as `"user"` was a syntax error. A `serial` column on a table with a dot in its name also failed. pgmt now checks that its generated SQL gives every column, attribute, and constraint the right name, and stops if it doesn't.
- A failed `autocommit` section is recorded as failed. It stayed marked as running.
- The `timeout` and `lock_timeout` of a `non-transactional` or `autocommit` section now take effect. pgmt set them on one database connection and could run the section on another, so a section could run without its timeouts or with an earlier section's. The default `timeout` of 10 minutes applies to these sections too, so give a long `CREATE INDEX CONCURRENTLY` or backfill a higher one.
- When a `non-transactional` or `autocommit` section fails because it holds several statements, the error now says to put each in a section of its own. The advice for an invalid index left by `CREATE INDEX CONCURRENTLY`, and the examples in the docs, put a `DROP INDEX CONCURRENTLY` in the same section, which Postgres rejects.
- Choosing "Refresh" at the `pgmt apply` prompt more than once could go back to the first plan, and apply it. Every refresh now makes a new plan. With `--watch`, "Refresh" printed an error and did nothing.
- `pgmt diff` and `pgmt migrate diff` no longer leave their shadow container running when they find differences. The same goes for `pgmt migrate baseline` when validation fails, `pgmt init` when you exit after a failed import, and `pgmt apply` when it stops at a destructive change.
- `pgmt migrate update --backup` without a version now makes the backup. The flag was ignored.
- `pgmt migrate validate --format` rejects a format it doesn't know. A typo such as `jsno` printed the human format.
- `pgmt init` counts every kind of object when it lists the schemas to import. A schema holding only domains, aggregates, or operators was shown as empty and left unselected.
- `pgmt init` writes a grant to the file of the type, domain or view it is on. Grants on types and domains went to separate `types.sql` and `domains.sql` files, and column grants on a view went under `tables/`.

## 0.6.7 - 2026-11-25

### Bug Fixes

- `pgmt migrate validate` accepts migrations whose SQL was written by hand again, and `pgmt diff`, `pgmt apply`, `pgmt validate`, and `pgmt migrate diff` no longer report a change on a database built from hand-written SQL. Since 0.6.6 compares against what Postgres stores for pgmt's own generated SQL ([#21](https://github.com/gdpotter/pgmt/issues/21)), an object created from other SQL could differ only in how Postgres prints it, such as a `CHECK (status IN (...))` on a `varchar` column without a cast on each element, or a later `UNION` arm without a column alias. Those objects were reported as changed, and `pgmt migrate new` generated a migration to replace them, dropping and re-adding a CHECK constraint (which revalidates the table). When a database or the result of your migrations differs from your schema files, pgmt now also runs its generated SQL for that side on a fresh shadow database and compares the two results, so only real differences are reported. This costs another shadow database run when there are differences, and nothing when there are none.

## 0.6.6 - 2026-11-25

### Bug Fixes

- `pgmt apply --watch` keeps watching when the initial apply fails, so a broken schema file no longer means restarting it by hand until the schema applies ([#24](https://github.com/gdpotter/pgmt/pull/24)). A failed apply now shows the Postgres error behind it ([#22](https://github.com/gdpotter/pgmt/pull/22)): watch mode logged only the outermost message, so a schema file that failed to apply showed a generic list of causes rather than the database error, and nothing at all when `RUST_LOG` filtered pgmt's logs. A save made while the initial apply runs is also no longer missed.
- `pgmt apply --watch` no longer loses a save made while an apply is running. Changes that arrived during an apply were ignored, leaving the dev database behind your schema files with nothing on screen to say so. Watch mode now waits until files stop changing for half a second, applies once, and applies again for anything saved in the meantime. A failed apply also no longer turns one save into several full applies, one per file event the editor emitted.
- `pgmt apply --watch` no longer stops watching when an apply fails with an error that happens to contain "cancelled" or "interrupted", such as a statement comparing against a `'cancelled'` status value. Watch mode now stops only on Ctrl+C.
- A schema file that fails to apply is no longer reported under a generic "Common causes" list and "Troubleshooting tips" ([#25](https://github.com/gdpotter/pgmt/issues/25)). The list was attached to every failure, so an error that named the exact file and line came with suggestions like "Schema directory doesn't exist" and "Circular dependencies", and the tips mostly repeated what Postgres had just said. The error now leads with the file, line, and Postgres message, and a missing `-- require:` file or a dependency cycle is reported in one line. An undefined object still points you at `-- require:` headers, and an object that already exists at a likely duplicate definition, since those say something Postgres can't.
- `pgmt apply`, `pgmt diff`, and `pgmt migrate new` no longer report the same change again after it has been applied ([#21](https://github.com/gdpotter/pgmt/issues/21)). Postgres does not always store a statement the same way when it parses its own output back in: a `CHECK (status IN (...))` on a `varchar` column comes back with its casts moved, and an untyped `NULL` in a later `UNION` arm gains a column alias. pgmt compared targets against your schema files as Postgres first stored them, not against what pgmt's generated SQL produces, so some objects never matched. Every `pgmt apply` and every new migration changed them again: a view replaced, a CHECK or domain constraint dropped and re-added (which revalidates the table), a partial index rebuilt, a policy altered, a trigger recreated. pgmt now runs its own generated SQL on a second fresh shadow database and compares against the result, which makes these commands slower, and generated SQL now writes these expressions the way Postgres stores them. If the generated SQL cannot build your schema from scratch, the command fails and names the statement, instead of the problem going unnoticed until a baseline or a fresh database hits it.
- A foreign key to columns covered by a `UNIQUE` constraint or a unique index, rather than the primary key, no longer breaks building the schema from scratch. The foreign key could be ordered before the key it references and fail with `there is no unique constraint matching given keys`. This broke `pgmt apply` to an empty database, migrations that create both tables, and `pgmt migrate provision` from a baseline.
- An extension created with its comment removed (`COMMENT ON EXTENSION ... IS NULL`) no longer keeps the comment from its control file. `CREATE EXTENSION` attaches that comment and pgmt emitted nothing to clear it. An extension that keeps its default comment no longer gets a redundant `COMMENT ON EXTENSION`.
- An exclusion constraint with a `WHERE` clause (`EXCLUDE USING gist (...) WHERE (...)`) is now generated with the parentheses Postgres requires around its predicate. Without them, the `ADD CONSTRAINT` failed with `syntax error at or near ...`, so `pgmt apply`, migrations, and baselines that created a partial exclusion constraint could not run ([#20](https://github.com/gdpotter/pgmt/pull/20)).
- A migration that adds an enum value and uses it now applies. Postgres refuses to use a new enum value before the transaction that added it commits (`unsafe use of new value`), and `pgmt migrate new` put the `ALTER TYPE ... ADD VALUE` and everything using the value — a column default, a CHECK constraint, a partial index, a view — in the same transaction. It now commits in between, writing the migration as `-- pgmt:section` blocks when it has to.
- Changing a column's default from one value to another now generates `ALTER COLUMN ... SET DEFAULT`. pgmt only noticed a default being added or removed, so `pgmt apply` and new migrations left a changed default at its old value.
- Enum labels containing a single quote are now escaped in generated `CREATE TYPE` and `ALTER TYPE ... ADD VALUE` statements, which failed with a syntax error before.
- The `schema.verbose_file_processing` setting is removed. It was documented as printing per-file progress while loading schema files, but it never did anything; `--verbose` already reports that progress. A `pgmt.yaml` that still sets it loads as before.

### Features

- `pgmt apply --watch` ends each failed apply with a one-line status naming the file, line, and Postgres error, such as `blog/index.sql:5: UNION types jsonb and text cannot be matched`, so the cause stays visible when the full error is taller than your terminal ([#25](https://github.com/gdpotter/pgmt/issues/25)). Changed files are now shown relative to the project instead of as absolute paths.

### Performance

- `pgmt apply` sends its changes to the database 500 statements per round trip instead of one at a time, and runs each section of the plan as one transaction. Applying a 1,000-table schema to an empty database spent about 9.5 seconds sending statements and now spends under 3, and the saving is larger against a remote database, where each round trip costs more. A failed `pgmt apply` now rolls back the section it was running instead of leaving every statement before the failure applied, and the error still names the statement that failed.
- Postgres no longer JIT-compiles the queries pgmt uses to read a database's schema. On a large schema they cost enough to trigger JIT, and compiling them took about 40% of each read; `pgmt apply` reads three per run. A no-op `pgmt apply` of a 1,000-table schema went from about 8.4 to 7.2 seconds.
- `pgmt apply`, `pgmt diff`, and `pgmt migrate diff` read the dev or target database while the schema files are applied to the shadow database, instead of waiting for them to finish.

## 0.6.5 - 2026-09-22

### Bug Fixes

- Baselines written by `pgmt migrate new --create-baseline` and `pgmt migrate update` no longer re-create the objects a shadow database image provides. On an image that ships extensions or platform schemas (PostGIS, Supabase), those were written into every baseline — while the migration generated by the same command correctly left them out — so provisioning a fresh target built from that image collided with objects already installed, and since a baseline applies atomically, the whole file rolled back. Substrate in a schema your `objects` config excludes was already filtered out, so this changes the generated baseline only where an image installs into a managed schema, PostGIS in `public` being the usual case.
- `pgmt migrate update --dry-run` no longer writes the files it claims to be previewing. Without `--migration-version` the flag did nothing beyond printing a banner, so a preview rewrote the migration and regenerated its paired baseline; with a version it spared the migration file but still regenerated the baseline, and both finished by reporting "No changes were made." A dry run now leaves the migration, the baseline, and `--backup`'s `.sql.bak` untouched, and reports the paths it would have written.
- `pgmt migrate baseline --dry-run` now previews instead of running when it is combined with `--keep-migrations`. The preview only ran when `--keep-migrations` was absent, so passing the two flags together skipped it and wrote the baseline for real.
- A failed `pgmt migrate new`, `pgmt migrate update`, or `pgmt migrate baseline` no longer leaves its ephemeral shadow branch database behind. The branch was reclaimed only when the phase succeeded, so a run that ended in an error — a schema file that fails to apply, a baseline that fails validation — leaked one database per attempt.
- `pgmt init --defaults` is now fully non-interactive. Re-running it in an initialized project updates the existing `pgmt.yaml` instead of reaching a prompt, which failed with `IO error: not a terminal` from a script or CI. Without `--defaults`, an existing `pgmt.yaml` with no terminal attached now fails with a message naming `--defaults` and `--fresh`.
- The `pgmt init` success banner no longer claims the schema directory contains "modular files" when nothing was imported. A `--defaults` or `--no-import` run leaves the directory empty, and the banner now says so and how to import.

### Features

- `pgmt migrate new --empty` writes a stub migration to fill in by hand, for SQL a schema diff cannot produce (data backfills, `CREATE INDEX CONCURRENTLY`). It skips the diff entirely, so it needs no shadow database and leaves pending schema changes for the next ordinary `migrate new`.
- A section with no SQL now applies as a no-op instead of failing validation. Empty sections were rejected at apply time, so an unfilled migration broke a deploy rather than a local run — and any comment in the file defeated the check anyway.
- `pgmt migrate apply --dry-run` previews the pending migrations, the sections each would run, and the module sections it would skip, without touching the target — matching `migrate provision --dry-run`. The first-contact and partial-baseline guards still run, so a preview surfaces the same refusals a real apply would.

## 0.6.4 - 2026-08-27

### Bug Fixes

- Log records now go to stderr instead of stdout. `pgmt migrate diff --format json > drift.json` and `--format sql | psql` could be corrupted by a log line interleaved into the payload. The line that usually did it was a slow-statement warning, which fires only when a statement is slow — so the failure appeared under CI load and never in development.
- `pgmt migrate diff --format json` names the changed object in three stable fields — `kind`, `schema`, `name` — plus a readable `object`, instead of a single `type` field carrying Rust's internal `Debug` rendering (`Table { schema: "public", name: "partners" }`). `pgmt diff --format detailed` shows the readable form too.
- `pgmt migrate diff` no longer reports pgmt's own `{tracking_table}_modules` table as drift. `migrate apply` creates it on every target, module project or not, and only the `_sections` companion was being filtered out.
- `--output-sql` writes the file whatever `--format` selects. It previously did nothing unless `--format sql` was also given, so `--format json --output-sql fix.sql` silently produced no file. Its confirmation message moved to stderr so it cannot corrupt the chosen format's output.
- Generated migrations no longer emit SQL statements without a trailing semicolon. `DROP TRIGGER`, `DROP CAST`, `DROP AGGREGATE`, `DROP OPERATOR`, and `CREATE TYPE ... AS RANGE` ran into the statement that followed them, so any migration containing one failed to parse. Modifying a trigger, cast, or operator was affected as well as dropping it, since those are rendered as a drop followed by a create. `pgmt diff --format sql` also stops doubling the semicolon on statements that already had one.

### Performance

- Loading the catalog no longer renders definitions for routines an extension owns. `pg_get_functiondef` and its siblings were called for every function in the database and the result discarded for anything pgmt does not manage; on a database carrying a large extension (PostGIS alone declares over a thousand routines) that dominated the load. Measured at roughly 4x faster on a database with 2,000 extension-owned functions.

## 0.6.3 - 2026-08-10

### Features

- Support custom collations (`CREATE COLLATION` with libc, ICU, and PG17+ builtin providers, including `deterministic` and ICU `rules`): create, drop, and comment, with dependency ordering and cascades across the domains, table columns, composite type attributes, indexes, and views that use them. Previously `pgmt apply` silently ignored collations — a schema with `CREATE COLLATION` and a dependent object failed on the target — and column `COLLATE` clauses were dropped from generated SQL ([#15](https://github.com/gdpotter/pgmt/issues/15))

### Bug Fixes

- `--verbose` now reports progress while the schema is applied to the shadow database. That phase is the longest part of a run on a large schema and previously logged nothing above debug, so `--verbose` went silent for as long as it took and offered no way to tell a slow run from a hung one. Starting or pulling the shadow container, and verifying the final state, are likewise reported now.

### Performance

- `pgmt migrate apply` no longer queries the target once per migration file. It read the section-tracking table twice and derived the re-anchor cursor twice for every migration it walked, so a no-op deploy against a remote database cost four round trips per migration — roughly 45 seconds for a project with a hundred migrations. Those reads are now a single up-front query, and the cursor is derived only when a committed re-anchor actually needs it.
- Database connections no longer ping the server before every statement (sqlx's `test_before_acquire` default), which was doubling the round-trip cost of every query pgmt issues against a remote target.
- Applying schema files to the shadow database no longer re-reads the whole catalog after every file. Working out which file created which object — what `-- require:` dependencies are expanded from — cost a full catalog scan per file, over a catalog that grew as the run progressed, so it dominated every `pgmt apply` on a large schema and grew quadratically with it. Each file is now bracketed by a boundary that costs a handful of index lookups, and the catalog is read once at the end.
- Reading indexes from the catalog no longer scans `pg_constraint` once per index. Naming the constraint an index backs was a correlated subquery on a column `pg_constraint` has no index for, so the scan repeated for every index in the database — quadratic on a schema with many of them, and paid twice per `pgmt apply`.
- Scoping a catalog to the managed universe no longer scans the object lists once per dependency entry. On a large schema this pruning ran for tens of seconds of pure CPU — around a quarter of the total time of `pgmt apply`, with no query to attribute it to.

## 0.6.2 - 2026-07-31

### Bug Fixes

- A CHECK constraint, a domain CHECK constraint, a domain `DEFAULT`, and a trigger's `WHEN` condition now depend on the functions and operators their expressions call, so migrations create those first. A domain whose CHECK calls a function was created before the function existed and the migration failed with `function ... does not exist`.

## 0.6.1 - 2026-07-29

### Features

- Podman is now supported as a container runtime for shadow databases — its rootless and rootful Docker-compatible sockets are probed automatically, after the standard Docker socket so Docker wins when both are present.

### Bug Fixes

- When no container runtime can be reached, pgmt now explains that the runtime is needed to provision the shadow database (separate from your dev database), gives per-runtime guidance, and points at the `shadow.url` fallback.
- RLS policies defined in a module's schema file are now attributed to that module. They were previously attributed to no file at all, landing in the unmoduled base, where the policy's mandatory reference to its module's table was reported as a "base cannot depend on a module" error.
- Privileges on a user-defined type whose name starts with an underscore, and on a range type, are now tracked. A filter meant to skip PostgreSQL's array types matched any leading underscore, and range types were left out of grant tracking altogether, so `GRANT USAGE` on either was silently dropped from generated schema files and migrations.
- A partitioned table's row type is no longer mistaken for a composite type. It was rendered as a spurious `CREATE TYPE`, and privileges granted on the table itself were attributed to that phantom type.
- Fix which objects incremental apply attributes to which schema file: user-defined operators, casts, range types and procedures were missing from attribution entirely, materialized views were given identities they never had, and a unique index vanished from attribution as soon as a foreign key referenced it. Misattribution showed up as objects silently assigned to the wrong file — and, on module projects, to the wrong module.
- Privileges are now tracked only on objects pgmt actually models. Grants on a materialized view, a partitioned table, or the sequence behind an identity column were read into the catalog even though the object itself never was, so they surfaced as grants on something pgmt could not create — and could be emitted as a `REVOKE` against a target. Those privileges are now left alone.
- `VARIADIC` (and any parameter mode) is now attributed to the correct parameter in function signatures; it was previously shifted onto the preceding parameter when comparing and displaying functions.
- An index over a domain (e.g. an expression cast to one) now depends on the domain rather than a plain type, so migration ordering places it after the domain exists.

## 0.6.0 - 2026-07-23

### Features

- **Modules**: partition a schema into named modules (`modules:` in pgmt.yaml, path globs over schema files) and deploy subsets per target with `--modules` on `migrate apply`/`provision`. Migrations and baselines are generated with module-tagged sections; targets track which modules they hold, skip the rest without a trace, and warn when an established module is left out of a deploy. Modules can be adopted late onto an established database, and re-partitioning (splitting a module, modularizing an existing project) is handled by re-anchoring baselines — existing targets pick up the new partition on their next apply without running any DDL. Fully opt-in: projects without a `modules:` block behave exactly as before.
- Baselines support multi-section headers with real execution modes — a baseline can carry `CREATE INDEX CONCURRENTLY`, and a failed provision resumes per-section instead of restarting.
- Checksums are now per-section: editing a section that hasn't completed is allowed (fix the SQL in place and re-run — pgmt resumes from the failed section), while completed sections stay immutable and are rejected by name.
- Add `pgmt migrate resolve` for explicit tracking-state repair (`--mark-completed`, `--restamp`) when the database and the tracking table have genuinely diverged — the break-glass complement to fix-in-repo recovery.
- `pgmt migrate status` now runs against a deployment target (`--target-url`, falling back to dev), is strictly read-only, flags incomplete migrations with the command to resume them, and summarizes per-module state on module projects.
- Add `pgmt migrate provision` to stand up a new database from a baseline plus its post-baseline migrations — the on-ramp for fresh environments (demo, staging, preview, disaster recovery), where `migrate apply` only maintains a database that's already established.
- `migrate apply` and `migrate provision` now serialize behind a Postgres advisory lock, so concurrent deployers (overlapping CI runs, a manual apply racing a pipeline) can't execute the same migration twice. The second runner prints a notice and waits.
- When a non-transactional section fails, pgmt now checks for invalid indexes left behind by a failed `CREATE INDEX CONCURRENTLY` and names them in the error, along with the `DROP INDEX CONCURRENTLY IF EXISTS` fix.

### Bug Fixes

- Quote user-defined parameter types in generated `DROP FUNCTION` statements, so functions taking a mixed-case custom type (e.g. `"SubscriptionFrequency"`) drop with a valid identifier.
- Transactional sections now record their completion inside the section's own transaction, so a crash mid-apply can never leave a section's DDL committed but its tracking row stuck at `running` (which previously made the resume fail on `already exists`).
- `migrate apply` warns loudly when a migration sits below the baseline watermark with no tracking row — a late-merged migration that would otherwise be silently skipped on every target forever — and points at `pgmt migrate update` to regenerate it above the baseline.

## 0.5.1 - 2026-06-24

### Bug Fixes

- Order same-object ALTER steps by emission order
- Reclaim shadow container volumes on teardown

## 0.5.0 - 2026-06-21

### Breaking Changes

- Connection settings now resolve with a single precedence — CLI flag > `PGMT_*` environment variable > `pgmt.yaml` — and the environment variables were renamed: `DEV_DATABASE_URL` → `PGMT_DEV_URL` and `TARGET_DATABASE_URL` → `PGMT_TARGET_URL`. The old names are no longer read.
- A dev database URL is now required. The implicit `postgres://localhost/pgmt_dev` default was removed; pgmt now errors and lists the available sources if none is set.
- Connection flags are now per-command — each command exposes only the URLs it actually uses (for example, `--target-url` only on commands that touch the target). The no-op `pgmt apply --target-url` was removed.

### Features

- Shadow databases are now ephemeral branches of an untouched source. pgmt copies the source database with `CREATE DATABASE ... TEMPLATE` for each run and drops the copy on exit, so the database you point it at is read-only and never modified. External shadows (`shadow.url`) gain `reset: clean | branch`.
- Detect image-provided substrate schemas (PostGIS's `tiger`/`topology`, Supabase's `auth`/`storage`, custom init scripts) during `init` import and offer to exclude them from management.
- Support identity columns (`GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY`).
- Custom shadow image and platform support in `init` via `--shadow-image`, `--shadow-platform`, and `--shadow-url`, including extension-availability detection for nonstandard images.
- Track index dependencies on extensions — operator classes (e.g. `gin_trgm_ops`) and extension-owned functions used in index expressions now pull in the owning extension.
- `init` pre-fills prompts from an existing `pgmt.yaml` on re-init and confirms before resetting an external shadow database.

### Bug Fixes

- Track all operators in exclusion constraints ([#9](https://github.com/gdpotter/pgmt/pull/9))
- Re-state the full ACL for objects recreated via DROP+CREATE, so grants are no longer silently lost on recreate
- Drop the old primary key before column changes in table alters ([#6](https://github.com/gdpotter/pgmt/issues/6))
- Accept the documented `exclude.schemas` / `exclude.tables` config keys, which were previously ignored in favor of `exclude_schemas` / `exclude_tables` (both spellings now work)
- Exclude sub-objects (constraints, indexes, triggers, policies) of extension-owned tables from the catalog, fixing spurious steps and validation failures on PostGIS databases
- Mirror that extension sub-object filtering in the apply-time identity snapshot, fixing a flood of dependency warnings on PostGIS databases

### Performance

- Poll shadow database readiness every 250ms instead of every 2s, cutting shadow cold-start latency

## 0.4.9 - 2026-06-07

### Features

- Fold per-column grants on a relation into single statements
- Emit only privilege deltas when diffing existing grants
- Order function-based casts before the views that use them
- Support custom casts
- Support custom operators
- Support column-level grants
- Sequence drops before creates for same-name objects across types

## 0.4.8 - 2026-05-17

### Features

- Handle comments on view columns and composite type attributes

## 0.4.7 - 2026-03-29

### Features

- Move baseline under migrate, clean migrations by default

## 0.4.6 - 2026-03-19

### Features

- Add cascade support for domain, index, sequence, and aggregate

### Bug Fixes

- Preserve column order in ADD COLUMN statements
- Include security options in CREATE OR REPLACE VIEW
- Cascade drop/recreate for dependent custom types

## 0.4.5 - 2026-02-17

### Bug Fixes

- Track object-level dependencies for RLS policies
- Migrate commands now respect configured directory paths

## 0.4.4 - 2026-02-16

### Features

- Drop V prefix from migration filenames, make prefix configurable

### Bug Fixes

- Improve database connection errors and standardize apply logging
- Improve shadow database error handling and container lifecycle

## 0.4.3 - 2026-02-12

### Features

- Rework website and README for better first impressions
- Concise default output for apply command
- Add blog with first post

### Bug Fixes

- Order FK constraint comments after constraint creation
- Cascade dependents when function signature changes

## 0.4.2 - 2026-02-09

### Features

- Add Supabase and managed platform support

## 0.4.1 - 2026-02-03

### Features

- Add column order validation to migrate validate
- Add column-level dependency tracking for RLS policies
- Add column order validation for migrate new
- Add column-level dependency tracking for BEGIN ATOMIC functions

### Bug Fixes

- Consolidate type dependency resolution and fix composite type handling
- Show PostgreSQL DETAIL field in migration error messages

## 0.4.0 - 2026-01-20

### Features

- Improve apply command for CI/CD and non-interactive use

### Bug Fixes

- Cascade dependent objects before ALTER COLUMN TYPE
- Improve array type handling consistency across catalog types
- Preserve array brackets in DROP FUNCTION parameter types
- Track table/view composite types correctly in function dependencies
- Ensure constraint comments depend on parent table creation

## 0.3.0 - 2025-12-21

### Features

- Add view security options support
- Add Row-Level Security support
- Add comment support for primary key constraints

### Bug Fixes

- Include RLS settings when creating new tables
