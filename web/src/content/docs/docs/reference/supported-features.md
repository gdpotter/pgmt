---
title: Supported Features
description: What pgmt manages, what's partial, and what's not supported.
---

pgmt diffs live PostgreSQL catalogs, so it manages what it can read back from
`pg_catalog`. This page lists object coverage and — more importantly — what's
partial, missing, or has known sharp edges.

- ✅ Supported
- 🚧 Partial — works with documented gaps
- ❌ Not supported

Requires PostgreSQL 13 or later.

## Object Coverage

| Object                 | Status | Notes                                                                                                                                                                                      |
| ---------------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Schemas                | ✅     |                                                                                                                                                                                            |
| Tables                 | ✅     | Columns, defaults, identity columns and their sequence options, type changes, RLS settings, `UNLOGGED`, storage parameters                                                                 |
| Views                  | ✅     | Including `security_barrier` / `security_invoker` and `WITH CHECK OPTION`                                                                                                                  |
| Materialized views     | ✅     | Indexes, storage parameters, `WITH NO DATA`; a changed query recreates the view and what uses it. See [below](#materialized-views)                                                         |
| Partitioned tables     | ✅     | `RANGE`, `LIST`, and `HASH`, with partitions of partitions; new bounds keep the rows. How a table is partitioned can't be changed. See [below](#partitioned-tables)                        |
| Enum types             | ✅     | Adding values only — PostgreSQL can't reorder or remove enum values                                                                                                                        |
| Composite types        | 🚧     | Adding and dropping attributes. Changing an attribute's type or the order recreates the type, which PostgreSQL refuses while a table column uses it                                        |
| Domains                | 🚧     | Create/drop; some `ALTER DOMAIN` constraint operations missing                                                                                                                             |
| Range types            | ✅     | Any change recreates the type, which PostgreSQL refuses while a table column uses it; `CANONICAL` functions not supported                                                                  |
| Collations             | ✅     | libc, ICU, and builtin (PG17+) providers; `deterministic`, ICU `rules` (PG16+); `collversion` is ignored by design (it varies by machine)                                                  |
| Functions & procedures | ✅     | Overloading; volatility, `STRICT`, `SECURITY`, `PARALLEL` attributes; `OUT`, `INOUT`, `VARIADIC`, and default parameters                                                                   |
| Aggregates             | ✅     |                                                                                                                                                                                            |
| Operators              | ✅     | All clauses (`COMMUTATOR`, `NEGATOR`, `RESTRICT`, `JOIN`, `HASHES`, `MERGES`), prefix operators                                                                                            |
| Casts                  | ✅     | `WITH FUNCTION`, `WITH INOUT`, `WITHOUT FUNCTION`; see known issues for views using I/O casts                                                                                              |
| Sequences              | 🚧     | All settings except `UNLOGGED`, changed with `ALTER SEQUENCE`; `OWNED BY` (SERIAL integration); identity-owned sequences are part of their column, not standalone objects                  |
| Indexes                | ✅     | All access methods; partial, expression, and covering indexes; operator classes, collations, storage parameters, tablespaces                                                               |
| Constraints            | ✅     | Primary key, unique, foreign key, check, exclusion, with all their options except the storage settings of a constraint's index; `NOT VALID` becomes `VALIDATE CONSTRAINT`                  |
| Triggers               | ✅     | All timings and events, `WHEN` conditions, transition tables, column-specific `UPDATE OF`, disabled and `REPLICA` / `ALWAYS` triggers                                                      |
| Extensions             | ✅     | Including the schema. The version isn't compared. Extension-owned objects are excluded from management automatically                                                                       |
| Comments               | ✅     | On all supported objects, including columns and composite attributes                                                                                                                       |
| Grants                 | ✅     | Tables, views, schemas, functions, sequences, types; column-level grants; `WITH GRANT OPTION`; only privilege deltas are emitted. Privileges on objects pgmt doesn't manage are left alone |
| RLS policies           | ✅     | All command types, permissive/restrictive, role targeting, `USING`/`WITH CHECK`                                                                                                            |
| Roles                  | ❌     | By design — see [Roles and Permissions](/docs/guides/roles-and-permissions)                                                                                                                |

## Dependency Tracking

Dependencies come from the PostgreSQL catalogs, not from parsing your SQL:
objects are created, altered, and dropped in dependency order, including
function signatures, view references, foreign keys, sequence ownership,
collations (a domain, table column, composite attribute, index key, or view
using a custom collation is ordered after it), and extension-provided types,
functions, and operator classes (an index using `gin_trgm_ops` is ordered
after `CREATE EXTENSION pg_trgm`).

The one gap PostgreSQL itself has: it records no dependencies for the _bodies_
of functions, except those written with `BEGIN ATOMIC`. Where no dependency
decides, pgmt follows the order your schema files create things in. So write a
function after what its body uses, and if that is in another file, add a
[`-- require:` header](/docs/concepts/dependency-tracking).

## Materialized Views

PostgreSQL can't replace the query of a materialized view. So a new query, or a
new type for a column it reads, drops the view and creates it again, with its
indexes, privileges, and comments.

Creating it runs its query, and the migration waits for that while it holds its
locks. If the query is slow, edit the generated migration to create the view empty
and fill it in a section of its own:

```sql
-- pgmt:section name="recreate_daily_totals"
DROP MATERIALIZED VIEW daily_totals;
CREATE MATERIALIZED VIEW daily_totals AS SELECT ... WITH NO DATA;

-- pgmt:section name="fill_daily_totals" timeout="1h"
REFRESH MATERIALIZED VIEW daily_totals;
```

Nothing can read the view until it is filled. If you forget to, `pgmt migrate
validate` fails, and `pgmt migrate diff` shows the `REFRESH` that is missing. To
leave filling it to something else, write `WITH NO DATA` in the schema file too.
pgmt then accepts the view with or without data, but a migration that recreates
it leaves it empty, so refresh it after that.

Refreshing it after that is up to you: PostgreSQL doesn't record when a
materialized view was last refreshed, so pgmt can't tell whether it is out of date.

## Partitioned Tables

Write a partition in your schema files like any other table, with `CREATE TABLE
... PARTITION OF`. It can have indexes, constraints, triggers, and defaults of
its own. What it gets from the partitioned table is changed there, and pgmt
leaves that to PostgreSQL.

- **New bounds** detach the partition and attach it again, which keeps its rows.
  PostgreSQL checks them against the new bounds, and the migration fails if one
  doesn't fit. A table can also become a partition, or stop being one.
- **A new partition key**, or partitioning an existing table, stops with an
  error. PostgreSQL can't change that, and recreating the table would lose its
  rows, so you copy them in a migration that you write.
- **Removing a partition** from your schema files drops it with its rows. The
  migration marks that as destructive. If a foreign key references the
  partitioned table, the migration detaches the partition first, and PostgreSQL
  stops it while the foreign key still points at rows in the partition.
- **Indexes** on a partitioned table are created on all of its partitions while
  writes to them wait. PostgreSQL can't do that `CONCURRENTLY`. To avoid the
  wait, edit the migration to create the index `ON ONLY` the partitioned table,
  create one on each partition with `CONCURRENTLY`, and attach those to the
  first with `ALTER INDEX`. Each `CONCURRENTLY` needs a
  [non-transactional section](/docs/guides/multi-section-migrations).

### Partitions That Something Else Creates

pgmt manages every partition by default, so `pgmt migrate diff` reports one that
isn't in your schema files. If a job creates them in production, as `pg_partman`
does, list the partitioned tables:

```yaml
objects:
  allow_extra_partitions: ['events', 'metrics_*'] # or ['*']
```

pgmt then leaves alone the partitions of these tables that a database has and
your schema files don't. Partitions in your schema files are still created and
changed. Taking one out of them still adds a `DROP TABLE` to the next migration,
but `pgmt apply` no longer drops it from your dev database, where it can't tell
that partition from one the job created.

## Objects pgmt Doesn't Support

If your schema files create an object pgmt doesn't support, pgmt names it:

- It **warns** when nothing else depends on the object, such as an event trigger
  or a publication. Everything else is applied, and you create that object
  yourself.
- It **stops** when an object pgmt manages needs it, such as a view on a
  foreign table.

To manage these yourself, exclude their tables or schemas, and those of the
objects that need them, under
[`objects.exclude`](/docs/reference/configuration).

## Settings pgmt Doesn't Support

If your schema files set something on a supported object that pgmt can't carry
over, such as `REPLICA IDENTITY`, `INHERITS`, or a column's `STORAGE`, pgmt warns
and names it by the Postgres catalog column that holds it:

```
- pg_class.relreplident: table public.users
```

This includes a `GRANT` or `REVOKE` on something an extension created or on the
`public` schema, and a `REVOKE` from an object's owner:

```
- pg_namespace.nspacl: schema public
- pg_proc.proacl: function public.dblink(pg_catalog.text)
```

So `REVOKE ALL ON SCHEMA public FROM PUBLIC` in a schema file has no effect on your
databases. Run it in each of them yourself.

Everything else is applied, and you set it yourself in each database. Ownership
isn't managed and isn't reported. The check needs PostgreSQL 14 or later in the
[shadow database](/docs/concepts/shadow-database).

## Known Issues and Sharp Edges

- **Function body dependencies** — PostgreSQL doesn't track them (including
  `COLLATE` clauses inside a body), so the order of your files matters (see
  above).
- **Collation changes are drop + recreate** — PostgreSQL can't alter a
  collation's provider, locale, determinism, or rules, so any attribute change
  recreates the collation and the objects that use it. A table is never
  recreated, since that would lose its data: while a column uses the collation,
  PostgreSQL rejects the drop and the migration fails with the table intact.
- **libc collations name OS locales** — the locale must also exist inside the
  [shadow database](/docs/concepts/shadow-database) image, or validation fails
  with `could not create locale`. Point `shadow` at an image (or connection)
  with matching locales, or prefer ICU collations: their locale strings are
  self-contained, and ICU is what you want for case-insensitive collations
  anyway.
- **Generated columns** — changing the expression, or the type of a column it
  reads, drops the generated column and adds it again at the end of the table.
  `migrate new` asks you to move it to the end in your schema file too.
- **Enum values** — can be added anywhere; reordering or removing one requires a
  manual table rewrite, as in PostgreSQL itself.
- **I/O and binary casts in views** — casts created `WITH INOUT` or
  `WITHOUT FUNCTION` that are used inside a view or function body aren't
  auto-ordered (PostgreSQL records no dependency on them); add `-- require:`
  on the cast's file.
- **Extension schema dependencies** — extensions created in custom schemas may
  not order correctly (schema before extension).
- **Extension CASCADE drops** — dropping an extension with dependent objects
  requires manual CASCADE handling.
- **Complex circular dependencies** — some cycles need manual resolution via
  `-- require:`.

## Out of Scope by Design

- **Data migrations** — pgmt manages schema structure; data transformations
  belong in [multi-section migrations](/docs/guides/multi-section-migrations)
  or external tooling.
- **Role management** — roles must exist before grants reference them; manage
  them with a [roles file](/docs/guides/roles-and-permissions) or external
  tooling.
- **Zero-downtime guarantees** — depends on the specific change; see
  [Production Operations](/docs/guides/production-operations).

Migration generation, application, validation, baselines, and drift detection
are covered in the [Migration Workflow](/docs/guides/migration-workflow) and
[CI/CD](/docs/guides/ci-cd) guides.
