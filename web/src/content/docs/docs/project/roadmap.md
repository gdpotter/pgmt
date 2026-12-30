---
title: Roadmap
description: Current status and future development plans for pgmt.
---

_Last updated: December 2026_

## Current State

pgmt supports most PostgreSQL schema objects: tables, partitioned tables, views, materialized views, functions, aggregates, operators, casts, triggers, indexes, constraints, custom types, domains, collations, sequences, extensions, RLS policies, comments, and grants. See [Supported Features](/docs/reference/supported-features) for the complete list.

### Recently Shipped

- **Materialized views** (0.6.9): with their indexes, privileges, and comments.
- **Partitioned tables** (0.6.9): with partitions managed in your schema files, or left to a job in production.
- **Unsupported objects are named** (0.6.9): pgmt warns about an object it can't manage, and stops if something it manages needs it.
- **Dry runs that match the deploy** (0.6.9): `pgmt migrate apply --dry-run` fails when the real run would refuse.
- **More complete definitions** (0.6.8): range types, `UNLOGGED` tables, storage parameters, and more options of constraints, sequences, identity columns, and triggers.
- **Modules** (0.6.0): partition a schema into named modules and deploy different subsets to different databases. See [Modules](/docs/guides/modules).
- **Provisioning new environments** (0.6.0): `pgmt migrate provision` builds a fresh database from a baseline plus the migrations after it.
- **Safer deploys** (0.6.0): concurrent `migrate apply` runs serialize behind an advisory lock, failed sections resume where they stopped, and `pgmt migrate resolve` repairs tracking state.
- **Custom collations** (0.6.3) and **Podman** as a shadow database runtime (0.6.1).
- **Large-schema performance** (0.6.3–0.6.6): fewer round trips to remote databases, faster catalog reads, and batched statements in `pgmt apply`.
- **Clearer errors in `pgmt apply --watch`** (0.6.6): failures lead with the file, line, and Postgres error.

See the [changelog](https://github.com/gdpotter/pgmt/blob/main/CHANGELOG.md) for everything else.

## Future Directions

These are areas being explored based on community feedback:

- **Object ownership** - Tracking `ALTER ... OWNER TO` alongside grants
- **Developer experience** - Continued work on error messages and large-schema performance
- **Distribution** - Native platform packages (Homebrew, APT, etc.)
- **Migration tooling** - Enhanced conflict resolution, rename detection

## Not In Scope

These features are intentionally outside pgmt's mission:

- **Non-PostgreSQL databases** - pgmt is PostgreSQL-specific by design
- **Data migration & ETL** - Focus is schema structure, not data transformation
- **Database administration** - Connection pooling, backup management, performance monitoring
- **ORM replacement** - pgmt complements ORMs, doesn't replace application data access
- **Real-time schema changes** - Online schema modification without migrations

## Influencing the Roadmap

- Open [GitHub Issues](https://github.com/gdpotter/pgmt/issues) with detailed use cases
- Join [GitHub Discussions](https://github.com/gdpotter/pgmt/discussions) for roadmap planning
- Contribute code via pull requests
