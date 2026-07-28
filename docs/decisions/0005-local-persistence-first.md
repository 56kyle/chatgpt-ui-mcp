# 0005: Use local persistence before distributed storage

## Status

Proposed

## Context and problem statement

Durable jobs require persistence. The first deployment is one local application,
while PostgreSQL and distributed workers add operational cost that no current use
case requires.

## Decision drivers

- Reliable local durability
- Low first-release operational overhead
- Transactional jobs, idempotency, locks, and leases
- A defined path to multiple processes later
- Explicit schema evolution

## Considered options

- SQLite first behind atomic application persistence ports
- PostgreSQL from the first increment
- File-based records without a relational schema

## Decision outcome

Choose SQLite for the first local implementation behind atomic, use-case-shaped
application persistence ports. Concrete adapters can use repositories and a unit
of work internally. Application services do not coordinate table-shaped
repositories or database transactions.

Use explicit migrations. Revisit the store before multiple control or worker
processes share leases, or before remote service deployment.

The database library and migration tool require dependency audits before adoption.

### Consequences

- Good, because the local deployment has no separate database service.
- Good, because relational transactions fit jobs and idempotency.
- Good, because application ports preserve a migration path without exposing table structure.
- Bad, because SQLite does not satisfy distributed-worker coordination.
- Bad, because later PostgreSQL support needs dialect and concurrency testing.

### Confirmation

Persistence tests must cover atomic job and idempotency creation, optimistic
concurrency, conversation locks, lease expiry, migrations, and restart recovery.

## Pros and cons of the options

### SQLite first

- Good, because it fits one local process.
- Bad, because distributed deployment needs another store.

### PostgreSQL first

- Good, because it supports multiple processes.
- Bad, because it adds deployment work before a use case needs it.

### File records

- Good, because implementation dependencies can be small.
- Bad, because atomic multi-record transitions and leases are harder to prove.

## More information

See [System design](../design/system-design.md).

Package ownership and persistence-port direction are defined by
[ADR 0007](0007-package-boundaries-and-dependency-direction.md).
