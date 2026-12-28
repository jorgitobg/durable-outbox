# ADR 0004: enqueue inside the application's transaction

Status: accepted.

## Context

An outbox exists to commit a message atomically with business data. `enqueue` used a private
connection and transaction, and validation rejected any database with other tables, so a crash
between the business commit and `enqueue` lost the message.

## Options

1. `ATTACH` the outbox file to the application connection. Rejected: commits across attached
   databases are not atomic in WAL mode.
2. Take over the application database on first open. Rejected: implicit schema changes, and
   `PRAGMA user_version` usually belongs to the application's own migrations.
3. Explicit initialisation plus `enqueue_in` on the caller's connection. Chosen.

## Decision

* Validation checks only the outbox's objects, and everything attached to its tables.
* `Outbox.initialize(path)` adds them to an existing database, marked by an `outbox_format` table
  instead of `user_version`. Dedicated files keep their format and need no change.
* `enqueue_in(connection, key, payload)` writes in the open transaction and never ends it.
* In a shared database the journal mode is left as found.
* A read-only format probe cannot roll back a crashed writer's journal, so a file that already has
  an `outbox` table is first opened read-write for SQLite's own recovery.

## Consequences

* The commit's durability follows the caller's `synchronous` setting.
* Application and workers share one write lock.
* Older library versions reject a shared database; nothing is migrated automatically.
