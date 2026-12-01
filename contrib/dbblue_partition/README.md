# dbblue_partition

Odoo-aware, in-place conversion of an existing table to native range
partitioning.  One call:

```sql
SET dbblue_partition.enabled = on;
CALL dbblue_partition_model('sale.order', 'create_date', '1 month');
```

and `sale_order` is a range-partitioned table with everything preserved —
data, indexes, constraints, foreign keys in both directions, triggers,
views, privileges, RLS policies, comments, sequences, publication
membership, replica identity — and future partitions maintained
automatically by [pg_partman](../pg_partman/), which is vendored unmodified
at `contrib/pg_partman/`.

pg_partman deliberately refuses in-place conversion (`create_parent()`
requires an already-partitioned parent).  This extension fills exactly that
gap: the validate/lock/capture/swap/reattach choreography lives here, the
partition lifecycle (gapless premake, DEFAULT partition, gap fill, batched
data move, retention, background maintenance) is delegated to pg_partman.

## Interface

| Call | Purpose |
|---|---|
| `CALL dbblue_partition_model(model, control, interval, schema, premake, batch_interval, single_transaction, analyze)` | Convert a table. Only the first argument is required; defaults are `create_date`, `1 year`, `public`, 4 premade partitions, one transaction. |
| `SELECT * FROM dbblue_partition_estimate(model, ...same arguments...)` | Predict how long that exact `CALL` will take, and how long the table stays locked, before running it. Read-only; never blocks the application. |
| `SELECT * FROM dbblue_partition_status([model])` | Progress/inspection: state, rows moved, partition count, DEFAULT-partition rows, backup state. Never throws for dropped objects. |
| `SELECT dbblue_partition_drop_backup(model)` | Drop `<table>_old` once the conversion is complete and the backup is empty (`p_force => true` overrides). |
| `CALL dbblue_partition_undo(model)` | Restore the original plain table while the backup still exists. Single transaction, atomic. |

`model` accepts an Odoo model name (`'sale.order'`) or a table name
(`'sale_order'`, `'Part Case'` — case and spaces preserved).

All *mutating* entry points refuse to run until `dbblue_partition.enabled = on`
— off by default, per DBblue convention.  `dbblue_partition_status()` is
read-only and stays available for monitoring.  The GUC deliberately avoids
reserved SQL keywords, so `SET`/`SHOW` always work.

## How a conversion runs

1. **Validate everything first** — table exists and is an ordinary table,
   caller owns it, control column exists with a date/timestamp type and no
   NULLs, a primary key exists, no inheritance/rules/exclusion
   constraints/materialized-view dependents, names fit, not already
   managed.  Any failure here leaves the database untouched.
2. **`LOCK TABLE ... IN ACCESS EXCLUSIVE MODE`**, then capture every
   dependent object as SQL text.
3. Rename the table to `<table>_old` (its indexes to `*_old`, so the new
   table keeps the original index names), create the partitioned
   replacement under the original name with `LIKE ... INCLUDING ALL EXCLUDING
   INDEXES` (indexes and the primary key are rebuilt explicitly in step 3),
   rebuild the PK as `(pk columns, control)`, recreate indexes and FKs,
   and call `pg_partman.create_parent()` starting from the oldest existing
   row — the partition set is gapless from day one and a DEFAULT partition
   catches everything else, so the table is writable immediately, even
   when it was empty.
4. Commit the structural swap, then move the data from `<table>_old` in
   batches with `pg_partman.partition_data_time()`, committing between
   batches.  Interrupted?  `CALL dbblue_partition_model(...)` again to
   resume; `dbblue_partition_status()` shows progress.
5. Verify counts — an empty backup is enforced; a lower live row count only
   warns, since the application may legitimately delete rows mid-migration.
   Then `partition_gap_fill()`, `VALIDATE` the re-pointed FKs, ANALYZE,
   mark complete.  The backup stays until you drop it explicitly.

Conversion state lives in `dbblue_partition_catalog`, registered with
`pg_extension_config_dump()` so `pg_dump` carries it.

## Estimating the duration

Call `dbblue_partition_estimate()` with the arguments you will pass to
`dbblue_partition_model()`; an application can hold its screen (or run a
progress bar) for the returned time:

```sql
SELECT estimated_seconds, estimated_seconds_high, table_locked_seconds, notes
FROM dbblue_partition_estimate('sale.order', 'create_date', '1 year');
```

It takes about a second.  It measures this server on this table (read
speed, one partition's DDL, the per-row cost of the exact `DELETE ...
RETURNING` / `INSERT` statement each batch runs, the batch filter, ANALYZE,
an FK validation join) on a sample moved into scratch tables that are
always rolled back, then scales those measurements by the row count,
partition count, batch count and FK-related table sizes from the catalogs.
The table is only read, so the application is never blocked.

- `estimated_seconds` — the expected duration.  Against real conversions
  (50k–3M rows, 1–61 batches, single and batched mode) it landed within
  ±5%; `estimated_seconds_high` (×1.25) is the figure to wait for before
  assuming something is wrong.
- `table_locked_seconds` — how long the table is unavailable: the whole
  run with `p_single_transaction => true` (the default), only the
  structural swap otherwise.
- `breakdown` — seconds per phase plus the raw measurements.
- `notes` — what makes it slow and how to avoid it, e.g. a control column
  without an index, or many batches.

Two things dominate on large tables.  Every batch rescans every row still
waiting in the backup, because pg_partman compares the control column as
text (so no index helps that scan); a coarser `p_interval` means fewer
batches and is much faster.  And every outgoing FK is validated once per
partition against the whole referenced table.

The estimate cannot foresee load that arrives after it ran (other
sessions, checkpoints, autovacuum, a slow standby).  A table larger than
RAM is read from disk and runs slower than the warm sample; `notes` says
so when that applies.

## Documented trade-offs — read before partitioning

These are deliberate and inherent to PostgreSQL partitioning; do not "fix"
them here.

1. **The PK stays `(id)`, as a GLOBAL index** (since 1.3).  PostgreSQL
   requires every unique index on a partitioned table to include the
   partition key; a DBblue global index is exempt, because it is one btree
   over all partitions and enforces `id` across them.  So:

   - Odoo's `GROUP BY <table>.id` queries that also select or order by other
     columns of the table keep working (PostgreSQL accepts those only when
     the GROUP BY covers the *whole* primary key);
   - Odoo's single-column FKs (`REFERENCES sale_order(id)`) are backed by a
     real unique key;
   - a duplicate `id` is rejected, whichever partition it would land in.

   Beside it the conversion creates `<table>_pklocal`, a plain partitioned
   index on `(id)`.  The planner does not use a global index to find rows a
   statement locks, updates or deletes, so without it every FK check and
   every `UPDATE`/`DELETE ... WHERE id = ...` would scan whole partitions.

   The partitions have no primary key of their own.  For that reason the PK
   still **widens to `(id, create_date)`** (with a WARNING naming the reason)
   when the table is UNLOGGED, is published for logical replication without
   `REPLICA IDENTITY FULL`, or uses `REPLICA IDENTITY USING INDEX`.  The
   widened key is unique per partition only; Odoo's FKs keep working thanks
   to a DBblue core patch (`transformFkeyCheckAttrs()` accepts a unique index
   whose *only* surplus columns are partition key columns), but **if
   duplicate ids ever appear across partitions, referential actions
   misbehave**, and `GROUP BY id` queries selecting other columns fail.  For
   such tables run this after migrations, `setval()` changes, or restores:

   ```sql
   SELECT id, count(*) FROM <table> GROUP BY id HAVING count(*) > 1;
   ```

   Tables converted before 1.3 keep their widened key.  To switch one to a
   global key while its backup still exists, run `dbblue_partition_undo()`
   and convert it again.

2. **UNIQUE constraints without the partition column become per-partition.**
   They are applied to every partition through pg_partman's template table
   (`dbblue_tpl_<table>` — do not drop it; the name is prefixed rather
   than suffixed because Odoo has real `<table>_template` models).  Two
   rows with the same `name`
   in *different* months are no longer rejected.  A WARNING is emitted per
   affected constraint at conversion time.

3. **The batched data move is not atomic** (the structural swap is).  Rows
   wait in `<table>_old` and stream into the partition set batch by batch;
   a crash mid-way leaves a resumable, consistent state, protected by row
   count verification.  Use `p_single_transaction => true` for
   all-or-nothing semantics at the price of holding ACCESS EXCLUSIVE for
   the whole copy (fine for small tables; it also works inside an explicit
   transaction block).
   During a batched migration, re-pointed incoming FKs are created `NOT
   VALID` (new writes are checked immediately; existing rows are validated
   at the end), and historical rows are briefly invisible to the
   application until their batch lands.  That also means a write into a
   *referencing* table (e.g. a new order line for a not-yet-moved order)
   fails its FK check until that order's batch lands.  Run it in a
   maintenance window.

4. **Logical replication**: moved rows are re-published as inserts.  If
   the table is in a publication you get a WARNING; consider
   `publish_via_partition_root = true` and deduplication on subscribers.

5. **Odoo's `DROP NOT NULL` on the partition key is ignored** (WARNING
   instead of error) by a DBblue core patch in `ATExecDropNotNull()`,
   because Odoo issues it unconditionally for non-required fields and the
   column must stay NOT NULL as part of the PK (a global PK index carries
   the partition key as a trailing routing column, so this holds for it
   too; pg_partman needs the control column NOT NULL as well).  The catalog is never
   falsified — the statement is declined, not faked.

6. **Odoo ORM recognition** — no longer a trade-off.  Older Odoo releases
   read relkind from `pg_class` and only accepted `'r'`, so a partitioned
   model table looked missing and module updates tried to `CREATE TABLE`
   over it.  Odoo's schema introspection now understands `relkind = 'p'`
   natively, so a table converted by this extension is simply reported as
   the partitioned table it is — nothing needs to be translated or masked
   for Odoo's benefit, and no catalog-shadowing layer exists in this
   extension any more.

## Fillfactor

A partitioned parent stores no rows, so it cannot have a fillfactor
(`ALTER TABLE parent SET (fillfactor = ...)` is refused); each partition has
its own.  The conversion puts the table's storage options, fillfactor
included, on the template table `dbblue_tpl_<table>`, and pg_partman copies
them to every partition it creates, now and later.  So:

- A table that already has a fillfactor keeps it on all its partitions.
- A table with none, whose model has an entry in `dbblue_fillfactor_map`,
  gets that entry's fillfactor on all its partitions (since 1.4).  This is
  the usual case for a model such as `account.move.line` whose table existed
  before its map entry was added: the map acts only when a table is created,
  and the partitions' own names (`account_move_line_pNNN`) never match it.
- To change the fillfactor of a model after conversion, set it on the
  template for future partitions and on each existing partition, then
  rewrite those (`VACUUM FULL`, `REPACK`) for existing rows to follow it.

## Known small print

- Not carried to the new table (everything else is): comments on the PK
  index and on per-partition template unique indexes, per-column `ALTER
  TABLE ... SET STATISTICS` targets, `CLUSTER` markings, and ACLs granted
  directly on an identity column's sequence (the new table gets a fresh
  identity sequence, value-synchronized).  Privileges are replayed with
  the converting role as grantor, collapsing multi-grantor ACL chains.
- `dbblue_partition_undo()` requires the backup and the live table to
  still have the same column set; if module updates added or dropped
  columns after conversion, undo stops with the exact difference and asks
  for manual reconciliation.
- Concurrent deletes during a batched migration are legal; the final
  verification uses moved-row accounting and only warns about the lower
  live count.

## Ongoing maintenance

Partitions must keep being created ahead of time.  The supported way on a
DBblue cluster is DBblue's own worker (`src/dbblue_partition_bgw.c`) —
everything an operator configures stays in the `dbblue_partition.*`
namespace; the vendored pg_partman engine underneath is an implementation
detail:

```
shared_preload_libraries = 'dbblue_partition_bgw'
dbblue_partition.maintenance_dbname   = 'odoo'   # comma-separated for several DBs
dbblue_partition.maintenance_interval = 3600     # seconds, reloadable with SIGHUP
dbblue_partition.maintenance_role     = ''       # '' = cluster superuser
```

One worker per listed database calls pg_partman's `run_maintenance()` on
the interval, resolving pg_partman's schema at run time.  With no
database configured the library loads but starts nothing (off by
default, per DBblue convention).  Preloading it also declares
`dbblue_partition.enabled` as a real GUC, so `SHOW` works before any
`SET`.  (pg_partman's own `pg_partman_bgw` still builds but is not meant
to be preloaded on DBblue.)

Alternatively schedule pg_partman's `run_maintenance()` via cron, in whichever
schema pg_partman was installed into (`SELECT dbblue_partition_partman_schema();`).

Retention (dropping/detaching old partitions) is configured directly in
pg_partman's `part_config` table (`retention`, `retention_schema`,
`retention_keep_table`) — see pg_partman's documentation.

## Known upstream issue (pg_partman 5.4.3)

`partition_data_time()` has a `format()` bug in its `p_lock_wait > 0`
branch (`%6$L` with only five arguments), so this extension always calls it
with `p_lock_wait := 0` — harmless here because nothing else can write to
the renamed backup table.  Additionally, its batch windows compare
timestamps as text, which is only correct under ISO DateStyle; the
conversion procedure pins `datestyle = 'ISO'` for its session while data is
moving.  Both are worth reporting/patching when the vendored copy is next
updated.

## Files

- `dbblue_partition--1.0.sql` — the base script of the extension.
  `default_version` in `dbblue_partition.control` is `1.4`, so
  `CREATE EXTENSION` runs this script and then the update scripts
  `1.0--1.1` to `1.3--1.4` in order, and `ALTER EXTENSION ... UPDATE` runs
  only the update scripts an existing install still lacks.  Like every
  released version script it is immutable: fixes go into a new update
  script, never here.  After
  changing it, confirm the deployed definitions match with

  ```sql
  -- in two databases, then diff the output
  SELECT p.proname, md5(pg_get_functiondef(p.oid)) FROM pg_proc p
  JOIN pg_depend d ON d.objid = p.oid AND d.deptype = 'e'
  JOIN pg_extension e ON e.oid = d.refobjid AND e.extname = 'dbblue_partition'
  ORDER BY 1;
  ```

  SQL + PL/pgSQL only: every identifier goes through `format()` `%I`/`%L`
  and every function pins `search_path`, except the two procedures — a
  procedure carrying a `SET` clause cannot COMMIT — whose bodies
  schema-qualify everything instead, exactly like pg_partman's own.
- `src/dbblue_partition_bgw.c` — the maintenance worker (the only C in the
  extension; see "Ongoing maintenance").
- `sql/`, `expected/` — regression tests (`make check` in this directory);
  every scenario corresponds to a defect of the retired first-generation
  `dbblue_partition` C extension (data loss under concurrency, dropped
  UNIQUE/CHECK/generated/index/trigger properties, partition coverage
  gaps, unquoted identifiers, decomposed multi-column FKs, unusable GUC
  names, catalog not in pg_dump, ...).
