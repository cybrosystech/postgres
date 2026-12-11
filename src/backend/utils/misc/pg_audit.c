#include "postgres.h"
#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/partition.h"
#include "commands/trigger.h"   /* SessionReplicationRole */
#include "catalog/pg_authid.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/execdesc.h"
#include "executor/spi.h"
#include "executor/tuptable.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "libpq/libpq-be.h"    /* MyProcPort, for client addr */
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "nodes/miscnodes.h"
#include "nodes/plannodes.h"
#include "parser/scansup.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/dbblue_audit_pruner.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/catcache.h"
#include "utils/inval.h"
#include "utils/wait_event.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/varlena.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/pg_audit.h"
#include "utils/regproc.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/datetime.h"
#include "utils/timestamp.h"
#include "utils/datum.h"

/* ----------------------------------------------------------------
* GUC variable definitions
* ---------------------------------------------------------------- */
bool  dbblue_audit_enabled = true;
char *dbblue_audit_tables  = NULL;
char *dbblue_audit_operations = NULL;
bool  dbblue_audit_require_write = true;
char *dbblue_audit_exclude_columns = NULL;
char *dbblue_audit_retention = NULL;
bool  dbblue_audit_changed_columns_only = false;
char *dbblue_audit_database = NULL;

/*
 * Bitmask form of dbblue_audit_operations, kept in step with the GUC by the
 * assign hook so the per-row capture path does not have to re-parse the
 * string for every tuple.
 */
static int audit_ops_mask = DBBLUE_AUDIT_UPDATE | DBBLUE_AUDIT_DELETE;

/* ----------------------------------------------------------------
 * parse_audit_operations
 *
 * Turn the dbblue_audit_operations list into a bitmask.  Accepts
 * "insert", "update", "delete", plus "all" and "none" for convenience.
 * Returns false on an unrecognised name, leaving *mask untouched, so a
 * typo is rejected at SET time instead of silently auditing nothing.
 * ---------------------------------------------------------------- */
static bool
parse_audit_operations(const char *value, int *mask)
{
   char       *rawstring;
   List       *elemlist;
   ListCell   *lc;
   int         result = 0;

   rawstring = pstrdup(value);
   if (!SplitIdentifierString(rawstring, ',', &elemlist))
   {
       pfree(rawstring);
       list_free(elemlist);
       return false;
   }

   foreach(lc, elemlist)
   {
       const char *tok = (const char *) lfirst(lc);

       if (pg_strcasecmp(tok, "insert") == 0)
           result |= DBBLUE_AUDIT_INSERT;
       else if (pg_strcasecmp(tok, "update") == 0)
           result |= DBBLUE_AUDIT_UPDATE;
       else if (pg_strcasecmp(tok, "delete") == 0)
           result |= DBBLUE_AUDIT_DELETE;
       else if (pg_strcasecmp(tok, "all") == 0)
           result |= DBBLUE_AUDIT_INSERT | DBBLUE_AUDIT_UPDATE |
               DBBLUE_AUDIT_DELETE;
       else if (pg_strcasecmp(tok, "none") == 0)
           result = 0;
       else
       {
           pfree(rawstring);
           list_free(elemlist);
           return false;
       }
   }

   pfree(rawstring);
   list_free(elemlist);
   *mask = result;
   return true;
}

/* GUC check hook for dbblue_audit_operations. */
bool
dbblue_check_audit_operations(char **newval, void **extra, GucSource source)
{
   int         mask = 0;
   int        *myextra;

   if (!parse_audit_operations(*newval, &mask))
   {
       GUC_check_errdetail("Valid values are combinations of \"insert\", \"update\" and \"delete\", or \"all\" or \"none\".");
       return false;
   }

   myextra = (int *) guc_malloc(LOG, sizeof(int));
   if (myextra == NULL)
       return false;
   *myextra = mask;
   *extra = myextra;
   return true;
}

/* GUC assign hook for dbblue_audit_operations. */
void
dbblue_assign_audit_operations(const char *newval, void *extra)
{
   audit_ops_mask = *((int *) extra);
}

/* ----------------------------------------------------------------
 * dbblue_audit_operation_is_tracked
 *
 * True when this DML operation is one the operator asked to audit.
 * ---------------------------------------------------------------- */
bool
dbblue_audit_operation_is_tracked(int op)
{
   return (audit_ops_mask & op) != 0;
}


/* ----------------------------------------------------------------
* Reentrancy guard.
*
* dbblue_audit_write() issues an INSERT into dbblue_audit_log through SPI,
* which runs the executor again.  This guard makes sure that any DML issued
* while we are writing an audit row is never itself audited, so we can never
* recurse into the capture path.
* ---------------------------------------------------------------- */
static bool audit_in_progress = false;

/*
 * Memory for one audited row: the row copies, the column values as text and
 * the JSON built from them.  The capture entry points run in the executor's
 * per-query context, which is only freed when the statement ends, so all of
 * that used to pile up row after row -- about 6 kB per row of a 38-column
 * table, 1.1 GB for a 200,000-row UPDATE, enough on a 2M-row UPDATE of
 * account_move_line during an Odoo upgrade for the OOM killer to end the
 * backend and, with it, every session on the server.  Each entry point now
 * works in this context and empties it before returning, so memory stays
 * flat however many rows a statement touches.  Anything that must outlive
 * a row is allocated explicitly elsewhere (the saved plans, the caches in
 * TopMemoryContext).
 */
static MemoryContext audit_row_cxt = NULL;

static MemoryContext
audit_row_begin(void)
{
   if (audit_row_cxt == NULL)
       audit_row_cxt = AllocSetContextCreate(TopMemoryContext,
                                             "dbblue audit row",
                                             ALLOCSET_DEFAULT_SIZES);
   return MemoryContextSwitchTo(audit_row_cxt);
}

static void
audit_row_end(MemoryContext oldcxt)
{
   MemoryContextSwitchTo(oldcxt);
   MemoryContextReset(audit_row_cxt);
}

/*
 * False once we know this backend cannot write audit rows (the log table
 * does not exist and this role may not create it).  The writer checks it
 * so a missing log table leaves the change unaudited rather than raising
 * an error that would abort the user's own statement.
 */
static bool audit_table_available = true;

static void audit_forget_plan(void);
static void audit_exclude_refresh(void);
static void audit_exclude_check_table(TupleDesc tupdesc, const char *schema_name, const char *table_name);
static void audit_nearest_column(const char *want, const char *cand,
                                 int *bestd, const char **best);
static void dbblue_audit_maybe_prune(void);
/* The most a jsonb value can hold; see audit_write_row(). */
#define AUDIT_JSON_MAX  ((int) JENTRY_OFFLENMASK)

static void audit_write_row(const char *schema_name, const char *table_name,
                            const char *operation,
                            const char *old_json, const char *new_json,
                            HeapTuple actor_tuple, TupleDesc tupdesc);
static bool audit_retention_is_set(void);
static SPIPlanPtr audit_insert_plan(void);
static const char *odoo_actor_name(int32 uid);
static void odoo_actor_cache_reset(bool committed);

/*
 * The audit INSERT, prepared once per backend and kept.
 *
 * Building and reparsing a literal INSERT for every audited row was the
 * dominant cost of this feature: a bulk UPDATE paid a full parse, analyse
 * and plan cycle per row on top of the execution itself.  A saved plan with
 * bound parameters skips all of that, and passing values as Datums also
 * removes the quoting round trip through text.
 */
static SPIPlanPtr audit_plan = NULL;

/*
 * Error context callback, so a failure raised from inside the audit write
 * says which table was being audited.
 *
 * It matters most with dbblue_audit_require_write on: there the error
 * propagates raw to the client, and without this the operator just sees
 * something like 'relation "dbblue.dbblue_audit_log" does not exist' with
 * no indication that the audit subsystem is what rejected their UPDATE.
 */
static void
audit_error_context(void *arg)
{
   errcontext("writing dbblue audit row for table \"%s\"", (const char *) arg);
}

/*
 * Do the actual insert.  Raises on any failure; the caller decides whether
 * that aborts the user's statement or is contained in a subtransaction.
 */
static void
audit_do_insert(const char *schema_name, const char *table_name,
                const char *operation,
                const char *old_json, const char *new_json,
                const char *username, const char *sess_user,
                const char *client_addr,
                bool have_create_uid, int32 create_uid,
                bool have_write_uid, int32 write_uid,
                const char *created_by, const char *changed_by)
{
   Datum       values[12];
   char        nulls[12];
   int         spi_ret;
   ErrorContextCallback ctx;

   ctx.callback = audit_error_context;
   ctx.arg = unconstify(char *, table_name);
   ctx.previous = error_context_stack;
   error_context_stack = &ctx;

   if (SPI_connect() != SPI_OK_CONNECT)
       elog(ERROR, "dbblue_audit: SPI_connect failed");

   /*
    * The Odoo actor names were resolved by the caller, before elevation and
    * as the invoking user -- see dbblue_audit_write().  They are not looked
    * up here on purpose: this runs as the bootstrap superuser, and resolving
    * user-facing table names (res_users/res_partner) in that state is a
    * privilege-escalation vector.  Everything below touches only the
    * fully-qualified log table with bound parameters.
    */
   memset(nulls, ' ', sizeof(nulls));

   values[0] = CStringGetTextDatum(table_name);
   values[1] = CStringGetTextDatum(operation);
   if (old_json)
       values[2] = DirectFunctionCall1(jsonb_in, CStringGetDatum(old_json));
   else
       nulls[2] = 'n';
   if (new_json)
       values[3] = DirectFunctionCall1(jsonb_in, CStringGetDatum(new_json));
   else
       nulls[3] = 'n';
   values[4] = CStringGetTextDatum(username);
   values[5] = CStringGetTextDatum(sess_user);
   values[6] = CStringGetTextDatum(client_addr);
   if (have_create_uid)
       values[7] = Int32GetDatum(create_uid);
   else
       nulls[7] = 'n';
   if (have_write_uid)
       values[8] = Int32GetDatum(write_uid);
   else
       nulls[8] = 'n';
   if (created_by)
       values[9] = CStringGetTextDatum(created_by);
   else
       nulls[9] = 'n';
   if (changed_by)
       values[10] = CStringGetTextDatum(changed_by);
   else
       nulls[10] = 'n';
   if (schema_name)
       values[11] = CStringGetTextDatum(schema_name);
   else
       nulls[11] = 'n';

   spi_ret = SPI_execute_plan(audit_insert_plan(), values, nulls, false, 0);
   if (spi_ret != SPI_OK_INSERT)
       elog(ERROR, "dbblue_audit: audit insert returned %d", spi_ret);

   SPI_finish();

   error_context_stack = ctx.previous;
}

static SPIPlanPtr
audit_insert_plan(void)
{
   static const Oid argtypes[12] = {
       TEXTOID, TEXTOID, JSONBOID, JSONBOID,
       TEXTOID, TEXTOID, TEXTOID,
       INT4OID, INT4OID, TEXTOID, TEXTOID,
       TEXTOID
   };
   SPIPlanPtr  plan;

   if (audit_plan != NULL)
       return audit_plan;

   plan = SPI_prepare(
       "INSERT INTO dbblue.dbblue_audit_log "
       "(rel_name, dml_op, old_data, new_data,"
       " changed_by, session_usr, client_addr, logged_at,"
       " odoo_create_uid, odoo_write_uid, odoo_created_by, odoo_changed_by,"
       " rel_schema) "
       "VALUES ($1, $2, $3, $4, $5, $6, $7, now(), $8, $9, $10, $11, $12)",
       12, (Oid *) argtypes);

   if (plan == NULL)
       elog(ERROR, "dbblue_audit: could not prepare the audit insert: %s",
            SPI_result_code_string(SPI_result));

   if (SPI_keepplan(plan) != 0)
       elog(ERROR, "dbblue_audit: could not cache the audit insert plan");

   audit_plan = plan;
   return audit_plan;
}

/*
 * Drop the cached plan when the log table goes away, so the next write
 * re-prepares against whatever replaced it rather than failing forever on
 * a stale plan.
 */
static void
audit_forget_plan(void)
{
   if (audit_plan != NULL)
   {
       SPI_freeplan(audit_plan);
       audit_plan = NULL;
   }
}

/*
 * The audit trail is written with the bootstrap superuser's identity, not
 * the identity of whoever ran the statement.
 *
 * That is what lets dbblue.dbblue_audit_log grant PUBLIC no INSERT, UPDATE,
 * DELETE or TRUNCATE.  If the insert ran as the invoking user, the table
 * would need INSERT granted to PUBLIC -- and a role with INSERT can forge
 * entries naming someone else.  Elevating here closes that: the only way to
 * add a row is to actually modify an audited table, and the identity columns
 * are filled in from the real user before the switch.  PUBLIC can still read
 * the log, deliberately, so that a non-superuser pg_dump such as Odoo's own
 * backup can include it (see the grants in audit_log_create_objects()).
 *
 * Callers must pair these and restore in a PG_FINALLY, since an error
 * inside SPI would otherwise leave the elevated identity in place.
 */
typedef struct AuditPriv
{
   Oid         save_userid;
   int         save_sec_context;
   int         save_nestlevel;
} AuditPriv;

static void
audit_priv_enter(AuditPriv *priv)
{
   GetUserIdAndSecContext(&priv->save_userid, &priv->save_sec_context);

   /*
    * Elevate to the bootstrap superuser, but lock the environment down the
    * same way the rest of the backend does for any elevated operation
    * (compare index_concurrently_build).  SECURITY_RESTRICTED_OPERATION
    * distrusts pg_temp and forbids creating temp objects, and
    * RestrictSearchPath() pins search_path to "pg_catalog, pg_temp" for the
    * duration.  Without this, any unqualified name the elevated SQL resolves
    * -- the CREATE SCHEMA/TABLE DDL below, or a stray lookup -- could be
    * pointed at an object an unprivileged user planted in their own schema
    * or in pg_temp, and would then run that object's code as the superuser.
    */
   SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID,
                          priv->save_sec_context | SECURITY_LOCAL_USERID_CHANGE |
                          SECURITY_RESTRICTED_OPERATION);
   priv->save_nestlevel = NewGUCNestLevel();
   RestrictSearchPath();
}

static void
audit_priv_leave(AuditPriv *priv)
{
   /* Undo the scoped search_path override, then drop the elevation. */
   AtEOXact_GUC(false, priv->save_nestlevel);
   SetUserIdAndSecContext(priv->save_userid, priv->save_sec_context);
}


/* ----------------------------------------------------------------
* Forward declarations
* ---------------------------------------------------------------- */
static char *dbblue_audit_tuple_to_json(HeapTuple tuple, HeapTuple other,
                                        Bitmapset *keepcols,
                                        TupleDesc tupdesc,
                                        const char *schema_name,
                                        const char *table_name,
                                        List *redact_names);








/* ----------------------------------------------------------------
* Static flag: have we already ensured the audit table exists
* this session? Avoids re-checking on every single DML operation.
*
* Reset to false by the xact callback whenever a transaction aborts.
* This prevents stale flag state after a rollback discards the table.
* ---------------------------------------------------------------- */
static bool audit_table_checked = false;
static bool xact_callback_registered = false;


/* ----------------------------------------------------------------
* dbblue_audit_xact_callback
*
* Transaction end callback registered once per backend session.  Resets
* the audit_table_checked flag when a transaction aborts, so that if the
* CREATE TABLE IF NOT EXISTS was rolled back, the next transaction will
* recreate it.  At any transaction end, a failed setup is forgotten, so
* the next transaction tries again.
* ---------------------------------------------------------------- */
static void
dbblue_audit_xact_callback(XactEvent event, void *arg)
{
   if (event == XACT_EVENT_ABORT)
   {
       audit_table_checked = false;
       audit_table_available = true;   /* re-probe rather than stay disabled */ 

       /*
        * The saved plan references the log table by OID.  If that table was
        * just rolled back out of existence -- or was dropped by another
        * session, which is what made this write fail -- the plan is stale
        * and every later attempt would fail on it.  Drop it so the next
        * write re-prepares.
        */
       audit_forget_plan();
   }
   else if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PREPARE)
   {
       /* A failed setup is retried in the next transaction. */
       audit_table_available = true;
   }

   /* Odoo actor names are looked up afresh in each transaction. */
   if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT ||
       event == XACT_EVENT_PREPARE)
       odoo_actor_cache_reset(event != XACT_EVENT_ABORT);
}




/* ================================================================
 * dbblue_audit_retention
 *
 * Held as text and parsed as an SQL interval rather than as a number of
 * seconds, so a retention policy can be stated the way people actually
 * express one: "90 days", "6 months", "7 years".
 *
 * Months and years are not expressible in seconds without lying about
 * them -- a month is not 30 days and a year is not 365 -- and an audit
 * retention rule of "keep seven years" that silently drifts by two days
 * per leap cycle is the wrong answer for anything a compliance auditor
 * will read.  An interval carries calendar semantics through to the
 * subtraction, so now() - interval '1 year' means what it says.
 * ================================================================ */
static Interval audit_retention_iv = {0, 0, 0};

/*
 * Parse without raising.  interval_in() would ereport on bad input, which
 * is unusable in a GUC check hook, so decode through the lower-level
 * routines that return an error code instead.
 */
static bool
audit_parse_retention(const char *str, Interval *result)
{
   char       *field[MAXDATEFIELDS];
   int         ftype[MAXDATEFIELDS];
   char        workbuf[MAXDATELEN + MAXDATEFIELDS];
   struct pg_itm_in itm_in;
   int         nf;
   int         dtype;
   int         dterr;
   int64       months;

   itm_in.tm_year = 0;
   itm_in.tm_mon = 0;
   itm_in.tm_mday = 0;
   itm_in.tm_usec = 0;

   dterr = ParseDateTime(str, workbuf, sizeof(workbuf), field, ftype,
                         MAXDATEFIELDS, &nf);
   if (dterr == 0)
       dterr = DecodeInterval(field, ftype, nf, INTERVAL_FULL_RANGE,
                              &dtype, &itm_in);
   if (dterr != 0 || dtype != DTK_DELTA)
       return false;

   months = (int64) itm_in.tm_year * MONTHS_PER_YEAR + itm_in.tm_mon;
   if (months > PG_INT32_MAX || months < PG_INT32_MIN)
       return false;

   /* A negative retention would delete rows from the future. */
   if (months < 0 || itm_in.tm_mday < 0 || itm_in.tm_usec < 0)
       return false;

   result->month = (int32) months;
   result->day = itm_in.tm_mday;
   result->time = itm_in.tm_usec;
   return true;
}

bool
dbblue_check_audit_retention(char **newval, void **extra, GucSource source)
{
   Interval    iv;
   Interval   *myextra;

   if (*newval == NULL || **newval == '\0' || strcmp(*newval, "0") == 0)
   {
       iv.month = 0;
       iv.day = 0;
       iv.time = 0;
   }
   else if (!audit_parse_retention(*newval, &iv))
   {
       GUC_check_errdetail("Expected an interval such as \"90 days\", \"6 months\" or \"2 min\", or 0 to keep everything.");
       return false;
   }

   myextra = (Interval *) guc_malloc(LOG, sizeof(Interval));
   if (myextra == NULL)
       return false;
   *myextra = iv;
   *extra = myextra;
   return true;
}

void
dbblue_assign_audit_retention(const char *newval, void *extra)
{
   audit_retention_iv = *((Interval *) extra);
}

static bool
audit_retention_is_set(void)
{
   return audit_retention_iv.month != 0 ||
       audit_retention_iv.day != 0 ||
       audit_retention_iv.time != 0;
}

/* ----------------------------------------------------------------
 * dbblue_audit_prune_expired
 *
 * Delete audit rows older than dbblue_audit_retention.
 *
 * Nothing in this module used to remove anything, so the log grew without
 * bound.  Pruning runs once per backend, the first time that backend
 * touches the log, and is capped at DBBLUE_AUDIT_PRUNE_BATCH rows so a long
 * backlog is worked off over many sessions instead of stalling one
 * statement behind a huge DELETE.
 *
 * A busy system with few, long-lived pooled connections will prune rarely;
 * there, a scheduled job calling the same DELETE is the better tool.  This
 * exists so the default configuration cannot grow forever unattended.
 *
 * Caller must hold an SPI connection and the elevated identity.
 * ---------------------------------------------------------------- */
int64
dbblue_audit_prune_batch(void)
{
   char        sql[512];
   int         spi_ret;

   if (!audit_retention_is_set())
       return 0;

   /*
    * Rebuilt from the parsed components rather than interpolating the
    * setting's text, so nothing the operator typed reaches the SQL.
    */
   snprintf(sql, sizeof(sql),
            "DELETE FROM dbblue.dbblue_audit_log WHERE id IN ("
            "  SELECT id FROM dbblue.dbblue_audit_log"
            /*
             * Schema-qualified, with secs cast to its real type, so that no
             * same-named function in a user-writable schema can be a closer
             * match even where search_path is not pinned (the pruner worker
             * pins it too).
             */
            "   WHERE logged_at < pg_catalog.now()"
            "       - pg_catalog.make_interval(months => %d,"
            "                                  days => %d,"
            "                                  secs => %.6f::pg_catalog.float8)"
            /*
             * Oldest first, in the order of dbblue_audit_log_logged_at_idx,
             * so the scan that finds expired rows also returns them sorted
             * and stops at the limit.  ORDER BY id needed a column the
             * filter's index does not sort by: with statistics taken while
             * the log held few expired rows, the planner read every expired
             * row through that index and sorted them all to keep one batch,
             * once per batch, so a backlog of millions took minutes.
             */
            "   ORDER BY logged_at LIMIT %d)",
            audit_retention_iv.month, audit_retention_iv.day,
            (double) audit_retention_iv.time / USECS_PER_SEC,
            DBBLUE_AUDIT_PRUNE_BATCH);

   spi_ret = SPI_execute(sql, false, 0);
   if (spi_ret < 0)
   {
       elog(WARNING, "dbblue_audit: could not prune expired rows: %d", spi_ret);
       return 0;
   }

   if (SPI_processed > 0)
       elog(DEBUG1, "dbblue_audit: pruned %llu audit row(s) older than %s",
            (unsigned long long) SPI_processed, dbblue_audit_retention);

   return (int64) SPI_processed;
}

/*
 * True when a retention period is configured.  Exposed so the retention
 * worker can skip its sweep entirely rather than issuing a DELETE that
 * can never match.
 */
bool
dbblue_audit_retention_is_active(void)
{
   return audit_retention_is_set();
}


/* ----------------------------------------------------------------
 * dbblue_audit_maybe_prune
 *
 * Run the retention sweep if enough time has passed since this backend
 * last ran one.
 *
 * It used to run only on a backend's first write to the log, which is not
 * a retention policy at all: a pooled connection that lives for days
 * swept once when it opened and never again, so rows sat far past their
 * retention while the setting claimed otherwise.
 *
 * The cadence follows the retention itself -- a quarter of it, clamped to
 * between 5 seconds and 5 minutes -- so a two-minute retention is swept
 * every thirty seconds while a seven-year one is not swept more than
 * every five minutes.
 *
 * Known limitation: the time of the last request is kept per backend and
 * starts at zero, so the first audited write of every new connection asks
 * for a sweep, and each pooled connection asks once per cadence.  A sweep
 * worker lives a few milliseconds and exits at once if another sweep of
 * the database is running, so this costs little with Odoo's pooled
 * connections; a tool that opens a new connection for every write starts
 * one worker per connection.  One timestamp per database in shared memory
 * would avoid it.
 *
 * The sweep itself runs in a background worker that this only starts
 * (DbblueAuditRequestPrune()), never in this backend's transaction: it used
 * to DELETE up to DBBLUE_AUDIT_PRUNE_BATCH rows here, slowing the Odoo
 * request that happened to run it, holding those row locks until the
 * request committed so that other requests' cleanups waited on them, and
 * risking deadlocks between two such deletes.  A database with no audited
 * DML relies on the launcher's timed sweeps instead.
 * ---------------------------------------------------------------- */
static TimestampTz audit_last_prune = 0;

static void
dbblue_audit_maybe_prune(void)
{
   TimestampTz now;
   long        cadence_s;
   int64       retention_s;

   if (!audit_retention_is_set())
       return;

   /* Approximate: only used to pick how often to sweep. */
   retention_s = (int64) audit_retention_iv.month * 30 * SECS_PER_DAY
       + (int64) audit_retention_iv.day * SECS_PER_DAY
       + audit_retention_iv.time / USECS_PER_SEC;

   cadence_s = (long) (retention_s / 4);
   if (cadence_s < 5)
       cadence_s = 5;
   if (cadence_s > 300)
       cadence_s = 300;

   now = GetCurrentTimestamp();
   if (audit_last_prune != 0 &&
       !TimestampDifferenceExceeds(audit_last_prune, now, cadence_s * 1000))
       return;

   /*
    * Stamp before asking, so the request is repeated on the cadence rather
    * than on every single audited row.
    */
   audit_last_prune = now;

   DbblueAuditRequestPrune();
}

/* ----------------------------------------------------------------
* dbblue_audit_ensure_log_table
*
* Creates dbblue_audit_log if it does not already exist.
* Uses CREATE TABLE IF NOT EXISTS so it is safe to call multiple
* times — but the static flag above means we only ever call it
* once per backend session.
* ---------------------------------------------------------------- */
static void dbblue_audit_ensure_log_table_guts(bool create);
static bool audit_log_create_objects(void);

/* What audit_log_state() found. */
typedef enum AuditLogState
{
   AUDIT_LOG_READY,            /* usable as it is */
   AUDIT_LOG_INCOMPLETE,       /* missing, or made by an older dbblue */
   AUDIT_LOG_FOREIGN,          /* not the bootstrap superuser's: refuse it */
} AuditLogState;

static const char *const audit_log_added_columns[] = {
   "odoo_create_uid", "odoo_write_uid", "odoo_created_by", "odoo_changed_by",
   "rel_schema"
};

/* Does the log lack a column added after the first release? */
static bool
audit_log_lacks_columns(Oid relid)
{
   for (int i = 0; i < lengthof(audit_log_added_columns); i++)
       if (get_attnum(relid, audit_log_added_columns[i]) == InvalidAttrNumber)
           return true;
   return false;
}

/* Does the log lack its logged_at index? */
static bool
audit_log_lacks_index(Oid nspoid)
{
   return !OidIsValid(get_relname_relid("dbblue_audit_log_logged_at_idx",
                                        nspoid));
}

/*
 * audit_log_state
 *
 * Is dbblue.dbblue_audit_log there and usable: an ordinary table that the
 * bootstrap superuser owns, in a schema it owns, with the Odoo columns and
 * the logged_at index?  Writing to it needs no other check, since rows are
 * written as the bootstrap superuser.
 *
 * Who may read it is not checked.  That is granted once, when the log is
 * created (audit_log_create_objects()), and is the administrator's to
 * change after that.  It used to be checked, to upgrade logs made by
 * pre-release builds, which granted nothing; but a REVOKE from PUBLIC
 * looked the same, so it was silently re-granted at the next new
 * connection, together with an ALTER TABLE whose lock stalled every
 * audited write while any transaction that had written to the log was
 * open.
 *
 * Read from the catalog caches rather than by SQL, because those see the
 * latest committed catalog state, and a query on pg_class would not: the
 * log may have just been created by the setup worker, after this
 * transaction's snapshot was taken -- always so for an Odoo request, which
 * runs at REPEATABLE READ.  The caller accepts invalidation messages first
 * when that matters.
 * ---------------------------------------------------------------- */
static AuditLogState
audit_log_state(void)
{
   Oid         nspoid;
   Oid         relid;
   HeapTuple   tup;
   Oid         owner;
   char        relkind;

   nspoid = get_namespace_oid("dbblue", true);
   if (!OidIsValid(nspoid))
       return AUDIT_LOG_INCOMPLETE;

   tup = SearchSysCache1(NAMESPACEOID, ObjectIdGetDatum(nspoid));
   if (!HeapTupleIsValid(tup))
       return AUDIT_LOG_INCOMPLETE;
   owner = ((Form_pg_namespace) GETSTRUCT(tup))->nspowner;
   ReleaseSysCache(tup);
   if (owner != BOOTSTRAP_SUPERUSERID)
       return AUDIT_LOG_FOREIGN;

   relid = get_relname_relid("dbblue_audit_log", nspoid);
   if (!OidIsValid(relid))
       return AUDIT_LOG_INCOMPLETE;

   tup = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
   if (!HeapTupleIsValid(tup))
       return AUDIT_LOG_INCOMPLETE;
   owner = ((Form_pg_class) GETSTRUCT(tup))->relowner;
   relkind = ((Form_pg_class) GETSTRUCT(tup))->relkind;
   ReleaseSysCache(tup);

   if (relkind != RELKIND_RELATION || owner != BOOTSTRAP_SUPERUSERID)
       return AUDIT_LOG_FOREIGN;

   /* A log made by an older dbblue: the setup adds what it lacks. */
   if (audit_log_lacks_columns(relid) || audit_log_lacks_index(nspoid))
       return AUDIT_LOG_INCOMPLETE;

   return AUDIT_LOG_READY;
}

/* How long a waiting writer gives the setup worker to get going. */
#define AUDIT_SETUP_STARTUP_TIMEOUT_MS  10000

/*
 * audit_log_setup_by_worker
 *
 * Create or upgrade the audit log in a short transaction of its own, run by
 * a background worker in this database, and wait for it to finish.  Returns
 * false if no worker could be started, in which case the caller does the
 * setup itself, as it always used to.
 *
 * Doing it in the user's own transaction, as before, made the new log part
 * of that transaction: a ROLLBACK TO SAVEPOINT -- which an Odoo import does
 * for every rejected record -- dropped it again while this backend still
 * believed it was there, so every later audited row failed; nobody else
 * could see it until that transaction committed, so every other first
 * writer waited for it, however long the import ran; and then failed with
 * a unique violation on pg_namespace, having tried to create the same
 * schema.  The worker commits within milliseconds, and setups run one at
 * a time (DbblueAuditLogSetupMain), so the second finds the log ready.
 *
 * The worker never waits longer than its lock_timeout, so a lock this
 * transaction holds cannot leave the two waiting for each other: the
 * setup fails instead, and the caller reports that.
 * ---------------------------------------------------------------- */
static bool
audit_log_setup_by_worker(void)
{
   BackgroundWorker worker;
   BackgroundWorkerHandle *handle;
   TimestampTz deadline;
   bool        started = false;

   if (!IsUnderPostmaster || IsParallelWorker())
       return false;

   memset(&worker, 0, sizeof(worker));
   worker.bgw_flags = BGWORKER_SHMEM_ACCESS |
       BGWORKER_BACKEND_DATABASE_CONNECTION;
   worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
   worker.bgw_restart_time = BGW_NEVER_RESTART;
   snprintf(worker.bgw_library_name, MAXPGPATH, "postgres");
   snprintf(worker.bgw_function_name, BGW_MAXLEN, "DbblueAuditLogSetupMain");
   snprintf(worker.bgw_name, BGW_MAXLEN, "dbblue audit log setup");
   snprintf(worker.bgw_type, BGW_MAXLEN, "dbblue audit log setup");
   worker.bgw_main_arg = ObjectIdGetDatum(MyDatabaseId);
   worker.bgw_notify_pid = MyProcPid;

   if (!RegisterDynamicBackgroundWorker(&worker, &handle))
       return false;

   deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
                                          AUDIT_SETUP_STARTUP_TIMEOUT_MS);
   for (;;)
   {
       BgwHandleStatus status;
       pid_t       pid;

       CHECK_FOR_INTERRUPTS();

       status = GetBackgroundWorkerPid(handle, &pid);
       if (status == BGWH_STOPPED)
           break;
       if (status == BGWH_POSTMASTER_DIED)
       {
           pfree(handle);
           return false;
       }
       if (status == BGWH_STARTED)
           started = true;
       else if (!started && GetCurrentTimestamp() >= deadline)
       {
           /* Never started: do it here instead. */
           TerminateBackgroundWorker(handle);
           pfree(handle);
           return false;
       }

       (void) WaitLatch(MyLatch,
                        WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                        100L, WAIT_EVENT_BGWORKER_SHUTDOWN);
       ResetLatch(MyLatch);
   }

   pfree(handle);
   return true;
}

/* Two-key advisory lock that serializes the setup workers of a database. */
#define AUDIT_SETUP_LOCK_KEY1   0x6462626C      /* "dbbl" */
#define AUDIT_SETUP_LOCK_KEY2   1

/*
 * DbblueAuditLogSetupMain
 *
 * The setup worker started by audit_log_setup_by_worker(): connect to the
 * database as the bootstrap superuser, create or upgrade the audit log in
 * one transaction, commit, exit.  Errors end the worker and go to the
 * server log; the waiting writer finds the log still not ready and says
 * so.
 * ---------------------------------------------------------------- */
void
DbblueAuditLogSetupMain(Datum main_arg)
{
   LOCKTAG     tag;

   BackgroundWorkerUnblockSignals();
   BackgroundWorkerInitializeConnectionByOid(DatumGetObjectId(main_arg),
                                             InvalidOid, 0);

   /* Superuser: resolve nothing from a user-writable schema. */
   SetConfigOption("search_path", "pg_catalog, pg_temp",
                   PGC_SUSET, PGC_S_SESSION);
   /* Never wait for long behind another session's lock; see above. */
   SetConfigOption("lock_timeout", "5s", PGC_SUSET, PGC_S_SESSION);

   SetCurrentStatementStartTimestamp();
   StartTransactionCommand();
   pgstat_report_activity(STATE_RUNNING, "dbblue audit: creating the audit log");

   /*
    * One setup at a time per database, taken before the snapshot so that a
    * second worker sees what the first committed: two writers that both
    * found no log start a worker each, and the second must find the log
    * ready rather than race to create the same schema.
    */
   SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, AUDIT_SETUP_LOCK_KEY1,
                        AUDIT_SETUP_LOCK_KEY2, 2);
   (void) LockAcquire(&tag, ExclusiveLock, false, false);

   PushActiveSnapshot(GetTransactionSnapshot());
   if (SPI_connect() != SPI_OK_CONNECT)
       elog(ERROR, "SPI_connect failed");

   if (audit_log_state() == AUDIT_LOG_INCOMPLETE &&
       !audit_log_create_objects())
       elog(ERROR, "dbblue_audit: the audit log could not be set up");

   SPI_finish();
   PopActiveSnapshot();
   CommitTransactionCommand();
   pgstat_report_activity(STATE_IDLE, NULL);

   proc_exit(0);
}

/*
 * Create the log table if needed, with the bootstrap superuser's rights.
 * Elevating covers the DDL as well as the insert: an ordinary role can
 * neither create the dbblue schema nor own the table, and failing that way
 * would abort the statement it was auditing.
 */
static void
dbblue_audit_ensure_log_table(void)
{
   AuditPriv   priv;
   MemoryContext oldcxt;
   ResourceOwner oldowner;
   AuditLogState state;
   bool        create;

   if (audit_table_checked)
       return;

   /*
    * Setup already failed in this transaction and, with
    * dbblue_audit_require_write off, the change went on unaudited.  Don't
    * try again until the transaction ends (the xact callback resets the
    * flag): retrying for every row cost a subtransaction, the DDL and a
    * WARNING each time, so a 100k-row UPDATE on a restored database whose
    * dbblue schema the Odoo role owns took 67 s instead of 0.3 s and sent
    * 100k warnings.  With require_write on, retry, so that the change is
    * refused rather than skipped.
    */
   if (!audit_table_available && !dbblue_audit_require_write)
       return;

   /*
    * Register the xact callback once per session; it resets these flags
    * when a transaction ends (see dbblue_audit_xact_callback).
    */
   if (!xact_callback_registered)
   {
       RegisterXactCallback(dbblue_audit_xact_callback, NULL);
       xact_callback_registered = true;
   }

   /* The common case, once per backend: the log is there and usable. */
   state = audit_log_state();
   if (state == AUDIT_LOG_READY)
   {
       audit_table_checked = true;
       audit_table_available = true;
       return;
   }

   /*
    * Missing, or made by an older dbblue: have a worker create or upgrade
    * it, committed at once and independent of this transaction.  Only if no
    * worker could be started is it done below, in this transaction, as it
    * always used to be.  A log that belongs to another role is refused
    * below with the reason; there is nothing to create.
    */
   if (state == AUDIT_LOG_INCOMPLETE && audit_log_setup_by_worker())
   {
       AcceptInvalidationMessages();   /* see the worker's catalog changes */
       if (audit_log_state() == AUDIT_LOG_READY)
       {
           audit_table_checked = true;
           audit_table_available = true;
           return;
       }
       create = false;         /* it failed: report it, don't redo it here */
   }
   else
       create = (state == AUDIT_LOG_INCOMPLETE);

   /*
    * Contained in a subtransaction, because everything inside can raise:
    * the DDL races another backend creating the same schema, a GRANT hits
    * an unexpected ownership, or the retention sweep trips over a trigger
    * or a full disk.  None of that should abort the statement being
    * audited -- and unlike the per-row write, this runs at most once per
    * backend, so the subtransaction costs nothing worth counting.
    */
   oldcxt = CurrentMemoryContext;
   oldowner = CurrentResourceOwner;

   BeginInternalSubTransaction(NULL);
   audit_priv_enter(&priv);

   PG_TRY();
   {
       dbblue_audit_ensure_log_table_guts(create);
       audit_priv_leave(&priv);
       ReleaseCurrentSubTransaction();
       MemoryContextSwitchTo(oldcxt);
       CurrentResourceOwner = oldowner;
   }
   PG_CATCH();
   {
       ErrorData  *edata;

       audit_priv_leave(&priv);
       MemoryContextSwitchTo(oldcxt);
       edata = CopyErrorData();
       FlushErrorState();
       RollbackAndReleaseCurrentSubTransaction();
       MemoryContextSwitchTo(oldcxt);
       CurrentResourceOwner = oldowner;

       audit_forget_plan();
       audit_table_checked = false;    /* retry in the next transaction */

       /*
        * Keep the cause's own hint, which says how to repair the log.  Never
        * point at dbblue_audit_require_write: it is internal, not a setting
        * for administrators.
        */
       if (dbblue_audit_require_write)
           ereport(ERROR,
                   (errcode(ERRCODE_INTERNAL_ERROR),
                    errmsg("dbblue_audit: could not prepare the audit log"),
                    errdetail("%s", edata->message),
                    edata->hint ? errhint("%s", edata->hint) : 0));

       ereport(WARNING,
               (errmsg("dbblue_audit: could not prepare the audit log: %s",
                       edata->message),
                errdetail("Changes to audited tables will not be recorded until this is resolved."),
                edata->hint ? errhint("%s", edata->hint) : 0));
       FreeErrorData(edata);
       audit_table_available = false;
   }
   PG_END_TRY();
}

/*
 * audit_verify_log_table_owner
 *
 * Refuse a dbblue schema or dbblue.dbblue_audit_log that the bootstrap
 * superuser does not own.
 *
 * Every audit row is written (and every expired row deleted) as the bootstrap
 * superuser, so the table must be one no other role controls.
 * CREATE ... IF NOT EXISTS silently adopts whatever already has the name,
 * though, and both can exist before the audit log first does: the database
 * owner can CREATE SCHEMA dbblue in a new database ahead of the first audited
 * write, and a dump restored by a non-superuser with --no-owner recreates the
 * schema and table under that role.  A schema's owner may drop any table in
 * it -- erasing the trail -- or put its own in its place, whose triggers,
 * column defaults or CHECK expressions would then run as the superuser on
 * every audited row.
 *
 * Raises ERROR, which dbblue_audit_ensure_log_table() turns into either a
 * refused statement or a WARNING, per dbblue_audit_require_write.  Caller
 * must hold an SPI connection.
 */
static void
audit_verify_log_table_owner(void)
{
   int         spi_ret;
   bool        isnull;
   Datum       d;
   Oid         nspowner;
   Oid         relowner = InvalidOid;
   char        relkind = '\0';

   /* read_only = false: must see a schema/table this transaction created */
   spi_ret = SPI_execute(
       "SELECT n.nspowner, c.relkind, c.relowner"
       "  FROM pg_catalog.pg_namespace n"
       "  LEFT JOIN pg_catalog.pg_class c"
       "         ON c.relnamespace = n.oid AND c.relname = 'dbblue_audit_log'"
       " WHERE n.nspname = 'dbblue'",
       false, 0);

   if (spi_ret != SPI_OK_SELECT || SPI_processed != 1)
       elog(ERROR, "could not look up schema \"dbblue\"");

   d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
   nspowner = isnull ? InvalidOid : DatumGetObjectId(d);

   if (nspowner != BOOTSTRAP_SUPERUSERID)
       ereport(ERROR,
               (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                errmsg("schema \"dbblue\" is owned by role \"%s\", not by the bootstrap superuser; refusing to keep the audit log in it",
                       OidIsValid(nspowner) ?
                       GetUserNameFromId(nspowner, true) : "?"),
                errhint("Rename the schema, for example with ALTER SCHEMA dbblue RENAME TO dbblue_restored, and a new audit log is created. Do not make the bootstrap superuser its owner: anything its current owner left in it would then run with superuser rights.")));

   d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
   if (!isnull)
       relkind = DatumGetChar(d);
   d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3, &isnull);
   if (!isnull)
       relowner = DatumGetObjectId(d);

   if (relkind != RELKIND_RELATION || relowner != BOOTSTRAP_SUPERUSERID)
       ereport(ERROR,
               (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                errmsg("\"dbblue.dbblue_audit_log\" is not an ordinary table owned by the bootstrap superuser; refusing to write the audit log to it"),
                errhint("Drop the conflicting object so the audit log can be created.")));
}

/*
 * Set the log up in this transaction (create), or -- when it cannot be
 * made usable from here -- raise the reason.  Runs as the bootstrap
 * superuser inside the caller's subtransaction, which turns an error into
 * a refused statement or a WARNING per dbblue_audit_require_write.
 */
static void
dbblue_audit_ensure_log_table_guts(bool create)
{
   if (SPI_connect() != SPI_OK_CONNECT)
   {
       elog(WARNING, "dbblue_audit: SPI_connect failed in ensure_log_table");
       return;
   }

   if (!create)
   {
       /*
        * It belongs to another role, which the owner check reports by name,
        * or else the setup worker failed and logged why.
        */
       if (OidIsValid(get_namespace_oid("dbblue", true)))
           audit_verify_log_table_owner();
       ereport(ERROR,
               (errmsg("the worker that sets up the audit log failed; the server log has the reason")));
   }

   if (audit_log_create_objects())
   {
       /*
        * Mark it done for this session only after success.
        * CommandCounterIncrement makes the new table visible
        * to subsequent SPI calls in the same transaction.
        */
       CommandCounterIncrement();
       audit_table_checked = true;

       /*
        * A failure earlier in this session (see the PG_CATCH in
        * dbblue_audit_ensure_log_table) cleared this, and only an aborted
        * transaction would otherwise set it again; once the log is usable,
        * this backend must resume auditing.
        */
       audit_table_available = true;
       elog(DEBUG1, "dbblue_audit: dbblue_audit_log table ensured");
   }

   SPI_finish();
}

/*
 * audit_log_create_objects
 *
 * Create the dbblue schema and the audit log, or bring a log made by an
 * older dbblue up to date (Odoo columns, index, grants).  Returns false if
 * a step reported failure without raising an error.  The caller holds an
 * SPI connection and runs as the bootstrap superuser: the setup worker, or
 * a writer for which no worker could be started.
 */
static bool
audit_log_create_objects(void)
{
   int spi_ret;
   Oid         nspoid;
   Oid         relid;
   bool        existed;

   /* Permissions are set only on a log created here; see below. */
   nspoid = get_namespace_oid("dbblue", true);
   existed = OidIsValid(nspoid) &&
       OidIsValid(get_relname_relid("dbblue_audit_log", nspoid));

   /*
    * Create the dbblue schema if it doesn't exist, then create the audit log
    * table in it. Using a dedicated schema prevents namespace collisions and
    * makes it clear that this is a system table.
    */
   spi_ret = SPI_execute(
       "CREATE SCHEMA IF NOT EXISTS dbblue",
       false, 0);

   if (spi_ret < 0)
   {
       elog(WARNING, "dbblue_audit: failed to create dbblue schema: %d", spi_ret);
       return false;
   }

   spi_ret = SPI_execute(
       "CREATE TABLE IF NOT EXISTS dbblue.dbblue_audit_log ("
       "    id          BIGSERIAL    PRIMARY KEY,"
       /*
        * The schema of the table rel_name names: without it a res_partner
        * in two schemas could not be told apart.  Null in rows written
        * before the column was added.
        */
       "    rel_schema  TEXT,"
       "    rel_name    TEXT         NOT NULL,"
       "    dml_op      TEXT         NOT NULL,"
       "    old_data    JSONB,"
       "    new_data    JSONB,"
       "    changed_by  TEXT         NOT NULL,"
       "    session_usr TEXT         NOT NULL,"
       "    client_addr TEXT,"
       "    logged_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),"
       /*
        * Odoo writes the acting user into every table as create_uid /
        * write_uid.  Those are res_users ids; the human-readable name lives
        * one join further on, in res_partner.  We record both the id and
        * the name resolved at the time of the change, so an audit row stays
        * meaningful even if the user is later renamed or removed.
        */
       "    odoo_create_uid INTEGER,"
       "    odoo_write_uid  INTEGER,"
       "    odoo_created_by TEXT,"
       "    odoo_changed_by TEXT"
       ")",
       false, 0);

   if (spi_ret < 0)
   {
       elog(WARNING, "dbblue_audit: failed to create dbblue_audit_log table: %d", spi_ret);
       return false;
   }

   /*
    * Both IF NOT EXISTS above may have adopted objects another role created
    * first.  Verify before altering, indexing, granting or writing anything.
    */
   audit_verify_log_table_owner();

   /* Make the schema and table visible to the lookups below. */
   CommandCounterIncrement();
   nspoid = get_namespace_oid("dbblue", false);
   relid = get_relname_relid("dbblue_audit_log", nspoid);

   /*
    * A log table created by an older dbblue lacks the four Odoo columns
    * above, or rel_schema.
    * Only when it does: ALTER TABLE takes an ACCESS EXCLUSIVE lock even when
    * every ADD COLUMN IF NOT EXISTS turns out to be a no-op, and so waits
    * for, and then blocks, every transaction writing to the log.
    */
   if (audit_log_lacks_columns(relid))
   {
       spi_ret = SPI_execute(
           "ALTER TABLE dbblue.dbblue_audit_log"
           "  ADD COLUMN IF NOT EXISTS odoo_create_uid INTEGER,"
           "  ADD COLUMN IF NOT EXISTS odoo_write_uid  INTEGER,"
           "  ADD COLUMN IF NOT EXISTS odoo_created_by TEXT,"
           "  ADD COLUMN IF NOT EXISTS odoo_changed_by TEXT,"
           "  ADD COLUMN IF NOT EXISTS rel_schema      TEXT",
           false, 0);

       if (spi_ret < 0)
           elog(WARNING, "dbblue_audit: failed to add the newer log columns: %d", spi_ret);
   }

   /*
    * The retention sweep filters on logged_at, and reports usually do too;
    * without this index both degrade into a seq scan of the whole trail.
    * Again only when missing: CREATE INDEX locks the table against writes
    * before it checks whether the index exists.
    */
   if (audit_log_lacks_index(nspoid))
   {
       spi_ret = SPI_execute(
           "CREATE INDEX IF NOT EXISTS dbblue_audit_log_logged_at_idx"
           "  ON dbblue.dbblue_audit_log (logged_at)",
           false, 0);

       if (spi_ret < 0)
           elog(WARNING, "dbblue_audit: could not create logged_at index: %d", spi_ret);
   }

   /*
    * Permissions are set when the log is created, and never again: after
    * that, who may read the trail is the administrator's decision, and a
    * REVOKE from PUBLIC must stay revoked.
    */
   if (existed)
       return true;

   /*
    * Nobody but the owner gets any privilege on the audit trail.
    *
    * Readable by everyone, writable by no one.
    *
    * First strip every default privilege from PUBLIC, then grant back exactly
    * the read-only ones.  No INSERT, UPDATE, DELETE or TRUNCATE is granted, so
    * -- since audit rows are written by the bootstrap superuser, never by the
    * invoking user (see dbblue_audit_write()) -- no role can forge, alter or
    * erase an entry: the trail cannot be tampered with.
    *
    * SELECT, though, IS granted to PUBLIC, and deliberately so.  A
    * non-superuser pg_dump (the path Odoo's own backup takes) acquires an
    * ACCESS SHARE lock on every table it dumps, which requires SELECT; without
    * it the whole dump aborts with "permission denied for schema dbblue" the
    * moment this schema exists, so the audited database can no longer be
    * backed up by anyone but a superuser.  Granting read access lets every
    * role's backup include the trail.  The trade-off is accepted: any role
    * that can connect can also read the trail, including old_data/new_data for
    * tables it cannot otherwise query -- redact sensitive columns with
    * dbblue_audit_exclude_columns where that matters, or REVOKE SELECT from
    * PUBLIC and grant it to the roles whose backups need it.
    *
    * USAGE (not CREATE) on the schema and SELECT (not USAGE/UPDATE) on the
    * sequence are the read-only halves pg_dump needs to reference the schema
    * and read the sequence value; neither lets a role create objects here or
    * advance the sequence.
    */
   spi_ret = SPI_execute(
       "REVOKE ALL ON dbblue.dbblue_audit_log FROM public",
       false, 0);

   if (spi_ret >= 0)
       spi_ret = SPI_execute("REVOKE ALL ON SCHEMA dbblue FROM public",
                             false, 0);

   if (spi_ret >= 0)
       spi_ret = SPI_execute(
           "REVOKE ALL ON ALL SEQUENCES IN SCHEMA dbblue FROM public",
           false, 0);

   if (spi_ret >= 0)
       spi_ret = SPI_execute("GRANT USAGE ON SCHEMA dbblue TO public",
                             false, 0);

   if (spi_ret >= 0)
       spi_ret = SPI_execute(
           "GRANT SELECT ON dbblue.dbblue_audit_log TO public",
           false, 0);

   if (spi_ret >= 0)
       spi_ret = SPI_execute(
           "GRANT SELECT ON ALL SEQUENCES IN SCHEMA dbblue TO public",
           false, 0);

   if (spi_ret < 0)
   {
       elog(WARNING, "dbblue_audit: failed to set table permissions: %d", spi_ret);
       return false;
   }

   return true;
}


/* ================================================================
 * dbblue_audit_database
 *
 * Restricts auditing to named databases.  Empty (the default) means every
 * database in the cluster, which is how the feature behaved before this
 * existed.
 *
 * Note that PostgreSQL can already do this without any help --
 * "ALTER DATABASE odoo SET dbblue_audit_enabled = on" scopes any of these
 * settings to one database, and ALTER ROLE ... IN DATABASE goes finer
 * still.  This setting exists because it states the intent in one place
 * that survives a dump and reload of the settings, and because it matches
 * the shape of dbblue_repack_database and
 * dbblue_auto_index_suggestion_database.
 *
 * Precedence, since two mechanisms can now disagree: this is an additional
 * filter, never an override.  A database excluded here is not audited even
 * if ALTER DATABASE turned dbblue_audit_enabled on for it; a database
 * listed here is still not audited if dbblue_audit_enabled is off or
 * dbblue_audit_tables is empty.  Every condition must hold.
 *
 * The answer cannot change within a backend -- a session's database is
 * fixed -- so it is computed once and only recomputed if the setting
 * itself changes.
 * ================================================================ */
static int audit_db_match = -1;     /* -1 unknown, 0 no, 1 yes */

void
dbblue_assign_audit_database(const char *newval, void *extra)
{
   audit_db_match = -1;
}

static bool
audit_database_matches(void)
{
   char       *dbname;
   char       *rawstring;
   List       *elemlist;
   ListCell   *lc;

   if (audit_db_match >= 0)
       return audit_db_match == 1;

   if (dbblue_audit_database == NULL || dbblue_audit_database[0] == '\0')
   {
       audit_db_match = 1;
       return true;
   }

   /* Not connected to a database yet; decide later. */
   if (!OidIsValid(MyDatabaseId))
       return false;

   dbname = get_database_name(MyDatabaseId);
   if (dbname == NULL)
       return false;

   audit_db_match = 0;

   /*
    * SplitGUCList(), not SplitIdentifierString(): the latter downcases
    * unquoted names, so a database created as "ACME" (as Odoo does) was
    * looked up as "acme" and never audited.  Names match exactly, as with
    * dbblue_backup_databases; a quoted name still works.
    */
   rawstring = pstrdup(dbblue_audit_database);
   if (SplitGUCList(rawstring, ',', &elemlist))
   {
       foreach(lc, elemlist)
       {
           if (strcmp((const char *) lfirst(lc), dbname) == 0)
           {
               audit_db_match = 1;
               break;
           }
       }
   }
   pfree(rawstring);
   list_free(elemlist);
   pfree(dbname);

   return audit_db_match == 1;
}

/* ----------------------------------------------------------------
 * dbblue_audit_active
 *
 * The cheapest possible "is there anything to do?" test, meant to be the
 * first thing every capture entry point asks.
 *
 * It matters because these entry points are called once per modified row
 * for every DML statement in the system, audited or not.  Anything done
 * before this returns false -- a syscache lookup for the schema name, a
 * pstrdup of a GUC, building a List -- is paid by every row of every
 * UPDATE and DELETE on the instance, including the overwhelmingly common
 * case where nothing is configured for auditing at all.
 * ---------------------------------------------------------------- */
static inline bool
dbblue_audit_active(int op)
{
   if (audit_in_progress)
       return false;
   if (!dbblue_audit_enabled)
       return false;

   /*
    * session_replication_role = replica marks DML that is data movement
    * rather than user activity: a replication apply worker, a bulk reload,
    * or dbblue_partition's batch migration, which sets it precisely so the
    * migrated rows are not treated as new data.  Auditing those would bury
    * the real trail -- converting one Odoo table writes an audit row per
    * existing row -- and would record a migration as though a user had
    * typed it.  Setting this role is superuser-only, and a superuser can
    * already turn auditing off outright, so skipping here weakens nothing.
    */
   if (SessionReplicationRole == SESSION_REPLICATION_ROLE_REPLICA)
       return false;
   if (dbblue_audit_tables == NULL || dbblue_audit_tables[0] == '\0')
       return false;
   if (!dbblue_audit_operation_is_tracked(op))
       return false;
   return audit_database_matches();
}

/* ----------------------------------------------------------------
* dbblue_audit_table_is_tracked
*
* Returns true if table_name appears in the comma-separated
* dbblue_audit_tables GUC value.
*
* Always returns false for the audit log table itself to prevent
* recursive audit logging.
* ---------------------------------------------------------------- */
/*
* dbblue_audit_tables, parsed once by its check hook and kept as the GUC's
* extra, so a bad entry is rejected when the setting is changed and the
* per-row path only compares names.
*
* The list used to be split with SplitIdentifierString() for every audited
* row, and a parse failure returned "not tracked" for every table: one
* entry such as "Sales".orders silently turned off all auditing.  That
* also treated "schema.table" as one identifier, cut to 63 bytes as a
* whole, so a qualified name with a table name over 56 characters never
* matched.  Each entry is now parsed as a SQL name, like
* dbblue_repack_tables: unquoted parts are folded to lower case, quoted
* ones kept as written, and schema and table are each limited to
* NAMEDATALEN - 1 bytes on their own.  Wildcards are not supported, and
* are rejected rather than matching nothing.
*/
typedef struct AuditTableEntry
{
   bool        qualified;      /* false: matches the table in any schema */
   char        schema[NAMEDATALEN];
   char        table[NAMEDATALEN];
} AuditTableEntry;

typedef struct AuditTableList
{
   int         nentries;
   AuditTableEntry entries[FLEXIBLE_ARRAY_MEMBER];
} AuditTableList;

static AuditTableList *audit_tables = NULL;

/*
 * Per-relation answers of dbblue_audit_table_is_tracked().
 *
 * Every changed row of every table asks whether its table is audited.  For
 * an ordinary table that is a few name comparisons, but for a partition
 * whose own name is not listed it meant reading its ancestors from the
 * catalogs -- for every row, although the answer cannot change between
 * rows.  A 500,000-row UPDATE of a partitioned table took 3.6 s instead of
 * 1.1 s, even with only some other table audited.  Now each relation's
 * answer is worked out once and kept until anything it depends on may have
 * changed: dbblue_audit_tables itself, any relation (a rename, ATTACH or
 * DETACH PARTITION, a drop), or a schema (a rename).  Those mark the cache
 * stale, and the next lookup empties it; the callbacks only set the flag,
 * since they can run in the middle of a lookup.
 */
typedef struct AuditTrackedEntry
{
   Oid         relid;          /* hash key */
   bool        tracked;
   char        schema[NAMEDATALEN];    /* if tracked: logged under */
   char        name[NAMEDATALEN];      /*   schema.name */
} AuditTrackedEntry;

static HTAB *audit_tracked_cache = NULL;
static bool audit_tracked_stale = false;

/* GUC check hook for dbblue_audit_tables. */
bool
dbblue_check_audit_tables(char **newval, void **extra, GucSource source)
{
   const char *p = (*newval != NULL) ? *newval : "";
   int         capacity = 1;
   AuditTableList *list;

   /* One entry per comma at most, plus one. */
   for (const char *c = p; *c; c++)
      if (*c == ',')
         capacity++;

   list = (AuditTableList *)
      guc_malloc(LOG, offsetof(AuditTableList, entries) +
                 capacity * sizeof(AuditTableEntry));
   if (list == NULL)
      return false;
   list->nentries = 0;

   while (*p != '\0')
   {
      const char *start;
      const char *end;
      bool        inquote = false;
      char        badch = '\0';
      char       *item;
      List       *names;
      AuditTableEntry *e;
      ErrorSaveContext escontext = {T_ErrorSaveContext};

      while (scanner_isspace(*p))
         p++;
      start = p;

      /* Find the end of this entry: the next comma outside double quotes. */
      for (; *p != '\0' && (inquote || *p != ','); p++)
      {
         if (*p == '"')
            inquote = !inquote;     /* "" inside quotes toggles twice */
         else if (!inquote && badch == '\0' &&
                  !IS_HIGHBIT_SET(*p) && !isalnum((unsigned char) *p) &&
                  *p != '_' && *p != '$' && *p != '.' &&
                  !scanner_isspace(*p))
            badch = *p;
      }
      end = p;
      while (end > start && scanner_isspace(end[-1]))
         end--;
      if (*p == ',')
         p++;

      /* Ignore empty entries, such as after a trailing comma. */
      if (end == start)
         continue;
      item = pnstrdup(start, end - start);

      if (badch == '*' || badch == '%' || badch == '?')
      {
         GUC_check_errdetail("Entry \"%s\" contains a wildcard, which is not supported.",
                             item);
         GUC_check_errhint("List each table by name, as table or schema.table.");
         guc_free(list);
         return false;
      }

      names = NIL;
      if (badch == '\0')
         names = stringToQualifiedNameList(item, (Node *) &escontext);
      if (badch != '\0' || escontext.error_occurred ||
          list_length(names) > 2)
      {
         GUC_check_errdetail("Entry \"%s\" is not a valid table or schema.table name.",
                             item);
         guc_free(list);
         return false;
      }

      e = &list->entries[list->nentries++];
      e->qualified = (list_length(names) == 2);
      strlcpy(e->schema, e->qualified ? strVal(linitial(names)) : "",
              NAMEDATALEN);
      strlcpy(e->table, strVal(llast(names)), NAMEDATALEN);
      pfree(item);
   }

   *extra = list;
   return true;
}

/* GUC assign hook for dbblue_audit_tables. */
void
dbblue_assign_audit_tables(const char *newval, void *extra)
{
   audit_tables = (AuditTableList *) extra;
   audit_tracked_stale = true;
}

static void
audit_tracked_inval_rel(Datum arg, Oid relid)
{
   audit_tracked_stale = true;
}

static void
audit_tracked_inval_nsp(Datum arg, SysCacheIdentifier cacheid, uint32 hashvalue)
{
   audit_tracked_stale = true;
}

/* The cached answer for relid, or NULL if not worked out yet. */
static AuditTrackedEntry *
audit_tracked_lookup(Oid relid)
{
   if (audit_tracked_stale)
   {
       if (audit_tracked_cache != NULL)
       {
           hash_destroy(audit_tracked_cache);
           audit_tracked_cache = NULL;
       }
       audit_tracked_stale = false;
   }
   if (audit_tracked_cache == NULL)
       return NULL;
   return (AuditTrackedEntry *) hash_search(audit_tracked_cache, &relid,
                                            HASH_FIND, NULL);
}

static void
audit_tracked_store(Oid relid, bool tracked, const char *schema,
                    const char *name)
{
   static bool callbacks_registered = false;
   AuditTrackedEntry *entry;

   if (audit_tracked_cache == NULL)
   {
       HASHCTL     ctl;

       if (!callbacks_registered)
       {
           CacheRegisterRelcacheCallback(audit_tracked_inval_rel, (Datum) 0);
           CacheRegisterSyscacheCallback(NAMESPACEOID,
                                         audit_tracked_inval_nsp, (Datum) 0);
           callbacks_registered = true;
       }

       ctl.keysize = sizeof(Oid);
       ctl.entrysize = sizeof(AuditTrackedEntry);
       ctl.hcxt = TopMemoryContext;
       audit_tracked_cache = hash_create("dbblue audit tracked tables", 64,
                                         &ctl,
                                         HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
   }

   entry = (AuditTrackedEntry *) hash_search(audit_tracked_cache, &relid,
                                             HASH_ENTER, NULL);
   entry->tracked = tracked;
   strlcpy(entry->schema, (tracked && schema) ? schema : "", NAMEDATALEN);
   strlcpy(entry->name, (tracked && name) ? name : "", NAMEDATALEN);
}

/*
* Match one relation name against the parsed dbblue_audit_tables list.
*
* schema_inout caches the namespace name so a configuration written with
* bare names never pays for the lookup: only a schema-qualified entry
* whose table name matches needs it.
*/
static bool
audit_match_name(Oid nspoid, const char *table_name,
                 const char **schema_inout)
{
   if (audit_tables == NULL)
      return false;

   for (int i = 0; i < audit_tables->nentries; i++)
   {
      const AuditTableEntry *e = &audit_tables->entries[i];

      if (strcmp(e->table, table_name) != 0)
         continue;
      if (!e->qualified)
         return true;

      if (*schema_inout == NULL)
         *schema_inout = get_namespace_name(nspoid);
      if (*schema_inout != NULL && strcmp(e->schema, *schema_inout) == 0)
         return true;
   }

   return false;
}


bool
dbblue_audit_table_is_tracked(Relation rel, const char **schema_out,
                              const char **name_out)
{
   const char *table_name = RelationGetRelationName(rel);
   const char *schema_name = NULL;     /* resolved only if actually needed */
   const char *matched_name = NULL;
   Oid         matched_nsp = InvalidOid;
   bool        tracked = false;
   AuditTrackedEntry *cached;

   if (!dbblue_audit_enabled)
      return false;
   if (dbblue_audit_tables == NULL || dbblue_audit_tables[0] == '\0')
      return false;

   /* Never audit the audit table itself */
   if (strcmp(table_name, "dbblue_audit_log") == 0)
      return false;

   /*
    * Nor a foreign or temporary table, even when listed.  A foreign table's
    * rows live on another server: changes made there directly never pass
    * through here, and the remote commit is not atomic with the audit row,
    * so the trail could only ever be partial -- and it was already, since
    * rows a foreign data wrapper inserts in batches were never captured.
    * Audit the table where it is stored instead.  A temporary table's rows
    * are private to one session and gone when it ends; a bare entry such as
    * "res_partner" would otherwise also match a script's
    * CREATE TEMP TABLE res_partner and fill the permanent log with it.
    */
   if (rel->rd_rel->relkind == RELKIND_FOREIGN_TABLE ||
       rel->rd_rel->relpersistence == RELPERSISTENCE_TEMP)
      return false;

   /* Worked out already for an earlier row?  See audit_tracked_cache. */
   cached = audit_tracked_lookup(RelationGetRelid(rel));
   if (cached != NULL)
   {
      if (!cached->tracked)
         return false;
      /* Copies: a later invalidation may empty the cache under the caller. */
      if (schema_out != NULL)
         *schema_out = pstrdup(cached->schema);
      if (name_out != NULL)
         *name_out = pstrdup(cached->name);
      return true;
   }

   /*
    * An entry may be written either qualified ("public.orders") or bare
    * ("orders").  A qualified entry matches only that schema; a bare one
    * matches the table in any schema, which is what entries written before
    * schema support meant, so existing configurations keep working.
    */
   if (audit_match_name(RelationGetNamespace(rel), table_name,
                        &schema_name))
   {
      tracked = true;
      matched_name = table_name;
      matched_nsp = RelationGetNamespace(rel);
   }
   else if (rel->rd_rel->relispartition)
   {
      /*
       * A partition is audited when any ancestor is listed.  Without this,
       * partitioning an audited table silently stops auditing it: DML is
       * routed to the leaf, whose name is not the one that was configured.
       * dbblue_partition does exactly that -- it renames the original away
       * and creates the partitioned parent under the original name -- so a
       * conversion would otherwise disable the audit trail on the busiest
       * tables, with no error and no warning.
       *
       * The row is recorded under the matched ancestor's name rather than
       * the leaf's, so the trail stays continuous across a conversion and
       * queries written against the configured name keep working.  Only a
       * partition reaches this path, so an ordinary table pays nothing.
       */
      List       *ancestors = get_partition_ancestors(RelationGetRelid(rel));
      ListCell   *alc;

      foreach(alc, ancestors)
      {
         Oid         aoid = lfirst_oid(alc);
         char       *aname = get_rel_name(aoid);
         const char *aschema = NULL;

         if (aname == NULL)
            continue;         /* ancestor dropped concurrently */

         if (audit_match_name(get_rel_namespace(aoid), aname,
                              &aschema))
         {
            tracked = true;
            matched_name = aname;
            matched_nsp = get_rel_namespace(aoid);
            schema_name = aschema;
            break;
         }

         pfree(aname);
      }

      list_free(ancestors);
   }

   if (tracked && schema_name == NULL)
      schema_name = get_namespace_name(matched_nsp);
   audit_tracked_store(RelationGetRelid(rel), tracked, schema_name,
                       matched_name);

   if (tracked)
   {
      if (schema_out != NULL)
         *schema_out = schema_name;
      if (name_out != NULL)
         *name_out = matched_name;
   }
   return tracked;
}


/* ================================================================
 * dbblue_audit_exclude_columns, parsed
 *
 * The list used to be re-parsed for every column of every audited row --
 * a pstrdup, a SplitIdentifierString and a List walk, 61 times per row on
 * an Odoo-width table.  Turning on redaction, the security feature, nearly
 * doubled the cost of auditing.  It is parsed once now and rebuilt only
 * when the setting changes.
 *
 * Parsing is done here rather than with SplitIdentifierString because that
 * folds unquoted text to lower case *and discards the quotes*, which left
 * no way at all to name a column created as "MixedCase".  These entries
 * follow ordinary SQL identifier rules instead: unquoted components fold to
 * lower case, a double-quoted component keeps its case verbatim.
 * ================================================================ */
typedef struct AuditExcludeEntry
{
   char       *schema;         /* NULL when the entry is unqualified */
   char       *table;          /* "*" matches every audited table */
   char       *column;
   bool        validated;      /* has its column been checked to exist */
} AuditExcludeEntry;

static AuditExcludeEntry *exclude_entries = NULL;
static int  exclude_nentries = 0;
static bool exclude_cache_valid = false;

/*
 * Copy one dotted component, applying SQL identifier folding: "Quoted"
 * keeps its case, anything else is lower-cased.  Returns NULL for an empty
 * component.
 */
static char *
audit_fold_component(const char *start, const char *end)
{
   size_t      len;
   char       *out;
   size_t      i;

   while (start < end && (*start == ' ' || *start == '\t'))
       start++;
   while (end > start && (end[-1] == ' ' || end[-1] == '\t'))
       end--;

   if (start >= end)
       return NULL;

   if (*start == '"' && end[-1] == '"' && end - start >= 2)
   {
       start++;
       end--;
       len = (size_t) (end - start);
       out = (char *) MemoryContextAlloc(TopMemoryContext, len + 1);
       memcpy(out, start, len);
       out[len] = '\0';
       return out;            /* quoted: verbatim */
   }

   len = (size_t) (end - start);
   out = (char *) MemoryContextAlloc(TopMemoryContext, len + 1);
   for (i = 0; i < len; i++)
       out[i] = pg_tolower((unsigned char) start[i]);
   out[len] = '\0';
   return out;
}

static void
audit_exclude_reset(void)
{
   int         i;

   for (i = 0; i < exclude_nentries; i++)
   {
       if (exclude_entries[i].schema)
           pfree(exclude_entries[i].schema);
       pfree(exclude_entries[i].table);
       pfree(exclude_entries[i].column);
   }
   if (exclude_entries)
       pfree(exclude_entries);
   exclude_entries = NULL;
   exclude_nentries = 0;
}

/*
 * Trim blanks around one dotted component, [*start, *end).
 */
static void
audit_component_trim(const char **start, const char **end)
{
   while (*start < *end && (**start == ' ' || **start == '\t'))
       (*start)++;
   while (*end > *start && ((*end)[-1] == ' ' || (*end)[-1] == '\t'))
       (*end)--;
}

/*
 * Split the entry of dbblue_audit_exclude_columns at *pp -- up to the next
 * comma outside double quotes -- into its dotted components, and move *pp
 * past it and its comma.  The first three components are returned in comp
 * and compend.  Returns how many components there are (more than three for
 * an entry with too many), or 0 for an empty or blank entry, which is
 * ignored.  *unterminated is set if a double quote is left open.
 *
 * Shared by the check hook and the parser, so that what is accepted is
 * exactly what is parsed.
 */
static int
audit_exclude_split(const char **pp, const char *comp[3],
                   const char *compend[3], bool *unterminated)
{
   const char *p = *pp;
   bool        inquote = false;
   bool        blank = true;
   int         ncomp = 1;

   comp[0] = p;
   for (; *p != '\0' && (inquote || *p != ','); p++)
   {
       if (*p != ' ' && *p != '\t')
           blank = false;
       if (*p == '"')
           inquote = !inquote;
       else if (*p == '.' && !inquote)
       {
           if (ncomp < 3)
           {
               compend[ncomp - 1] = p;
               comp[ncomp] = p + 1;
           }
           ncomp++;
       }
   }
   if (ncomp <= 3)
       compend[ncomp - 1] = p;

   *unterminated = inquote;
   *pp = (*p == ',') ? p + 1 : p;

   return blank ? 0 : ncomp;
}

/*
 * Why an entry split by audit_exclude_split() can never match a column, or
 * NULL if it is valid.  A bare column name is valid: it applies to every
 * audited table, as "*.column" does.  It used to be skipped without a word,
 * so 'password' looked accepted while every password went into the log in
 * plain text, readable by any role that can connect; for the setting whose
 * job is keeping secrets out of the log, an entry that silently does
 * nothing is the worst outcome.  So it now does what it plainly means, and
 * an entry that cannot mean anything is refused when the setting is changed.
 */
static const char *
audit_exclude_entry_problem(int ncomp, const char *comp[3],
                           const char *compend[3], bool unterminated)
{
   int         i;

   if (unterminated)
       return "has an unterminated double quote";
   if (ncomp > 3)
       return "has more than three dotted parts";

   for (i = 0; i < ncomp; i++)
   {
       const char *a = comp[i];
       const char *b = compend[i];

       audit_component_trim(&a, &b);
       if (a >= b || (b - a == 2 && a[0] == '"' && a[1] == '"'))
           return "has an empty part";

       /* "*" stands for the table only, never the schema or the column */
       if (b - a == 1 && *a == '*' && !(ncomp >= 2 && i == ncomp - 2))
           return "uses * other than in place of the table";
   }
   return NULL;
}

/*
 * Rebuild the parsed list if the setting has changed since last time.
 */
static void
audit_exclude_refresh(void)
{
   const char *p;
   int         capacity;

   if (exclude_cache_valid)
       return;

   audit_exclude_reset();
   exclude_cache_valid = true;

   if (dbblue_audit_exclude_columns == NULL ||
       dbblue_audit_exclude_columns[0] == '\0')
       return;

   /* One entry per comma at most, plus one. */
   capacity = 1;
   for (p = dbblue_audit_exclude_columns; *p; p++)
       if (*p == ',')
           capacity++;
   exclude_entries = (AuditExcludeEntry *)
       MemoryContextAllocZero(TopMemoryContext,
                              capacity * sizeof(AuditExcludeEntry));

   p = dbblue_audit_exclude_columns;
   while (*p != '\0')
   {
       const char *comp[3];
       const char *compend[3];
       bool        unterminated;
       int         ncomp;
       AuditExcludeEntry *e;

       ncomp = audit_exclude_split(&p, comp, compend, &unterminated);

       /* blank; or invalid, which the check hook refuses beforehand */
       if (ncomp == 0 ||
           audit_exclude_entry_problem(ncomp, comp, compend,
                                       unterminated) != NULL)
           continue;

       e = &exclude_entries[exclude_nentries++];
       if (ncomp == 1)
       {
           /* a bare column name: every audited table, as "*.column" */
           e->schema = NULL;
           e->table = MemoryContextStrdup(TopMemoryContext, "*");
           e->column = audit_fold_component(comp[0], compend[0]);
       }
       else if (ncomp == 2)
       {
           e->schema = NULL;
           e->table = audit_fold_component(comp[0], compend[0]);
           e->column = audit_fold_component(comp[1], compend[1]);
       }
       else
       {
           e->schema = audit_fold_component(comp[0], compend[0]);
           e->table = audit_fold_component(comp[1], compend[1]);
           e->column = audit_fold_component(comp[2], compend[2]);
       }
   }
}

/*
 * Keep in *best the name, of those offered one by one, nearest to want by
 * edit distance, if near enough to be a likely misspelling of it.
 */
static void
audit_nearest_column(const char *want, const char *cand,
                     int *bestd, const char **best)
{
   int         wlen = strlen(want);
   int         maxd = (wlen <= 4) ? 1 : (wlen <= 8) ? 2 : 3;
   int         d;

   if (*best != NULL)
       maxd = Min(maxd, *bestd - 1);
   if (maxd < 1)
       return;
   d = varstr_levenshtein_less_equal(want, wlen, cand, strlen(cand),
                                     1, 1, 1, maxd, true);
   if (d <= maxd)
   {
       *bestd = d;
       *best = cand;
   }
}

/*
 * Does an exclude entry name a table of this database that lacks its
 * column?  The runtime check, audit_exclude_check_table(), only sees a
 * misspelt column once an audited row of that table is written, and then
 * only warns in the server log, while the column is written in clear: an
 * operator who set "users.password_hsah" saw no error.  This lets the
 * check hook say so when the setting is made.
 *
 * True, with the table's schema and name and the nearest existing column
 * (NULL if none is close) in palloc'd strings, when at least one ordinary
 * or partitioned table matches the entry and none has the column.  An
 * entry naming no table here is fine: it may be meant for another
 * database, or for a table not created yet.  Needs a transaction in a
 * database; the caller checks.
 */
static bool
audit_exclude_column_missing(int ncomp, const char *comp[3],
                             const char *compend[3],
                             char **nspname, char **relname,
                             char **column, char **nearest)
{
   char       *schema = NULL;
   char       *table;
   char       *col;
   List       *relids = NIL;
   bool        missing = false;

   *nearest = NULL;
   if (ncomp < 2)
       return false;           /* a bare column: every table, "*" */
   if (ncomp == 3)
       schema = audit_fold_component(comp[0], compend[0]);
   table = audit_fold_component(comp[ncomp - 2], compend[ncomp - 2]);
   col = audit_fold_component(comp[ncomp - 1], compend[ncomp - 1]);
   if (table == NULL || col == NULL || strcmp(table, "*") == 0)
       goto done;

   if (schema != NULL)
   {
       Oid         nsp = get_namespace_oid(schema, true);
       Oid         relid = OidIsValid(nsp) ? get_relname_relid(table, nsp) : InvalidOid;

       if (OidIsValid(relid))
           relids = list_make1_oid(relid);
   }
   else
   {
       /* A bare table name matches that table in every schema. */
       CatCList   *list = SearchSysCacheList1(RELNAMENSP, CStringGetDatum(table));

       for (int i = 0; i < list->n_members; i++)
           relids = lappend_oid(relids,
                                ((Form_pg_class) GETSTRUCT(&list->members[i]->tuple))->oid);
       ReleaseSysCacheList(list);
   }

   foreach_oid(relid, relids)
   {
       char        relkind = get_rel_relkind(relid);
       char        persistence = get_rel_persistence(relid);

       /* Only what can be audited: see dbblue_audit_table_is_tracked(). */
       if ((relkind != RELKIND_RELATION && relkind != RELKIND_PARTITIONED_TABLE) ||
           persistence == RELPERSISTENCE_TEMP)
           continue;
       if (get_attnum(relid, col) != InvalidAttrNumber)
       {
           missing = false;
           break;              /* one table has it: the entry works there */
       }
       if (!missing)
       {
           CatCList   *atts = SearchSysCacheList1(ATTNUM, ObjectIdGetDatum(relid));
           const char *best = NULL;
           int         bestd = 0;

           missing = true;
           *nspname = get_namespace_name(get_rel_namespace(relid));
           *relname = get_rel_name(relid);
           *column = pstrdup(col);
           for (int i = 0; i < atts->n_members; i++)
           {
               Form_pg_attribute att = (Form_pg_attribute) GETSTRUCT(&atts->members[i]->tuple);

               if (att->attnum > 0 && !att->attisdropped)
                   audit_nearest_column(col, NameStr(att->attname), &bestd, &best);
           }
           if (best != NULL)
               *nearest = pstrdup(best);
           ReleaseSysCacheList(atts);
       }
   }
   if (!missing && *nearest != NULL)
   {
       pfree(*nearest);
       *nearest = NULL;
   }

done:
   list_free(relids);
   if (schema)
       pfree(schema);
   if (table)
       pfree(table);
   if (col)
       pfree(col);
   return missing;
}

/*
 * GUC check hook for dbblue_audit_exclude_columns: refuse an entry that
 * could never match a column (see audit_exclude_entry_problem()), naming
 * it, instead of accepting it and redacting nothing.
 */
bool
dbblue_check_audit_exclude_columns(char **newval, void **extra,
                                  GucSource source)
{
   const char *p = (*newval != NULL) ? *newval : "";

   while (*p != '\0')
   {
       const char *item = p;
       const char *comp[3];
       const char *compend[3];
       bool        unterminated;
       int         ncomp;
       const char *problem;

       ncomp = audit_exclude_split(&p, comp, compend, &unterminated);
       if (ncomp == 0)
           continue;
       problem = audit_exclude_entry_problem(ncomp, comp, compend,
                                             unterminated);
       if (problem != NULL)
       {
           const char *a = item;
           const char *b = (p > item && p[-1] == ',' && !unterminated) ? p - 1 : p;

           audit_component_trim(&a, &b);
           GUC_check_errdetail("Entry \"%.*s\" %s.", (int) (b - a), a, problem);
           GUC_check_errhint("Write each entry as column, table.column, schema.table.column or *.column; a bare column name applies to every audited table.");
           return false;
       }

       /*
        * A column the named table does not have is redacted nowhere, and
        * the column meant, usually misspelt, is logged in clear.  Look in
        * this database when there is one to look in.  A SET applies to
        * this database alone, so refuse it.  ALTER SYSTEM (PGC_S_FILE here)
        * and ALTER DATABASE or ROLE ... SET (PGC_S_TEST) also cover other
        * databases, where the column may exist, so warn and accept, as
        * default_tablespace does for a missing tablespace.  Not when the
        * setting is applied at connection start or on a reload: there is
        * no one to tell but the log, which audit_exclude_check_table()
        * already does, and refusing would drop every other entry too.
        */
       if (source == PGC_S_SESSION || source == PGC_S_FILE || source == PGC_S_TEST)
       {
           char       *nspname;
           char       *relname;
           char       *column;
           char       *nearest;

           if (IsTransactionState() && OidIsValid(MyDatabaseId) &&
               !IsBootstrapProcessingMode() && !IsBinaryUpgrade &&
               !IsParallelWorker() &&
               audit_exclude_column_missing(ncomp, comp, compend, &nspname,
                                            &relname, &column, &nearest))
           {
               if (source == PGC_S_SESSION)
               {
                   GUC_check_errdetail("Table \"%s.%s\" has no column \"%s\", so nothing would be redacted.",
                                       nspname, relname, column);
                   if (nearest)
                       GUC_check_errhint("Perhaps you meant \"%s\".", nearest);
                   else
                       GUC_check_errhint("Column names are matched as SQL identifiers: an unquoted name is folded to lower case.");
                   return false;
               }
               if (nearest)
                   ereport(WARNING,
                           (errcode(ERRCODE_UNDEFINED_COLUMN),
                            errmsg("dbblue_audit_exclude_columns names column \"%s\" of table \"%s.%s\", which has no such column in this database",
                                   column, nspname, relname),
                            errdetail("That column is not redacted here."),
                            errhint("Perhaps you meant \"%s\".", nearest)));
               else
                   ereport(WARNING,
                           (errcode(ERRCODE_UNDEFINED_COLUMN),
                            errmsg("dbblue_audit_exclude_columns names column \"%s\" of table \"%s.%s\", which has no such column in this database",
                                   column, nspname, relname),
                            errdetail("That column is not redacted here."),
                            errhint("Column names are matched as SQL identifiers: an unquoted name is folded to lower case.")));
           }
       }
   }
   return true;
}

/* GUC assign hook: the parsed list is stale as soon as the text changes. */
void
dbblue_assign_audit_exclude_columns(const char *newval, void *extra)
{
   exclude_cache_valid = false;
}

/* ----------------------------------------------------------------
 * dbblue_audit_column_is_excluded
 *
 * True when this column's value must not be written to the audit log.
 *
 * dbblue_audit_exclude_columns holds entries of the form "column",
 * "table.column", "schema.table.column" or "*.column"; a bare "column" is
 * parsed as "*.column".  A "*" table matches every audited
 * table, which is how a column name that is sensitive everywhere (say
 * "password") is redacted in one entry.
 * ---------------------------------------------------------------- */
static bool
dbblue_audit_column_is_excluded(const char *schema_name,
                                const char *table_name,
                                const char *column_name)
{
   int         i;

   audit_exclude_refresh();

   for (i = 0; i < exclude_nentries; i++)
   {
       AuditExcludeEntry *e = &exclude_entries[i];

       if (strcmp(e->column, column_name) != 0)
           continue;
       if (e->schema != NULL &&
           (schema_name == NULL || strcmp(e->schema, schema_name) != 0))
           continue;
       if (strcmp(e->table, "*") != 0 && strcmp(e->table, table_name) != 0)
           continue;

       return true;
   }

   return false;
}

/*
 * A table, besides the one a row is logged under, whose
 * dbblue_audit_exclude_columns rules apply to that row.
 */
typedef struct AuditRedactName
{
   char       *schema;
   char       *table;
} AuditRedactName;

/* ----------------------------------------------------------------
 * audit_redact_names
 *
 * Exclude rules are matched against the name a row is logged under, which
 * for a partition is the listed ancestor and for a row moved between
 * partitions is the root.  A rule naming the partition itself was skipped
 * there, and the column it hides was written in plain text.  So the rules
 * of every table the row passed through apply too: relid1 and relid2 (the
 * partition the change was made in, or the source and destination of a
 * move) and all of their ancestors.
 *
 * Returns NIL, at no cost, when every rule is for "*" or for the name the
 * row is logged under (schema_name.table_name), which already applies, or
 * when neither relation is a partition.
 * ---------------------------------------------------------------- */
static List *
audit_redact_names(const char *schema_name, const char *table_name,
                   Oid relid1, Oid relid2)
{
   Oid         relids[2] = {relid1, relid2};
   List       *result = NIL;
   bool        other = false;

   audit_exclude_refresh();
   for (int i = 0; i < exclude_nentries; i++)
   {
       AuditExcludeEntry *e = &exclude_entries[i];

       if (strcmp(e->table, "*") == 0)
           continue;
       if (strcmp(e->table, table_name) != 0 ||
           (e->schema != NULL &&
            (schema_name == NULL || strcmp(e->schema, schema_name) != 0)))
       {
           other = true;
           break;
       }
   }
   if (!other)
       return NIL;

   for (int i = 0; i < lengthof(relids); i++)
   {
       List       *chain;
       ListCell   *lc;

       if (!OidIsValid(relids[i]) || !get_rel_relispartition(relids[i]))
           continue;

       chain = lcons_oid(relids[i], get_partition_ancestors(relids[i]));
       foreach(lc, chain)
       {
           Oid         oid = lfirst_oid(lc);
           char       *table = get_rel_name(oid);
           AuditRedactName *n;

           if (table == NULL)
               continue;       /* dropped concurrently */
           n = palloc_object(AuditRedactName);
           n->schema = get_namespace_name(get_rel_namespace(oid));
           n->table = table;
           result = lappend(result, n);
       }
       list_free(chain);
   }

   return result;
}

/* ----------------------------------------------------------------
 * audit_exclude_check_table
 *
 * Warn about an exclude entry that names this table explicitly but whose
 * column does not exist on it.
 *
 * Without this the failure is silent: an operator writes
 * "users.password_hsah", sees no error, and believes the column is
 * redacted.  For a setting whose whole job is keeping secrets out of the
 * log, silently doing nothing is the worst possible outcome, so say so
 * once per entry per backend.
 *
 * Entries with a "*" table are skipped -- they are meant to apply only
 * where the column happens to exist, so absence is not a mistake.
 * ---------------------------------------------------------------- */
static void
audit_exclude_check_table(TupleDesc tupdesc, const char *schema_name,
                          const char *table_name)
{
   int         i;

   for (i = 0; i < exclude_nentries; i++)
   {
       AuditExcludeEntry *e = &exclude_entries[i];
       bool        found = false;
       int         j;

       if (e->validated)
           continue;
       if (strcmp(e->table, "*") == 0)
           continue;
       if (strcmp(e->table, table_name) != 0)
           continue;
       if (e->schema != NULL &&
           (schema_name == NULL || strcmp(e->schema, schema_name) != 0))
           continue;

       for (j = 0; j < tupdesc->natts && !found; j++)
       {
           Form_pg_attribute att = TupleDescAttr(tupdesc, j);

           if (!att->attisdropped &&
               strcmp(NameStr(att->attname), e->column) == 0)
               found = true;
       }

       e->validated = true;

       if (!found)
       {
           const char *nearest = NULL;
           int         bestd = 0;

           for (j = 0; j < tupdesc->natts; j++)
           {
               Form_pg_attribute att = TupleDescAttr(tupdesc, j);

               if (!att->attisdropped)
                   audit_nearest_column(e->column, NameStr(att->attname),
                                        &bestd, &nearest);
           }
           if (nearest)
               ereport(WARNING,
                       (errmsg("dbblue_audit_exclude_columns names \"%s\" on table \"%s\", which has no such column",
                               e->column, table_name),
                        errdetail("That column is not being redacted."),
                        errhint("Perhaps you meant \"%s\".", nearest)));
           else
               ereport(WARNING,
                       (errmsg("dbblue_audit_exclude_columns names \"%s\" on table \"%s\", which has no such column",
                               e->column, table_name),
                        errdetail("That column is not being redacted."),
                        errhint("Column names are matched as SQL identifiers: an unquoted name is folded to lower case, so a column created as \"MixedCase\" must be written that way, in double quotes.")));
       }
   }
}


/* ----------------------------------------------------------------
 * audit_value_unchanged
 *
 * True when a column holds the same value in both images of an UPDATE.
 *
 * Compared as stored, byte for byte once detoasted (datum_image_eq(), as
 * heap_update() does to decide which columns changed), so a value merely
 * stored differently -- toasted against detoasted, compressed against
 * plain -- is still seen as unchanged.  Not with the type's equality
 * operator: that calls 1.0 and 1.00 equal, so an UPDATE changing a numeric's
 * scale or a citext's case was dropped as no change, although the stored
 * value, and what a SELECT shows, changed.
 * ---------------------------------------------------------------- */
static bool
audit_value_unchanged(Form_pg_attribute att,
                      Datum oldval, bool oldnull,
                      Datum newval, bool newnull)
{
   if (oldnull && newnull)
       return true;
   if (oldnull || newnull)
       return false;

   return datum_image_eq(oldval, newval, att->attbyval, att->attlen);
}

/* ----------------------------------------------------------------
* dbblue_audit_tuple_to_json
*
* Converts a HeapTuple to a JSON string using the row's TupleDesc.
* Returns NULL if tuple is NULL.
* ---------------------------------------------------------------- */
static char *
dbblue_audit_tuple_to_json(HeapTuple tuple, HeapTuple other,
                           Bitmapset *keepcols, TupleDesc tupdesc,
                           const char *schema_name,
                           const char *table_name,
                           List *redact_names)
{
   StringInfoData buf;
   int            i;
   bool           first = true;


   if (tuple == NULL)
       return NULL;


   /*
    * Cheap when nothing is configured, and each entry is only ever
    * examined once per backend.
    */
   audit_exclude_refresh();
   if (exclude_nentries > 0)
       audit_exclude_check_table(tupdesc, schema_name, table_name);

   initStringInfo(&buf);
   appendStringInfoChar(&buf, '{');


   for (i = 0; i < tupdesc->natts; i++)
   {
       Form_pg_attribute att = TupleDescAttr(tupdesc, i);
       bool   isnull;
       Datum  val;
       Oid    typoutput;
       bool   typisvarlena;
       char  *valstr;
       bool   excluded;
       ListCell *lc;


       /* skip dropped columns */
       if (att->attisdropped)
           continue;

       /*
        * Skip virtual generated columns.  They are not stored, so the tuple
        * holds no value for them and they were logged as null -- and, in
        * changed-columns-only mode, always dropped as unchanged.  Computing
        * them here could fail on a row PostgreSQL accepts (a division by
        * zero is only raised when the column is read) and so reject the
        * change being audited, and could write an excluded column's value
        * under another name.  Nothing is lost: the expression may only use
        * built-in, immutable functions of the stored columns, which are all
        * logged.  Triggers and logical replication do not see them either.
        */
       if (att->attgenerated == ATTRIBUTE_GENERATED_VIRTUAL)
           continue;


       val = heap_getattr(tuple, i + 1, tupdesc, &isnull);

       /*
        * In changed-columns-only mode, drop a column whose value is the
        * same in both images of an UPDATE.  Key columns are always kept:
        * without them an audit row records that something changed but not
        * which row it was.
        */
       if (other != NULL)
       {
           bool        othernull;
           Datum       otherval = heap_getattr(other, i + 1, tupdesc,
                                               &othernull);

           if (!bms_is_member(att->attnum - FirstLowInvalidHeapAttributeNumber,
                              keepcols) &&
               audit_value_unchanged(att, val, isnull, otherval, othernull))
               continue;
       }

       if (!first)
           appendStringInfoChar(&buf, ',');
       first = false;

       /*
        * A column the operator marked sensitive keeps its key -- so the
        * audit row still shows the table's shape and that the column
        * exists -- but its value never reaches the log.
        *
        * Note the mask is a constant, so an excluded column reads the same
        * before and after a change: you cannot tell from the audit row
        * whether it was modified.  That is the point of excluding it.
        *
        * A rule for any table the row passed through counts, not only one
        * for the name it is logged under; see audit_redact_names().
        */
       excluded = dbblue_audit_column_is_excluded(schema_name, table_name,
                                                  NameStr(att->attname));
       foreach(lc, redact_names)
       {
           AuditRedactName *n = (AuditRedactName *) lfirst(lc);

           if (excluded)
               break;
           excluded = dbblue_audit_column_is_excluded(n->schema, n->table,
                                                      NameStr(att->attname));
       }
       if (excluded)
       {
           escape_json(&buf, NameStr(att->attname));
           appendStringInfoChar(&buf, ':');
           escape_json(&buf, "***");
           continue;
       }


       /*
        * Column name and value are emitted through escape_json() so that
        * quotes, backslashes and control characters (newlines, tabs, etc.)
        * are properly escaped.  Building the JSON by hand previously produced
        * invalid JSON for any value containing a control character, which
        * made the JSONB cast in the INSERT fail and silently dropped the
        * audit row.
        */
       escape_json(&buf, NameStr(att->attname));
       appendStringInfoChar(&buf, ':');


       if (isnull)
       {
           appendStringInfoString(&buf, "null");
       }
       else
       {
           getTypeOutputInfo(att->atttypid, &typoutput, &typisvarlena);
           valstr = OidOutputFunctionCall(typoutput, val);
           escape_json(&buf, valstr);
       }
   }


   appendStringInfoChar(&buf, '}');
   return buf.data;
}





/* ================================================================
 * Odoo actor resolution
 *
 * Odoo stamps every row it manages with create_uid and write_uid, both
 * res_users ids.  The readable name is one join further on:
 *
 *     <audited table>.write_uid -> res_users.id
 *     res_users.partner_id      -> res_partner.id
 *     res_partner.name          -> the name we want
 *
 * Resolution is skipped entirely on a database that has no res_users /
 * res_partner (a non-Odoo database, or an audited table that has no such
 * columns), so the audit log stays usable outside Odoo.
 * ================================================================ */

/* -1 = not probed yet, 0 = this database is not an Odoo database, 1 = it is */
static int odoo_schema_present = -1;

/* uid -> partner name, for the current transaction; see odoo_actor_name(). */
typedef struct OdooActorEntry
{
   int32   uid;                /* hash key */
   char   *name;               /* TopMemoryContext; NULL if unresolvable */
} OdooActorEntry;

static HTAB *odoo_actor_cache = NULL;
static SPIPlanPtr odoo_actor_plan = NULL;

/* ----------------------------------------------------------------
 * audit_get_int_attr
 *
 * Read a named int4 column out of a tuple.  Returns false when the table
 * has no such column, when it is dropped, when it is not an integer, or
 * when the value is NULL -- all of which simply mean "no actor recorded".
 * ---------------------------------------------------------------- */
static bool
audit_get_int_attr(HeapTuple tup, TupleDesc tupdesc, const char *attname,
                  int32 *result)
{
   int         i;

   if (tup == NULL || tupdesc == NULL)
       return false;

   for (i = 0; i < tupdesc->natts; i++)
   {
       Form_pg_attribute att = TupleDescAttr(tupdesc, i);
       Datum       value;
       bool        isnull;

       if (att->attisdropped)
           continue;
       if (strcmp(NameStr(att->attname), attname) != 0)
           continue;
       if (att->atttypid != INT4OID)
           return false;

       value = heap_getattr(tup, i + 1, tupdesc, &isnull);
       if (isnull)
           return false;

       *result = DatumGetInt32(value);
       return true;
   }

   return false;
}

/* ----------------------------------------------------------------
 * audit_row_stamped_now
 *
 * True when the row's write_date is this transaction's start time.  That is
 * what Odoo's ORM writes there, with write_uid, on every create and write,
 * recomputed fields included: cr.now(), the transaction's now() in UTC, in
 * a timestamp without time zone.  Odoo code that changes rows with plain
 * SQL, such as the partner merge wizard, sets neither, so write_uid then
 * still names whoever last edited the row through the ORM, not the user
 * acting now.  Comparing with the old row's write_date instead would also
 * reject a legitimate second write of a row in one transaction, such as a
 * create followed by a recompute, where both carry the same timestamp.  No
 * write_date column, or a NULL, counts as not stamped.
 * ---------------------------------------------------------------- */
static bool
audit_row_stamped_now(HeapTuple tup, TupleDesc tupdesc)
{
   int         i;

   if (tup == NULL || tupdesc == NULL)
       return false;

   for (i = 0; i < tupdesc->natts; i++)
   {
       Form_pg_attribute att = TupleDescAttr(tupdesc, i);
       Datum       value;
       bool        isnull;

       if (att->attisdropped)
           continue;
       if (strcmp(NameStr(att->attname), "write_date") != 0)
           continue;
       if (att->atttypid != TIMESTAMPOID)
           return false;

       value = heap_getattr(tup, i + 1, tupdesc, &isnull);
       if (isnull)
           return false;

       /*
        * A timestamp holding UTC wall-clock time has the same internal
        * value as the timestamptz of that instant.
        */
       return DatumGetTimestamp(value) ==
           (Timestamp) GetCurrentTransactionStartTimestamp();
   }

   return false;
}

/* ----------------------------------------------------------------
 * odoo_schema_is_present
 *
 * One probe for the tables and columns the join needs (see
 * odoo_actor_cache_reset for when it is repeated).  Doing
 * this up front means the lookup below can never fail on a missing
 * relation or column, which matters because an error raised here would
 * propagate out of the audit path and abort the user's transaction.
 *
 * Caller must hold an SPI connection.
 * ---------------------------------------------------------------- */
static bool
odoo_schema_is_present(void)
{
   int         spi_ret;
   bool        isnull;
   Datum       d;

   if (odoo_schema_present >= 0)
       return odoo_schema_present == 1;

   spi_ret = SPI_execute(
       "SELECT to_regclass('public.res_users') IS NOT NULL"
       "   AND to_regclass('public.res_partner') IS NOT NULL"
       "   AND EXISTS (SELECT 1 FROM pg_attribute"
       "                WHERE attrelid = to_regclass('public.res_users')"
       "                  AND attname = 'partner_id' AND NOT attisdropped)"
       "   AND EXISTS (SELECT 1 FROM pg_attribute"
       "                WHERE attrelid = to_regclass('public.res_partner')"
       "                  AND attname = 'name' AND NOT attisdropped)"
       /*
        * And that this role may actually read them.  The lookup runs as
        * whoever ran the statement; without this check a role lacking
        * SELECT on res_users would get "permission denied" raised from
        * inside the audit path, aborting its own DML rather than merely
        * leaving the actor name unresolved.
        */
       "   AND has_table_privilege(to_regclass('public.res_users'), 'SELECT')"
       "   AND has_table_privilege(to_regclass('public.res_partner'), 'SELECT')",
       true, 1);

   if (spi_ret != SPI_OK_SELECT || SPI_processed != 1)
   {
       odoo_schema_present = 0;
       return false;
   }

   d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
   odoo_schema_present = (!isnull && DatumGetBool(d)) ? 1 : 0;
   return odoo_schema_present == 1;
}

/* ----------------------------------------------------------------
 * odoo_actor_name
 *
 * Resolve a res_users id to its partner name, or NULL when it cannot be
 * resolved.  The result is cached until the transaction ends: the audit
 * path already pays for one SPI INSERT per row, and re-running this join
 * per row would roughly double that on a bulk update.
 *
 * It used to be cached for the life of the backend, failures included.
 * Odoo reuses each pooled connection for days, so a uid looked up before
 * its user existed or was visible -- or a first probe made before the
 * Odoo tables could be read -- left odoo_changed_by NULL on that
 * connection for good, and a renamed partner kept the old name there
 * while new connections logged the new one.  Per transaction, which is
 * per Odoo request, a failure is retried on the next request and the
 * name is the one current when the change was made.
 *
 * Caller must hold an SPI connection.
 * ---------------------------------------------------------------- */
static const char *
odoo_actor_name(int32 uid)
{
   OdooActorEntry *entry;
   bool        found;
   int         spi_ret;
   Datum       arg;
   char       *name = NULL;

   if (!odoo_schema_is_present())
       return NULL;

   if (odoo_actor_cache == NULL)
   {
       HASHCTL     ctl;

       memset(&ctl, 0, sizeof(ctl));
       ctl.keysize = sizeof(int32);
       ctl.entrysize = sizeof(OdooActorEntry);
       ctl.hcxt = TopMemoryContext;
       odoo_actor_cache = hash_create("dbblue audit odoo actors", 32, &ctl,
                                      HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
   }

   entry = (OdooActorEntry *) hash_search(odoo_actor_cache, &uid,
                                          HASH_ENTER, &found);
   if (found)
       return entry->name;

   entry->name = NULL;         /* a failure is remembered until xact end */

   /*
    * Prepared once per backend: only the answers are forgotten at each
    * transaction end, so parsing and planning this for every transaction
    * would make each small one noticeably slower.
    *
    * The tables are named with their schema, public, where Odoo keeps them.
    * This runs while auditing is suspended (audit_in_progress), so a change
    * made by anything it calls would go unrecorded; unqualified, the
    * caller's temporary view named res_users would win the lookup and its
    * functions could change audited rows without a trace.
    */
   if (odoo_actor_plan == NULL)
   {
       Oid         argtype = INT4OID;
       SPIPlanPtr  plan;

       plan = SPI_prepare("SELECT p.name FROM public.res_users u"
                          "  JOIN public.res_partner p ON p.id = u.partner_id"
                          " WHERE u.id = $1",
                          1, &argtype);
       if (plan == NULL || SPI_keepplan(plan) != 0)
           return NULL;
       odoo_actor_plan = plan;
   }

   arg = Int32GetDatum(uid);
   spi_ret = SPI_execute_plan(odoo_actor_plan, &arg, NULL, true, 1);
   if (spi_ret == SPI_OK_SELECT && SPI_processed == 1)
   {
       bool        isnull;
       char       *val;

       val = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
       isnull = (val == NULL);
       if (!isnull)
       {
           MemoryContext oldcxt = MemoryContextSwitchTo(TopMemoryContext);

           name = pstrdup(val);
           MemoryContextSwitchTo(oldcxt);
           pfree(val);
       }
   }

   entry->name = name;
   return entry->name;
}

/*
 * Forget every cached actor name; called at the end of each transaction
 * (see dbblue_audit_xact_callback).  The Odoo schema probe is forgotten
 * too, except when it found the tables and the transaction committed: a
 * database does not stop being an Odoo database, and re-probing the
 * catalogs in every transaction would slow each small one down.
 */
static void
odoo_actor_cache_reset(bool committed)
{
   HASH_SEQ_STATUS status;
   OdooActorEntry *entry;

   if (!committed || odoo_schema_present != 1)
       odoo_schema_present = -1;

   if (odoo_actor_cache == NULL || hash_get_num_entries(odoo_actor_cache) == 0)
       return;

   hash_seq_init(&status, odoo_actor_cache);
   while ((entry = (OdooActorEntry *) hash_seq_search(&status)) != NULL)
   {
       if (entry->name != NULL)
           pfree(entry->name);
       hash_search(odoo_actor_cache, &entry->uid, HASH_REMOVE, NULL);
   }
}

/* ----------------------------------------------------------------
* dbblue_audit_write
*
* Inserts one row into dbblue_audit_log using SPI.
* Called once per audited row.
*
* For a row moved between partitions, rel is the root and moved_from and
* moved_to are the source and destination partitions (moved_to invalid if
* unknown); otherwise both are InvalidOid.
* ---------------------------------------------------------------- */
void
dbblue_audit_write(Relation rel,
                const char *schema_name,
                const char *table_name,
                const char *operation,
                HeapTuple   old_tuple,
                HeapTuple   new_tuple,
                TupleDesc   tupdesc,
                Oid         moved_from,
                Oid         moved_to)
{
   char       *old_json  = NULL;
   char       *new_json  = NULL;
   Bitmapset  *keepcols = NULL;
   HeapTuple   counterpart_old = NULL;
   HeapTuple   counterpart_new = NULL;
   List       *redact_names;
   ListCell   *lc;


   /* Auto-create the audit log table if it doesn't exist yet */
   dbblue_audit_ensure_log_table();

   /*
    * If it could not be made available, skip quietly.  The warning was
    * already emitted once by ensure_log_table; raising here instead would
    * abort the statement the user was actually running.
    */
   if (!audit_table_available)
       return;

   dbblue_audit_maybe_prune();


   /* Build JSON for old/new rows */
   /*
    * Changed-columns-only applies to UPDATE alone: it needs two images to
    * compare, and for INSERT or DELETE every column is meaningful anyway.
    *
    * Key columns are always emitted so an audit row still identifies the
    * row it describes.  A table with no primary key has nothing to
    * identify it by, so filtering is skipped entirely there rather than
    * producing rows nobody can trace back.
    */
   if (dbblue_audit_changed_columns_only &&
       old_tuple != NULL && new_tuple != NULL)
   {
       keepcols = RelationGetIndexAttrBitmap(rel,
                                             INDEX_ATTR_BITMAP_PRIMARY_KEY);
       if (keepcols != NULL)
           counterpart_old = new_tuple, counterpart_new = old_tuple;
   }

   redact_names = audit_redact_names(schema_name, table_name,
                                     OidIsValid(moved_from) ? moved_from :
                                     RelationGetRelid(rel), moved_to);
   old_json = dbblue_audit_tuple_to_json(old_tuple, counterpart_old, keepcols,
                                         tupdesc, schema_name, table_name,
                                         redact_names);
   new_json = dbblue_audit_tuple_to_json(new_tuple, counterpart_new, keepcols,
                                         tupdesc, schema_name, table_name,
                                         redact_names);
   foreach(lc, redact_names)
   {
       AuditRedactName *n = (AuditRedactName *) lfirst(lc);

       if (n->schema)
           pfree(n->schema);
       pfree(n->table);
   }
   list_free_deep(redact_names);

   audit_write_row(schema_name, table_name, operation, old_json, new_json,
                   (new_tuple != NULL) ? new_tuple : old_tuple, tupdesc);
}

/*
 * audit_write_row
 *
 * The second half of dbblue_audit_write(): record who, from where, and the
 * Odoo actor read off actor_tuple (NULL for none), then insert the row.
 * Also used for a TRUNCATE, which has no row images of its own.
 */
static void
audit_write_row(const char *schema_name, const char *table_name,
                const char *operation,
                const char *old_json, const char *new_json,
                HeapTuple actor_tuple, TupleDesc tupdesc)
{
   const char *username;
   const char *sess_user;
   char        client_addr[64] = "local";
   int32       create_uid = 0;
   int32       write_uid = 0;
   bool        have_create_uid;
   bool        have_write_uid;
   const char *created_by = NULL;
   const char *changed_by = NULL;
   AuditPriv   priv;

   username  = GetUserNameFromId(GetUserId(), false);
   sess_user = GetUserNameFromId(GetSessionUserId(), false);


   if (MyProcPort && MyProcPort->remote_host)
       snprintf(client_addr, sizeof(client_addr), "%s",
                MyProcPort->remote_host);


   /*
    * Read Odoo's actor columns off the row itself.  Prefer the post-image:
    * for an INSERT or UPDATE it carries the current write_uid.  A table
    * without these columns simply yields nothing.
    *
    * Not write_uid for a DELETE, though.  Odoo deletes with a plain DELETE
    * and never writes write_uid first, so the deleted row's write_uid is the
    * user who last edited it, not the one deleting it; recorded as
    * odoo_changed_by, it named an innocent colleague as the deleter.  The
    * database is not told who deletes, so that is left empty; the last
    * editor remains visible in old_data.  create_uid is still recorded: it
    * is true whatever the operation.
    *
    * Nor for an INSERT or UPDATE that did not stamp the row, which is how
    * Odoo code using plain SQL changes it: the partner merge wizard moved
    * Alice's merge onto sale orders that the audit then said Bob changed.
    * Only a row whose write_date is this transaction's carries the acting
    * user's write_uid (audit_row_stamped_now()); otherwise the Odoo user is
    * left empty, as for a DELETE, and the row's write_uid stays in the data.
    */
   have_create_uid = audit_get_int_attr(actor_tuple, tupdesc, "create_uid",
                                        &create_uid);
   have_write_uid = strcmp(operation, "DELETE") != 0 &&
       audit_get_int_attr(actor_tuple, tupdesc, "write_uid", &write_uid) &&
       audit_row_stamped_now(actor_tuple, tupdesc);

   /*
    * Resolve the Odoo actor names here, BEFORE elevating -- so the lookup
    * runs as the user who issued the statement, not as the bootstrap
    * superuser.  That lookup reads public.res_users/public.res_partner, which
    * are user-facing tables; running it elevated would run any row security
    * policy on them as the superuser.  As the invoking user it only sees
    * what that user may already read (odoo_schema_is_present() checks
    * has_table_privilege).  It still runs while auditing is suspended, which
    * is why it names its tables with their schema: see odoo_actor_name().
    * Only the tables' owner, which can also change data unaudited with DDL,
    * can still put code of its own in it, with a row security policy.
    * The resolved strings live in the backend's actor-name cache, so they
    * remain valid after the SPI session closes and across the elevation.
    */
   if (have_create_uid || have_write_uid)
   {
       if (SPI_connect() == SPI_OK_CONNECT)
       {
           created_by = have_create_uid ? odoo_actor_name(create_uid) : NULL;
           if (have_write_uid)
               changed_by = (have_create_uid && write_uid == create_uid)
                   ? created_by
                   : odoo_actor_name(write_uid);
           SPI_finish();
       }
   }

   /*
    * A row too large for jsonb cannot be recorded.  Checked here, before
    * anything is written, so that with dbblue_audit_require_write off it can
    * be skipped with a WARNING without a subtransaction to roll back.  jsonb
    * keeps keys and values without the quotes, colons, commas and escapes of
    * the JSON text, so text within the limit always fits; a longer text is
    * refused even where unescaping would just have brought it under.
    */
   if ((old_json != NULL && strlen(old_json) > AUDIT_JSON_MAX) ||
       (new_json != NULL && strlen(new_json) > AUDIT_JSON_MAX))
   {
       if (dbblue_audit_require_write)
           ereport(ERROR,
                   (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    errmsg("dbblue_audit: could not record the change to \"%s\"",
                           table_name),
                    errdetail("The row is larger than the %d bytes a jsonb value can hold.",
                              AUDIT_JSON_MAX),
                    errhint("List its largest columns in dbblue_audit_exclude_columns.")));

       ereport(WARNING,
               (errmsg("dbblue_audit: could not record the change to \"%s\": the row is larger than the %d bytes a jsonb value can hold",
                       table_name, AUDIT_JSON_MAX),
                errdetail("The change itself was applied; this audit row is missing."),
                errhint("List its largest columns in dbblue_audit_exclude_columns.")));
       return;
   }

   /*
    * Write the row as the bootstrap superuser.  The identity columns were
    * read from the real user just above, so the row still records who
    * actually made the change.
    *
    * There is no subtransaction around it, with dbblue_audit_require_write
    * on or off.  Off used to open one per audited row, so that a failed
    * write could be rolled back alone and the change let through.  But
    * each took its own transaction ID -- a 100,000-row UPDATE used 100,001,
    * hastening anti-wraparound vacuums of every table -- and past 64 of
    * them this transaction's subtransaction cache overflowed, so every
    * other session had to look them up in pg_subtrans for its visibility
    * checks until it ended.  What off is for is now decided before the
    * write: an unusable log (dbblue_audit_ensure_log_table()) and a row too
    * large for jsonb (above) let the change through unaudited.  Anything
    * else -- the disk full, a lock on the log that times out -- rejects the
    * change in either mode, as it would most likely reject the change's own
    * write anyway.
    */
   audit_priv_enter(&priv);
   PG_TRY();
   {
       audit_do_insert(schema_name, table_name, operation, old_json, new_json,
                       username, sess_user, client_addr,
                       have_create_uid, create_uid,
                       have_write_uid, write_uid,
                       created_by, changed_by);
   }
   PG_FINALLY();
   {
       audit_priv_leave(&priv);
   }
   PG_END_TRY();
}
/* ----------------------------------------------------------------
* dbblue_audit_capture_update
*
* Records a single UPDATEd row.  Called from ExecUpdateEpilogue() in the
* executor, once per row that was actually updated, so it captures every
* affected row (not just the last one, which was the fatal flaw of the old
* ExecutorFinish-hook approach that read the reusable projection slots after
* the whole statement had finished).
*
* oldslot holds this row's pre-image (resultRelInfo->ri_oldTupleSlot, which
* the executor fills before applying the update, in both the plain UPDATE and
* the MERGE paths).  newslot holds the post-image.
* ---------------------------------------------------------------- */
static void
audit_capture_update_row(ResultRelInfo *rri,
                         TupleTableSlot *oldslot,
                         TupleTableSlot *newslot)
{
   Relation    rel;
   const char *relname;
   const char *nspname;
   TupleDesc   tupdesc;
   HeapTuple   oldtup;
   HeapTuple   newtup;


   if (!dbblue_audit_active(DBBLUE_AUDIT_UPDATE))
       return;
   if (oldslot == NULL || newslot == NULL)
       return;


   rel = rri->ri_RelationDesc;
   if (!dbblue_audit_table_is_tracked(rel, &nspname, &relname))
       return;


   tupdesc = RelationGetDescr(rel);
   oldtup  = ExecFetchSlotHeapTuple(oldslot, false, NULL);
   newtup  = ExecFetchSlotHeapTuple(newslot, false, NULL);


   audit_in_progress = true;
   PG_TRY();
   {
       dbblue_audit_write(rel, nspname, relname, "UPDATE", oldtup, newtup,
                          tupdesc, InvalidOid, InvalidOid);
   }
   PG_FINALLY();
   {
       audit_in_progress = false;
   }
   PG_END_TRY();
}

void
dbblue_audit_capture_update(ResultRelInfo *rri,
                            TupleTableSlot *oldslot,
                            TupleTableSlot *newslot)
{
   MemoryContext oldcxt;

   if (!dbblue_audit_active(DBBLUE_AUDIT_UPDATE))
       return;

   oldcxt = audit_row_begin();
   PG_TRY();
   {
       audit_capture_update_row(rri, oldslot, newslot);
   }
   PG_FINALLY();
   {
       audit_row_end(oldcxt);
   }
   PG_END_TRY();
}


/* ----------------------------------------------------------------
* dbblue_audit_capture_delete
*
* Records a single DELETEd row.  Called from ExecDeleteEpilogue() in the
* executor, once per row actually deleted.
*
* For a regular DELETE the executor does not materialise the old row, so
* oldtuple is NULL and only its TID (tupleid) is known; we fetch the row
* being deleted with SnapshotAny (the tuple is still present, just marked
* deleted by our own transaction), exactly as the AFTER ROW trigger machinery
* does.  For view/wholerow cases oldtuple is supplied directly.
* ---------------------------------------------------------------- */
static void
audit_capture_delete_row(ResultRelInfo *rri,
                         ItemPointer tupleid,
                         HeapTuple oldtuple)
{
   Relation        rel;
   const char     *relname;
   const char     *nspname;
   TupleDesc       tupdesc;
   TupleTableSlot *fetchslot = NULL;
   HeapTuple       oldtup    = oldtuple;


   if (!dbblue_audit_active(DBBLUE_AUDIT_DELETE))
       return;


   rel = rri->ri_RelationDesc;
   if (!dbblue_audit_table_is_tracked(rel, &nspname, &relname))
       return;


   tupdesc = RelationGetDescr(rel);


   /* Fetch the pre-image by TID when the caller did not supply it. */
   if (oldtup == NULL)
   {
       if (tupleid == NULL || !ItemPointerIsValid(tupleid))
           return;


       fetchslot = table_slot_create(rel, NULL);
       if (!table_tuple_fetch_row_version(rel, tupleid, SnapshotAny, fetchslot))
       {
           ExecDropSingleTupleTableSlot(fetchslot);
           return;
       }
       oldtup = ExecFetchSlotHeapTuple(fetchslot, false, NULL);
   }


   audit_in_progress = true;
   PG_TRY();
   {
       dbblue_audit_write(rel, nspname, relname, "DELETE", oldtup, NULL,
                          tupdesc, InvalidOid, InvalidOid);
   }
   PG_FINALLY();
   {
       audit_in_progress = false;
       if (fetchslot != NULL)
           ExecDropSingleTupleTableSlot(fetchslot);
   }
   PG_END_TRY();
}

void
dbblue_audit_capture_delete(ResultRelInfo *rri,
                            ItemPointer tupleid,
                            HeapTuple oldtuple)
{
   MemoryContext oldcxt;

   if (!dbblue_audit_active(DBBLUE_AUDIT_DELETE))
       return;

   oldcxt = audit_row_begin();
   PG_TRY();
   {
       audit_capture_delete_row(rri, tupleid, oldtuple);
   }
   PG_FINALLY();
   {
       audit_row_end(oldcxt);
   }
   PG_END_TRY();
}

/* ----------------------------------------------------------------
 * dbblue_audit_capture_insert
 *
 * Record a newly inserted row.  Called once per inserted row from
 * ExecInsert(), after the AFTER ROW INSERT triggers have run, so the row
 * is known to have survived constraints and triggers.
 *
 * There is no pre-image, so old_data is left NULL in the audit row; that
 * is what distinguishes an INSERT entry from an UPDATE one, which carries
 * both images.
 * ---------------------------------------------------------------- */
static void
audit_capture_insert_row(ResultRelInfo *rri, TupleTableSlot *newslot)
{
   Relation    rel;
   const char *relname;
   const char *nspname;
   TupleDesc   tupdesc;
   HeapTuple   newtup;


   if (!dbblue_audit_active(DBBLUE_AUDIT_INSERT))
       return;
   if (newslot == NULL)
       return;


   rel = rri->ri_RelationDesc;
   if (!dbblue_audit_table_is_tracked(rel, &nspname, &relname))
       return;


   tupdesc = RelationGetDescr(rel);
   newtup  = ExecFetchSlotHeapTuple(newslot, false, NULL);


   audit_in_progress = true;
   PG_TRY();
   {
       dbblue_audit_write(rel, nspname, relname, "INSERT", NULL, newtup,
                          tupdesc, InvalidOid, InvalidOid);
   }
   PG_FINALLY();
   {
       audit_in_progress = false;
   }
   PG_END_TRY();
}

void
dbblue_audit_capture_insert(ResultRelInfo *rri, TupleTableSlot *newslot)
{
   MemoryContext oldcxt;

   if (!dbblue_audit_active(DBBLUE_AUDIT_INSERT))
       return;

   oldcxt = audit_row_begin();
   PG_TRY();
   {
       audit_capture_insert_row(rri, newslot);
   }
   PG_FINALLY();
   {
       audit_row_end(oldcxt);
   }
   PG_END_TRY();
}

/* Rows in rel now: what a TRUNCATE of it is about to remove. */
static int64
audit_count_rows(Relation rel)
{
   Snapshot    snap = RegisterSnapshot(GetLatestSnapshot());
   TableScanDesc scan = table_beginscan(rel, snap, 0, NULL, SO_NONE);
   TupleTableSlot *slot = table_slot_create(rel, NULL);
   int64       n = 0;

   while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
   {
       CHECK_FOR_INTERRUPTS();
       n++;
   }

   ExecDropSingleTupleTableSlot(slot);
   table_endscan(scan);
   UnregisterSnapshot(snap);
   return n;
}

/* ----------------------------------------------------------------
 * dbblue_audit_capture_truncate
 *
 * Record a TRUNCATE of audited tables: one audit row per table, saying how
 * many rows it removed.  Called from ExecuteTruncateGuts() with every
 * relation the statement truncates -- those named, their partitions, and
 * any reached by CASCADE -- before any is emptied, so their rows can still
 * be counted.
 *
 * Row-level auditing never sees a TRUNCATE: it removes every row without
 * deleting any one of them, so the owner of an audited table could empty
 * it and leave the trail looking untouched.  An audit row per removed row
 * would make TRUNCATE as slow as the DELETE it replaces; one row saying
 * that it happened, who did it, from where, and how much it removed keeps
 * the evidence and most of the speed.  Counting costs one scan of each
 * table, under the lock the TRUNCATE already holds.
 *
 * It is recorded when deletes are (dbblue_audit_operations), since a
 * TRUNCATE deletes every row.  A partition counts toward the name its
 * audit rows are logged under, so truncating a partitioned table gives
 * one row for it rather than one per partition.
 * ---------------------------------------------------------------- */
typedef struct AuditTruncateCount
{
   const char *nspname;
   const char *relname;
   int64       rows;
} AuditTruncateCount;

void
dbblue_audit_capture_truncate(List *rels)
{
   List       *counts = NIL;
   ListCell   *lc;

   if (!dbblue_audit_active(DBBLUE_AUDIT_DELETE))
       return;

   foreach(lc, rels)
   {
       Relation    rel = (Relation) lfirst(lc);
       const char *nspname;
       const char *relname;
       AuditTruncateCount *tc = NULL;
       ListCell   *lc2;

       /* No rows of its own; its partitions are in the list. */
       if (rel->rd_rel->relkind == RELKIND_PARTITIONED_TABLE)
           continue;
       if (!dbblue_audit_table_is_tracked(rel, &nspname, &relname))
           continue;

       foreach(lc2, counts)
       {
           AuditTruncateCount *c = (AuditTruncateCount *) lfirst(lc2);

           if (strcmp(c->relname, relname) == 0 &&
               strcmp(c->nspname, nspname) == 0)
           {
               tc = c;
               break;
           }
       }
       if (tc == NULL)
       {
           tc = palloc0_object(AuditTruncateCount);
           tc->nspname = nspname;
           tc->relname = relname;
           counts = lappend(counts, tc);
       }
       tc->rows += audit_count_rows(rel);
   }

   /*
    * A TRUNCATE that removes no rows destroys nothing, so it is not
    * recorded.  A parallel pg_restore truncates every table it has just
    * created before loading it; recording that would make the restore write
    * to an audit log that is itself still being restored, and fail.
    */
   foreach(lc, counts)
   {
       AuditTruncateCount *tc = (AuditTruncateCount *) lfirst(lc);

       if (tc->rows == 0)
       {
           counts = foreach_delete_current(counts, lc);
           pfree(tc);
       }
   }

   if (counts == NIL)
       return;

   audit_in_progress = true;
   PG_TRY();
   {
       dbblue_audit_ensure_log_table();
       if (audit_table_available)
       {
           foreach(lc, counts)
           {
               AuditTruncateCount *tc = (AuditTruncateCount *) lfirst(lc);
               char        json[64];

               snprintf(json, sizeof(json), "{\"rows_removed\": " INT64_FORMAT "}",
                        tc->rows);
               audit_write_row(tc->nspname, tc->relname, "TRUNCATE",
                               json, NULL,
                               NULL, NULL);
           }
       }
   }
   PG_FINALLY();
   {
       audit_in_progress = false;
   }
   PG_END_TRY();
   list_free_deep(counts);
}


/* ----------------------------------------------------------------
 * dbblue_audit_crosspart_update_wanted
 *
 * True when a cross-partition UPDATE on this (root) table should be audited.
 * The executor uses this to decide whether it is worth capturing the
 * pre-image before the row-moving delete; see dbblue_audit_capture_crosspart_update.
 * ---------------------------------------------------------------- */
bool
dbblue_audit_crosspart_update_wanted(Relation rootrel, Relation srcrel)
{
   const char *nspname;
   const char *relname;
   volatile bool wanted = false;
   MemoryContext oldcxt;

   if (!dbblue_audit_active(DBBLUE_AUDIT_UPDATE))
       return false;

   /*
    * Audit the move when either the root (queried) table or the source
    * partition is tracked.  Checking the root covers the normal case of
    * listing the partitioned table; checking the source partition -- whose
    * is_tracked() also matches any listed ancestor -- covers a configuration
    * that lists the leaf partitions instead.  Either way the move is recorded
    * under the name matched, as any other change; see
    * audit_capture_crosspart_update_row.  Runs once per moved row, so the lookups
    * use the per-row context.
    */
   oldcxt = audit_row_begin();
   PG_TRY();
   {
       wanted = dbblue_audit_table_is_tracked(rootrel, &nspname, &relname) ||
           (srcrel != NULL &&
            dbblue_audit_table_is_tracked(srcrel, &nspname, &relname));
   }
   PG_FINALLY();
   {
       audit_row_end(oldcxt);
   }
   PG_END_TRY();

   return wanted;
}

/* ----------------------------------------------------------------
 * dbblue_audit_capture_crosspart_update
 *
 * Record a cross-partition UPDATE as a single UPDATE row.
 *
 * A cross-partition UPDATE is executed as a DELETE from the old partition
 * followed by an INSERT into the new one, so neither half knows it is really
 * an UPDATE: left alone, the delete half is (correctly) suppressed and the
 * insert half logs a bare INSERT with no pre-image, which misrepresents the
 * change and loses the old values.  Instead the executor suppresses the insert
 * half's own audit row and calls this once, with both images already converted
 * to the root (queried) table's format, so the trail carries a proper UPDATE
 * with old_data and new_data.
 *
 * srcrel and dstrel are the partitions the row moved from and to (dstrel
 * NULL if unknown), whose exclude rules apply as well as the root's.
 * ---------------------------------------------------------------- */
static void
audit_capture_crosspart_update_row(ResultRelInfo *rootRelInfo,
                                   Relation srcrel, Relation dstrel,
                                   HeapTuple oldtup, HeapTuple newtup)
{
   Relation    rel;
   const char *relname;
   const char *nspname;

   if (!dbblue_audit_active(DBBLUE_AUDIT_UPDATE))
       return;
   if (oldtup == NULL || newtup == NULL)
       return;

   /*
    * The caller already decided this move should be audited (see
    * dbblue_audit_crosspart_update_wanted), which may have matched the source
    * partition rather than the root.  The images were converted to the root
    * (queried) table's descriptor, so rel stays the root, but the row is
    * logged under the name is_tracked() matched, as every other change is.
    * The root's own name is wrong when the UPDATE named an intermediate
    * partitioned table: "UPDATE pt_us" moving a row between two partitions
    * of pt_us, with pt listed, was logged as pt_us while every other change
    * to those rows is logged as pt.  The answers are cached, so asking again
    * costs nothing.  Should tracking have changed in between, fall back to
    * the root's own name.
    */
   rel = rootRelInfo->ri_RelationDesc;
   if (!dbblue_audit_table_is_tracked(rel, &nspname, &relname) &&
       !(srcrel != NULL &&
         dbblue_audit_table_is_tracked(srcrel, &nspname, &relname)))
   {
       nspname = get_namespace_name(RelationGetNamespace(rel));
       relname = RelationGetRelationName(rel);
   }

   audit_in_progress = true;
   PG_TRY();
   {
       dbblue_audit_write(rel, nspname, relname, "UPDATE", oldtup, newtup,
                          RelationGetDescr(rel), RelationGetRelid(srcrel),
                          dstrel ? RelationGetRelid(dstrel) : InvalidOid);
   }
   PG_FINALLY();
   {
       audit_in_progress = false;
   }
   PG_END_TRY();
}

void
dbblue_audit_capture_crosspart_update(ResultRelInfo *rootRelInfo,
                                      Relation srcrel, Relation dstrel,
                                      HeapTuple oldtup, HeapTuple newtup)
{
   MemoryContext oldcxt;

   if (!dbblue_audit_active(DBBLUE_AUDIT_UPDATE))
       return;

   oldcxt = audit_row_begin();
   PG_TRY();
   {
       audit_capture_crosspart_update_row(rootRelInfo, srcrel, dstrel,
                                          oldtup, newtup);
   }
   PG_FINALLY();
   {
       audit_row_end(oldcxt);
   }
   PG_END_TRY();
}
