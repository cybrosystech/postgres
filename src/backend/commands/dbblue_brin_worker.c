/*-------------------------------------------------------------------------
 *
 * dbblue_brin_worker.c
 *    Auto-create BRIN indexes on create_date columns, per database.
 *
 *    Odoo gives every model a create_date column that is written in
 *    insertion order and never updated, so on an append-only table its
 *    physical correlation stays near 1.0 and a BRIN index -- a few pages
 *    against a btree's hundreds of megabytes -- serves the date-range
 *    filters Odoo's list views and reports issue constantly.  This scans
 *    pg_stats for create_date columns whose correlation is above 0.9 and
 *    creates a BRIN index on each table that does not already have one.
 *
 *    The feature is enabled per database.  dbblue_create_brin is
 *    PGC_SUSET, so each Odoo database carries its own value:
 *
 *        ALTER DATABASE odoo_1 SET dbblue_create_brin = on;
 *        ALTER DATABASE odoo_2 SET dbblue_create_brin = off;
 *
 *    Turning it off for odoo_2 leaves odoo_1 scanning, which an
 *    ALTER SYSTEM cannot do -- that value is one cluster-wide setting, so
 *    the last database provisioned would decide the feature for all of
 *    them.  The cluster-wide value remains the default for any database
 *    with no setting of its own, exactly as GUC precedence implies.
 *
 *    Two kinds of process implement that, mirroring the autovacuum
 *    launcher/worker split.  A launcher, always running, holds *no*
 *    database connection: all it does is list the cluster's databases out
 *    of the shared catalog pg_database, and start one short-lived dynamic
 *    worker in each in turn.  Each worker connects, and because
 *    InitPostgres has applied that database's own ALTER DATABASE settings
 *    by then, its dbblue_create_brin is already the effective value for
 *    that database -- so the worker itself decides whether to scan, and a
 *    disabled database costs one catalog query (for an INVALID index left
 *    by an interrupted build, see brin_drop_leftover_invalid_indexes()) and
 *    an exit.
 *
 *    Letting the worker decide is what keeps the semantics honest.  The
 *    launcher cannot read the per-database settings itself: a process with
 *    no database gets only the handful of shared catalogs nailed into the
 *    relcache by RelationCacheInitializePhase2(), and pg_db_role_setting
 *    is not one of them.  Connecting the launcher to some control database
 *    to read it would work, but that database's own ALTER DATABASE value
 *    would then override the launcher's view of the cluster-wide default,
 *    and the control database would be pinned against DROP DATABASE.
 *    Asking each database in turn instead gets full GUC precedence for
 *    free and pins nothing.
 *
 *    Workers run one at a time, so the feature costs one worker slot no
 *    matter how many databases exist, and nothing is held open between
 *    cycles.  Probing every database each cycle is the same thing the
 *    autovacuum launcher does, at a lower rate than autovacuum's default.
 *
 * Copyright (c) 2026, Cybrosys Technologies
 *
 * IDENTIFICATION
 *    src/backend/commands/dbblue_brin_worker.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <setjmp.h>

#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/pg_database.h"
#include "catalog/pg_type.h"
#include "commands/dbblue_brin_worker.h"
#include "executor/spi.h"
#include "libpq/pqsignal.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"
#include "parser/scansup.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "tcop/dest.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

/* Time between two launcher passes over the database list. */
#define BRIN_LAUNCHER_INTERVAL		300000	/* 5 minutes in ms */

/* Shorter nap while nothing can be done at all (e.g. during recovery). */
#define BRIN_LAUNCHER_IDLE_INTERVAL	60000	/* 1 minute in ms */

/* How long to keep polling a worker that the postmaster has not started. */
#define BRIN_WORKER_STARTUP_TIMEOUT	60000	/* 1 minute in ms */

/* Poll granularity while waiting for a scan worker to finish. */
#define BRIN_WORKER_POLL_INTERVAL	1000	/* 1 second in ms */

/*
 * lock_timeout for the worker's session.  CREATE and DROP INDEX CONCURRENTLY
 * wait for other sessions, and one left idle in transaction would otherwise
 * hold the worker -- and, as the launcher runs workers one at a time, every
 * other database -- indefinitely.  See brin_try_concurrent_ddl().
 */
#define BRIN_LOCK_TIMEOUT			"60s"

/*
 * A transaction open longer than this in the database postpones index work
 * there to a later cycle.  See brin_database_busy().
 */
#define BRIN_BUSY_XACT_SECONDS		60

/*
 * One database the launcher will start a worker in this cycle.  The name is
 * carried alongside the OID purely for log messages; the worker is addressed
 * by OID, which stays correct even if the database is renamed mid-cycle.
 */
typedef struct BrinDatabase
{
	Oid			dboid;
	Oid			dbowner;		/* the worker connects as this role */
	char	   *dbname;
} BrinDatabase;

/*
 * Process-lifetime memory context: holds the launcher's database list, or the
 * worker's candidate list, for the duration of one cycle.  Reset at the end of
 * every cycle and by the error recovery path.
 */
static MemoryContext brin_worker_cxt = NULL;

static List *brin_get_database_list(void);
static void brin_scan_one_database(const BrinDatabase *db);
static void brin_wait_for_worker(BackgroundWorkerHandle *handle,
								 const BrinDatabase *db);
static void run_brin_scan(const char *dbname);
static char *brin_build_check_sql(const char *schemaname,
								   const char *tablename);
static void brin_create_index_concurrently(const char *create_sql);

/*
 * dbblue_check_brin_database
 *		GUC check hook for the obsolete dbblue_brin_database.
 *
 * The setting no longer selects anything: which databases are scanned is now
 * decided per database by dbblue_create_brin.  It is retained only so that a
 * postgresql.conf carried over from the single-database implementation still
 * parses -- an unrecognized parameter there is a startup FATAL -- and it is
 * deliberately ignored rather than honoured as a restriction, because its old
 * boot_val was "odoo": treating a leftover value as "scan only this database"
 * would silently ignore the per-database settings on odoo_1, odoo_2, ... and
 * look exactly like the feature being broken.
 *
 * Warn instead, so a stale value is visible at the moment it is set rather
 * than never.  Not rejected: erroring out would turn an obsolete line in a
 * config file into a failure to start.
 *
 * On a reload every process re-reads the configuration file and runs this
 * hook, so warning in each would log one line per backend.  As guc.c does for
 * problems in the file, only the postmaster warns then; other processes log
 * it at DEBUG3.  ALTER SYSTEM also validates with PGC_S_FILE, and sets
 * AlterSystemValidating while it does, so its user is still warned.
 *
 * Not IsTransactionState(): a backend handles a reload just before running
 * its next statement, and one in the middle of a transaction -- as Odoo's
 * connections are between the statements of a request -- is inside one, so
 * each such backend warned on every reload, to its client and in the log.
 */
bool
dbblue_check_brin_database(char **newval, void **extra, GucSource source)
{
	int			elevel = WARNING;

	if (*newval == NULL || **newval == '\0')
		return true;

	if (source == PGC_S_FILE && IsUnderPostmaster && !AlterSystemValidating)
		elevel = DEBUG3;

	ereport(elevel,
			(errmsg("dbblue_brin_database is obsolete and is ignored"),
			 errdetail("Automatic BRIN index creation is now enabled per database."),
			 errhint("Use ALTER DATABASE %s SET dbblue_create_brin = on instead, and remove dbblue_brin_database.",
					 *newval)));

	return true;
}

/*
 * brin_get_database_list
 *		List the databases worth starting a probe worker in.
 *
 * pg_database is one of the shared catalogs nailed into the relcache before a
 * database is selected, so a connectionless launcher can read it; this
 * follows get_database_list() in autovacuum.c.  Whether the feature is
 * actually on is not decided here -- see the file header -- so this is only
 * the list of databases that can be connected to at all.
 *
 * The result is allocated in the caller's context so it survives the commit.
 */
static List *
brin_get_database_list(void)
{
	List	   *result = NIL;
	Relation	dbrel;
	TableScanDesc scan;
	HeapTuple	tup;
	MemoryContext resultcxt = CurrentMemoryContext;

	StartTransactionCommand();

	dbrel = table_open(DatabaseRelationId, AccessShareLock);
	scan = table_beginscan_catalog(dbrel, 0, NULL);

	while (HeapTupleIsValid(tup = heap_getnext(scan, ForwardScanDirection)))
	{
		Form_pg_database pgdatabase = (Form_pg_database) GETSTRUCT(tup);
		BrinDatabase *db;
		MemoryContext oldcxt;

		/* A half-dropped database cannot be connected to at all. */
		if (database_is_invalid_form(pgdatabase))
			continue;

		/*
		 * Templates and databases marked as rejecting connections are skipped
		 * whatever they are set to: template contents are copied rather than
		 * queried, connecting to a template blocks CREATE DATABASE from it,
		 * and datallowconn = false is an explicit instruction that background
		 * work has no business overriding.
		 */
		if (pgdatabase->datistemplate || !pgdatabase->datallowconn)
			continue;

		/*
		 * Allocate the result outside the transaction's context, inside the
		 * loop, so the leaky scan machinery is not run in a long-lived one.
		 */
		oldcxt = MemoryContextSwitchTo(resultcxt);
		db = palloc_object(BrinDatabase);
		db->dboid = pgdatabase->oid;
		db->dbowner = pgdatabase->datdba;
		db->dbname = pstrdup(NameStr(pgdatabase->datname));
		result = lappend(result, db);
		MemoryContextSwitchTo(oldcxt);
	}

	table_endscan(scan);
	table_close(dbrel, AccessShareLock);

	CommitTransactionCommand();

	/* CommitTransactionCommand() leaves us in TopMemoryContext. */
	MemoryContextSwitchTo(resultcxt);

	return result;
}

/*
 * brin_wait_for_worker
 *		Block until one scan worker has finished.
 *
 * Waiting rather than firing off every database at once is what bounds the
 * feature to a single worker slot: with dozens of Odoo databases enabled,
 * launching them in parallel would exhaust max_worker_processes and starve
 * everything else that needs a slot.
 *
 * WaitForBackgroundWorkerShutdown() is not used because it only returns once
 * the worker is gone, which on SIGTERM would hold shutdown for the rest of a
 * scan; here a shutdown request terminates the worker instead.  The startup
 * timeout covers the case where the postmaster never starts the worker at
 * all, so the launcher cannot get stuck on one database forever.
 */
static void
brin_wait_for_worker(BackgroundWorkerHandle *handle, const BrinDatabase *db)
{
	TimestampTz startup_deadline;
	bool		started = false;
	bool		terminated = false;

	startup_deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
												   BRIN_WORKER_STARTUP_TIMEOUT);

	for (;;)
	{
		BgwHandleStatus status;
		pid_t		pid;

		CHECK_FOR_INTERRUPTS();

		status = GetBackgroundWorkerPid(handle, &pid);

		if (status == BGWH_STOPPED || status == BGWH_POSTMASTER_DIED)
			break;

		if (status == BGWH_STARTED)
			started = true;

		if (ShutdownRequestPending && !terminated)
		{
			TerminateBackgroundWorker(handle);
			terminated = true;
		}

		if (!started && !terminated &&
			GetCurrentTimestamp() >= startup_deadline)
		{
			ereport(WARNING,
					(errmsg("dbblue BRIN: worker for database \"%s\" did not start",
							db->dbname),
					 errdetail("Giving up on it for this cycle."),
					 errhint("Check max_worker_processes.")));
			TerminateBackgroundWorker(handle);
			terminated = true;
		}

		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 BRIN_WORKER_POLL_INTERVAL,
						 WAIT_EVENT_DBBLUE_BRIN_LAUNCHER_MAIN);
		ResetLatch(MyLatch);
	}
}

/*
 * brin_scan_one_database
 *		Start a one-shot worker in the given database and wait for it.
 *
 * The worker decides for itself whether the feature is on there, so this is
 * called for every database, not only the enabled ones.
 *
 * The worker is addressed by OID rather than by name, so a rename between
 * building the list and starting the worker cannot send it to the wrong
 * database; if the database was dropped meanwhile the worker fails to
 * connect, which BGW_NEVER_RESTART turns into a single logged failure rather
 * than a restart loop.
 */
static void
brin_scan_one_database(const BrinDatabase *db)
{
	BackgroundWorker worker;
	BackgroundWorkerHandle *handle;

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_ConsistentState;

	/* One scan and done: a failed cycle is retried by the next one. */
	worker.bgw_restart_time = BGW_NEVER_RESTART;
	snprintf(worker.bgw_library_name, MAXPGPATH, "postgres");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "DBBlueBrinWorkerMain");
	snprintf(worker.bgw_name, BGW_MAXLEN, "dbblue BRIN worker (%s)", db->dbname);
	snprintf(worker.bgw_type, BGW_MAXLEN, "dbblue BRIN worker");
	worker.bgw_main_arg = ObjectIdGetDatum(db->dboid);

	/*
	 * The name comes along for log messages only.  Every index this worker
	 * creates is reported, and without the database name those reports cannot
	 * be told apart across databases -- the whole point of the feature being
	 * per-database.  The worker cannot look the name up for itself between
	 * transactions, since resolving an OID needs a syscache lookup.
	 */
	/* bgw_extra: the database name, then the owner's OID after NAMEDATALEN. */
	StaticAssertStmt(NAMEDATALEN + sizeof(Oid) <= BGW_EXTRALEN,
					 "bgw_extra too small for the database name and owner");
	strlcpy(worker.bgw_extra, db->dbname, NAMEDATALEN);
	memcpy(worker.bgw_extra + NAMEDATALEN, &db->dbowner, sizeof(Oid));

	/* So our latch is set when it starts and stops. */
	worker.bgw_notify_pid = MyProcPid;

	if (!RegisterDynamicBackgroundWorker(&worker, &handle))
	{
		ereport(WARNING,
				(errmsg("dbblue BRIN: no free background worker slot for database \"%s\"",
						db->dbname),
				 errdetail("The database will be retried on the next cycle."),
				 errhint("Consider raising max_worker_processes.")));
		return;
	}

	brin_wait_for_worker(handle, db);

	pfree(handle);
}

/*
 * Build the SQL that asks whether a BRIN index on create_date already exists
 * for schemaname.tablename.  Returned palloc'd in the caller's context, and
 * run with a one-row limit by both the pre-create check and the post-create
 * verification, so the single wording of the catalog join lives in one place.
 *
 * Asked of the catalogs rather than by pattern-matching pg_indexes.indexdef --
 * the obvious "indexdef ILIKE '%%brin%%create_date%%'" -- is the whole CREATE
 * INDEX text, schema, table and index names included, so any table whose *name*
 * contains "brin" and which has any create_date index matches it and is skipped
 * forever without a BRIN index ever being created.  A table called
 * brin_create_date_log needs no index of its own to trip that: its plain
 * primary key definition already contains both words.
 *
 * The index relation's own attribute carries the indexed column's name, so
 * joining it against pg_am asks exactly the intended question: is there a BRIN
 * index on this table, over create_date?  Only a valid one counts: a
 * concurrent build that failed leaves an INVALID index behind, which is
 * maintained on every write but never used, and must not stop a rebuild.
 */
static char *
brin_build_check_sql(const char *schemaname, const char *tablename)
{
	return psprintf(
		"SELECT 1 "
		"FROM pg_class t "
		"JOIN pg_namespace n ON n.oid = t.relnamespace "
		"JOIN pg_index i ON i.indrelid = t.oid "
		"JOIN pg_class ic ON ic.oid = i.indexrelid "
		"JOIN pg_am am ON am.oid = ic.relam "
		"JOIN pg_attribute ia ON ia.attrelid = i.indexrelid "
		"  AND ia.attnum > 0 "
		"WHERE n.nspname = %s AND t.relname = %s "
		"  AND am.amname = 'brin' "
		"  AND ia.attname = 'create_date' "
		"  AND i.indisvalid "
		"LIMIT 1",
		quote_literal_cstr(schemaname),
		quote_literal_cstr(tablename));
}

/*
 * Run a single CREATE INDEX CONCURRENTLY statement.
 *
 * CONCURRENTLY is why this worker exists: a plain CREATE INDEX holds a lock
 * that blocks writes for the whole build, which on a large Odoo table can be
 * tens of seconds.  CONCURRENTLY takes only ShareUpdateExclusiveLock and lets
 * writes continue.  But it manages its own transactions -- it commits the
 * catalog entry, then builds in further transactions of its own -- so it
 * cannot be run through SPI, which is always inside a transaction, nor inside
 * the StartTransactionCommand()/CommitTransactionCommand() bracket the caller
 * uses for the checks.  It therefore gets run here the way exec_simple_query
 * runs a utility statement: parse, analyse and plan the command, then hand the
 * PlannedStmt to ProcessUtility as a top-level command so DefineIndex is free
 * to drive the transaction boundaries itself.
 *
 * Must be called with NO transaction in progress.  Everything -- the parse
 * and plan trees, and the ParseState standard_ProcessUtility builds and frees
 * around DefineIndex -- is allocated in the worker's own long-lived context,
 * not the transaction's.  CONCURRENTLY's first internal commit deletes the
 * transaction's memory context, so anything left there would be read back as
 * freed memory once ProcessUtility resumes after that commit.
 */
static void
brin_create_index_concurrently(const char *create_sql)
{
	List	   *parsetree_list;
	RawStmt    *rawstmt;
	List	   *querytree_list;
	List	   *plantree_list;
	PlannedStmt *pstmt;

	StartTransactionCommand();

	/*
	 * Switch to the worker context and stay there across ProcessUtility: it is
	 * not only the parse/plan trees that must outlive CONCURRENTLY's internal
	 * commits but the ParseState standard_ProcessUtility allocates in the
	 * current context and frees only after DefineIndex returns.  A utility
	 * statement needs no snapshot for parse analysis.
	 */
	MemoryContextSwitchTo(brin_worker_cxt);
	parsetree_list = pg_parse_query(create_sql);
	rawstmt = linitial_node(RawStmt, parsetree_list);
	querytree_list = pg_analyze_and_rewrite_fixedparams(rawstmt, create_sql,
														NULL, 0, NULL);
	plantree_list = pg_plan_queries(querytree_list, create_sql,
									CURSOR_OPT_PARALLEL_OK, NULL);
	pstmt = linitial_node(PlannedStmt, plantree_list);

	/*
	 * CREATE INDEX wants an active snapshot for execution; DefineIndex's
	 * concurrent path pops it before its first internal commit, so by the time
	 * ProcessUtility returns the stack is empty again -- guard the pop.
	 * PROCESS_UTILITY_TOPLEVEL is required: CONCURRENTLY calls
	 * PreventInTransactionBlock(isTopLevel), which that context satisfies.
	 */
	PushActiveSnapshot(GetTransactionSnapshot());
	ProcessUtility(pstmt, create_sql, false, PROCESS_UTILITY_TOPLEVEL,
				   NULL, NULL, None_Receiver, NULL);
	if (ActiveSnapshotSet())
		PopActiveSnapshot();

	CommitTransactionCommand();

	/*
	 * CONCURRENTLY's internal commits left the current context pointing into
	 * freed transaction memory; put it back on the worker context the caller
	 * expects before returning.
	 */
	MemoryContextSwitchTo(brin_worker_cxt);
}

/*
 * brin_try_concurrent_ddl
 *		Run a CREATE or DROP INDEX CONCURRENTLY, or an ALTER INDEX, and log a
 *		WARNING rather than end the worker if it fails.
 *
 * The concurrent paths wait for other sessions: for writers of the table, and
 * for every transaction in the database with an older snapshot -- under
 * Odoo's REPEATABLE READ, any transaction still open.  lock_timeout, set when
 * the worker starts, bounds each of those waits, and a session left idle in
 * transaction is the usual reason to hit it.  Catching the error here, the
 * way autovacuum treats a failure on one table, lets the worker go on to its
 * other tables and the launcher to the other databases; the table is retried
 * next cycle.  FATAL, such as a shutdown, is not caught.  Returns true on
 * success.
 */
static bool
brin_try_concurrent_ddl(const char *sql, const char *action,
						const char *schemaname, const char *tablename,
						const char *dbname)
{
	volatile bool ok = true;

	PG_TRY();
	{
		brin_create_index_concurrently(sql);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		HOLD_INTERRUPTS();
		MemoryContextSwitchTo(brin_worker_cxt);
		edata = CopyErrorData();
		FlushErrorState();
		AbortOutOfAnyTransaction();
		MemoryContextSwitchTo(brin_worker_cxt);
		pgstat_report_activity(STATE_IDLE, NULL);
		RESUME_INTERRUPTS();

		ereport(WARNING,
				(errmsg("dbblue BRIN: could not %s index on %s.%s in database \"%s\": %s",
						action, schemaname, tablename, dbname, edata->message),
				 errhint("A long-running or idle-in-transaction session in this database can block it; idle_in_transaction_session_timeout limits those. It will be retried next cycle.")));
		FreeErrorData(edata);
		ok = false;
	}
	PG_END_TRY();

	return ok;
}

/*
 * brin_drop_own_invalid_index
 *		Drop the INVALID index a failed concurrent build left on this table
 *		under this worker's name, if there is one.
 *
 * Only an index that is BRIN, on this table, under the name this worker
 * gives, and INVALID is touched: a valid index, or anyone else's, never is.
 * Returns false if such an index still exists afterwards, because the drop
 * failed too; the caller then leaves the table for the next cycle.
 */
static bool
brin_drop_own_invalid_index(const char *schemaname, const char *tablename,
							const char *indexname, const char *dbname)
{
	bool		found = false;
	char	   *drop_sql;

	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());
	if (SPI_connect() == SPI_OK_CONNECT)
	{
		char	   *sql = psprintf(
								   "SELECT 1 FROM pg_index i "
								   "JOIN pg_class ic ON ic.oid = i.indexrelid "
								   "JOIN pg_namespace n ON n.oid = ic.relnamespace "
								   "JOIN pg_class t ON t.oid = i.indrelid "
								   "JOIN pg_am am ON am.oid = ic.relam "
								   "WHERE n.nspname = %s AND ic.relname = %s "
								   "  AND t.relname = %s AND am.amname = 'brin' "
								   "  AND NOT i.indisvalid",
								   quote_literal_cstr(schemaname),
								   quote_literal_cstr(indexname),
								   quote_literal_cstr(tablename));

		if (SPI_execute(sql, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
			found = true;
		SPI_finish();
	}
	PopActiveSnapshot();
	CommitTransactionCommand();
	MemoryContextSwitchTo(brin_worker_cxt);

	if (!found)
		return true;

	drop_sql = psprintf("DROP INDEX CONCURRENTLY IF EXISTS %s.%s",
						quote_identifier(schemaname),
						quote_identifier(indexname));
	if (!brin_try_concurrent_ddl(drop_sql, "drop the invalid",
								 schemaname, tablename, dbname))
		return false;

	ereport(LOG,
			(errmsg("dbblue BRIN: dropped invalid index %s on %s.%s in database \"%s\"",
					indexname, schemaname, tablename, dbname)));
	return true;
}

/*
 * brin_database_busy
 *		Is a transaction open longer than BRIN_BUSY_XACT_SECONDS in this
 *		database?  If so, log it and return true.
 *
 * CREATE and DROP INDEX CONCURRENTLY wait for older transactions while holding
 * a lock on the table.  If such a transaction then needs a stronger lock on
 * that table -- odoo -u writes to a model's table and later runs ALTER TABLE
 * on it, all in one transaction -- the two wait for each other, and the
 * deadlock detector cancels the transaction, not the build: it runs in
 * whichever process waits last, which is the upgrade.  Stock PostgreSQL does
 * the same for a CONCURRENTLY build run by hand.  Rather than change how
 * deadlocks are resolved, index work is done only while the database is
 * quiet: an upgrade is one long transaction, while Odoo's requests last well
 * under a second.  A transaction that starts during a build can still meet
 * this, but a BRIN build takes seconds.  It also spares the lock_timeout
 * wait on a session left idle in transaction.
 *
 * Autovacuum is ignored, as CONCURRENTLY does not wait for it.
 */
static bool
brin_database_busy(const char *dbname)
{
	TimestampTz now = GetCurrentTimestamp();
	PgBackendStatus *oldest = NULL;
	int			nbackends;

	/*
	 * Read the backend status array rather than pg_stat_activity: the worker
	 * runs as the database owner, and pg_stat_activity would hide the
	 * xact_start of other roles' sessions from it.  The local copy is taken
	 * and freed with this transaction.
	 */
	StartTransactionCommand();
	nbackends = pgstat_fetch_stat_numbackends();
	for (int i = 1; i <= nbackends; i++)
	{
		PgBackendStatus *be = &pgstat_get_local_beentry_by_index(i)->backendStatus;

		if (be->st_databaseid != MyDatabaseId ||
			be->st_procpid == MyProcPid ||
			be->st_backendType == B_AUTOVAC_WORKER ||
			be->st_xact_start_timestamp == 0 ||
			!TimestampDifferenceExceeds(be->st_xact_start_timestamp, now,
										BRIN_BUSY_XACT_SECONDS * 1000))
			continue;
		if (oldest == NULL ||
			be->st_xact_start_timestamp < oldest->st_xact_start_timestamp)
			oldest = be;
	}

	if (oldest != NULL)
	{
		const char *state;

		switch (oldest->st_state)
		{
			case STATE_RUNNING:
				state = "active";
				break;
			case STATE_IDLEINTRANSACTION:
				state = "idle in transaction";
				break;
			case STATE_IDLEINTRANSACTION_ABORTED:
				state = "idle in transaction (aborted)";
				break;
			default:
				state = "other";
				break;
		}
		ereport(LOG,
				(errmsg("dbblue BRIN: postponing index work in database \"%s\": a transaction has been open for %ld seconds",
						dbname,
						(long) ((now - oldest->st_xact_start_timestamp) / USECS_PER_SEC)),
				 errdetail("Process %d (%s), state \"%s\".",
						   oldest->st_procpid,
						   oldest->st_appname && oldest->st_appname[0] ?
						   oldest->st_appname :
						   GetBackendTypeDesc(oldest->st_backendType),
						   state),
				 errhint("Index work waits until no transaction has been open longer than %d seconds, such as a module upgrade, and is retried next cycle.",
						 BRIN_BUSY_XACT_SECONDS)));
	}
	CommitTransactionCommand();
	MemoryContextSwitchTo(brin_worker_cxt);

	return oldest != NULL;
}

/*
 * brin_drop_leftover_invalid_indexes
 *		Drop every INVALID index this worker left in this database, on any
 *		table, whether or not the feature is on here.
 *
 * The per-table drop in run_brin_scan() only reaches tables on this cycle's
 * candidate list, and only runs where the feature is on.  Neither holds for
 * a build interrupted by an Odoo Duplicate: Odoo terminates every session in
 * the source database first, this worker's build included, and CREATE
 * DATABASE ... TEMPLATE then copies the INVALID index into the new database
 * -- but not the source's ALTER DATABASE settings, so the feature is off in
 * the copy.  There the index would cost every write on the table, make REPACK
 * refuse the table ("An invalid index cannot be processed correctly"), and
 * never be reported.  A table whose create_date correlation has since fallen
 * below the threshold keeps such an index the same way, feature on or not.
 *
 * Only an index this worker would have built is touched: BRIN, INVALID, on
 * the single column create_date, under the exact name the worker gives that
 * table, on a table the database owner may change.  The drop itself is
 * brin_drop_own_invalid_index(), which checks again.  Nothing is built here,
 * so where the feature is off it stays off, and the cost there is this one
 * catalog query per cycle.  Like any index work, the drops wait while the
 * database is busy.
 */
static void
brin_drop_leftover_invalid_indexes(const char *dbname)
{
	uint64		nleft = 0;
	char	  **schemas = NULL;
	char	  **tables = NULL;
	char	  **indexes = NULL;

	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());

	if (SPI_connect() != SPI_OK_CONNECT)
	{
		PopActiveSnapshot();
		CommitTransactionCommand();
		MemoryContextSwitchTo(brin_worker_cxt);
		return;
	}

	if (SPI_execute("SELECT n.nspname, t.relname, ic.relname "
					"FROM pg_catalog.pg_index i "
					"JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid "
					"JOIN pg_catalog.pg_am am ON am.oid = ic.relam "
					"JOIN pg_catalog.pg_class t ON t.oid = i.indrelid "
					"JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace "
					"JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid "
					"                              AND a.attnum = i.indkey[0] "
					"WHERE NOT i.indisvalid "
					"  AND am.amname = 'brin' "
					"  AND i.indnatts = 1 "
					"  AND a.attname = 'create_date' "
					"  AND pg_catalog.pg_has_role(t.relowner, 'USAGE')",
					true, 0) == SPI_OK_SELECT && SPI_processed > 0)
	{
		MemoryContext oldctx = MemoryContextSwitchTo(brin_worker_cxt);
		uint64		nrows = SPI_processed;

		schemas = palloc(nrows * sizeof(char *));
		tables = palloc(nrows * sizeof(char *));
		indexes = palloc(nrows * sizeof(char *));

		for (uint64 r = 0; r < nrows; r++)
		{
			HeapTuple	tup = SPI_tuptable->vals[r];
			TupleDesc	desc = SPI_tuptable->tupdesc;
			char	   *schema_val = SPI_getvalue(tup, desc, 1);
			char	   *table_val = SPI_getvalue(tup, desc, 2);
			char	   *index_val = SPI_getvalue(tup, desc, 3);
			char	   *ours;

			if (schema_val == NULL || table_val == NULL || index_val == NULL)
				continue;

			/* The name run_brin_scan() gives this table, truncated alike. */
			ours = psprintf("%s_create_date_brin_idx", table_val);
			truncate_identifier(ours, strlen(ours), false);
			if (strcmp(ours, index_val) != 0)
				continue;		/* someone else's index: never dropped */

			schemas[nleft] = pstrdup(schema_val);
			tables[nleft] = pstrdup(table_val);
			indexes[nleft] = pstrdup(index_val);
			nleft++;
		}
		MemoryContextSwitchTo(oldctx);
	}

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	MemoryContextSwitchTo(brin_worker_cxt);

	for (uint64 r = 0; r < nleft; r++)
	{
		if (ShutdownRequestPending)
			break;

		CHECK_FOR_INTERRUPTS();

		if (brin_database_busy(dbname))
			break;

		(void) brin_drop_own_invalid_index(schemas[r], tables[r], indexes[r],
										   dbname);
	}
}

/*
 * brin_report_unowned_tables
 *		Log, once per run, the tables this worker leaves alone because the
 *		database owner it runs as may not index them.
 *
 * The worker runs as the database owner (see DBBlueBrinWorkerMain()) and so
 * only considers tables that role may index: its own, or those of a role it
 * belongs to.  Where a DBA role owns the database and Odoo's role owns the
 * tables -- a database a DBA created and Odoo filled, ownership changed
 * afterwards, or a restore run as another role -- that leaves nothing, and
 * without this message the feature would look broken: no index, and not one
 * log line saying why.  A database owned by a superuser never logs it.
 *
 * Counted from pg_class and pg_attribute, which every role may read, rather
 * than pg_stats as the candidates are: pg_stats hides the statistics of
 * tables the current role may not read, and these are exactly such tables.
 * Their correlation is therefore unknown, so every table with a create_date
 * column, at least dbblue_brin_min_pages pages and no valid BRIN index on
 * that column yet counts, and the message says just that.
 *
 * Must be called with SPI connected; it replaces SPI_tuptable.
 */
static void
brin_report_unowned_tables(const char *dbname)
{
	Oid			argtypes[1] = {INT4OID};
	Datum		args[1] = {Int32GetDatum(dbblue_brin_min_pages)};
	uint64		nowners;
	uint64		total = 0;
	char	   *first_owner = NULL;
	char	   *dbowner;
	StringInfoData owners;

	if (SPI_execute_with_args(
							  "SELECT pg_catalog.pg_get_userbyid(c.relowner), count(*) "
							  "FROM pg_catalog.pg_class c "
							  "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
							  "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid "
							  "WHERE a.attname = 'create_date' AND NOT a.attisdropped "
							  "  AND n.nspname NOT IN ('pg_catalog', 'information_schema') "
							  "  AND c.relkind IN ('r', 'm') "
							  "  AND c.relpersistence <> 't' "
							  "  AND c.relpages >= $1 "
							  "  AND NOT pg_catalog.pg_has_role(c.relowner, 'USAGE') "
							  "  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index i "
							  "                  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid "
							  "                  JOIN pg_catalog.pg_am am ON am.oid = ic.relam "
							  "                  WHERE i.indrelid = c.oid AND i.indisvalid "
							  "                    AND am.amname = 'brin' "
							  "                    AND a.attnum = ANY (i.indkey)) "
							  "GROUP BY c.relowner "
							  "ORDER BY count(*) DESC, 1",
							  1, argtypes, args, NULL, true, 0) != SPI_OK_SELECT)
		return;

	nowners = SPI_processed;
	if (nowners == 0)
		return;

	initStringInfo(&owners);
	for (uint64 r = 0; r < nowners; r++)
	{
		char	   *owner = SPI_getvalue(SPI_tuptable->vals[r], SPI_tuptable->tupdesc, 1);
		char	   *count = SPI_getvalue(SPI_tuptable->vals[r], SPI_tuptable->tupdesc, 2);

		if (owner == NULL || count == NULL)
			continue;
		if (first_owner == NULL)
			first_owner = owner;
		total += strtou64(count, NULL, 10);
		appendStringInfo(&owners, "%s\"%s\" (%s)", owners.len > 0 ? ", " : "",
						 owner, count);
	}
	if (total == 0)
		return;

	dbowner = GetUserNameFromId(GetUserId(), false);

	ereport(LOG,
			(errmsg_plural("dbblue BRIN: skipped %llu table in database \"%s\" that the database owner \"%s\" cannot index",
						   "dbblue BRIN: skipped %llu tables in database \"%s\" that the database owner \"%s\" cannot index",
						   (unsigned long) total,
						   (unsigned long long) total, dbname, dbowner),
			 errdetail("The worker runs as the database owner, so it indexes only tables owned by that role or by a role it belongs to. Skipped, by owner: %s; each has a create_date column, at least %d pages and no BRIN index on it.",
					   owners.data, dbblue_brin_min_pages),
			 (nowners == 1) ?
			 errhint("Make \"%s\" the owner of the database with ALTER DATABASE ... OWNER TO, or grant role \"%s\" to \"%s\".",
					 first_owner, first_owner, dbowner) :
			 errhint("Make the tables' owner the owner of the database with ALTER DATABASE ... OWNER TO, or grant that role to \"%s\".",
					 dbowner)));
}

/*
 * Run one scan cycle: find eligible create_date columns and create BRIN
 * indexes.  Each index creation runs in its own transaction to avoid
 * holding locks across the whole cycle.
 */
static void
run_brin_scan(const char *dbname)
{
	int			ret;
	uint64		i;
	/* Store results before committing the read transaction */
	char	  **schemas;
	char	  **tables;
	uint64		nrows;
	uint64		ncandidates = 0;
	MemoryContext oldctx;

	/*
	 * First clear what an interrupted build left on a table that is no
	 * longer a candidate, which the per-table drop below would never reach.
	 */
	brin_drop_leftover_invalid_indexes(dbname);

	/* ---- Phase 1: read pg_stats ---- */
	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());

	if (SPI_connect() != SPI_OK_CONNECT)
	{
		ereport(WARNING, (errmsg("dbblue BRIN: SPI_connect failed")));
		PopActiveSnapshot();
		CommitTransactionCommand();
		return;
	}

	/*
	 * Skip tables smaller than dbblue_brin_min_pages, by relpages as of their
	 * last VACUUM or ANALYZE.  Every Odoo model has a create_date, and on a
	 * small table it is almost always in insertion order, but a BRIN index
	 * there is pure cost: with the default 128 pages per range it has a
	 * single range and can skip nothing, while each CREATE INDEX CONCURRENTLY
	 * waits for every older transaction.
	 *
	 * Only ordinary tables and materialized views, and no temporary tables:
	 * pg_stats also lists foreign tables, partitioned parents and other
	 * sessions' temporary tables, on which the build can only fail, and would
	 * log a WARNING every cycle for as long as they exist.  Likewise only
	 * tables the database owner, whom the worker runs as, may index.
	 */
	{
		Oid			argtypes[1] = {INT4OID};
		Datum		args[1] = {Int32GetDatum(dbblue_brin_min_pages)};

		ret = SPI_execute_with_args(
			"SELECT DISTINCT s.schemaname, s.tablename "
			"FROM pg_stats s "
			"JOIN pg_namespace n ON n.nspname = s.schemaname "
			"JOIN pg_class c ON c.relnamespace = n.oid "
			"                AND c.relname = s.tablename "
			"WHERE s.attname = 'create_date' "
			"  AND s.correlation > 0.9 "
			"  AND s.schemaname NOT IN ('pg_catalog', 'information_schema') "
			"  AND c.relkind IN ('r', 'm') "
			"  AND c.relpersistence <> 't' "
			"  AND pg_catalog.pg_has_role(c.relowner, 'USAGE') "
			"  AND c.relpages >= $1",
			1, argtypes, args, NULL, true, 0);
	}

	if (ret != SPI_OK_SELECT)
	{
		ereport(WARNING, (errmsg("dbblue BRIN: pg_stats query failed (ret=%d)", ret)));
		SPI_finish();
		PopActiveSnapshot();
		CommitTransactionCommand();
		return;
	}

	nrows = SPI_processed;

	/*
	 * Copy the results into the worker's own context so they survive
	 * SPI_finish() and the commit below.  Rows carrying a NULL name are
	 * dropped here, so phase 2 only ever walks the ncandidates entries
	 * that were actually filled in.
	 */
	oldctx = MemoryContextSwitchTo(brin_worker_cxt);
	schemas = palloc(nrows * sizeof(char *));
	tables = palloc(nrows * sizeof(char *));
	for (i = 0; i < nrows; i++)
	{
		char	   *schema_val = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
		char	   *table_val = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);

		if (schema_val == NULL || table_val == NULL)
		{
			ereport(WARNING, (errmsg("dbblue BRIN: NULL value in pg_stats result, skipping")));
			continue;
		}

		schemas[ncandidates] = pstrdup(schema_val);
		tables[ncandidates] = pstrdup(table_val);
		ncandidates++;
	}
	MemoryContextSwitchTo(oldctx);

	/*
	 * Say why tables the database owner may not index are left alone; the
	 * candidate query above never sees them.  The candidates are already
	 * copied, so replacing SPI_tuptable is fine.
	 */
	brin_report_unowned_tables(dbname);

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();

	/* ---- Phase 2: create indexes, one transaction per table ---- */
	for (i = 0; i < ncandidates; i++)
	{
		char	   *schemaname = schemas[i];
		char	   *tablename = tables[i];
		char	   *indexname;
		char	   *create_sql;
		char	   *check_sql;
		int			check_ret;
		bool		need_create = false;
		bool		name_taken = false;
		bool		created = false;
		bool		need_autosummarize = false;

		/*
		 * Stop between tables on shutdown, so a long cycle does not delay
		 * shutdown.  A config reload is not checked here: this worker's
		 * setting came from its database and cannot change under it, and the
		 * launcher re-reads the settings before every cycle anyway.
		 */
		if (ShutdownRequestPending)
			break;

		CHECK_FOR_INTERRUPTS();

		/*
		 * Checked before every table, just ahead of its concurrent drop and
		 * build, and the rest of this database is left for the next cycle
		 * once it is busy.
		 */
		if (brin_database_busy(dbname))
			break;

		/*
		 * The index name is reused across the check, the concurrent build and
		 * the verification, each in a different transaction, so it is built in
		 * the worker's own context rather than a transaction's.
		 */
		oldctx = MemoryContextSwitchTo(brin_worker_cxt);
		indexname = psprintf("%s_create_date_brin_idx", tablename);
		MemoryContextSwitchTo(oldctx);

		/*
		 * Cut the name to NAMEDATALEN - 1 bytes now, as CREATE INDEX would, so
		 * the log messages show the name the index really gets.  With a table
		 * name over 42 bytes the suffix would otherwise make it too long.
		 */
		truncate_identifier(indexname, strlen(indexname), false);

		/*
		 * Clear an INVALID index an earlier failed build left under this
		 * name, from this worker or an older version of it, so the checks
		 * below neither take it for the real one nor for a name conflict.
		 */
		if (!brin_drop_own_invalid_index(schemaname, tablename, indexname,
										 dbname))
			continue;

		/*
		 * ---- Check transaction ----
		 *
		 * Decide, inside one short read transaction, whether this table still
		 * needs a BRIN index and whether the name this worker would give it is
		 * free.  The build itself happens afterwards, outside any transaction,
		 * because CONCURRENTLY cannot run inside one.
		 */
		StartTransactionCommand();
		PushActiveSnapshot(GetTransactionSnapshot());

		if (SPI_connect() != SPI_OK_CONNECT)
		{
			PopActiveSnapshot();
			CommitTransactionCommand();
			continue;
		}

		check_sql = brin_build_check_sql(schemaname, tablename);
		check_ret = SPI_execute(check_sql, true, 1);

		if (check_ret != SPI_OK_SELECT)
		{
			/* Query failed — explicit error logging */
			ereport(WARNING,
					(errmsg("dbblue BRIN: failed to check existing indexes for %s.%s in database \"%s\" (SPI ret=%d)",
							schemaname, tablename, dbname, check_ret)));
		}
		else if (SPI_processed > 0)
		{
			/*
			 * Index exists -- skip, but give this worker's own index
			 * autosummarize if it was built before the worker set it.  An
			 * index someone else made, or one where autosummarize was set
			 * either way by hand, is left alone.
			 */
			char	   *opt_sql;

			ereport(DEBUG1,
					(errmsg("dbblue BRIN: index already exists for %s.%s in database \"%s\", skipping",
							schemaname, tablename, dbname)));

			opt_sql = psprintf(
				"SELECT 1 FROM pg_index i "
				"JOIN pg_class ic ON ic.oid = i.indexrelid "
				"JOIN pg_namespace n ON n.oid = ic.relnamespace "
				"JOIN pg_class t ON t.oid = i.indrelid "
				"JOIN pg_am am ON am.oid = ic.relam "
				"WHERE n.nspname = %s AND ic.relname = %s "
				"  AND t.relname = %s AND am.amname = 'brin' "
				"  AND i.indisvalid "
				"  AND NOT EXISTS (SELECT 1 FROM unnest(ic.reloptions) o "
				"                  WHERE o LIKE 'autosummarize=%%')",
				quote_literal_cstr(schemaname),
				quote_literal_cstr(indexname),
				quote_literal_cstr(tablename));
			if (SPI_execute(opt_sql, true, 1) == SPI_OK_SELECT &&
				SPI_processed > 0)
				need_autosummarize = true;
		}
		else
		{
			/*
			 * No BRIN index yet.  Is the name this worker would use already
			 * taken by some other relation in the same schema?  If so, the
			 * build below would be a silent no-op that leaves the table
			 * without its index -- and, since nothing on disk changes, it
			 * would be retried and skipped on every cycle forever.  Detect
			 * that here and warn once per cycle instead.
			 */
			char	   *name_sql;
			int			name_ret;

			name_sql = psprintf(
				"SELECT 1 FROM pg_class c "
				"JOIN pg_namespace n ON n.oid = c.relnamespace "
				"WHERE n.nspname = %s AND c.relname = %s LIMIT 1",
				quote_literal_cstr(schemaname),
				quote_literal_cstr(indexname));
			name_ret = SPI_execute(name_sql, true, 1);

			if (name_ret == SPI_OK_SELECT && SPI_processed > 0)
				name_taken = true;
			else
				need_create = true;
		}

		SPI_finish();
		PopActiveSnapshot();
		CommitTransactionCommand();

		if (name_taken)
		{
			ereport(WARNING,
					(errmsg("dbblue BRIN: cannot create index on %s.%s in database \"%s\": name \"%s\" is already in use",
							schemaname, tablename, dbname, indexname),
					 errhint("Drop or rename the conflicting object, or create a BRIN index on create_date by hand.")));
			continue;
		}

		if (need_autosummarize)
		{
			char	   *alter_sql;

			oldctx = MemoryContextSwitchTo(brin_worker_cxt);
			alter_sql = psprintf("ALTER INDEX %s.%s SET (autosummarize = on)",
								 quote_identifier(schemaname),
								 quote_identifier(indexname));
			MemoryContextSwitchTo(oldctx);

			if (brin_try_concurrent_ddl(alter_sql,
										"enable autosummarize on the",
										schemaname, tablename, dbname))
				ereport(LOG,
						(errmsg("dbblue BRIN: enabled autosummarize on index %s on %s.%s in database \"%s\"",
								indexname, schemaname, tablename, dbname)));
			continue;
		}

		if (!need_create)
			continue;

		/*
		 * ---- Concurrent build, outside any transaction ----
		 *
		 * IF NOT EXISTS guards the window between the check above and this
		 * build, in case the name was taken in between; the verification that
		 * follows is what actually confirms the index now exists, so a silent
		 * IF NOT EXISTS skip is reported honestly rather than as a success.
		 *
		 * autosummarize: without it, block ranges filled after the build stay
		 * unsummarized, and so are read by every scan, until the next VACUUM
		 * -- on an insert-mostly Odoo table up to about a fifth of it, and
		 * the newest part, which Odoo's date filters ask for most.  With it,
		 * autovacuum summarizes each range as soon as the next one starts.
		 */
		oldctx = MemoryContextSwitchTo(brin_worker_cxt);
		create_sql = psprintf(
			"CREATE INDEX CONCURRENTLY IF NOT EXISTS %s ON %s.%s USING brin (create_date) WITH (autosummarize = on)",
			quote_identifier(indexname),
			quote_identifier(schemaname),
			quote_identifier(tablename));
		MemoryContextSwitchTo(oldctx);

		ereport(LOG,
				(errmsg("dbblue BRIN: creating index on %s.%s in database \"%s\"",
						schemaname, tablename, dbname)));

		if (!brin_try_concurrent_ddl(create_sql, "create",
									 schemaname, tablename, dbname))
		{
			/* Don't leave the half-built index for Odoo's writes to maintain. */
			(void) brin_drop_own_invalid_index(schemaname, tablename,
											   indexname, dbname);
			continue;
		}

		/*
		 * ---- Verify transaction ----
		 *
		 * Trust the catalogs, not the command's return: a concurrent build can
		 * be rolled back and left INVALID, and IF NOT EXISTS can skip, both of
		 * which would otherwise be logged as a success that never happened.
		 */
		StartTransactionCommand();
		PushActiveSnapshot(GetTransactionSnapshot());

		if (SPI_connect() == SPI_OK_CONNECT)
		{
			char	   *verify_sql = brin_build_check_sql(schemaname, tablename);

			if (SPI_execute(verify_sql, true, 1) == SPI_OK_SELECT &&
				SPI_processed > 0)
				created = true;

			SPI_finish();
		}

		PopActiveSnapshot();
		CommitTransactionCommand();

		if (created)
			ereport(LOG,
					(errmsg("dbblue BRIN: created index %s on %s.%s in database \"%s\"",
							indexname, schemaname, tablename, dbname)));
		else
			ereport(WARNING,
					(errmsg("dbblue BRIN: index creation did not leave a valid BRIN index on %s.%s in database \"%s\"",
							schemaname, tablename, dbname)));
	}
}

/*
 * DBBlueBrinWorkerMain
 *		Per-database scan worker: connect to the database whose OID the
 *		launcher passed, run one scan, exit.
 *
 * The launcher passes every database it could connect to, not only the
 * enabled ones, because it cannot read the per-database settings itself; the
 * check below is what makes this per-database, and it costs a disabled
 * database one connect-and-exit per cycle.
 *
 * Being short-lived is the point.  Nothing is held open between cycles, so
 * DROP DATABASE on an Odoo database is never blocked by this feature, and
 * there is no long-lived connection whose GUCs could drift away from the
 * database's own settings.
 */
void
DBBlueBrinWorkerMain(Datum main_arg)
{
	Oid			dboid = DatumGetObjectId(main_arg);
	const char *dbname = MyBgworkerEntry->bgw_extra;
	Oid			dbowner;
	sigjmp_buf	local_sigjmp_buf;

	memcpy(&dbowner, MyBgworkerEntry->bgw_extra + NAMEDATALEN, sizeof(Oid));

	/*
	 * SIGTERM ends the worker at once, as it does a backend, even in the
	 * middle of a concurrent build: a fast shutdown must not wait for a build
	 * over a large table, nor DROP DATABASE give up while one runs.  The
	 * INVALID index such a build leaves is dropped by the next worker in that
	 * database, or in a copy of it, whether the feature is on there or not;
	 * see brin_drop_leftover_invalid_indexes().
	 */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	/*
	 * By OID, not by name: the launcher resolved the name a moment ago and a
	 * rename in between must not redirect this worker somewhere else.
	 * InitPostgres applies the database's own ALTER DATABASE settings, so
	 * dbblue_create_brin below is this database's value.
	 *
	 * As the database's owner, not a superuser.  Odoo's role owns its
	 * databases and their tables, and before Drop, Duplicate and Rename it
	 * terminates every session in the database with pg_terminate_backend(),
	 * which a non-superuser may not do to a superuser's process: the call
	 * errors, which stops it signalling the sessions after this one too, and
	 * the database stays in use.  As the owner, the worker can be terminated
	 * by Odoo, and also can only index tables that role may.  The owner need
	 * not be allowed to log in.
	 */
	BackgroundWorkerInitializeConnectionByOid(dboid, dbowner,
											  BGWORKER_BYPASS_ROLELOGINCHECK);

	/*
	 * This worker runs DDL, so pin its search_path to the system catalogs
	 * before it does anything.  Every object it names
	 * is schema-qualified, but a pinned path is defence in depth: no relation
	 * or function an unprivileged user could create in a searched schema can
	 * then shadow an unqualified name resolved here.  PGC_S_SESSION outlives
	 * the many short transactions below, and InitPostgres has already applied
	 * this database's own settings, so this is the value that stands.
	 */
	SetConfigOption("search_path", "pg_catalog, pg_temp",
					PGC_SUSET, PGC_S_SESSION);

	/* Bound every wait of the concurrent builds; see BRIN_LOCK_TIMEOUT. */
	SetConfigOption("lock_timeout", BRIN_LOCK_TIMEOUT,
					PGC_SUSET, PGC_S_SESSION);

	brin_worker_cxt = AllocSetContextCreate(TopMemoryContext,
											"dbblue BRIN worker",
											ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(brin_worker_cxt);

	/*
	 * One shot, so an unexpected error ends this worker rather than being
	 * recovered from: the launcher starts a fresh one next cycle.  Report it
	 * and unwind the transaction and SPI state first, so nothing is left
	 * half-open at exit.
	 */
	if (sigsetjmp(local_sigjmp_buf, 1) != 0)
	{
		/* Since not using PG_TRY, must reset error stack by hand. */
		error_context_stack = NULL;

		HOLD_INTERRUPTS();

		EmitErrorReport();
		FlushErrorState();

		AbortOutOfAnyTransaction();
		MemoryContextSwitchTo(TopMemoryContext);
		MemoryContextReset(brin_worker_cxt);

		pgstat_report_activity(STATE_IDLE, NULL);

		RESUME_INTERRUPTS();

		proc_exit(1);
	}
	PG_exception_stack = &local_sigjmp_buf;

	/*
	 * A standby can neither create nor drop indexes; it will scan if it is
	 * promoted.  Checked first, as both paths below may drop an index.
	 */
	if (RecoveryInProgress())
		proc_exit(0);

	/*
	 * This is where the feature is actually switched on or off.  InitPostgres
	 * has applied this database's ALTER DATABASE settings over the
	 * cluster-wide value, so dbblue_create_brin now holds the effective value
	 * for this database and nothing further needs resolving.  A database that
	 * has been turned off still gets one thing: an INVALID index this worker
	 * left is dropped, as an Odoo Duplicate made during a build copies it into
	 * a database where the feature is off (see
	 * brin_drop_leftover_invalid_indexes()).  Nothing is built there, and
	 * when there is nothing to drop it costs one catalog query.
	 */
	if (!dbblue_create_brin)
	{
		if (!ShutdownRequestPending)
			brin_drop_leftover_invalid_indexes(dbname);
		ereport(DEBUG1,
				(errmsg("dbblue BRIN: dbblue_create_brin is off in database \"%s\", nothing to build",
						dbname)));
		proc_exit(0);
	}

	if (!ShutdownRequestPending)
		run_brin_scan(dbname);

	proc_exit(0);
}

/*
 * DBBlueBrinLauncherMain
 *		Main entry point for the launcher process.
 */
void
DBBlueBrinLauncherMain(Datum main_arg)
{
	sigjmp_buf	local_sigjmp_buf;

	/* volatile: assigned in the error handler below and read after it. */
	volatile TimestampTz next_run = 0;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
	BackgroundWorkerUnblockSignals();

	/*
	 * No database.  pg_database and pg_db_role_setting are shared catalogs,
	 * so this is enough to see every database's setting, and it means the
	 * launcher never counts as a connection to any of them -- DROP DATABASE
	 * on an enabled database is not blocked by the feature being on.
	 */
	BackgroundWorkerInitializeConnection(NULL, NULL, 0);

	/* Same defence-in-depth pin as the worker; see DBBlueBrinWorkerMain. */
	SetConfigOption("search_path", "pg_catalog, pg_temp",
					PGC_SUSET, PGC_S_SESSION);

	ereport(LOG, (errmsg("dbblue BRIN launcher started")));

	brin_worker_cxt = AllocSetContextCreate(TopMemoryContext,
											"dbblue BRIN launcher",
											ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(brin_worker_cxt);

	/*
	 * Recover here after any unexpected error: report it, unwind whatever
	 * transaction state was left behind, and go back to the main loop.
	 */
	if (sigsetjmp(local_sigjmp_buf, 1) != 0)
	{
		/* Since not using PG_TRY, must reset error stack by hand. */
		error_context_stack = NULL;

		HOLD_INTERRUPTS();

		EmitErrorReport();
		FlushErrorState();

		AbortOutOfAnyTransaction();
		MemoryContextSwitchTo(TopMemoryContext);
		MemoryContextReset(brin_worker_cxt);
		MemoryContextSwitchTo(brin_worker_cxt);

		pgstat_report_activity(STATE_IDLE, NULL);

		/*
		 * Defer the next pass.  The error aborted this one part-way through,
		 * so next_run still holds whatever it did before -- typically 0, on
		 * the very first pass -- and jumping straight back into the loop
		 * would retry immediately and spin on a persistent failure.
		 */
		next_run = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
											   BRIN_LAUNCHER_IDLE_INTERVAL);

		RESUME_INTERRUPTS();
	}
	PG_exception_stack = &local_sigjmp_buf;

	for (;;)
	{
		long		sleep_ms;

		CHECK_FOR_INTERRUPTS();

		if (ShutdownRequestPending)
			break;

		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);

			/*
			 * The cluster-wide dbblue_create_brin is the default for every
			 * database without a setting of its own, so a reload can change
			 * which databases are enabled: re-evaluate at once rather than
			 * at the end of the current interval.  This also gives an
			 * ALTER DATABASE ... SET a way to take effect immediately --
			 * that statement sends no signal of its own, so a provisioning
			 * step that wants its change picked up now can follow it with
			 * pg_reload_conf().
			 */
			next_run = 0;
		}

		/*
		 * A standby cannot create indexes, so its copy of the launcher stays
		 * idle however the feature is set; it will start scanning if this
		 * server is ever promoted.
		 */
		if (RecoveryInProgress())
		{
			next_run = 0;
			sleep_ms = BRIN_LAUNCHER_IDLE_INTERVAL;
		}
		else
		{
			/*
			 * Paced by next_run rather than by having woken up: the scan
			 * workers set our latch as they start and stop, and without this
			 * the last one of a cycle would trigger an immediate extra pass.
			 */
			if (next_run == 0 || GetCurrentTimestamp() >= next_run)
			{
				List	   *databases;
				ListCell   *lc;

				/*
				 * Re-read every cycle, so a database created since the last
				 * pass is picked up and one dropped since simply drops out
				 * of the list.  An ALTER DATABASE ... SET dbblue_create_brin
				 * needs nothing more than this either: the value is read by
				 * the worker, at connect time, on every pass.
				 */
				databases = brin_get_database_list();

				foreach(lc, databases)
				{
					if (ShutdownRequestPending)
						break;

					brin_scan_one_database((BrinDatabase *) lfirst(lc));
				}

				/* Discard this cycle's database list. */
				MemoryContextSwitchTo(TopMemoryContext);
				MemoryContextReset(brin_worker_cxt);
				MemoryContextSwitchTo(brin_worker_cxt);

				next_run = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
													   BRIN_LAUNCHER_INTERVAL);
			}

			sleep_ms = (long) ((next_run - GetCurrentTimestamp()) / 1000);
			sleep_ms = Max(sleep_ms, 1000);
		}

		if (ShutdownRequestPending)
			break;

		/*
		 * A reload that arrived during the pass: act on it now.  Its latch
		 * wake-up was used up while waiting for the worker, so sleeping here
		 * would leave it pending until the naptime ran out.
		 */
		if (ConfigReloadPending)
			continue;

		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 sleep_ms,
						 WAIT_EVENT_DBBLUE_BRIN_LAUNCHER_MAIN);
		ResetLatch(MyLatch);
	}

	ereport(LOG, (errmsg("dbblue BRIN launcher shutting down")));

	/*
	 * Exit non-zero on SIGTERM, matching the other dbblue launchers: exiting
	 * 0 is treated by the postmaster as "terminate and forget", which would
	 * keep a pg_terminate_backend() of the launcher from coming back until
	 * the next server restart even while databases still have the feature on.
	 */
	proc_exit(1);
}

/*
 * Register the launcher at postmaster startup.
 *
 * Always registered, because dbblue_create_brin is now a per-database
 * setting: no cluster-wide value read at startup can tell whether some
 * database will have it on, and ALTER DATABASE must take effect without a
 * restart.  While no database has it on the launcher only sleeps, and it
 * holds no database connection either way.
 */
void
DBBlueBrinLauncherRegister(void)
{
	BackgroundWorker worker;

	/*
	 * Don't run during pg_upgrade: the postmaster is started internally, in
	 * a restricted mode, to restore schema objects in a precise sequence;
	 * this worker independently issuing its own DDL has no business
	 * happening during that window.
	 */
	if (IsBinaryUpgrade)
		return;

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;

	/*
	 * ConsistentState rather than RecoveryFinished so this also starts on
	 * hot standbys (which never reach RecoveryFinished's PM_RUN state); the
	 * RecoveryInProgress() check in the main loop is what keeps a standby's
	 * copy from attempting to write.
	 */
	worker.bgw_start_time = BgWorkerStart_ConsistentState;
	worker.bgw_restart_time = 5;
	snprintf(worker.bgw_library_name, MAXPGPATH, "postgres");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "DBBlueBrinLauncherMain");
	snprintf(worker.bgw_name, BGW_MAXLEN, "dbblue BRIN launcher");
	snprintf(worker.bgw_type, BGW_MAXLEN, "dbblue BRIN launcher");
	worker.bgw_notify_pid = 0;
	worker.bgw_main_arg = (Datum) 0;

	RegisterBackgroundWorker(&worker);
}
