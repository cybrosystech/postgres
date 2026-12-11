/*-------------------------------------------------------------------------
 *
 * waitsampler.c
 *
 * dbblue wait sampling collector.
 *
 * A background worker, registered unconditionally from the postmaster
 * (see WaitSamplerRegister(), called from PostmasterMain()), that samples
 * every backend's current wait event and persists it as history and
 * profile rows in dbblue_catalog.wait_history / dbblue_catalog.wait_profile
 * inside the database named by dbblue_wait_sampling_database.
 *
 * The worker runs for the lifetime of the postmaster.  When
 * dbblue_wait_sampling_enabled is off it just idles; the schema/tables are
 * created lazily, the first time the GUC is observed to be on.
 *
 * Sampling (every dbblue_wait_sampling_period) only touches in-memory
 * state (no I/O): for each backend we remember its last-seen wait event
 * and when that interval started.  Persisting to disk happens on two
 * independent, much coarser cadences:
 *
 *   - dbblue_wait_sampling_flush_interval: every still-open interval is
 *     upserted (keyed by pid+start_ts) into wait_history, so a long-running
 *     wait's end_ts keeps advancing even before it ends.  Intervals that
 *     closed since the last flush are not held in the per-proc tracking slot
 *     (the next transition overwrites it); the probe appends each one to a
 *     process-local queue the moment it observes the closing transition, with
 *     that observation time as its end_ts, and the flush drains the queue in
 *     chunks, one transaction per chunk.  A flush is also started early once
 *     the queue holds DBBLUE_WS_QUEUE_EARLY_FLUSH entries.
 *   - dbblue_wait_sampling_profile_period: the in-memory profile counters
 *     (bucketed by pid/database/wait event/queryid) are flushed as one
 *     snapshot into wait_profile and reset.
 *
 * IDENTIFICATION
 *	  src/backend/postmaster/waitsampler.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "postmaster/waitsampler.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "tcop/tcopprot.h"
#include "utils/backend_status.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "utils/injection_point.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

/* pgstatfuncs.c defines the same thing locally; there's no shared header for it */
#define UINT32_ACCESS_ONCE(var)		 ((uint32) (*((volatile uint32 *) &(var))))

/* GUC variables (declarations live in waitsampler.h) */
bool		dbblue_wait_sampling_enabled = false;
int			dbblue_wait_sampling_period = 10;
int			dbblue_wait_sampling_profile_period = 1000;
bool		dbblue_wait_sampling_profile_pid = true;
int			dbblue_wait_sampling_profile_queries = DBBLUE_WS_PROFILE_QUERIES_TOP;
bool		dbblue_wait_sampling_sample_cpu = true;
int			dbblue_wait_sampling_history_retention = 10080;
int			dbblue_wait_sampling_flush_interval = 2000;
char	   *dbblue_wait_sampling_database = NULL;

/* How often the retention sweep runs, regardless of history_retention's value */
#define DBBLUE_WS_RETENTION_SWEEP_MS	(60 * 60 * 1000)

/* After a caught error, wait this long before retrying the SPI work. */
#define DBBLUE_WS_ERROR_BACKOFF_MS		5000

/*
 * Retention deletes in batches, each in its own transaction, so that a large
 * backlog never becomes one long transaction or blocks sampling for long.
 * One invocation of run_retention() runs at most DBBLUE_WS_RETENTION_MAX_BATCHES
 * batches per table; if that cap is reached the sweep is continued
 * DBBLUE_WS_RETENTION_CONTINUE_MS later, between sampling passes, rather than
 * waiting for the next regular sweep.  A failed sweep is retried after
 * DBBLUE_WS_RETENTION_RETRY_MS.
 */
#define DBBLUE_WS_RETENTION_BATCH_ROWS		10000
#define DBBLUE_WS_RETENTION_MAX_BATCHES		20
#define DBBLUE_WS_RETENTION_CONTINUE_MS		1000
#define DBBLUE_WS_RETENTION_RETRY_MS		(60 * 1000)

/*
 * Closed-interval queue.  Every interval the probe sees close is appended to
 * a process-local array until a flush has committed it.  These are internal
 * limits, not GUCs; the #ifndef guards exist only so that a test build can
 * shrink them (-DDBBLUE_WS_QUEUE_MAX=... in CPPFLAGS) to make saturation and
 * chunking reachable from a TAP test.  Production builds use the defaults.
 *
 *	QUEUE_MAX			hard limit on queued (not yet committed) entries; one
 *						entry is sizeof(DbblueWSClosedInterval), 40 bytes
 *	QUEUE_EARLY_FLUSH	queue length at which a flush is started without
 *						waiting for dbblue_wait_sampling_flush_interval
 *	FLUSH_CHUNK			entries written per transaction by flush_history()
 *	OVERFLOW_LOG_MS		minimum time between two overflow reports
 */
#ifndef DBBLUE_WS_QUEUE_MAX
#define DBBLUE_WS_QUEUE_MAX			256000
#endif
#ifndef DBBLUE_WS_QUEUE_EARLY_FLUSH
#define DBBLUE_WS_QUEUE_EARLY_FLUSH	64000
#endif
#ifndef DBBLUE_WS_FLUSH_CHUNK
#define DBBLUE_WS_FLUSH_CHUNK		5000
#endif
#define DBBLUE_WS_QUEUE_INITIAL		1024
#define DBBLUE_WS_OVERFLOW_LOG_MS	(60 * 1000)

StaticAssertDecl(DBBLUE_WS_QUEUE_EARLY_FLUSH <= DBBLUE_WS_QUEUE_MAX,
				 "early-flush threshold must not exceed the queue limit");
StaticAssertDecl(DBBLUE_WS_FLUSH_CHUNK > 0,
				 "flush chunk size must be positive");

typedef enum WsRetentionResult
{
	WS_RETENTION_DONE,			/* nothing (more) to delete for now */
	WS_RETENTION_MORE,			/* batch cap reached; backlog may remain */
	WS_RETENTION_FAILED			/* ERROR caught and recovered from */
} WsRetentionResult;

/* Per-proc-slot tracked wait interval, kept in process-private memory */
typedef struct
{
	bool		valid;
	int			pid;
	Oid			datid;
	uint32		wait_event_info;
	int64		queryid;
	TimestampTz start_ts;
} DbblueWSTrackedProc;

/*
 * A closed wait interval waiting to be written to wait_history.  It holds the
 * raw wait_event_info and no pointers: event names are resolved at flush
 * time, so an entry stays valid across a transaction abort or a catalog change.
 */
typedef struct
{
	int			pid;
	Oid			datid;
	uint32		wait_event_info;
	int64		queryid;
	TimestampTz start_ts;
	TimestampTz end_ts;
} DbblueWSClosedInterval;

typedef struct
{
	int			pid;			/* 0 if !dbblue_wait_sampling_profile_pid */
	Oid			datid;
	uint32		wait_event_info;
	int64		queryid;		/* 0 if profile_queries == NONE */
} DbblueWSProfileKey;

typedef struct
{
	DbblueWSProfileKey key;
	uint64		count;
} DbblueWSProfileItem;

static DbblueWSTrackedProc *tracked = NULL;
static int	tracked_count = 0;
static HTAB *profile_hash = NULL;
static MemoryContext waitsampler_cxt = NULL;

/*
 * Start of the current profile aggregation window: the time of the first
 * sample that entered the (empty) profile_hash, or 0 while the hash is empty.
 * Reset to 0 wherever profile_hash is destroyed or rebuilt.
 */
static TimestampTz profile_window_start = 0;

/*
 * The closed-interval queue.  Live entries are closed_q[closed_head ..
 * closed_count - 1]; closed_head only advances after the transaction that
 * wrote the entries has committed.  All of this is file-scope state, so it
 * survives the sigsetjmp recovery in WaitSamplerMain() (and is deliberately
 * not touched by it).  closed_overflow counts intervals dropped because the
 * queue was full and is cleared only once report_closed_overflow() has
 * emitted the loss report.
 */
static DbblueWSClosedInterval *closed_q = NULL;
static int	closed_head = 0;
static int	closed_count = 0;
static int	closed_cap = 0;
static uint64 closed_overflow = 0;
static TimestampTz overflow_last_report = 0;

/* Prepared upsert, kept (SPI_keepplan) so it outlives every flush transaction */
static SPIPlanPtr history_plan = NULL;

static bool schema_ready = false;
static uint32 waitsampler_wait_event = 0;
static bool waitsampler_wait_event_tried = false;

static void ensure_schema(void);
static void ws_verify_self_owned_schema(void);
static void ws_verify_self_owned_table(const char *relname);
static void probe_waits(void);
static void flush_history(void);
static void flush_history_xact(const DbblueWSClosedInterval *chunk, int nchunk,
							   bool with_open);
static void history_upsert(int pid, Oid datid, uint32 wait_event_info,
						   int64 queryid, TimestampTz start_ts,
						   TimestampTz end_ts);
static void ensure_closed_headroom(int need);
static void enqueue_closed_interval(const DbblueWSTrackedProc *t,
									TimestampTz end_ts);
static void report_closed_overflow(TimestampTz now, bool force);
static void flush_profile(void);
static WsRetentionResult run_retention(void);
static HTAB *make_profile_hash(void);
static void ws_register_wait_event(void);

/*
 * dbblue_check_wait_sampling_enabled
 *		GUC check hook for dbblue_wait_sampling_enabled.
 *
 * Turning the sampler on is only useful if dbblue_wait_sampling_database names
 * an existing database for it to connect to; otherwise the worker FATALs on
 * connect and is restarted until the database exists.  Warn at the moment the
 * feature is enabled -- when there is catalog access to check -- rather than
 * letting the misconfiguration show up only as a silent restart loop in the
 * log.  Warn, never reject: the database may legitimately be created later.
 */
bool
dbblue_check_wait_sampling_enabled(bool *newval, void **extra, GucSource source)
{
	if (!*newval || dbblue_wait_sampling_enabled)
		return true;

	/* No catalog access during startup GUC processing; defer to the worker. */
	if (!IsUnderPostmaster || !IsTransactionState())
		return true;

	if (dbblue_wait_sampling_database == NULL ||
		dbblue_wait_sampling_database[0] == '\0')
		ereport(WARNING,
				(errmsg("dbblue_wait_sampling_enabled is on, but dbblue_wait_sampling_database is not set"),
				 errdetail("With no database configured the wait sampler worker will fail to connect."),
				 errhint("Set dbblue_wait_sampling_database to an existing database (changing it requires a server restart).")));
	else if (!OidIsValid(get_database_oid(dbblue_wait_sampling_database, true)))
		ereport(WARNING,
				(errmsg("dbblue wait sampler database \"%s\" does not exist",
						dbblue_wait_sampling_database),
				 errdetail("The sampler worker will fail to connect and will be retried until the database exists."),
				 errhint("Create the database, or point dbblue_wait_sampling_database at an existing one (changing it requires a server restart).")));

	return true;
}

/*
 * Register the dbblue wait sampler as a static background worker.  Called
 * directly from PostmasterMain(), the same way ApplyLauncherRegister()
 * registers the logical replication launcher -- this is core functionality,
 * not something an extension's _PG_init() has to opt into.
 */
void
WaitSamplerRegister(void)
{
	BackgroundWorker worker;

	/*
	 * Don't run during pg_upgrade: the postmaster gets started internally,
	 * multiple times, in a restricted mode to restore schema objects in a
	 * precise sequence, and this worker independently connecting and
	 * issuing its own DDL has no business happening during that window.
	 */
	if (IsBinaryUpgrade)
		return;

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;

	/*
	 * Use ConsistentState rather than RecoveryFinished so this also starts
	 * on hot standbys (which never reach RecoveryFinished's PM_RUN state).
	 * The RecoveryInProgress() check in WaitSamplerMain()'s loop is what
	 * then keeps a standby's copy from ever attempting to write.
	 */
	worker.bgw_start_time = BgWorkerStart_ConsistentState;
	worker.bgw_restart_time = 5;
	snprintf(worker.bgw_library_name, MAXPGPATH, "postgres");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "WaitSamplerMain");
	snprintf(worker.bgw_name, BGW_MAXLEN, "dbblue wait sampler");
	snprintf(worker.bgw_type, BGW_MAXLEN, "dbblue wait sampler");
	worker.bgw_notify_pid = 0;
	worker.bgw_main_arg = (Datum) 0;

	RegisterBackgroundWorker(&worker);
}

/*
 * Main entry point for the dbblue wait sampler background worker.
 */
void
WaitSamplerMain(Datum main_arg)
{
	TimestampTz now,
				next_sample,
				last_flush,
				last_profile,
				retry_after = 0;	/* after an error, don't retry SPI before this */
	volatile TimestampTz next_retention;	/* assigned in the loop, read after
											 * the sigsetjmp recovery below */
	volatile bool connected = false;	/* attached to the sampling database yet? */
	sigjmp_buf	local_sigjmp_buf;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);

	BackgroundWorkerUnblockSignals();

	/*
	 * The connection to dbblue_wait_sampling_database is deferred to the loop
	 * below and made only once the feature is enabled.  Connecting eagerly here
	 * had two problems: it pinned the sampling database against DROP DATABASE
	 * even while sampling was off, and -- if that database did not exist --
	 * InitPostgres raised FATAL, so the postmaster just restarted the worker
	 * every few seconds forever, even with the feature disabled.
	 */
	waitsampler_cxt = AllocSetContextCreate(TopMemoryContext,
											 "dbblue wait sampler",
											 ALLOCSET_DEFAULT_SIZES);

	profile_hash = make_profile_hash();

	ereport(LOG, (errmsg("dbblue wait sampler started")));
	ereport(LOG,
			(errmsg("dbblue wait sampler history queue: limit %d entries, early flush at %d, %d per transaction",
					DBBLUE_WS_QUEUE_MAX, DBBLUE_WS_QUEUE_EARLY_FLUSH,
					DBBLUE_WS_FLUSH_CHUNK)));

	now = GetCurrentTimestamp();
	next_sample = now;
	last_flush = now;
	last_profile = now;
	next_retention = now;

	/*
	 * Recover from an unexpected error rather than letting it become a FATAL
	 * that restarts the whole worker (losing the in-memory profile) in a tight
	 * loop.  Report it, unwind any open transaction, drop half-built state, and
	 * back off before the loop retries the SPI work.
	 */
	if (sigsetjmp(local_sigjmp_buf, 1) != 0)
	{
		error_context_stack = NULL;
		HOLD_INTERRUPTS();
		EmitErrorReport();
		FlushErrorState();
		AbortOutOfAnyTransaction();

		/*
		 * AbortOutOfAnyTransaction() releases LWLocks only if a transaction
		 * was open.  An ERROR raised outside one -- e.g. in probe_waits()
		 * while it holds ProcArrayLock -- would otherwise leave that lock held
		 * while we carry on, blocking every process that needs it exclusively.
		 */
		LWLockReleaseAll();
		MemoryContextSwitchTo(TopMemoryContext);

		schema_ready = false;

		/*
		 * Open intervals and the profile counters are discarded, as they
		 * always were.  The closed-interval queue is deliberately kept: its
		 * entries are final, hold no pointers into transaction memory, and
		 * are removed only after the transaction that wrote them has
		 * committed, so whatever flush_history() was doing, the entries not
		 * yet committed are still queued and are retried (the upsert is
		 * idempotent, so a retry cannot duplicate a row).  closed_head,
		 * closed_count and closed_overflow are file-scope variables and are
		 * not affected by the longjmp.
		 */
		if (tracked != NULL)
		{
			int			j;

			for (j = 0; j < tracked_count; j++)
				tracked[j].valid = false;
		}
		if (profile_hash != NULL && hash_get_num_entries(profile_hash) > 0)
		{
			hash_destroy(profile_hash);
			profile_hash = make_profile_hash();
		}
		profile_window_start = 0;

		retry_after = GetCurrentTimestamp() +
			DBBLUE_WS_ERROR_BACKOFF_MS * INT64CONST(1000);

		pgstat_report_activity(STATE_IDLE, NULL);
		RESUME_INTERRUPTS();
	}
	PG_exception_stack = &local_sigjmp_buf;

	for (;;)
	{
		long		sleep_ms;

		CHECK_FOR_INTERRUPTS();

		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		now = GetCurrentTimestamp();

		if (dbblue_wait_sampling_enabled && !RecoveryInProgress())
		{
			/*
			 * Attach to the sampling database on first need.  A non-existent
			 * database still FATALs here and the worker is restarted -- but
			 * only now, when the feature is actually on, not merely because the
			 * server started; dbblue_check_wait_sampling_enabled warns at
			 * enable time to catch the typo before it reaches this point.
			 */
			/*
			 * Report any queue overflow first, so that a loss is announced
			 * promptly even while the SPI work below is backing off.
			 */
			if (connected)
				report_closed_overflow(now, false);

			if (!connected)
			{
				BackgroundWorkerInitializeConnection(dbblue_wait_sampling_database,
													 NULL, 0);

				/*
				 * Undo any database-level "role" setting before anything else.
				 * Connecting applies ALTER DATABASE ... SET role = 'x' (which
				 * the database owner may issue) to this session: the current
				 * user becomes x while the session user stays the bootstrap
				 * superuser.  Everything below would then run as x, creating
				 * x-owned objects, and any code x attaches to them could SET
				 * ROLE back to the superuser.  "none" makes the current user
				 * the session user again, and PGC_S_SESSION outranks the
				 * database setting.  Nothing that could run attacker-controlled
				 * code (SPI, DDL, DML) has run yet.
				 */
				SetConfigOption("role", "none", PGC_SUSET, PGC_S_SESSION);

				/*
				 * This worker connects as a superuser and runs DDL/DML in a user
				 * database, so pin its search_path to the system catalogs before
				 * it does anything.  Every object it names is schema-qualified
				 * (dbblue_catalog.*), so the pin never affects where those are
				 * found; it only governs the unqualified built-ins the SQL uses
				 * (now(), make_interval(), casts, operators).  With the path
				 * pinned, no relation or function an unprivileged user could
				 * create in a searched schema (e.g. public) can shadow one of
				 * those names and run with this worker's superuser rights.
				 * PGC_S_SESSION outlives the many short transactions below, and
				 * is re-applied here on every reconnect after a disable/restart.
				 */
				SetConfigOption("search_path", "pg_catalog, pg_temp",
								PGC_SUSET, PGC_S_SESSION);

				connected = true;
			}

			if (now >= retry_after)
			{
				if (!schema_ready)
				{
					ensure_schema();
					schema_ready = true;
					now = GetCurrentTimestamp();
					next_sample = now;
					last_flush = now;
					last_profile = now;

					/*
					 * next_retention is deliberately not touched here.  This
					 * block runs again after every caught ERROR (the handler
					 * clears schema_ready), so resetting it would postpone
					 * retention by a full sweep interval each time.
					 */
				}

				/*
				 * Retention runs before sampling so that a persistent ERROR in
				 * probe_waits() or the flushes, which jumps straight to the
				 * recovery handler, cannot starve it.  run_retention() recovers
				 * from its own errors, so a failure here never reaches the
				 * handler and never discards the in-memory sampling state.
				 */
				if (now >= next_retention)
				{
					switch (run_retention())
					{
						case WS_RETENTION_DONE:
							next_retention = GetCurrentTimestamp() +
								DBBLUE_WS_RETENTION_SWEEP_MS * INT64CONST(1000);
							break;
						case WS_RETENTION_MORE:
							next_retention = GetCurrentTimestamp() +
								DBBLUE_WS_RETENTION_CONTINUE_MS * INT64CONST(1000);
							break;
						case WS_RETENTION_FAILED:
							next_retention = GetCurrentTimestamp() +
								DBBLUE_WS_RETENTION_RETRY_MS * INT64CONST(1000);
							break;
					}

					/* The sweep may have taken a while; don't use a stale clock. */
					now = GetCurrentTimestamp();
				}

				if (now >= next_sample)
				{
					probe_waits();
					next_sample = now + dbblue_wait_sampling_period * INT64CONST(1000);
				}

				/*
				 * Flush once flush_interval has passed since the last flush,
				 * or early once the closed interval queue has grown to
				 * DBBLUE_WS_QUEUE_EARLY_FLUSH.
				 *
				 * The time of the last flush is remembered, not the time of
				 * the next one: the interval is read afresh on every pass, so
				 * a reload that lowers or raises flush_interval or
				 * profile_period applies at once, instead of only after a
				 * deadline computed from the old value has passed.
				 */
				if (now >= last_flush + dbblue_wait_sampling_flush_interval * INT64CONST(1000) ||
					closed_count - closed_head >= DBBLUE_WS_QUEUE_EARLY_FLUSH)
				{
					flush_history();
					last_flush = now;
				}

				if (now >= last_profile + dbblue_wait_sampling_profile_period * INT64CONST(1000))
				{
					flush_profile();
					last_profile = now;
				}

				sleep_ms = dbblue_wait_sampling_period;
			}
			else
			{
				/* In error backoff: idle until retry_after instead of spinning. */
				sleep_ms = DBBLUE_WS_ERROR_BACKOFF_MS;
			}
		}
		else
		{
			/*
			 * Disabled (or a standby).  If we had attached to the sampling
			 * database, exit to release that connection: the postmaster
			 * restarts us once bgw_restart_time has elapsed, into this same
			 * idle, unconnected state, which is what lets DROP DATABASE on the
			 * sampling database succeed once sampling is turned off.
			 *
			 * The exit status must be non-zero.  The postmaster treats status
			 * 0 as "terminate and forget" and unregisters the worker for good,
			 * so re-enabling sampling would then do nothing until the server
			 * is restarted.  Status 1 is not treated as a crash, so it does
			 * not trigger a cluster restart, but it does get us restarted.
			 */
			if (connected)
			{
				/*
				 * Nothing queued survives the exit.  That matches how open
				 * intervals and profile counters are treated, so re-enabling
				 * starts clean; but say so rather than discarding silently.
				 */
				report_closed_overflow(now, true);
				if (closed_count - closed_head > 0)
					ereport(LOG,
							(errmsg("dbblue wait sampler: discarding %d closed wait interval(s) not yet written to wait_history",
									closed_count - closed_head)));

				ereport(LOG,
						(errmsg("dbblue wait sampler: sampling disabled, releasing connection to database \"%s\"",
								dbblue_wait_sampling_database)));
				proc_exit(1);
			}

			/*
			 * Not connected: just idle.  Discard whatever we were tracking so
			 * re-enabling starts from a clean slate instead of resurrecting
			 * stale intervals/counters from before the feature was turned off.
			 */
			schema_ready = false;

			if (tracked != NULL)
			{
				int			j;

				for (j = 0; j < tracked_count; j++)
					tracked[j].valid = false;
			}
			if (profile_hash != NULL && hash_get_num_entries(profile_hash) > 0)
			{
				hash_destroy(profile_hash);
				profile_hash = make_profile_hash();
			}
			profile_window_start = 0;

			/* Never connected, so nothing can be queued; keep it that way. */
			closed_head = 0;
			closed_count = 0;

			sleep_ms = 5000;
		}

		/* Best-effort and attempted once per process; see the function. */
		if (!waitsampler_wait_event_tried)
		{
			waitsampler_wait_event_tried = true;
			ws_register_wait_event();
		}

		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 sleep_ms,
						 waitsampler_wait_event);
		ResetLatch(MyLatch);
	}
}

/*
 * Register the custom wait event that labels this worker's idle sleep.
 *
 * The label is cosmetic: nothing in sampling, flushing or retention depends
 * on it, and WaitLatch() accepts 0 (reported as "not waiting").  So failure
 * here, for instance because all custom wait event IDs are in use, must not
 * disturb sampling.  The caller attempts this once per process; a failure
 * leaves waitsampler_wait_event at 0 for the life of the worker, and is
 * deliberately kept away from the sigsetjmp handler in WaitSamplerMain(),
 * whose backoff does not cover the code path this runs on.
 */
static void
ws_register_wait_event(void)
{
	MemoryContext oldcxt = CurrentMemoryContext;

	PG_TRY();
	{
		/* Lets tests make the registration fail. */
		INJECTION_POINT("dbblue-wait-sampler-register-wait-event", NULL);

		waitsampler_wait_event = WaitEventExtensionNew("DbblueWaitSamplerMain");
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldcxt);
		edata = CopyErrorData();
		FlushErrorState();

		/*
		 * WaitEventExtensionNew() can fail while holding WaitEventCustomLock,
		 * and no transaction is open here to release it for us.
		 */
		LWLockReleaseAll();

		waitsampler_wait_event = 0;

		ereport(WARNING,
				(errmsg("dbblue wait sampler: could not register custom wait event, continuing without it: %s",
						edata->message)));
		FreeErrorData(edata);
	}
	PG_END_TRY();
}

/*
 * Confirm the dbblue_catalog schema was actually created by this worker --
 * i.e. is owned by the role the worker connects as (the bootstrap superuser) --
 * rather than pre-created by someone else and merely adopted by the preceding
 * CREATE SCHEMA IF NOT EXISTS (which matches on name only).
 *
 * The sampling database is, in an Odoo deployment, owned by a non-superuser
 * (the Odoo role); that role, or any role able to CREATE a schema there, could
 * otherwise plant a "dbblue_catalog" ahead of the worker and have this superuser
 * worker grant on it and write into tables inside it.  Note this is *object*
 * ownership, not database ownership: the database owner is exactly the identity
 * we refuse to trust.  Refuse with ERROR (not FATAL) so the worker's recovery
 * loop backs off and retries, loudly logged, instead of writing into a schema
 * it does not control.
 */
static void
ws_verify_self_owned_schema(void)
{
	/*
	 * A fixed identity, not GetUserId(): the current user can be changed by a
	 * database-level "role" setting, which would let the database owner's own
	 * objects pass as "ours".  The worker is always the bootstrap superuser.
	 */
	Oid			me = BOOTSTRAP_SUPERUSERID;
	Oid			owner;
	bool		isnull;

	/* read_only = false: must see the schema this transaction just created */
	if (SPI_execute("SELECT nspowner FROM pg_catalog.pg_namespace "
					"WHERE nspname = 'dbblue_catalog'", false, 0) != SPI_OK_SELECT)
		elog(ERROR, "dbblue wait sampler: could not look up owner of schema dbblue_catalog");
	if (SPI_processed != 1)
		elog(ERROR, "dbblue wait sampler: schema dbblue_catalog unexpectedly absent after create");

	owner = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0],
										   SPI_tuptable->tupdesc, 1, &isnull));

	if (isnull || owner != me)
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("dbblue wait sampler: schema \"dbblue_catalog\" exists but is not owned by the sampler; refusing to use it"),
				 errdetail("A schema with this name already existed, owned by another role, in database \"%s\".",
						   dbblue_wait_sampling_database),
				 errhint("Drop the schema (or reassign it to the bootstrap superuser), or point dbblue_wait_sampling_database at a database without a foreign dbblue_catalog schema.")));
}

/*
 * Confirm dbblue_catalog.<relname> is an ordinary table owned by this worker,
 * not a view/foreign table/etc. a non-superuser squatted under the expected
 * name (a view with an INSTEAD OF trigger would run attacker code as the
 * superuser worker on INSERT).  Same rationale and ERROR-not-FATAL contract as
 * ws_verify_self_owned_schema().
 */
static void
ws_verify_self_owned_table(const char *relname)
{
	/* Fixed identity, not GetUserId(); see ws_verify_self_owned_schema(). */
	Oid			me = BOOTSTRAP_SUPERUSERID;
	Oid			argtype = TEXTOID;
	Datum		arg = CStringGetTextDatum(relname);
	char		relkind;
	Oid			relowner;
	bool		isnull;

	/* read_only = false: must see the table this transaction just created */
	if (SPI_execute_with_args(
			"SELECT c.relkind, c.relowner FROM pg_catalog.pg_class c "
			"JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
			"WHERE n.nspname = 'dbblue_catalog' AND c.relname = $1",
			1, &argtype, &arg, NULL, false, 0) != SPI_OK_SELECT)
		elog(ERROR, "dbblue wait sampler: could not look up dbblue_catalog.%s", relname);
	if (SPI_processed != 1)
		elog(ERROR, "dbblue wait sampler: dbblue_catalog.%s unexpectedly absent after create", relname);

	relkind = DatumGetChar(SPI_getbinval(SPI_tuptable->vals[0],
										 SPI_tuptable->tupdesc, 1, &isnull));
	if (isnull)
		relkind = '\0';
	relowner = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0],
											  SPI_tuptable->tupdesc, 2, &isnull));

	if (relkind != RELKIND_RELATION || isnull || relowner != me)
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("dbblue wait sampler: \"dbblue_catalog.%s\" is not a table owned by the sampler; refusing to use it",
						relname),
				 errdetail("Expected an ordinary table owned by the sampler, but found a conflicting object in database \"%s\".",
						   dbblue_wait_sampling_database),
				 errhint("Drop the conflicting object so the wait sampler can create and manage its own.")));
}

/*
 * Create the dbblue_catalog schema and its two tables if they don't
 * already exist.  Only ever called once dbblue_wait_sampling_enabled has
 * been observed to be on, so nothing is created while the feature is off.
 */
static void
ensure_schema(void)
{
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	pgstat_report_activity(STATE_RUNNING, "dbblue wait sampler: ensuring schema");

	if (SPI_execute("CREATE SCHEMA IF NOT EXISTS dbblue_catalog", false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to create schema dbblue_catalog");

	/* Refuse to adopt a dbblue_catalog someone else created (object squatting). */
	ws_verify_self_owned_schema();

	if (SPI_execute("GRANT USAGE ON SCHEMA dbblue_catalog TO PUBLIC", false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to grant usage on schema dbblue_catalog");

	if (SPI_execute("CREATE TABLE IF NOT EXISTS dbblue_catalog.wait_history ("
					"pid integer NOT NULL, "
					"datid oid NOT NULL, "
					"wait_event_type text, "
					"wait_event text, "
					"queryid bigint, "
					"start_ts timestamptz NOT NULL, "
					"end_ts timestamptz NOT NULL, "
					"CONSTRAINT wait_history_pid_start_ts_key UNIQUE (pid, start_ts))",
					false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to create table wait_history");

	/* Must be our own ordinary table before we index or write to it. */
	ws_verify_self_owned_table("wait_history");

	if (SPI_execute("CREATE INDEX IF NOT EXISTS wait_history_start_ts_idx "
					"ON dbblue_catalog.wait_history (start_ts)",
					false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to create index on wait_history");

	if (SPI_execute("CREATE TABLE IF NOT EXISTS dbblue_catalog.wait_profile ("
					"snapshot_ts timestamptz NOT NULL, "
					"window_start timestamptz NOT NULL, "
					"pid integer NOT NULL, "
					"datid oid NOT NULL, "
					"wait_event_type text, "
					"wait_event text, "
					"queryid bigint, "
					"count bigint NOT NULL)",
					false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to create table wait_profile");

	/* Must be our own ordinary table before we index or write to it. */
	ws_verify_self_owned_table("wait_profile");

	if (SPI_execute("CREATE INDEX IF NOT EXISTS wait_profile_snapshot_ts_idx "
					"ON dbblue_catalog.wait_profile (snapshot_ts)",
					false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to create index on wait_profile");

	/*
	 * These tables hold instance-wide data (backend PIDs, database OIDs, wait
	 * events, query IDs), the same kind of information pg_stat_activity hides
	 * from other users, so only pg_read_all_stats members (and superusers) may
	 * read them.  Only the superuser-owned worker itself (which bypasses
	 * privilege checks entirely) can ever insert/update/delete rows or drop the
	 * tables.
	 *
	 * The REVOKE is deliberate: it removes a PUBLIC grant left by earlier
	 * versions of this code, or supplied by default privileges at table
	 * creation.  This runs on every worker (re)start, so existing installations
	 * are corrected the next time sampling is enabled.  Grants to other
	 * specific roles are left alone.
	 */
	if (SPI_execute("REVOKE SELECT ON dbblue_catalog.wait_history FROM PUBLIC",
					false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to revoke select on wait_history from public");

	if (SPI_execute("REVOKE SELECT ON dbblue_catalog.wait_profile FROM PUBLIC",
					false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to revoke select on wait_profile from public");

	if (SPI_execute("GRANT SELECT ON dbblue_catalog.wait_history TO pg_read_all_stats",
					false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to grant select on wait_history");

	if (SPI_execute("GRANT SELECT ON dbblue_catalog.wait_profile TO pg_read_all_stats",
					false, 0) != SPI_OK_UTILITY)
		elog(FATAL, "dbblue wait sampler: failed to grant select on wait_profile");

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	pgstat_report_activity(STATE_IDLE, NULL);
}

/*
 * Build (or rebuild, if profile_pid/profile_queries changed) the in-memory
 * profile hash table.
 */
static HTAB *
make_profile_hash(void)
{
	HASHCTL		hash_ctl;

	hash_ctl.keysize = sizeof(DbblueWSProfileKey);
	hash_ctl.entrysize = sizeof(DbblueWSProfileItem);
	hash_ctl.hcxt = waitsampler_cxt;
	return hash_create("dbblue wait sampler profile", 1024, &hash_ctl,
						HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

/*
 * Sample every backend's current wait event.  Cheap: shared-memory only,
 * no I/O.  Detects transitions (writing a fresh start_ts) and bumps the
 * in-memory profile counters.
 */
static void
probe_waits(void)
{
	int			i;
	TimestampTz now;

	if (tracked == NULL)
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(waitsampler_cxt);

		tracked_count = ProcGlobal->allProcCount;
		tracked = palloc0_array(DbblueWSTrackedProc, tracked_count);
		MemoryContextSwitchTo(oldcxt);
	}

	/*
	 * Lets tests hold the sampler between passes.  This is deliberately
	 * before ProcArrayLock is taken: pausing while holding it would block
	 * every backend that needs the lock exclusively.
	 */
	INJECTION_POINT("dbblue-wait-sampler-probe-start", NULL);

	/*
	 * Make room for every interval this pass can close (at most one per proc
	 * slot) now, outside ProcArrayLock: growing the queue allocates, and an
	 * allocation failure must not happen while the lock is held.  The appends
	 * below are plain stores into this reserved space.
	 */
	ensure_closed_headroom(tracked_count);

	LWLockAcquire(ProcArrayLock, LW_SHARED);

	/* Lets tests raise an ERROR while ProcArrayLock is held. */
	INJECTION_POINT("dbblue-wait-sampler-probe-locked", NULL);

	/*
	 * The pass timestamp.  It is read here, after the lock has been granted
	 * and after the injection points above, so a pass that was held up
	 * before this point (by lock contention, or by a test parking it) does
	 * not stamp its observations with the time it was scheduled.  It is the
	 * start_ts of every interval first observed in this pass and the end_ts
	 * of every interval whose end is first observed in it.
	 */
	now = GetCurrentTimestamp();

	for (i = 0; i < ProcGlobal->allProcCount; i++)
	{
		PGPROC	   *proc = &ProcGlobal->allProcs[i];
		int			pid = proc->pid;
		uint32		wait_event_info;
		int64		queryid = 0;
		Oid			datid;
		DbblueWSProfileKey key;
		DbblueWSProfileItem *profile_item;
		bool		found;

		if (pid == 0 || proc->procLatch.owner_pid == 0)
		{
			/*
			 * Slot isn't occupied by a live backend right now.  Close out
			 * any interval we were tracking for it, otherwise flush_history()
			 * would keep upserting a stale row's end_ts forever for a
			 * backend that's long gone.  The interval is queued as closed.
			 */
			if (i < tracked_count && tracked[i].valid)
			{
				enqueue_closed_interval(&tracked[i], now);
				tracked[i].valid = false;
			}
			continue;
		}

		if (pid == MyProcPid)
			continue;

		wait_event_info = UINT32_ACCESS_ONCE(proc->wait_event_info);

		if (wait_event_info == 0 && !dbblue_wait_sampling_sample_cpu)
		{
			/* Same reasoning as the empty-slot case above: don't ghost-extend. */
			if (i < tracked_count && tracked[i].valid)
			{
				enqueue_closed_interval(&tracked[i], now);
				tracked[i].valid = false;
			}
			continue;
		}

		datid = proc->databaseId;

		/*
		 * Read the QueryID live, not through pgstat_get_beentry_by_proc_number():
		 * that returns a transaction-scoped snapshot of the status array, and
		 * this worker probes outside any transaction, so the snapshot would
		 * outlive the query it was taken for and wait samples would be charged
		 * to a query that has already finished.  Passing the pid we just read
		 * from PGPROC makes the accessor reject an entry that belongs to a
		 * different backend.  On any failure the sample carries no QueryID.
		 */
		if (dbblue_wait_sampling_profile_queries != DBBLUE_WS_PROFILE_QUERIES_NONE)
		{
			if (!pgstat_get_live_query_id(i, pid, &queryid))
				queryid = 0;
		}

		/* History: detect a transition, or a slot that changed owner */
		if (i >= tracked_count)
			continue;			/* MaxBackends can't shrink at runtime, but be defensive */

		if (!tracked[i].valid || tracked[i].pid != pid ||
			tracked[i].wait_event_info != wait_event_info ||
			tracked[i].queryid != queryid)
		{
			/*
			 * The previous interval of this slot, if it was one, ends here:
			 * queue it before the slot is overwritten.
			 */
			if (tracked[i].valid)
				enqueue_closed_interval(&tracked[i], now);

			tracked[i].valid = true;
			tracked[i].pid = pid;
			tracked[i].datid = datid;
			tracked[i].wait_event_info = wait_event_info;
			tracked[i].queryid = queryid;
			tracked[i].start_ts = now;
		}

		/* Profile: bump the bucket for this sample */
		memset(&key, 0, sizeof(key));
		key.pid = dbblue_wait_sampling_profile_pid ? pid : 0;
		key.datid = datid;
		key.wait_event_info = wait_event_info;
		key.queryid = queryid;

		profile_item = (DbblueWSProfileItem *) hash_search(profile_hash, &key, HASH_ENTER, &found);
		if (found)
			profile_item->count++;
		else
			profile_item->count = 1;

		/* The first sample into an empty window starts the window. */
		if (profile_window_start == 0)
			profile_window_start = now;
	}
	LWLockRelease(ProcArrayLock);
}

/*
 * Make sure the closed-interval queue has room for "need" more entries,
 * growing it (up to DBBLUE_WS_QUEUE_MAX) if necessary.
 *
 * Called by probe_waits() before it takes ProcArrayLock, so that the appends
 * made under the lock never allocate.  If the queue is already at its limit
 * the room may still be insufficient; enqueue_closed_interval() then counts
 * the entries it has to drop.
 */
static void
ensure_closed_headroom(int need)
{
	int			live = closed_count - closed_head;
	int			target;
	int			newcap;

	if (closed_cap - closed_count >= need)
		return;

	/* Reclaim the space of entries already committed by earlier flushes. */
	if (closed_head > 0)
	{
		if (live > 0)
			memmove(closed_q, closed_q + closed_head,
					live * sizeof(DbblueWSClosedInterval));
		closed_head = 0;
		closed_count = live;

		if (closed_cap - closed_count >= need)
			return;
	}

	if (closed_cap >= DBBLUE_WS_QUEUE_MAX)
		return;

	target = Min(closed_count + need, DBBLUE_WS_QUEUE_MAX);
	newcap = Max(closed_cap * 2, Min(DBBLUE_WS_QUEUE_INITIAL, DBBLUE_WS_QUEUE_MAX));
	newcap = Max(newcap, target);
	newcap = Min(newcap, DBBLUE_WS_QUEUE_MAX);

	/*
	 * A failed allocation raises ERROR and leaves the old array and the
	 * bookkeeping exactly as they were.
	 */
	if (closed_q == NULL)
		closed_q = (DbblueWSClosedInterval *)
			MemoryContextAlloc(waitsampler_cxt,
							   newcap * sizeof(DbblueWSClosedInterval));
	else
		closed_q = (DbblueWSClosedInterval *)
			repalloc(closed_q, newcap * sizeof(DbblueWSClosedInterval));
	closed_cap = newcap;
}

/*
 * Append a closed interval to the queue.  Called with ProcArrayLock held, so
 * it must not allocate or raise an error: it is a bounds check, a struct
 * store and a counter increment.  When the queue is full the interval is
 * dropped and counted; report_closed_overflow() announces the loss.
 */
static void
enqueue_closed_interval(const DbblueWSTrackedProc *t, TimestampTz end_ts)
{
	DbblueWSClosedInterval *c;

	if (closed_count >= closed_cap)
	{
		closed_overflow++;
		return;
	}

	c = &closed_q[closed_count];
	c->pid = t->pid;
	c->datid = t->datid;
	c->wait_event_info = t->wait_event_info;
	c->queryid = t->queryid;
	c->start_ts = t->start_ts;
	c->end_ts = end_ts;
	closed_count++;
}

/*
 * Emit the loss report for intervals dropped because the queue was full, at
 * most once per DBBLUE_WS_OVERFLOW_LOG_MS unless "force".  The counter is
 * cleared only after the report has been emitted, so a report suppressed by
 * the rate limit (or an ERROR before it) never loses the count.
 */
static void
report_closed_overflow(TimestampTz now, bool force)
{
	if (closed_overflow == 0)
		return;

	if (!force && overflow_last_report != 0 &&
		now - overflow_last_report < DBBLUE_WS_OVERFLOW_LOG_MS * INT64CONST(1000))
		return;

	ereport(LOG,
			(errmsg("dbblue wait sampler: dropped %llu closed wait interval(s) because the history queue is full",
					(unsigned long long) closed_overflow),
			 errdetail("The queue holds at most %d intervals and could not be written to wait_history fast enough.",
					   DBBLUE_WS_QUEUE_MAX)));

	closed_overflow = 0;
	overflow_last_report = now;
}

/*
 * Upsert one wait_history row with the prepared plan.  Must be called inside
 * the transaction and SPI connection opened by flush_history_xact().
 */
static void
history_upsert(int pid, Oid datid, uint32 wait_event_info, int64 queryid,
			   TimestampTz start_ts, TimestampTz end_ts)
{
	const char *event_type = pgstat_get_wait_event_type(wait_event_info);
	const char *event = pgstat_get_wait_event(wait_event_info);
	Datum		values[7];
	char		nulls[7];
	int			rc;

	memset(nulls, ' ', sizeof(nulls));
	values[0] = Int32GetDatum(pid);
	values[1] = ObjectIdGetDatum(datid);
	if (event_type)
		values[2] = CStringGetTextDatum(event_type);
	else
		nulls[2] = 'n';
	if (event)
		values[3] = CStringGetTextDatum(event);
	else
		nulls[3] = 'n';
	if (queryid != 0)
		values[4] = Int64GetDatum(queryid);
	else
		nulls[4] = 'n';
	values[5] = TimestampTzGetDatum(start_ts);
	values[6] = TimestampTzGetDatum(end_ts);

	rc = SPI_execute_plan(history_plan, values, nulls, false, 0);

	/*
	 * An INSERT without RETURNING reports SPI_OK_INSERT and the number of rows
	 * it wrote; ON CONFLICT DO UPDATE counts an updated row too, so a
	 * successful upsert always writes exactly one.  A failure while executing
	 * raises ERROR by itself, so what can reach this test is a statement that
	 * "succeeded" without storing the row (for instance a BEFORE INSERT
	 * trigger on the table returning NULL).  That must not be tolerated: the
	 * caller would go on to commit the chunk and advance closed_head, and the
	 * interval would be lost for good.  Raising ERROR aborts the transaction,
	 * leaves the chunk at the head of the queue, and lets the retry write it.
	 */
	if (rc != SPI_OK_INSERT || SPI_processed != 1)
		ereport(ERROR,
				(errmsg("dbblue wait sampler: wait_history upsert for pid %d did not write exactly one row",
						pid),
				 errdetail("SPI result %s, %llu row(s) processed.",
						   SPI_result_code_string(rc),
						   (unsigned long long) SPI_processed)));
}

/*
 * Write one transaction's worth of history: the "nchunk" queued closed
 * intervals at "chunk", and, if "with_open", an upsert of every currently
 * tracked open interval with end_ts = now.
 *
 * Everything is committed or rolled back together.  This function does not
 * touch the queue; the caller advances closed_head once it returns, i.e. only
 * after the commit.  If an ERROR escapes, the transaction is aborted by the
 * sampler's recovery handler and the chunk is still at the head of the queue.
 */
static void
flush_history_xact(const DbblueWSClosedInterval *chunk, int nchunk,
				   bool with_open)
{
	static const char *sql =
		"INSERT INTO dbblue_catalog.wait_history "
		"(pid, datid, wait_event_type, wait_event, queryid, start_ts, end_ts) "
		"VALUES ($1,$2,$3,$4,$5,$6,$7) "
		"ON CONFLICT (pid, start_ts) DO UPDATE SET "
		"end_ts = EXCLUDED.end_ts, "
		"wait_event_type = EXCLUDED.wait_event_type, "
		"wait_event = EXCLUDED.wait_event, "
		"queryid = EXCLUDED.queryid";
	static const Oid argtypes[7] = {INT4OID, OIDOID, TEXTOID, TEXTOID, INT8OID, TIMESTAMPTZOID, TIMESTAMPTZOID};
	int			i;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());

	/*
	 * Prepare the upsert once and keep it.  SPI_keepplan() moves the plan out
	 * of the SPI procedure context (which SPI_finish() frees) into a saved
	 * plan that lives until the process ends and is not tied to any
	 * transaction, so later flush transactions reuse it.  It is revalidated by
	 * the plan cache on each execution, so dropping and re-creating the table
	 * (ensure_schema() after a recovery) is handled by replanning, and the
	 * pinned search_path is part of the plan's validity check.  history_plan
	 * is assigned only after SPI_keepplan() has succeeded, so an ERROR before
	 * that leaves it NULL and the next flush prepares again.
	 */
	if (history_plan == NULL)
	{
		SPIPlanPtr	plan = SPI_prepare(sql, 7, (Oid *) argtypes);

		if (plan == NULL)
			elog(ERROR, "dbblue wait sampler: SPI_prepare failed for the wait_history upsert: %s",
				 SPI_result_code_string(SPI_result));
		if (SPI_keepplan(plan))
			elog(ERROR, "dbblue wait sampler: SPI_keepplan failed for the wait_history upsert");
		history_plan = plan;
	}

	for (i = 0; i < nchunk; i++)
		history_upsert(chunk[i].pid, chunk[i].datid, chunk[i].wait_event_info,
					   chunk[i].queryid, chunk[i].start_ts, chunk[i].end_ts);

	if (with_open)
	{
		TimestampTz now = GetCurrentTimestamp();

		for (i = 0; i < tracked_count; i++)
		{
			if (!tracked[i].valid)
				continue;

			history_upsert(tracked[i].pid, tracked[i].datid,
						   tracked[i].wait_event_info, tracked[i].queryid,
						   tracked[i].start_ts, now);
		}
	}

	SPI_finish();
	PopActiveSnapshot();

	/* Lets tests raise an ERROR (or park) with the writes done but uncommitted. */
	INJECTION_POINT("dbblue-wait-sampler-flush-precommit", NULL);

	CommitTransactionCommand();

	/*
	 * Lets tests raise an ERROR once the rows are durable but before the
	 * caller has advanced the queue head: the chunk is then written again by
	 * the retry, which the upsert makes harmless.
	 */
	INJECTION_POINT("dbblue-wait-sampler-flush-committed", NULL);
}

/*
 * Write wait_history: first the queued closed intervals, in chunks of
 * DBBLUE_WS_FLUSH_CHUNK entries, one transaction per chunk, then upsert every
 * still-open tracked interval with end_ts = now (keyed by (pid, start_ts),
 * so an open interval's end_ts keeps advancing until it closes).  The open
 * intervals travel in the last chunk's transaction, or in a transaction of
 * their own if nothing is queued.
 *
 * Queue entries are removed only after the transaction that wrote them has
 * committed, so a chunk that fails stays at the head and chunks that already
 * committed are not written again.  An entry may be written twice only if an
 * ERROR strikes between its commit and the head advance, and the upsert
 * overwrites the row it already wrote with identical values.
 */
static void
flush_history(void)
{
	bool		has_open = false;
	bool		open_done = false;
	int			i;

	for (i = 0; i < tracked_count; i++)
		if (tracked[i].valid)
		{
			has_open = true;
			break;
		}

	/* Queued intervals count as work even when no slot is currently open. */
	if (closed_head >= closed_count && !has_open)
		return;

	while (closed_head < closed_count)
	{
		int			n = Min(DBBLUE_WS_FLUSH_CHUNK, closed_count - closed_head);
		bool		last = (closed_head + n >= closed_count);

		flush_history_xact(closed_q + closed_head, n, last && has_open);
		if (last && has_open)
			open_done = true;

		/* Committed: only now does the chunk leave the queue. */
		closed_head += n;
	}
	closed_head = 0;
	closed_count = 0;

	if (has_open && !open_done)
		flush_history_xact(NULL, 0, true);
}

/*
 * Flush the in-memory profile counters as one snapshot into wait_profile,
 * then reset them for the next window.
 */
static void
flush_profile(void)
{
	static const char *sql =
		"INSERT INTO dbblue_catalog.wait_profile "
		"(snapshot_ts, window_start, pid, datid, wait_event_type, wait_event, queryid, count) "
		"VALUES ($1,$2,$3,$4,$5,$6,$7,$8)";
	static const Oid argtypes[8] = {TIMESTAMPTZOID, TIMESTAMPTZOID, INT4OID, OIDOID, TEXTOID, TEXTOID, INT8OID, INT8OID};
	Datum		values[8];
	char		nulls[8];
	HASH_SEQ_STATUS scan;
	DbblueWSProfileItem *item;
	TimestampTz now;
	TimestampTz window_start;

	if (hash_get_num_entries(profile_hash) == 0)
		return;

	now = GetCurrentTimestamp();

	/*
	 * The window began when its first sample was taken (set by probe_waits()),
	 * not "profile_period before now": the window is longer than the period
	 * whenever the sampler was delayed (a flush, a retention sweep, a stall),
	 * and starts later than that after an error, a disable or an empty window.
	 * A non-empty hash always has a start; the fallback only keeps the row
	 * well-formed if that invariant were ever broken.
	 */
	window_start = profile_window_start;
	if (window_start == 0 || window_start > now)
		window_start = now;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());

	hash_seq_init(&scan, profile_hash);
	while ((item = (DbblueWSProfileItem *) hash_seq_search(&scan)) != NULL)
	{
		const char *event_type = pgstat_get_wait_event_type(item->key.wait_event_info);
		const char *event = pgstat_get_wait_event(item->key.wait_event_info);

		memset(nulls, ' ', sizeof(nulls));
		values[0] = TimestampTzGetDatum(now);
		values[1] = TimestampTzGetDatum(window_start);
		values[2] = Int32GetDatum(item->key.pid);
		values[3] = ObjectIdGetDatum(item->key.datid);
		if (event_type)
			values[4] = CStringGetTextDatum(event_type);
		else
			nulls[4] = 'n';
		if (event)
			values[5] = CStringGetTextDatum(event);
		else
			nulls[5] = 'n';
		if (item->key.queryid != 0)
			values[6] = Int64GetDatum(item->key.queryid);
		else
			nulls[6] = 'n';
		values[7] = Int64GetDatum((int64) item->count);

		if (SPI_execute_with_args(sql, 8, (Oid *) argtypes, values, nulls, false, 0) != SPI_OK_INSERT)
			elog(WARNING, "dbblue wait sampler: failed to insert wait_profile row");
	}

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();

	/* Reset for the next window */
	hash_destroy(profile_hash);
	profile_hash = make_profile_hash();
	profile_window_start = 0;
}

/*
 * Drop wait_history / wait_profile rows older than
 * dbblue_wait_sampling_history_retention.
 *
 * Each table is trimmed in batches of DBBLUE_WS_RETENTION_BATCH_ROWS, every
 * batch in its own transaction, against a single cutoff computed once per
 * call.  The candidate rows are picked through the start_ts / snapshot_ts
 * index (ORDER BY ... LIMIT) and then deleted by ctid.  For wait_history the
 * extra "start_ts < cutoff" is redundant with "end_ts < cutoff" (start_ts <=
 * end_ts) and changes which rows qualify not at all; it only gives the planner
 * an indexable condition, since end_ts has no index (and must not get one: it
 * would make every flush of an open interval a non-HOT update).  A row whose
 * interval began before the cutoff but is still open or ended after it is kept.
 *
 * Errors are caught here and reported as WS_RETENTION_FAILED rather than
 * propagating to the worker's outer recovery handler, which would throw away
 * the in-memory sampling state.  Each batch is a top-level transaction, so
 * AbortOutOfAnyTransaction() is sufficient to put the backend back into a
 * known idle state: AbortTransaction() releases LWLocks and buffer locks,
 * clears the wait event, and (through AtEOXact_SPI) discards the SPI
 * connection; CleanupTransaction() releases the snapshots and resource
 * owner.  What is left to do by hand is the same as in the outer handler.
 */
static const char *const ws_retention_history_sql =
	"DELETE FROM dbblue_catalog.wait_history "
	"WHERE ctid = ANY (ARRAY(SELECT ctid FROM dbblue_catalog.wait_history "
	"WHERE start_ts < $1 AND end_ts < $1 "
	"ORDER BY start_ts LIMIT " CppAsString2(DBBLUE_WS_RETENTION_BATCH_ROWS) "))";

static const char *const ws_retention_profile_sql =
	"DELETE FROM dbblue_catalog.wait_profile "
	"WHERE ctid = ANY (ARRAY(SELECT ctid FROM dbblue_catalog.wait_profile "
	"WHERE snapshot_ts < $1 "
	"ORDER BY snapshot_ts LIMIT " CppAsString2(DBBLUE_WS_RETENTION_BATCH_ROWS) "))";

/*
 * Run one delete batch in its own transaction and return the number of rows
 * deleted.  Raises ERROR on failure; the caller recovers.
 */
static uint64
retention_delete_batch(const char *sql, TimestampTz cutoff)
{
	Oid			argtype = TIMESTAMPTZOID;
	Datum		value = TimestampTzGetDatum(cutoff);
	uint64		deleted;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	pgstat_report_activity(STATE_RUNNING, "dbblue wait sampler: retention");

	/* Lets tests raise an ERROR inside the retention transaction. */
	INJECTION_POINT("dbblue-wait-sampler-retention", NULL);

	if (SPI_execute_with_args(sql, 1, &argtype, &value, NULL, false, 0) != SPI_OK_DELETE)
		elog(ERROR, "dbblue wait sampler: retention delete failed");
	deleted = SPI_processed;

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	pgstat_report_activity(STATE_IDLE, NULL);

	return deleted;
}

static WsRetentionResult
run_retention(void)
{
	/* One cutoff for the whole sweep: both tables, every batch. */
	const TimestampTz cutoff =
		TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
									-((int64) dbblue_wait_sampling_history_retention * 60 * 1000));
	const char *const sqls[2] = {ws_retention_history_sql, ws_retention_profile_sql};

	/*
	 * These are assigned inside PG_TRY and read after PG_CATCH, so they must
	 * be volatile: a non-volatile local modified after setjmp() is
	 * indeterminate after longjmp().
	 */
	volatile WsRetentionResult result = WS_RETENTION_DONE;
	volatile uint64 rows[2] = {0, 0};
	volatile int nbatches = 0;

	PG_TRY();
	{
		int			t;

		for (t = 0; t < 2; t++)
		{
			int			b;

			for (b = 0; b < DBBLUE_WS_RETENTION_MAX_BATCHES; b++)
			{
				uint64		n;

				/* Between transactions: a safe place to honour SIGTERM. */
				CHECK_FOR_INTERRUPTS();

				n = retention_delete_batch(sqls[t], cutoff);
				rows[t] += n;
				nbatches++;

				if (n < DBBLUE_WS_RETENTION_BATCH_ROWS)
					break;
			}

			/* Every batch was full: there may be more; continue soon. */
			if (b == DBBLUE_WS_RETENTION_MAX_BATCHES)
				result = WS_RETENTION_MORE;
		}
	}
	PG_CATCH();
	{
		HOLD_INTERRUPTS();

		EmitErrorReport();
		AbortOutOfAnyTransaction();

		/*
		 * AbortTransaction() already did this if a transaction was open; an
		 * ERROR outside one (e.g. in StartTransactionCommand) would not have.
		 */
		LWLockReleaseAll();

		MemoryContextSwitchTo(TopMemoryContext);
		FlushErrorState();

		pgstat_report_activity(STATE_IDLE, NULL);
		RESUME_INTERRUPTS();

		result = WS_RETENTION_FAILED;
	}
	PG_END_TRY();

	if (rows[0] + rows[1] > 0)
		ereport(LOG,
				(errmsg("dbblue wait sampler: retention removed " UINT64_FORMAT " wait_history and "
						UINT64_FORMAT " wait_profile rows in %d batches%s",
						rows[0], rows[1], nbatches,
						result == WS_RETENTION_FAILED ? " before failing" :
						result == WS_RETENTION_MORE ? ", more remain" : "")));

	if (result == WS_RETENTION_FAILED)
		ereport(LOG,
				(errmsg("dbblue wait sampler: retention failed, will retry in %d seconds",
						DBBLUE_WS_RETENTION_RETRY_MS / 1000)));

	return result;
}
