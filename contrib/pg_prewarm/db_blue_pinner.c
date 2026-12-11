/*-------------------------------------------------------------------------
 * db_blue_pinner.c
 *
 * Background worker: reads dbblue_pinned_tables from the GUC, preloads
 * those relations into shared_buffers and applies soft-pin flags.
 *
 * REGISTRATION: the worker is registered from core (DBBlueRegisterPinnerWorker
 * in bufmgr.c), gated by dbblue_pinner_enabled — no shared_preload_libraries
 * entry required. This library only needs to export DBBluePinnerMain.
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/relation.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/bufmgr.h"
#include "storage/buf_internals.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/pg_shmem.h"
#include "storage/proc.h"
#include "storage/read_stream.h"
#include "storage/smgr.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/varlena.h"
#include "db_blue_pinner.h"
#include "utils/wait_event.h"   /* PG_WAIT_EXTENSION */
#include "tcop/tcopprot.h"      /* die */


/* =========================================================================
 * GUC VARIABLES
 * These become parameters in postgresql.conf.
 * All are PGC_SIGHUP so they reload without a server restart — the
 * operator just edits postgresql.conf and sends SIGHUP to the postmaster.
 * =========================================================================
 */

/*
 * dbblue_pinned_tables
 *
 * Comma-separated list of tables to keep warm in shared_buffers.
 * Supports two-tier syntax:
 *
 *   "table_name"            → Tier 2 (OLTP, yields under pressure); a
 *                             schema-qualified name "schema.table" is accepted
 *   "table_name:tier1"      → Tier 1 (never yield, metadata only)
 *
 * Example:
 *   dbblue_pinned_tables = '
 *       res_users:tier1, res_company:tier1,
 *       res_partner, account_move, product_product
 *   '
 */

/*
 * dbblue_pin_check_interval
 *
 * How often (seconds) the pinner re-checks which tables need re-loading.
 * Set to 0 to disable periodic checks (prewarm on startup only).  The
 * worker stays alive while idle, so a reload with a positive value resumes
 * the cycles.
 *
 * Default: 30. A longer interval (for example 300) means less worker
 * activity; a shorter one makes list changes take effect sooner.
 */

/*
 * dbblue_max_pin_size_percent
 *
 * Maximum percentage of shared_buffers the pinner may occupy with
 * pinned data. Tables are taken in tier order (tier 1 first), then in the
 * order they appear in dbblue_pinned_tables, until this budget is used up.
 * The share is a reservation: pinned pages are not released automatically.
 *
 * Soft pins behave like hard pins within this budget. The clock sweep
 * (StrategyGetBuffer) only evicts a soft-pinned buffer when the pool is
 * under pressure (ComputePoolPressure in bufmgr.c: fewer than 5% of
 * buffers evictable for tier 2, fewer than 2% for tier 1). With the
 * budget capped at 60%, at least 40% of the pool is always evictable, so
 * neither threshold can be reached and the sweep never gives a pin back.
 * Pins are released only by the pinner itself: the table leaves
 * dbblue_pinned_tables, is dropped or rewritten, or no longer fits the
 * budget. Whatever is pinned is therefore permanently unavailable to the
 * rest of the workload.
 *
 * IMPORTANT: Leave at least 60% free for normal OLTP working set.
 * Recommended: 25-40%. Do not raise above 35 without measuring.
 * Never set above 60%.
 */

/*
 * dbblue_pinner_database
 *
 * The database the pinner worker connects to. For single-database
 * Odoo setups, set this to your Odoo database name. Only one database is
 * served per server.  Empty (the default) means the worker is not
 * registered at all, see DBBlueRegisterPinnerWorker().
 */

/*
 * dbblue_min_access_count
 *
 * Minimum total access count (seq_scan + idx_scan from
 * pg_stat_user_tables) a table must have before the pinner considers
 * it a candidate. Tables below this threshold are skipped even if
 * listed in dbblue_pinned_tables.
 *
 * Defaults to 0: a table named in dbblue_pinned_tables is an explicit
 * request, and access counts are zero after a restart or crash, so a
 * non-zero default would pin nothing on a cold start.
 */

/* =========================================================================
 * INTERNAL TYPES
 * =========================================================================
 */

/*
 * PinEntry — one resolved entry from the pinned_tables GUC.
 * The pinner resolves table names → OIDs once per cycle.
 */
/* room for a schema-qualified name: schema.table */
#define PIN_NAME_LEN    (2 * NAMEDATALEN)

/* one index whose cache coverage is measured in the same pass as the heaps */
typedef struct IndexProbe
{
    int     owner;          /* index into entries[] */
    int32   relpages;       /* the index's pg_class.relpages */
} IndexProbe;

typedef struct PinEntry
{
    char    table_name[PIN_NAME_LEN];   /* [schema.]table */
    Oid     relid;          /* pg_class.oid */
    Oid     relfileOid;     /* pg_class.relfilenode */
    Oid     relspcOid;      /* pg_class.reltablespace */
    int64   table_size;     /* bytes, from pg_total_relation_size */
    int64   access_count;   /* seq_scan + idx_scan */
    int     list_pos;       /* position in dbblue_pinned_tables */
    int32   relpages;       /* pg_class.relpages */
    float4  cache_ratio;    /* fraction of the heap in shared_buffers */
    bool    idx_cold;       /* tier 1: some index is under 80% cached */
    uint8   tier;           /* SOFT_PIN_TIER_1 or SOFT_PIN_TIER_2 */
} PinEntry;

/* Max tables we will process in one cycle */
#define MAX_PIN_ENTRIES     256

/* =========================================================================
 * FORWARD DECLARATIONS
 * =========================================================================
 */
/* Public functions — declared in db_blue_pinner.h */
PGDLLEXPORT void
DBBluePinnerMain(Datum main_arg);

/* Private forward declarations */
static void  PinnerRunCycle(void);
static void  PinnerRunCycleSafe(void);
static void  DBBluePinnerEnsureExtensions(void);
static int   ResolvePinEntries(PinEntry *entries, int max_entries);
static void  SortEntriesByAccessCount(PinEntry *entries, int nentries);
static int32 GetRelPages(Oid relid);
static int64 GetRelTotalSize(Oid relid);
static int64 GetRelAccessCount(Oid relid);
static void  PrewarmRelationIntoBuffers(PinEntry *entry, bool do_heap);
static void  PrewarmRelationBlocks(Relation rel);
static void  AppendIndexProbes(PinEntry *e, int owner, int nentries,
                               SoftPinTarget **ct, struct IndexProbe **pr,
                               int *nprobes, int *probecap);
static void  RecordIndexPins(PinEntry *entry);
static uint8 ParseTierSuffix(char *table_name);
static void  PinnerHandleSignals(void);
static void  PinAndRemember(Oid spcOid, Oid relfileOid, uint8 tier);
static void  PinnerApplyPins(void);

static bool pinner_shutdown_requested = false;
/* the last cycle's prewarm gave way to a session waiting for a lock */
static bool pinner_yielded = false;

/*
 * Relations whose buffers this worker has soft-pinned.  "pinned_last" is what
 * the previous successful cycle left pinned; "pinned_building" is collected
 * during the running cycle.  At the end of a cycle, anything in pinned_last
 * but not in pinned_building -- a table removed from dbblue_pinned_tables, one
 * below dbblue_min_access_count, or one that no longer fits the budget -- is
 * unpinned, then the two arrays are swapped.  Both live in TopMemoryContext
 * so they survive across cycles.
 */
typedef struct PinnedRel
{
    Oid     spcOid;
    Oid     relfileOid;
    uint8   tier;
} PinnedRel;

static PinnedRel *pinned_last = NULL;
static int  pinned_last_n = 0;
static int  pinned_last_cap = 0;
static PinnedRel *pinned_building = NULL;
static int  pinned_building_n = 0;
static int  pinned_building_cap = 0;

/*
 * Tables skipped because they did not fit the budget.  Their state does not
 * change from one cycle to the next, so each is logged once when it becomes
 * over budget and once when it stops being so, not on every cycle.
 * "over_last" is the previous successful cycle's set, "over_now" this
 * cycle's.
 */
typedef struct OverBudgetSet
{
    int     n;
    char    names[MAX_PIN_ENTRIES][PIN_NAME_LEN];
} OverBudgetSet;

static OverBudgetSet over_last;
static OverBudgetSet over_now;

/*
 * Partitioned tables found in the list.  They hold no data themselves, so
 * the pinner skips them; each is warned about once, not on every cycle.
 */
static OverBudgetSet partitioned_warned;

/*
 * Names found in the list that resolve to a table already listed earlier
 * ("small" and "public.small").  Likewise warned about once.
 */
static OverBudgetSet duplicate_warned;

static bool
OverBudgetContains(const OverBudgetSet *set, const char *name)
{
    int     i;

    for (i = 0; i < set->n; i++)
        if (strcmp(set->names[i], name) == 0)
            return true;
    return false;
}

/* =========================================================================
 * INTERNAL HELPERS
 * =========================================================================
 */

/*
 * GetRelFileNumber — internal helper.
 * Looks up the relfilenode for a given relation OID directly from
 * the syscache. This is the correct C-level approach — do not use
 * pg_relation_filenode() which is the SQL-callable wrapper and
 * takes FunctionCallInfo, not an Oid.
 */
static RelFileNumber
GetRelFileNumber(Oid relid)
{
    HeapTuple       tuple;
    Form_pg_class   classForm;
    RelFileNumber   relfilenum;

    tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
    if (!HeapTupleIsValid(tuple))
        elog(ERROR,
             "db_blue pinner: cache lookup failed for relation %u", relid);

    classForm  = (Form_pg_class) GETSTRUCT(tuple);
    relfilenum = classForm->relfilenode;

    ReleaseSysCache(tuple);
    return relfilenum;
}


/* =========================================================================
 * WORKER MAIN LOOP
 * =========================================================================
 */
/*
 * DBBluePinnerEnsureExtensions — create the contrib extensions the pinner
 * relies on (pg_prewarm for warming, pg_buffercache for the cache-ratio
 * check) in the connected database, if not already present.
 *
 * Best-effort: runs in its own transaction and swallows any failure (missing
 * privileges, extension files not installed, ...) with a WARNING, so
 * provisioning can never take the worker down. Removes the need to run
 * CREATE EXTENSION by hand in every pinner database.
 */
static void
DBBluePinnerEnsureExtensions(void)
{
    MemoryContext ctx = CurrentMemoryContext;

    PG_TRY();
    {
        StartTransactionCommand();
        SPI_connect();
        PushActiveSnapshot(GetTransactionSnapshot());

        SPI_execute("CREATE EXTENSION IF NOT EXISTS pg_prewarm", false, 0);
        SPI_execute("CREATE EXTENSION IF NOT EXISTS pg_buffercache", false, 0);

        SPI_finish();
        PopActiveSnapshot();
        CommitTransactionCommand();

        elog(LOG,
             "db_blue pinner: ensured extensions pg_prewarm and pg_buffercache");
    }
    PG_CATCH();
    {
        MemoryContextSwitchTo(ctx);
        EmitErrorReport();
        FlushErrorState();
        AbortCurrentTransaction();
        elog(WARNING,
             "db_blue pinner: could not auto-create pg_prewarm / "
             "pg_buffercache; pinning is degraded until they are installed");
    }
    PG_END_TRY();
}

/*
 * PinnerRunCycleSafe — run one maintenance cycle without ever letting an
 * error kill the worker. On failure we log it, roll back, and return so the
 * worker keeps running and retries on the next interval. (Previously an error
 * such as a missing pg_buffercache extension propagated out and crash-looped
 * the worker every bgw_restart_time seconds.)
 */
static void
PinnerRunCycleSafe(void)
{
    MemoryContext ctx = CurrentMemoryContext;

    PG_TRY();
    {
        PinnerRunCycle();
    }
    PG_CATCH();
    {
        MemoryContextSwitchTo(ctx);
        EmitErrorReport();
        FlushErrorState();
        AbortCurrentTransaction();
        if (DBBluePinner_check_interval > 0)
            elog(LOG,
                 "db_blue pinner: cycle failed; worker continues, will retry "
                 "in %ds", DBBluePinner_check_interval);
        else
            elog(LOG,
                 "db_blue pinner: cycle failed; dbblue_pin_check_interval is "
                 "0, so there will be no retry until the next restart");
    }
    PG_END_TRY();
}

/*
 * Connection-failure backoff.
 *
 * If the worker cannot connect (for example the configured database does
 * not exist), BackgroundWorkerInitializeConnection ends it with a FATAL
 * error, and the postmaster would restart it every bgw_restart_time (10 s)
 * forever, logging a FATAL line each time. This callback is registered
 * before the connection attempt; if the process exits before
 * pinner_connected is set, it logs a hint and waits PINNER_CONNECT_BACKOFF_MS
 * before letting the process exit, so the restarts, and the log noise, happen
 * about once a minute. A shutdown request cuts the wait short.
 */
#define PINNER_CONNECT_BACKOFF_MS   60000

static bool pinner_connected = false;

static void
PinnerConnectBackoff(int code, Datum arg)
{
    if (pinner_connected)
        return;

    elog(LOG, "db_blue pinner: could not connect to database \"%s\"; "
         "set dbblue_pinner_database to your Odoo database. "
         "Retrying in %d s",
         DBBluePinner_database,
         PINNER_CONNECT_BACKOFF_MS / 1000);

    /*
     * The latch may already be set (it is shared with the failed startup),
     * so reset it and wait in a loop until the full backoff has passed or a
     * shutdown is requested.
     */
    {
        TimestampTz end = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
                                                      PINNER_CONNECT_BACKOFF_MS);

        for (;;)
        {
            long    left_ms;
            long    secs;
            int     usecs;

            ResetLatch(MyLatch);
            if (ShutdownRequestPending)
                break;
            TimestampDifference(GetCurrentTimestamp(), end, &secs, &usecs);
            left_ms = secs * 1000L + usecs / 1000;
            if (left_ms <= 0)
                break;
            (void) WaitLatch(MyLatch,
                             WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                             left_ms,
                             PG_WAIT_EXTENSION);
        }
    }
}

void
DBBluePinnerMain(Datum main_arg)
{
    /* Setup signal handlers */
    pqsignal(SIGHUP,  SignalHandlerForConfigReload);
    /*
     * Until we are connected, SIGTERM only sets ShutdownRequestPending: die()
     * does nothing useful once a failed connection has started proc_exit,
     * and PinnerConnectBackoff needs to see the request to stop waiting.
     */
    pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
    BackgroundWorkerUnblockSignals();

    /* Connect to Odoo database (see PinnerConnectBackoff for failures) */
    before_shmem_exit(PinnerConnectBackoff, (Datum) 0);
    BackgroundWorkerInitializeConnection(
        DBBluePinner_database,
        NULL,
        0
    );
    pinner_connected = true;
    pqsignal(SIGTERM, die);
    if (ShutdownRequestPending)
        proc_exit(0);

    elog(LOG, "db_blue pinner started (database: %s, interval: %ds, "
         "max_pin_pct: %d%%)",
         DBBluePinner_database,
         DBBluePinner_check_interval,
         DBBluePinner_max_pin_percent);

    /*
     * Drop any pins left by an earlier incarnation of this worker; it keeps
     * no record of them, so they would otherwise never be released.
     */
    ClearAllSoftPins();

    /* Ensure the extensions we depend on exist in this database. */
    DBBluePinnerEnsureExtensions();

    /*
     * First cycle — run immediately on startup.
     * This is the "cold start" prewarm.
     * For Odoo, this runs once when PostgreSQL starts, before any
     * user connections arrive, giving the best chance of a warm cache.
     */
    PinnerRunCycleSafe();

    /* Main loop */
    for (;;)
    {
        int     sleep_ms;

        PinnerHandleSignals();

        if (pinner_shutdown_requested)
            break;

        /*
         * Interval 0 means "no periodic cycles", not "exit": stay alive and
         * idle, so that setting a positive interval and reloading brings the
         * pinner back without a server restart.  (A worker that exits with
         * status 0 is never restarted by the postmaster.)
         */
        if (DBBluePinner_check_interval == 0)
        {
            elog(LOG, "db_blue pinner: pin_check_interval=0, periodic "
                 "cycles are off; waiting for a reload that sets a "
                 "positive interval");

            while (DBBluePinner_check_interval == 0 &&
                   !pinner_shutdown_requested)
            {
                (void) WaitLatch(MyLatch,
                                 WL_LATCH_SET | WL_EXIT_ON_PM_DEATH,
                                 -1L,
                                 PG_WAIT_EXTENSION);
                ResetLatch(MyLatch);
                PinnerHandleSignals();
            }

            if (pinner_shutdown_requested)
                break;

            elog(LOG, "db_blue pinner: pin_check_interval is now %ds, "
                 "resuming periodic cycles", DBBluePinner_check_interval);
            PinnerRunCycleSafe();
            continue;
        }

        sleep_ms = DBBluePinner_check_interval * 1000;

        {
            TimestampTz wake_at =
                TimestampTzPlusMilliseconds(GetCurrentTimestamp(), sleep_ms);

            for (;;)
            {
                long    left_ms = TimestampDifferenceMilliseconds(
                                        GetCurrentTimestamp(), wake_at);
                int     rc;

                rc = WaitLatch(MyLatch,
                               WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                               left_ms,
                               PG_WAIT_EXTENSION);
                ResetLatch(MyLatch);

                PinnerHandleSignals();

                if (pinner_shutdown_requested)
                    break;

                /*
                 * The cancel a waiting session sends to make us yield also
                 * sets our latch.  Starting the next cycle at once would
                 * re-take the lock the waiter just got, so a series of DDL
                 * statements would each wait deadlock_timeout again.  After
                 * a yield, sleep out the rest of the interval.
                 */
                if (!(rc & WL_TIMEOUT) && pinner_yielded &&
                    GetCurrentTimestamp() < wake_at)
                    continue;
                break;
            }
        }

        if (pinner_shutdown_requested)
            break;

        pinner_yielded = false;
        PinnerRunCycleSafe();
    }

    proc_exit(0);
}

/*
 * PinAndRemember — record one relation file as part of this cycle's pinned
 * set.  Nothing is stamped here: PinnerApplyPins() stamps the whole set (and
 * clears the files that left it) in a single pass over the cache.
 */
static void
PinAndRemember(Oid spcOid, Oid relfileOid, uint8 tier)
{
    if (pinned_building_n >= pinned_building_cap)
    {
        int     newcap = Max(64, pinned_building_cap * 2);

        if (pinned_building == NULL)
            pinned_building = MemoryContextAlloc(TopMemoryContext,
                                                 newcap * sizeof(PinnedRel));
        else
            pinned_building = repalloc(pinned_building,
                                       newcap * sizeof(PinnedRel));
        pinned_building_cap = newcap;
    }
    pinned_building[pinned_building_n].spcOid = spcOid;
    pinned_building[pinned_building_n].relfileOid = relfileOid;
    pinned_building[pinned_building_n].tier = tier;
    pinned_building_n++;
}

/*
 * PinnerApplyPins — stamp this cycle's pinned set and unpin every file that
 * was pinned last cycle but is not pinned now, all in ONE pass over the
 * cache (SoftPinWalk), then make this cycle's set the "last" set.
 */
static void
PinnerApplyPins(void)
{
    SoftPinTarget *targets;
    int         ntargets = 0;
    PinnedRel  *tmp;
    int         tmp_cap;

    targets = palloc((pinned_building_n + pinned_last_n + 1) *
                     sizeof(SoftPinTarget));

    for (int j = 0; j < pinned_building_n; j++)
    {
        targets[ntargets].spcOid = pinned_building[j].spcOid;
        targets[ntargets].relNumber = pinned_building[j].relfileOid;
        targets[ntargets].tier = pinned_building[j].tier;
        ntargets++;
    }

    for (int i = 0; i < pinned_last_n; i++)
    {
        PinnedRel  *old = &pinned_last[i];
        bool        still = false;

        for (int j = 0; j < pinned_building_n; j++)
        {
            if (pinned_building[j].relfileOid == old->relfileOid &&
                pinned_building[j].spcOid == old->spcOid)
            {
                still = true;
                break;
            }
        }
        if (!still)
        {
            elog(LOG,
                 "db_blue pinner: unpinning relfilenode %u (no longer in "
                 "dbblue_pinned_tables, below the access threshold, or over "
                 "budget)", old->relfileOid);
            targets[ntargets].spcOid = old->spcOid;
            targets[ntargets].relNumber = old->relfileOid;
            targets[ntargets].tier = SOFT_PIN_TIER_NONE;
            ntargets++;
        }
    }

    SoftPinWalk(MyDatabaseId, targets, ntargets, true);
    pfree(targets);

    /* this cycle's set becomes the previous set; reuse the old array */
    tmp = pinned_last;
    tmp_cap = pinned_last_cap;
    pinned_last = pinned_building;
    pinned_last_n = pinned_building_n;
    pinned_last_cap = pinned_building_cap;
    pinned_building = tmp;
    pinned_building_n = 0;
    pinned_building_cap = tmp_cap;
}

/* =========================================================================
 * PINNER CYCLE — the core logic
 * =========================================================================
 */

/*
 * PinnerRunCycle — one full check, prewarm, and pin cycle.
 *
 * Steps:
 *   1. Calculate byte budget from max_pin_size_percent
 *   2. Resolve pinned_tables GUC → relfileOids
 *   3. Query pg_stat_user_tables for access counts
 *   4. Sort by access count descending
 *   5. For each table (in order): check cache ratio,
 *      prewarm if needed, apply soft pin
 */
static void
PinnerRunCycle(void)
{
    PinEntry    entries[MAX_PIN_ENTRIES];
    int         nentries;
    int64       budget_bytes;
    int64       used_bytes   = 0;
    int         i;
    bool        keep_pins = false;

    elog(DEBUG1, "db_blue pinner: starting cycle");
    pinned_building_n = 0;
    over_now.n = 0;

    /* ---- Calculate byte budget ---- */
    budget_bytes = (int64) NBuffers * BLCKSZ *
                   DBBluePinner_max_pin_percent / 100;

    elog(DEBUG1,
         "db_blue pinner: shared_buffers=%ldMB, budget=%ldMB (%d%%)",
         (long) ((int64) NBuffers * BLCKSZ / (1024 * 1024)),
         (long) (budget_bytes / (1024 * 1024)),
         DBBluePinner_max_pin_percent);

    /* ---- Resolve table names to OIDs, get stats ---- */
    SetCurrentStatementStartTimestamp();
    StartTransactionCommand();
    SPI_connect();
    PushActiveSnapshot(GetTransactionSnapshot());

    nentries = ResolvePinEntries(entries, MAX_PIN_ENTRIES);

    if (nentries < 0)
    {
        /*
         * The list could not be parsed.  Do not treat that as "pin nothing":
         * leave the current pins in place until the setting is fixed.  (The
         * check hook rejects such a value from SET and ALTER SYSTEM, but one
         * read from the configuration file is accepted.)
         */
        keep_pins = true;
        goto cycle_end;
    }

    if (nentries == 0)
    {
        elog(DEBUG1, "db_blue pinner: no valid tables found in "
             "dbblue_pinned_tables");
        goto cycle_end;
    }

    /*
     * ---- How much of each table is already cached: ONE pass over the
     * cache for all tables (was one pg_buffercache query per table). ----
     */
    {
        int         probecap = 16;
        int         nprobes = 0;
        SoftPinTarget *ct = palloc((nentries + probecap) *
                                   sizeof(SoftPinTarget));
        IndexProbe *probes = palloc(probecap * sizeof(IndexProbe));

        for (i = 0; i < nentries; i++)
        {
            ct[i].spcOid = entries[i].relspcOid;
            ct[i].relNumber = entries[i].relfileOid;
            ct[i].tier = SOFT_PIN_TIER_NONE;
            entries[i].idx_cold = false;
        }

        /*
         * Tier 1 tables also have their indexes prewarmed, so measure those
         * too.  A rewrite (VACUUM FULL, CLUSTER, REINDEX) gives the indexes
         * new files that are not loaded through shared_buffers; the heap
         * ratio alone can still say "cached" while the indexes are cold.
         */
        for (i = 0; i < nentries; i++)
            if (entries[i].tier == SOFT_PIN_TIER_1)
                AppendIndexProbes(&entries[i], i, nentries,
                                  &ct, &probes, &nprobes, &probecap);

        SoftPinWalk(MyDatabaseId, ct, nentries + nprobes, false);
        for (i = 0; i < nentries; i++)
            entries[i].cache_ratio = (float4) ct[i].nbuffers /
                                     (float4) Max(entries[i].relpages, 1);
        for (i = 0; i < nprobes; i++)
            if ((float4) ct[nentries + i].nbuffers /
                (float4) Max(probes[i].relpages, 1) < 0.80f)
                entries[probes[i].owner].idx_cold = true;
        pfree(ct);
        pfree(probes);
    }

    /* ---- Sort: tier 1 first, then the order given in the list ---- */
    SortEntriesByAccessCount(entries, nentries);

    /* ---- Process each table ---- */
    for (i = 0; i < nentries; i++)
    {
        PinEntry   *e = &entries[i];

        /* Skip tables below minimum access threshold */
        if (DBBluePinner_min_access_count > 0 &&
            e->access_count < DBBluePinner_min_access_count)
        {
            elog(DEBUG1,
                 "db_blue pinner: skipping \"%s\" "
                 "(access_count=%ld < min=%d)",
                 e->table_name, (long) e->access_count,
                 DBBluePinner_min_access_count);
            continue;
        }

        /* Check budget */
        if (used_bytes + e->table_size > budget_bytes)
        {
            /* Log at LOG only the first time; later cycles are DEBUG1. */
            elog(OverBudgetContains(&over_last, e->table_name) ? DEBUG1 : LOG,
                 "db_blue pinner: \"%s\" (%ldMB) is not pinned: it does not "
                 "fit the budget (used %ldMB of %ldMB)",
                 e->table_name,
                 (long) (e->table_size / (1024 * 1024)),
                 (long) (used_bytes   / (1024 * 1024)),
                 (long) (budget_bytes / (1024 * 1024)));
            strlcpy(over_now.names[over_now.n++], e->table_name, PIN_NAME_LEN);
            continue;
        }

        /* Prewarm if the heap is under 80% cached */
        if (e->cache_ratio < 0.80f)
        {
            elog(LOG,
                 "db_blue pinner: prewarming \"%s\" "
                 "(%.0f%% cached, %ldMB, tier %d)",
                 e->table_name,
                 e->cache_ratio * 100.0,
                 (long) (e->table_size / (1024 * 1024)),
                 e->tier);

            PrewarmRelationIntoBuffers(e, true);
        }
        else if (e->idx_cold)
        {
            /* heap is fine but an index is cold (e.g. rebuilt): reload them */
            elog(LOG,
                 "db_blue pinner: prewarming indexes of \"%s\" "
                 "(heap %.0f%% cached, an index is under 80%%, tier %d)",
                 e->table_name, e->cache_ratio * 100.0, e->tier);

            PrewarmRelationIntoBuffers(e, false);
        }
        else
        {
            elog(DEBUG1,
                 "db_blue pinner: \"%s\" already %.0f%% cached — "
                 "applying soft pin only",
                 e->table_name, e->cache_ratio * 100.0);
        }

        /* Add the heap to this cycle's pinned set (stamped in one pass) */
        PinAndRemember(e->relspcOid, e->relfileOid, e->tier);

        /* Also add each index (own relfilenode) to the pinned set. */
        RecordIndexPins(e);

        used_bytes += e->table_size;
    }

cycle_end:
    /*
     * Stamp this cycle's pins and unpin what left the set: one cache pass.
     * Skipped when the list could not be parsed, so the pins and the
     * over-budget set of the last good cycle stay as they are.
     */
    if (!keep_pins)
        PinnerApplyPins();

    /* correct any drift in the shared count of soft-pinned buffers */
    RecountSoftPinnedBuffers();

    /* tell the operator about tables that are no longer over budget */
    if (!keep_pins)
    {
        for (i = 0; i < over_last.n; i++)
            if (!OverBudgetContains(&over_now, over_last.names[i]))
                elog(LOG,
                     "db_blue pinner: \"%s\" is no longer over budget (it is "
                     "now pinned, or no longer listed or skipped)",
                     over_last.names[i]);
        memcpy(&over_last, &over_now, sizeof(OverBudgetSet));
    }

    SPI_finish();
    PopActiveSnapshot();
    CommitTransactionCommand();

    elog(DEBUG1,
         "db_blue pinner: cycle complete, %ldMB pinned",
         (long) (used_bytes / (1024 * 1024)));
}

/* =========================================================================
 * RESOLVE PINNED_TABLES GUC → PinEntry ARRAY
 * =========================================================================
 */

/*
 * ParseTierSuffix — parse ":tier1" or ":tier2" from a table name string.
 *
 * Modifies table_name in-place to strip the suffix.
 * Returns SOFT_PIN_TIER_1 or SOFT_PIN_TIER_2.
 */
static uint8
ParseTierSuffix(char *table_name)
{
    char   *colon = strrchr(table_name, ':');
    uint8   tier  = SOFT_PIN_TIER_2;   /* default */

    if (colon != NULL)
    {
        if (strcmp(colon + 1, "tier1") == 0)
            tier = SOFT_PIN_TIER_1;
        else if (strcmp(colon + 1, "tier2") == 0)
            tier = SOFT_PIN_TIER_2;
        else
            elog(WARNING,
                 "db_blue pinner: unknown tier suffix '%s' for table '%s', "
                 "using tier2",
                 colon + 1, table_name);

        *colon = '\0';   /* strip suffix from name */
    }

    return tier;
}

/*
 * ResolvePinName — turn "table" or "schema.table" into a relation OID.
 *
 * A plain name is looked up through the search path. With a dot, the part
 * before the first dot is the schema. Returns InvalidOid if the schema or
 * the relation does not exist.
 */
static Oid
ResolvePinName(const char *name)
{
    const char *dot = strchr(name, '.');

    if (dot == NULL)
        return RelnameGetRelid(name);
    else
    {
        char    schema[NAMEDATALEN];
        Oid     nspid;

        if ((size_t) (dot - name) >= sizeof(schema))
            return InvalidOid;
        memcpy(schema, name, dot - name);
        schema[dot - name] = '\0';

        nspid = get_namespace_oid(schema, true);
        if (!OidIsValid(nspid))
            return InvalidOid;
        return get_relname_relid(dot + 1, nspid);
    }
}

/*
 * ResolvePinEntries — turn the pinned_tables GUC string into a
 * populated PinEntry array with OIDs, sizes, and access counts.
 *
 * Returns the number of valid entries filled, or -1 if the setting cannot
 * be parsed.
 * Must be called inside a transaction with an active snapshot.
 */
static int
ResolvePinEntries(PinEntry *entries, int max_entries)
{
    List       *namelist;
    ListCell   *lc;
    char       *rawstring;
    int         nentries = 0;

    if (DBBluePinner_pinned_tables == NULL ||
        strlen(DBBluePinner_pinned_tables) == 0)
        return 0;

    rawstring = pstrdup(DBBluePinner_pinned_tables);

    if (!SplitIdentifierString(rawstring, ',', &namelist))
    {
        elog(WARNING,
             "db_blue pinner: invalid dbblue_pinned_tables syntax; "
             "keeping current pins");
        return -1;
    }

    foreach(lc, namelist)
    {
        char       *raw_name;
        char        table_name[PIN_NAME_LEN];
        uint8       tier;
        Oid         relid;
        PinEntry   *e;

        if (nentries >= max_entries)
            break;

        raw_name = pstrdup((char *) lfirst(lc));

        /* Trim whitespace */
        while (*raw_name == ' ') raw_name++;

        strlcpy(table_name, raw_name, PIN_NAME_LEN);

        /* Parse and strip tier suffix */
        tier = ParseTierSuffix(table_name);

        /* Resolve name → OID */
        relid = ResolvePinName(table_name);
        if (!OidIsValid(relid))
        {
            elog(WARNING,
                 "db_blue pinner: table \"%s\" not found in database, "
                 "skipping",
                 table_name);
            continue;
        }

        /*
         * A partitioned table has no storage of its own: its rows are in the
         * partitions, which are separate relations.  Pinning the parent would
         * prewarm nothing and pin nothing while the log suggested it worked,
         * so skip it and say so once.  List the partitions instead.
         */
        if (get_rel_relkind(relid) == RELKIND_PARTITIONED_TABLE)
        {
            bool        seen = OverBudgetContains(&partitioned_warned,
                                                  table_name);

            elog(seen ? DEBUG1 : WARNING,
                 "db_blue pinner: \"%s\" is a partitioned table and cannot "
                 "be pinned itself, skipping; list its partitions in "
                 "dbblue_pinned_tables instead",
                 table_name);
            if (!seen && partitioned_warned.n < MAX_PIN_ENTRIES)
                strlcpy(partitioned_warned.names[partitioned_warned.n++],
                        table_name, PIN_NAME_LEN);
            continue;
        }

        /*
         * The same table listed twice (say "small" and "public.small") must
         * count once.  The cache measurement finds a table by its file number
         * and gives the buffer count to the first entry only, so a second
         * entry would always look 0% cached and be prewarmed on every cycle,
         * and its size would be charged to the budget a second time.  Keep
         * the first, warn once.
         */
        {
            int         j;

            for (j = 0; j < nentries; j++)
                if (entries[j].relid == relid)
                    break;
            if (j < nentries)
            {
                bool        seen = OverBudgetContains(&duplicate_warned,
                                                      table_name);

                elog(seen ? DEBUG1 : WARNING,
                     "db_blue pinner: \"%s\" is listed more than once in "
                     "dbblue_pinned_tables (it is the same table as the "
                     "earlier entry \"%s\"); only the first entry is used",
                     table_name, entries[j].table_name);
                if (!seen && duplicate_warned.n < MAX_PIN_ENTRIES)
                    strlcpy(duplicate_warned.names[duplicate_warned.n++],
                            table_name, PIN_NAME_LEN);
                continue;
            }
        }

        e = &entries[nentries];
        MemSet(e, 0, sizeof(PinEntry));

        strlcpy(e->table_name, table_name, PIN_NAME_LEN);
        e->relid        = relid;
        e->relfileOid = GetRelFileNumber(relid);
        e->relspcOid    = get_rel_tablespace(relid);
        if (!OidIsValid(e->relspcOid))
            e->relspcOid = MyDatabaseTableSpace;
        e->tier         = tier;
        e->table_size   = GetRelTotalSize(relid);
        e->access_count = GetRelAccessCount(relid);
        e->list_pos     = nentries;
        e->relpages     = GetRelPages(relid);

        nentries++;
    }

    list_free(namelist);
    return nentries;
}

/* =========================================================================
 * STATISTICS HELPERS (run inside SPI transaction)
 * =========================================================================
 */

/*
 * GetRelTotalSize — pg_total_relation_size() in bytes.
 * Includes table + all indexes + TOAST.
 */
static int64
GetRelTotalSize(Oid relid)
{
    int         ret;
    int64       size = 0;
    static const char *query =
        "SELECT pg_total_relation_size($1)";
    Datum       args[1];
    Oid         argtypes[1] = { OIDOID };

    args[0] = ObjectIdGetDatum(relid);

    ret = SPI_execute_with_args(query, 1, argtypes, args, NULL, true, 1);
    if (ret == SPI_OK_SELECT && SPI_processed > 0)
    {
        bool    isnull;
        size = DatumGetInt64(
                   SPI_getbinval(SPI_tuptable->vals[0],
                                 SPI_tuptable->tupdesc,
                                 1, &isnull));
        if (isnull) size = 0;
    }

    return size;
}

/*
 * GetRelAccessCount — total access count from pg_stat_user_tables.
 * Returns seq_scan + idx_scan for the given table, matched by OID so two
 * same-named tables in different schemas cannot be confused.
 * Returns 0 if table has no statistics yet (never accessed).
 */
static int64
GetRelAccessCount(Oid relid)
{
    int         ret;
    int64       count = 0;
    static const char *query =
        "SELECT COALESCE(seq_scan, 0) + COALESCE(idx_scan, 0) "
        "FROM pg_stat_user_tables "
        "WHERE relid = $1";
    Datum       args[1];
    Oid         argtypes[1] = { OIDOID };

    args[0] = ObjectIdGetDatum(relid);

    ret = SPI_execute_with_args(query, 1, argtypes, args, NULL, true, 1);
    if (ret == SPI_OK_SELECT && SPI_processed > 0)
    {
        bool    isnull;
        count = DatumGetInt64(
                    SPI_getbinval(SPI_tuptable->vals[0],
                                  SPI_tuptable->tupdesc,
                                  1, &isnull));
        if (isnull) count = 0;
    }

    return count;
}

/*
 * GetRelPages — pg_class.relpages for the table (at least 1 is applied by the
 * caller).  The fraction of the table already cached is computed from this
 * and the single-pass cache count in PinnerRunCycle; it used to be a
 * pg_buffercache query per table, which materialised every buffer each time.
 */
static int32
GetRelPages(Oid relid)
{
    int         ret;
    int32       pages = 0;
    static const char *query =
        "SELECT relpages FROM pg_class WHERE oid = $1";
    Datum       args[1];
    Oid         argtypes[1] = { OIDOID };

    args[0] = ObjectIdGetDatum(relid);

    ret = SPI_execute_with_args(query, 1, argtypes, args, NULL, true, 1);
    if (ret == SPI_OK_SELECT && SPI_processed > 0)
    {
        bool    isnull;
        pages = DatumGetInt32(
                    SPI_getbinval(SPI_tuptable->vals[0],
                                  SPI_tuptable->tupdesc,
                                  1, &isnull));
        if (isnull) pages = 0;
    }

    return pages;
}

/* =========================================================================
 * SORT HELPER
 * =========================================================================
 */

static int
CompareEntriesByAccessCount(const void *a, const void *b)
{
    const PinEntry *ea = (const PinEntry *) a;
    const PinEntry *eb = (const PinEntry *) b;

    /* Tier 1 always sorts first regardless of access count */
    if (ea->tier != eb->tier)
        return (ea->tier == SOFT_PIN_TIER_1) ? -1 : 1;

    /*
     * Within the same tier: the order the user wrote in dbblue_pinned_tables.
     * Access counts are zero after a restart or crash, so they cannot rank
     * tables; list order is stable and predictable when the budget runs out.
     */
    if (ea->list_pos < eb->list_pos) return -1;
    if (ea->list_pos > eb->list_pos) return  1;
    return 0;
}

static void
SortEntriesByAccessCount(PinEntry *entries, int nentries)
{
    qsort(entries, nentries, sizeof(PinEntry),
          CompareEntriesByAccessCount);
}

/* =========================================================================
 * PREWARM A SINGLE RELATION
 * =========================================================================
 */

/*
 * PrewarmRelationBlocks — read every block of the relation's main fork into
 * shared_buffers.  Mirrors the 'buffer' mode of pg_prewarm(): a read stream
 * (read-ahead, batched IO) pulls each block in and the buffer is released at
 * once, so it stays in the cache.  The caller holds a lock on the relation.
 * CHECK_FOR_INTERRUPTS() in the loop is what lets a waiting session cancel us.
 */
static void
PrewarmRelationBlocks(Relation rel)
{
    BlockRangeReadStreamPrivate p;
    ReadStream *stream;
    BlockNumber nblocks;
    BlockNumber blk;

    if (!RELKIND_HAS_STORAGE(rel->rd_rel->relkind) ||
        !smgrexists(RelationGetSmgr(rel), MAIN_FORKNUM))
        return;

    nblocks = RelationGetNumberOfBlocksInFork(rel, MAIN_FORKNUM);
    if (nblocks == 0)
        return;

    p.current_blocknum = 0;
    p.last_exclusive = nblocks;

    /* batching is safe: block_range_read_stream_cb takes no locks */
    stream = read_stream_begin_relation(READ_STREAM_MAINTENANCE |
                                        READ_STREAM_FULL |
                                        READ_STREAM_USE_BATCHING,
                                        NULL,
                                        rel,
                                        MAIN_FORKNUM,
                                        block_range_read_stream_cb,
                                        &p,
                                        0);

    for (blk = 0; blk < nblocks; blk++)
    {
        Buffer      buf;

        CHECK_FOR_INTERRUPTS();
        buf = read_stream_next_buffer(stream, NULL);
        if (!BufferIsValid(buf))
            break;
        ReleaseBuffer(buf);
    }
    read_stream_end(stream);
}

/*
 * PrewarmRelationIntoBuffers — load all pages of a relation (+ indexes)
 * into shared_buffers with a read stream (see PrewarmRelationBlocks()), the
 * same loop pg_prewarm(relname, 'buffer') runs.  Only the main fork is
 * loaded.
 *
 * For Tier 1 tables we also prewarm all indexes. For Tier 2 we prewarm
 * the table only (indexes will warm naturally through query access).
 */
static void
PrewarmRelationIntoBuffers(PinEntry *entry, bool do_heap)
{
    MemoryContext   oldcontext = CurrentMemoryContext;
    ResourceOwner   oldowner = CurrentResourceOwner;

    /*
     * Hold no snapshot while the pages are read: the cycle's snapshot would
     * keep VACUUM's cleanup horizon back for the whole prewarm, in every
     * table of the database.  The SPI queries before and after this call
     * need one, so a fresh snapshot is taken again below.
     */
    PopActiveSnapshot();

    /*
     * Run each table in its own subtransaction, so an error while warming one
     * table is logged and skipped instead of aborting the whole cycle (which
     * would leave the tables already warmed unstamped).
     */
    BeginInternalSubTransaction(NULL);
    PG_TRY();
    {
        Relation    heap;

        /*
         * Advertise the prewarm: a session that has waited deadlock_timeout
         * for a lock we hold (pg_prewarm keeps AccessShareLock on the table
         * for the whole prewarm, which queues an ALTER TABLE and every query
         * behind it) then sends us SIGINT, see ProcSleep().  Set only around
         * the prewarm so a cancel cannot reach the pinner's other queries.
         */
        MyProc->dbbluePinnerPrewarming = true;

        /*
         * Read the pages straight into shared_buffers, with no SQL: this is
         * the same loop pg_prewarm(..., 'buffer') runs, minus the SPI
         * statement around it.  A statement would hold a snapshot, and so
         * VACUUM's cleanup horizon, back for the whole prewarm; reading the
         * blocks takes none.
         */
        heap = try_relation_open(entry->relid, AccessShareLock);

        if (heap == NULL)
            elog(DEBUG1, "db_blue pinner: \"%s\" was dropped, skipping prewarm",
                 entry->table_name);
        else
        {
            /* the catalog snapshot opening it may have taken must not linger */
            InvalidateCatalogSnapshotConditionally();

            if (do_heap)
                PrewarmRelationBlocks(heap);

            /* For Tier 1: also prewarm all indexes (heap lock still held) */
            if (entry->tier == SOFT_PIN_TIER_1)
            {
                List       *idxlist = RelationGetIndexList(heap);
                ListCell   *lc;

                foreach(lc, idxlist)
                {
                    Relation    idx = try_relation_open(lfirst_oid(lc),
                                                        AccessShareLock);

                    if (idx == NULL)
                        continue;
                    PrewarmRelationBlocks(idx);
                    relation_close(idx, AccessShareLock);
                }
                list_free(idxlist);
            }
            relation_close(heap, AccessShareLock);
        }

        MyProc->dbbluePinnerPrewarming = false;

        /* a cancel that arrived just after the last page: act on it here */
        CHECK_FOR_INTERRUPTS();

        ReleaseCurrentSubTransaction();
        MemoryContextSwitchTo(oldcontext);
        CurrentResourceOwner = oldowner;
    }
    PG_CATCH();
    {
        ErrorData  *edata;

        MyProc->dbbluePinnerPrewarming = false;
        MemoryContextSwitchTo(oldcontext);
        edata = CopyErrorData();
        if (edata->sqlerrcode != ERRCODE_QUERY_CANCELED)
            EmitErrorReport();
        FlushErrorState();
        RollbackAndReleaseCurrentSubTransaction();
        MemoryContextSwitchTo(oldcontext);
        CurrentResourceOwner = oldowner;

        if (edata->sqlerrcode == ERRCODE_QUERY_CANCELED)
        {
            pinner_yielded = true;

            /*
             * Another session was waiting for a lock on this table.  The
             * rollback released it; buffers already loaded stay, so the next
             * cycle sees a higher cache ratio and continues from there.
             */
            elog(LOG,
                 "db_blue pinner: prewarm of \"%s\" cancelled because "
                 "another session was waiting for a lock on it; the next "
                 "cycle will continue it",
                 entry->table_name);
        }
        else
        {
            elog(LOG,
                 "db_blue pinner: prewarm of \"%s\" failed; skipping this "
                 "table and continuing",
                 entry->table_name);
        }
        FreeErrorData(edata);
    }
    PG_END_TRY();

    PushActiveSnapshot(GetTransactionSnapshot());
}

/*
 * AppendIndexProbes — add the table's indexes to the cache-coverage walk.
 * ct[] has nentries heap slots followed by one slot per index probe; both
 * arrays grow as needed.  Must be called inside a transaction with SPI.
 */
static void
AppendIndexProbes(PinEntry *e, int owner, int nentries,
                  SoftPinTarget **ct, IndexProbe **pr,
                  int *nprobes, int *probecap)
{
    static const char *q =
        "SELECT c.relfilenode, c.reltablespace, c.relpages "
        "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE i.indrelid = $1";
    Datum       args[1];
    Oid         argtypes[1] = { OIDOID };

    args[0] = ObjectIdGetDatum(e->relid);
    if (SPI_execute_with_args(q, 1, argtypes, args, NULL, true, 0) !=
        SPI_OK_SELECT)
        return;

    for (uint64 k = 0; k < SPI_processed; k++)
    {
        bool        isnull;
        Oid         fileoid;
        Oid         spc;
        int32       pages;
        HeapTuple   tup = SPI_tuptable->vals[k];
        TupleDesc   td = SPI_tuptable->tupdesc;

        fileoid = DatumGetObjectId(SPI_getbinval(tup, td, 1, &isnull));
        if (isnull || !OidIsValid(fileoid))
            continue;
        spc = DatumGetObjectId(SPI_getbinval(tup, td, 2, &isnull));
        if (isnull || !OidIsValid(spc))
            spc = MyDatabaseTableSpace;
        pages = DatumGetInt32(SPI_getbinval(tup, td, 3, &isnull));
        if (isnull)
            pages = 0;

        if (*nprobes >= *probecap)
        {
            *probecap *= 2;
            *ct = repalloc(*ct, (nentries + *probecap) *
                           sizeof(SoftPinTarget));
            *pr = repalloc(*pr, *probecap * sizeof(IndexProbe));
        }
        (*ct)[nentries + *nprobes].spcOid = spc;
        (*ct)[nentries + *nprobes].relNumber = fileoid;
        (*ct)[nentries + *nprobes].tier = SOFT_PIN_TIER_NONE;
        (*pr)[*nprobes].owner = owner;
        (*pr)[*nprobes].relpages = pages;
        (*nprobes)++;
    }
}

/* =========================================================================
 * SOFT-PIN INDEXES OF A RELATION
 * =========================================================================
 */

/*
 * RecordIndexPins — add every index of the table to this cycle's pinned set,
 * at the table's tier.  Each index has its own relfilenode, so without this
 * the indexes of a pinned table would stay evictable; under cache pressure
 * that turns into idx_blks_read on tables whose heaps are fully protected.
 * Applies to both tiers.
 *
 * Nothing is stamped here; PinnerApplyPins() stamps the whole set in one pass.
 * Soft pins only mark resident buffers, so for Tier 2 (indexes are not
 * prewarmed) only index pages already faulted in by queries are protected;
 * the next cycle picks up newly resident ones.
 *
 * Must be called inside a transaction with an active SPI snapshot.
 */
static void
RecordIndexPins(PinEntry *entry)
{
    int         ret;
    uint64      i;
    int         pinned_indexes = 0;
    static const char *idx_query =
        "SELECT c.relfilenode, c.reltablespace "
        "FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE i.indrelid = $1";
    Datum       args[1];
    Oid         argtypes[1] = { OIDOID };

    args[0] = ObjectIdGetDatum(entry->relid);

    ret = SPI_execute_with_args(idx_query, 1, argtypes, args,
                                NULL, true, 0);
    if (ret != SPI_OK_SELECT)
    {
        elog(WARNING,
             "db_blue pinner: index lookup failed for \"%s\"",
             entry->table_name);
        return;
    }

    for (i = 0; i < SPI_processed; i++)
    {
        bool        isnull;
        Oid         idx_relfileOid;
        Oid         idx_relspcOid;

        idx_relfileOid = DatumGetObjectId(
            SPI_getbinval(SPI_tuptable->vals[i],
                          SPI_tuptable->tupdesc, 1, &isnull));
        if (isnull || !OidIsValid(idx_relfileOid))
            continue;

        idx_relspcOid = DatumGetObjectId(
            SPI_getbinval(SPI_tuptable->vals[i],
                          SPI_tuptable->tupdesc, 2, &isnull));
        if (isnull || !OidIsValid(idx_relspcOid))
            idx_relspcOid = MyDatabaseTableSpace;

        PinAndRemember(idx_relspcOid, idx_relfileOid, entry->tier);
        pinned_indexes++;
    }

    if (pinned_indexes > 0)
        elog(DEBUG1,
             "db_blue pinner: soft-pinned %d indexes for \"%s\" (tier %d)",
             pinned_indexes, entry->table_name, entry->tier);
}

/* =========================================================================
 * SIGNAL HANDLING
 * =========================================================================
 */
static void
PinnerHandleSignals(void)
{
    /*
     * SIGTERM is wired to die(), which only sets ProcDiePending; it is acted
     * on here.  Without this the worker never exits and a fast/smart shutdown
     * of the postmaster hangs forever waiting for it.
     */
    CHECK_FOR_INTERRUPTS();

    if (ConfigReloadPending)
    {
        ConfigReloadPending = false;
        ProcessConfigFile(PGC_SIGHUP);
        elog(LOG, "db_blue pinner: configuration reloaded");
    }
}