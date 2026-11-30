/*-------------------------------------------------------------------------
 * db_blue_pinner.c
 *
 * Background worker: reads db_blue.pinned_tables from the GUC, preloads
 * those relations into shared_buffers and applies soft-pin flags.
 *
 * DROP THIS FILE into: contrib/pg_prewarm/db_blue_pinner.c
 * Add it to contrib/pg_prewarm/Makefile OBJS list.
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
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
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
 * db_blue.pinned_tables
 *
 * Comma-separated list of table names to keep warm in shared_buffers.
 * Supports two-tier syntax:
 *
 *   "table_name"            → Tier 2 (OLTP, yields under pressure)
 *   "table_name:tier1"      → Tier 1 (never yield, metadata only)
 *
 * Example:
 *   db_blue.pinned_tables = '
 *       res_users:tier1, res_company:tier1,
 *       res_partner, account_move, product_product
 *   '
 */

/*
 * db_blue.pin_check_interval
 *
 * How often (seconds) the pinner re-checks which tables need re-loading.
 * Set to 0 to disable periodic checks (prewarm on startup only).
 *
 * Recommended: 300 (5 minutes). Under heavy autovacuum activity or
 * when reports run frequently, consider 60-120.
 */

/*
 * db_blue.max_pin_size_percent
 *
 * Maximum percentage of shared_buffers the pinner may occupy with
 * pinned data. The pinner sorts pinned_tables by access frequency
 * (from pg_stat_user_tables) and fills up to this budget.
 *
 * IMPORTANT: Leave at least 60% free for normal OLTP working set.
 * Recommended: 25-40%. Never set above 60%.
 */

/*
 * db_blue.pinner_database
 *
 * The database the pinner worker connects to. For single-database
 * Odoo setups, set this to your Odoo database name. For multi-DB
 * setups, run one pinner per database (future enhancement).
 */

/*
 * db_blue.min_access_count
 *
 * Minimum total access count (seq_scan + idx_scan from
 * pg_stat_user_tables) a table must have before the pinner considers
 * it a candidate. Tables below this threshold are skipped even if
 * listed in pinned_tables. Prevents warming tables that are
 * configured but never actually accessed.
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
typedef struct PinEntry
{
    char    table_name[NAMEDATALEN];
    Oid     relid;          /* pg_class.oid */
    Oid     relfileOid;     /* pg_class.relfilenode */
    Oid     relspcOid;      /* pg_class.reltablespace */
    int64   table_size;     /* bytes, from pg_total_relation_size */
    int64   access_count;   /* seq_scan + idx_scan */
    int     list_pos;       /* position in dbblue_pinned_tables */
    float4  cache_ratio;    /* fraction currently in shared_buffers */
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
static float4 GetRelCacheRatio(Oid relid);
static int64 GetRelTotalSize(Oid relid);
static int64 GetRelAccessCount(Oid relid);
static void  PrewarmRelationIntoBuffers(PinEntry *entry);
static void  SoftPinRelationIndexes(PinEntry *entry);
static uint8 ParseTierSuffix(char *table_name);
static void  PinnerHandleSignals(void);
static void  PinAndRemember(Oid spcOid, Oid relfileOid, uint8 tier);
static void  PinnerReleaseDropped(void);

static bool pinner_shutdown_requested = false;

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
} PinnedRel;

static PinnedRel *pinned_last = NULL;
static int  pinned_last_n = 0;
static int  pinned_last_cap = 0;
static PinnedRel *pinned_building = NULL;
static int  pinned_building_n = 0;
static int  pinned_building_cap = 0;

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

void
DBBluePinnerMain(Datum main_arg)
{
    /* Setup signal handlers */
    pqsignal(SIGHUP,  SignalHandlerForConfigReload);
    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();

    /* Connect to Odoo database */
    BackgroundWorkerInitializeConnection(
        DBBluePinner_database ? DBBluePinner_database : "postgres",
        NULL,
        0
    );

    elog(LOG, "db_blue pinner started (database: %s, interval: %ds, "
         "max_pin_pct: %d%%)",
         DBBluePinner_database ? DBBluePinner_database : "postgres",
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

        /* If interval is 0, do startup prewarm only */
        if (DBBluePinner_check_interval == 0)
        {
            elog(LOG, "db_blue pinner: pin_check_interval=0, "
                 "startup prewarm complete, exiting");
            break;
        }

        sleep_ms = DBBluePinner_check_interval * 1000;

        (void) WaitLatch(MyLatch,
                         WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                         sleep_ms,
                         PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);

        PinnerHandleSignals();

        if (pinner_shutdown_requested)
            break;

        PinnerRunCycleSafe();
    }

    proc_exit(0);
}

/*
 * PinAndRemember — soft-pin one relation's resident buffers and record it, so
 * a later cycle can unpin it if it leaves the pinned set.
 */
static void
PinAndRemember(Oid spcOid, Oid relfileOid, uint8 tier)
{
    SoftPinRelationBuffers(spcOid, MyDatabaseId, relfileOid, tier);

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
    pinned_building_n++;
}

/*
 * PinnerReleaseDropped — unpin every relation pinned last cycle that was not
 * pinned this cycle, then make this cycle's set the "last" set.
 */
static void
PinnerReleaseDropped(void)
{
    PinnedRel  *tmp;
    int         tmp_cap;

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
            ClearSoftPinForRelation(old->spcOid, MyDatabaseId, old->relfileOid);
        }
    }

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

    elog(DEBUG1, "db_blue pinner: starting cycle");
    pinned_building_n = 0;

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

    if (nentries == 0)
    {
        elog(DEBUG1, "db_blue pinner: no valid tables found in "
             "db_blue.pinned_tables");
        goto cycle_end;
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
            elog(LOG,
                 "db_blue pinner: budget reached at \"%s\" "
                 "(used %ldMB of %ldMB budget)",
                 e->table_name,
                 (long) (used_bytes   / (1024 * 1024)),
                 (long) (budget_bytes / (1024 * 1024)));
            continue;
        }

        /* Prewarm if cache ratio is below 80% */
        if (e->cache_ratio < 0.80f)
        {
            elog(LOG,
                 "db_blue pinner: prewarming \"%s\" "
                 "(%.0f%% cached, %ldMB, tier %d)",
                 e->table_name,
                 e->cache_ratio * 100.0,
                 (long) (e->table_size / (1024 * 1024)),
                 e->tier);

            PrewarmRelationIntoBuffers(e);
        }
        else
        {
            elog(DEBUG1,
                 "db_blue pinner: \"%s\" already %.0f%% cached — "
                 "applying soft pin only",
                 e->table_name, e->cache_ratio * 100.0);
        }

        /* Apply soft-pin flag to all cached heap buffers */
        PinAndRemember(e->relspcOid, e->relfileOid, e->tier);

        /*
         * Also pin each index's buffers. SoftPinRelationBuffers stamps
         * by relfilenode, which is per-relation — index relfilenodes
         * differ from the heap's, so without this call indexes remain
         * evictable even when the heap is fully protected. Applies to
         * both tiers: protecting the heap of a hot OLTP table without
         * its indexes still costs idx_blks_read under pressure.
         */
        SoftPinRelationIndexes(e);

        used_bytes += e->table_size;
    }

cycle_end:
    /* unpin whatever was pinned last cycle but is not pinned now */
    PinnerReleaseDropped();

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
 * ResolvePinEntries — turn the pinned_tables GUC string into a
 * populated PinEntry array with OIDs, sizes, and access counts.
 *
 * Returns the number of valid entries filled.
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
             "db_blue pinner: invalid db_blue.pinned_tables syntax");
        return 0;
    }

    foreach(lc, namelist)
    {
        char       *raw_name;
        char        table_name[NAMEDATALEN];
        uint8       tier;
        Oid         relid;
        PinEntry   *e;

        if (nentries >= max_entries)
            break;

        raw_name = pstrdup((char *) lfirst(lc));

        /* Trim whitespace */
        while (*raw_name == ' ') raw_name++;

        strlcpy(table_name, raw_name, NAMEDATALEN);

        /* Parse and strip tier suffix */
        tier = ParseTierSuffix(table_name);

        /* Resolve name → OID */
        relid = RelnameGetRelid(table_name);
        if (!OidIsValid(relid))
        {
            elog(WARNING,
                 "db_blue pinner: table \"%s\" not found in database, "
                 "skipping",
                 table_name);
            continue;
        }

        e = &entries[nentries];
        MemSet(e, 0, sizeof(PinEntry));

        strlcpy(e->table_name, table_name, NAMEDATALEN);
        e->relid        = relid;
        e->relfileOid = GetRelFileNumber(relid);
        e->relspcOid    = get_rel_tablespace(relid);
        if (!OidIsValid(e->relspcOid))
            e->relspcOid = MyDatabaseTableSpace;
        e->tier         = tier;
        e->table_size   = GetRelTotalSize(relid);
        e->access_count = GetRelAccessCount(relid);
        e->list_pos     = nentries;
        e->cache_ratio  = GetRelCacheRatio(relid);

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
 * GetRelCacheRatio — fraction of relation pages currently in
 * shared_buffers. Uses pg_buffercache.
 *
 * Returns a value between 0.0 (nothing cached) and 1.0 (fully cached).
 *
 * NOTE: Requires pg_buffercache extension. If not installed,
 * returns 0.0 to force a prewarm (safe default).
 */
static float4
GetRelCacheRatio(Oid relid)
{
    int         ret;
    float4      ratio = 0.0f;
    static const char *query =
        "SELECT "
        "  COALESCE(b.cached_blocks, 0)::float4 / "
        "  GREATEST(c.relpages, 1)::float4 "
        "FROM pg_class c "
        "LEFT JOIN ("
        "    SELECT relfilenode, count(*) AS cached_blocks "
        "    FROM pg_buffercache "
        "    WHERE relfilenode = pg_relation_filenode($1) "
        "      AND relforknumber = 0 "
        "    GROUP BY relfilenode "
        ") b ON b.relfilenode = pg_relation_filenode($1) "
        "WHERE c.oid = $1";

    Datum       args[1];
    Oid         argtypes[1] = { OIDOID };

    args[0] = ObjectIdGetDatum(relid);

    ret = SPI_execute_with_args(query, 1, argtypes, args, NULL, true, 1);
    if (ret == SPI_OK_SELECT && SPI_processed > 0)
    {
        bool    isnull;
        ratio = DatumGetFloat4(
                    SPI_getbinval(SPI_tuptable->vals[0],
                                  SPI_tuptable->tupdesc,
                                  1, &isnull));
        if (isnull) ratio = 0.0f;
    }

    return ratio;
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
 * PrewarmRelationIntoBuffers — load all pages of a relation (+ indexes)
 * into shared_buffers using the pg_prewarm(relname, 'buffer') approach.
 *
 * We call pg_prewarm() via SPI rather than re-implementing the page
 * loading loop, since pg_prewarm already handles forks (main + FSM + VM),
 * error recovery, and lock management correctly.
 *
 * For Tier 1 tables we also prewarm all indexes. For Tier 2 we prewarm
 * the table only (indexes will warm naturally through query access).
 */
static void
PrewarmRelationIntoBuffers(PinEntry *entry)
{
    MemoryContext   oldcontext = CurrentMemoryContext;
    ResourceOwner   oldowner = CurrentResourceOwner;

    /*
     * Run each table in its own subtransaction, so an error while warming one
     * table is logged and skipped instead of aborting the whole cycle (which
     * would leave the tables already warmed unstamped).
     */
    BeginInternalSubTransaction(NULL);
    PG_TRY();
    {
        int     ret;

        /*
         * Prewarm the main relation. The OID is passed (not the name) so
         * pg_prewarm opens exactly the relation the pinner resolved: names
         * are lowercased when parsed as text, which broke quoted/mixed-case
         * names and could pick a different schema's table.
         */
        {
            static const char *query =
                "SELECT pg_prewarm($1::oid::regclass, 'buffer', 'main')";
            Datum   args[1];
            Oid     argtypes[1] = { OIDOID };

            args[0] = ObjectIdGetDatum(entry->relid);
            ret = SPI_execute_with_args(query, 1, argtypes, args,
                                        NULL, false, 1);

            if (ret != SPI_OK_SELECT)
                elog(WARNING, "db_blue pinner: pg_prewarm failed for \"%s\"",
                     entry->table_name);
        }

        /* For Tier 1: also prewarm all indexes */
        if (entry->tier == SOFT_PIN_TIER_1)
        {
            static const char *idx_query =
                "SELECT pg_prewarm(indexrelid::oid::regclass, 'buffer', 'main') "
                "FROM pg_index "
                "WHERE indrelid = $1";
            Datum   args[1];
            Oid     argtypes[1] = { OIDOID };

            args[0] = ObjectIdGetDatum(entry->relid);
            ret = SPI_execute_with_args(idx_query, 1, argtypes, args,
                                        NULL, false, 0);

            if (ret != SPI_OK_SELECT)
                elog(WARNING,
                     "db_blue pinner: index prewarm failed for \"%s\"",
                     entry->table_name);
        }

        ReleaseCurrentSubTransaction();
        MemoryContextSwitchTo(oldcontext);
        CurrentResourceOwner = oldowner;
    }
    PG_CATCH();
    {
        MemoryContextSwitchTo(oldcontext);
        EmitErrorReport();
        FlushErrorState();
        RollbackAndReleaseCurrentSubTransaction();
        MemoryContextSwitchTo(oldcontext);
        CurrentResourceOwner = oldowner;
        elog(LOG,
             "db_blue pinner: prewarm of \"%s\" failed; skipping this table "
             "and continuing",
             entry->table_name);
    }
    PG_END_TRY();
}

/* =========================================================================
 * SOFT-PIN INDEXES OF A RELATION
 * =========================================================================
 */

/*
 * SoftPinRelationIndexes — apply the relation's soft-pin tier to every
 * resident buffer of every index defined on the table.
 *
 * The heap-only call to SoftPinRelationBuffers leaves index pages
 * unprotected because each index has its own relfilenode. Under cache
 * pressure that turns into idx_blks_read on tables whose heaps are
 * fully soft-pinned — exactly the cost the pinner is supposed to
 * eliminate. Applies to both tiers.
 *
 * Soft pins only stamp resident buffers, so for Tier 2 (where indexes
 * are not prewarmed) this only protects index pages that have already
 * been faulted in by query traffic. The next pinner cycle will pick up
 * any newly-resident index pages.
 *
 * Must be called inside a transaction with an active SPI snapshot.
 */
static void
SoftPinRelationIndexes(PinEntry *entry)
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