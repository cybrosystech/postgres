/*-------------------------------------------------------------------------
 *
 * dbblue_prefixstats.c
 *	  Direction-aware index-prefix selectivity cache and bounded probe.
 *
 * When an OFFSET-flip query has low global selectivity (< dbblue_index_selectivity),
 * global statistics alone cannot distinguish a fast ordering-only index scan
 * (whose matching rows are clustered near the scan's starting end) from a
 * pathological scan (whose matching rows lie far away).
 *
 * This subsystem maintains a small session-local cache of observed prefix
 * selectivities keyed by (reloid, indexoid, scandir, qual_fingerprint) and
 * validated against dbblue_relmod write stamps.  On a cache miss, it executes
 * a bounded read-only probe in the target ScanDirection, additionally capped
 * by dbblue_prefix_probe_time of wall-clock time, so even the very first
 * cold query gets an accurate prefix estimate without running a full scan.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/utils/cache/dbblue_prefixstats.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/relscan.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xlog.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "optimizer/restrictinfo.h"
#include "portability/instr_time.h"
#include "utils/dbblue_prefixstats.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

#define DBBLUE_PREFIXSTATS_DEFAULT_SIZE		64

/*
 * The dbblue_prefix_probe_time GUC (milliseconds) is the only bound on
 * probe_index_prefix()'s scan loop.  index_getnext_tid() can skip
 * arbitrarily many dead index entries inside the AM per returned TID, and
 * index_fetch_heap() can walk long HOT chains, so neither entry counts nor
 * visible-tuple counts can bound real planning cost; this time check is the
 * actual bound.
 */

int			dbblue_prefix_probe_time = 5;

static HTAB *prefixstats = NULL;
static int	prefixstats_count = 0;
static bool prefix_callback_registered = false;

static void prefixstats_relcache_callback(Datum arg, Oid relid);

static void
prefixstats_ensure_init(void)
{
	HASHCTL		ctl;

	if (prefixstats != NULL)
		return;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(PrefixStatsKey);
	ctl.entrysize = sizeof(PrefixStatsEntry);
	ctl.hcxt = TopMemoryContext;

	prefixstats = hash_create("dbblue prefix stats",
							  DBBLUE_PREFIXSTATS_DEFAULT_SIZE,
							  &ctl,
							  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	prefixstats_count = 0;

	if (!prefix_callback_registered)
	{
		CacheRegisterRelcacheCallback(prefixstats_relcache_callback,
									  (Datum) 0);
		prefix_callback_registered = true;
	}
}

static void
prefixstats_relcache_callback(Datum arg, Oid relid)
{
	HASH_SEQ_STATUS scan;
	PrefixStatsEntry *entry;

	(void) arg;

	if (prefixstats == NULL)
		return;

	hash_seq_init(&scan, prefixstats);
	while ((entry = (PrefixStatsEntry *) hash_seq_search(&scan)) != NULL)
	{
		if (!OidIsValid(relid) || entry->key.reloid == relid)
		{
			(void) hash_search(prefixstats, &entry->key, HASH_REMOVE, NULL);
			prefixstats_count--;
		}
	}
}

static void
prefixstats_evict_oldest(void)
{
	HASH_SEQ_STATUS scan;
	PrefixStatsEntry *entry;
	PrefixStatsKey doomed_key = {0};
	TimestampTz oldest_ts = 0;
	bool		have_doomed = false;

	if (prefixstats == NULL)
		return;

	hash_seq_init(&scan, prefixstats);
	while ((entry = (PrefixStatsEntry *) hash_seq_search(&scan)) != NULL)
	{
		if (!have_doomed || entry->captured_at < oldest_ts)
		{
			doomed_key = entry->key;
			oldest_ts = entry->captured_at;
			have_doomed = true;
		}
	}

	if (have_doomed)
	{
		(void) hash_search(prefixstats, &doomed_key, HASH_REMOVE, NULL);
		prefixstats_count--;
	}
}

/*
 * Perform a bounded read-only index scan in direction scandir, evaluating
 * baserestrictinfo on each visible tuple.  The scan is bounded only by
 * dbblue_prefix_probe_time of wall-clock time: index_getnext_tid() may skip
 * dead index entries internally per TID, and index_fetch_heap() may walk
 * long HOT chains, so no entry-count or visible-tuple-count budget can bound
 * real planning cost.
 */
static bool
probe_index_prefix(Oid reloid,
				   Oid indexoid,
				   ScanDirection scandir,
				   List *baserestrictinfo,
				   int64 *probed_out,
				   int64 *matched_out)
{
	Relation	heapRel;
	Relation	indexRel;
	IndexScanDesc scan;
	TupleTableSlot *slot;
	EState	   *estate;
	ExprContext *econtext;
	ExprState  *qualstate;
	List	   *quals;
	MemoryContext probecxt;
	MemoryContext oldcxt;
	int64		probed = 0;
	int64		matched = 0;
	instr_time	start_time;
	instr_time	now;

	if (dbblue_prefix_probe_time <= 0 || !ActiveSnapshotSet())
		return false;

	probecxt = AllocSetContextCreate(CurrentMemoryContext,
									 "dbblue prefix probe",
									 ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(probecxt);

	/* Planner already holds AccessShareLock on both relations. */
	heapRel = table_open(reloid, NoLock);
	indexRel = index_open(indexoid, NoLock);

	estate = CreateExecutorState();
	econtext = GetPerTupleExprContext(estate);
	slot = table_slot_create(heapRel, NULL);
	econtext->ecxt_scantuple = slot;

	quals = get_actual_clauses(baserestrictinfo);
	qualstate = ExecPrepareQual(quals, estate);

	scan = index_beginscan(heapRel, indexRel, GetActiveSnapshot(), NULL,
						   0, 0, SO_NONE);
	index_rescan(scan, NULL, 0, NULL, 0);

	INSTR_TIME_SET_CURRENT(start_time);

	for (;;)
	{
		/*
		 * Check the wall-clock ceiling before each fetch:
		 * index_getnext_tid() can skip many dead index entries internally,
		 * and index_fetch_heap() can walk long HOT chains, so no count-based
		 * bound can bound real planning cost.
		 */
		INSTR_TIME_SET_CURRENT(now);
		if (INSTR_TIME_GET_MILLISEC(now) - INSTR_TIME_GET_MILLISEC(start_time)
			>= dbblue_prefix_probe_time)
			break;

		if (!scan->xs_heap_continue)
		{
			/* Time to fetch the next TID from the index */
			if (index_getnext_tid(scan, scandir) == NULL)
				break;
		}

		/*
		 * Fetch the next visible heap tuple for this index entry.  Dead or
		 * invisible heap tuples are skipped by looping, possibly fetching
		 * further tuples along the same HOT chain without a new TID.
		 */
		if (!index_fetch_heap(scan, slot))
			continue;

		probed++;
		ResetExprContext(econtext);

		if (qualstate == NULL || ExecQual(qualstate, econtext))
			matched++;
	}

	index_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);
	FreeExecutorState(estate);

	index_close(indexRel, NoLock);
	table_close(heapRel, NoLock);

	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(probecxt);

	*probed_out = probed;
	*matched_out = matched;
	return true;
}

double
dbblue_prefix_get_selectivity(Oid reloid,
							  Oid indexoid,
							  ScanDirection scandir,
							  int64 fingerprint,
							  List *baserestrictinfo,
							  bool *ok)
{
	PrefixStatsKey key;
	PrefixStatsEntry *entry;
	DBBlueRelModStamp stamp;
	bool		found;
	int64		probed = 0;
	int64		matched = 0;
	double		prefix_sel;

	*ok = false;

	if (dbblue_prefix_probe_time <= 0 ||
		!dbblue_track_relation_writes ||
		RecoveryInProgress() ||
		!OidIsValid(reloid) ||
		!OidIsValid(indexoid) ||
		fingerprint == INT64CONST(0) ||
		!ActiveSnapshotSet() ||
		dbblue_relmod_xact_wrote(reloid))
		return 0.0;

	prefixstats_ensure_init();

	memset(&key, 0, sizeof(key));
	key.reloid = reloid;
	key.indexoid = indexoid;
	key.scandir = (int32) scandir;
	key.qual_fingerprint = fingerprint;

	entry = (PrefixStatsEntry *) hash_search(prefixstats, &key, HASH_FIND,
											 &found);
	if (found)
	{
		if (dbblue_relmod_stamp_equal(dbblue_relmod_read(reloid),
									  entry->relmod))
		{
			*ok = true;
			return entry->prefix_selectivity;
		}
		(void) hash_search(prefixstats, &key, HASH_REMOVE, NULL);
		prefixstats_count--;
	}

	stamp = dbblue_relmod_read(reloid);
	if (!probe_index_prefix(reloid, indexoid, scandir, baserestrictinfo,
							&probed, &matched))
		return 0.0;

	/*
	 * probed == 0 means the probe measured nothing (it hit the time ceiling
	 * before the first visible tuple, or saw only dead entries).  That is not
	 * evidence of a dense prefix, so report "unavailable" and do not cache it:
	 * a transient timeout must not become a persistent answer.
	 */
	if (probed <= 0)
		return 0.0;

	prefix_sel = (double) matched / (double) probed;

	if (prefixstats_count >= DBBLUE_PREFIXSTATS_DEFAULT_SIZE)
		prefixstats_evict_oldest();

	entry = (PrefixStatsEntry *) hash_search(prefixstats, &key, HASH_ENTER,
											 &found);
	if (!found)
		prefixstats_count++;

	entry->prefix_selectivity = prefix_sel;
	entry->probed_entries = probed;
	entry->matched_entries = matched;
	entry->relmod = stamp;
	entry->captured_at = GetCurrentTimestamp();

	ereport(DEBUG1,
			(errmsg("dbblue prefix-probe: rel=%u idx=%u dir=%d probed=%lld matched=%lld sel=%.3f",
					reloid, indexoid, (int) scandir,
					(long long) probed, (long long) matched, prefix_sel)));

	*ok = true;
	return prefix_sel;
}
