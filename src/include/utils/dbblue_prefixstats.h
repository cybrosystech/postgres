/*-------------------------------------------------------------------------
 *
 * dbblue_prefixstats.h
 *	  Direction-aware index-prefix selectivity cache and bounded probe
 *	  for the DBblue OFFSET-flip planner guard.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/utils/dbblue_prefixstats.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef DBBLUE_PREFIXSTATS_H
#define DBBLUE_PREFIXSTATS_H

#include "access/sdir.h"
#include "nodes/pg_list.h"
#include "utils/dbblue_relmod.h"
#include "utils/timestamp.h"

/* GUCs defined in dbblue_prefixstats.c */
extern PGDLLIMPORT int dbblue_prefix_probe_time;

typedef struct PrefixStatsKey
{
	Oid			reloid;
	Oid			indexoid;
	int32		scandir;
	int64		qual_fingerprint;
} PrefixStatsKey;

typedef struct PrefixStatsEntry
{
	PrefixStatsKey key;
	double		prefix_selectivity;
	int64		probed_entries;
	int64		matched_entries;
	DBBlueRelModStamp relmod;
	TimestampTz captured_at;
} PrefixStatsEntry;

/*
 * Return the estimated prefix selectivity in [0.0, 1.0] for scanning indexoid
 * on reloid in direction scandir under the given predicate fingerprint and
 * baserestrictinfo quals.
 *
 * Consults the session-local prefix-stats cache (validated via dbblue_relmod).
 * On a miss, performs a bounded read-only probe bounded only by
 * dbblue_prefix_probe_time of wall-clock time and caches the result.
 *
 * Sets *ok = true if a valid estimate is returned; sets *ok = false if
 * probing is disabled or unsafe in the current context (e.g., no active
 * snapshot, recovery in progress, or local uncommitted writes).
 */
extern double dbblue_prefix_get_selectivity(Oid reloid,
											Oid indexoid,
											ScanDirection scandir,
											int64 fingerprint,
											List *baserestrictinfo,
											bool *ok);

#endif							/* DBBLUE_PREFIXSTATS_H */
