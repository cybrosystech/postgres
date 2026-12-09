/*-------------------------------------------------------------------------
 *
 * autoprepare.h
 *	  Automatic server-side plan caching for repeated query shapes.
 *
 * dbblue Odoo-optimization feature.  Odoo (psycopg2) ships fully-literal SQL
 * over the simple-query protocol, so PostgreSQL re-plans every execution of
 * what are really a small, bounded set of query *shapes*.  Autoprepare
 * fingerprints each query (reusing the core query jumble / queryId), counts
 * how often a shape is seen, and once a shape crosses a threshold it caches a
 * parameterized CachedPlanSource and reuses it -- skipping the planner.
 *
 * src/include/tcop/autoprepare.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef AUTOPREPARE_H
#define AUTOPREPARE_H

#include "nodes/parsenodes.h"
#include "utils/plancache.h"

/* GUCs (defined in src/backend/utils/misc/guc_parameters.dat) */
extern PGDLLIMPORT bool autoprepare_enabled;
extern PGDLLIMPORT int	autoprepare_threshold;	/* cache after N sightings */
extern PGDLLIMPORT int	autoprepare_limit;		/* max cached shapes/backend */
extern PGDLLIMPORT int	autoprepare_limit_ceiling;	/* computed at startup */
extern PGDLLIMPORT int	autoprepare_memory_limit;	/* kB of cached plans/backend, 0 = none */

/*
 * Result of consulting the autoprepare cache for an analyzed query.
 *
 *	APREP_MISS		  -- shape not (yet) cached; caller plans normally.  The
 *					     entry's sighting count was bumped as a side effect.
 *	APREP_HIT		  -- *plansource_out is a ready, validated CachedPlanSource
 *					     to execute via GetCachedPlan(); planning is skipped.
 *	APREP_UNCACHEABLE -- statement type is not eligible; do nothing special.
 */
typedef enum AutoprepareResult
{
	APREP_MISS,
	APREP_HIT,
	APREP_UNCACHEABLE,
}			AutoprepareResult;

/*
 * Main entry point, called from exec_simple_query() after parse-analysis and
 * before planning.  On APREP_HIT, *plansource_out and *boundParams_out are set
 * so the caller can GetCachedPlan() instead of planning.
 */
extern AutoprepareResult AutoprepareConsult(Query *analyzed_query,
											 const char *query_string,
											 CachedPlanSource **plansource_out,
											 ParamListInfo *boundParams_out);

/*
 * Planning time of the statement AutoprepareConsult() just returned
 * APREP_MISS for; the eviction policy values shapes by it.
 */
extern void AutoprepareNotePlanTime(double plan_ms);

/* Time GetCachedPlan() took for a statement that got APREP_HIT. */
extern void AutoprepareNoteReuseTime(double plan_ms);

/* Drop everything (called for DISCARD PLANS; not DISCARD ALL, see discard.c). */
extern void AutoprepareReset(void);

/*
 * dbblue_autoprepare_reset() support: the signal handler only sets a flag;
 * the table is cleared at the start of the next AutoprepareConsult().
 */
extern void HandleAutoprepareResetInterrupt(void);

/*
 * Backend-startup hook, called once from PostgresMain.  The GUCs are core
 * GUCs now; this only turns query-id computation on if autoprepare starts
 * enabled (assign_dbblue_autoprepare_enabled() handles later changes).
 */
extern void AutoprepareRegisterGUCs(void);

/*
 * Called once from the postmaster after shared memory is sized: logs when
 * dbblue_autoprepare_limit is being capped by the safe ceiling.
 */
extern void AutoprepareSetLimitCeiling(void);

/*
 * dbblue_log_autoprepare_shapes(pid) support: the signal handler only sets
 * LogAutoprepareShapesPending; ProcessInterrupts() then does the logging.
 */
extern void HandleLogAutoprepareShapesInterrupt(void);
extern void ProcessLogAutoprepareShapesInterrupt(void);

/*
 * dbblue_autoprepare_shapes() / dbblue_autoprepare_stats() support: another
 * backend asked for our table; ProcessInterrupts() sends it back over the
 * requester's shm_mq.
 */
extern void HandleAutoprepareReportInterrupt(void);
extern void ProcessAutoprepareReportInterrupt(void);

#endif							/* AUTOPREPARE_H */
