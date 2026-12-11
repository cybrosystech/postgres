/*-------------------------------------------------------------------------
 *
 * autoprepare.c
 *	  Automatic server-side plan caching for repeated query shapes.
 *
 * See src/include/tcop/autoprepare.h for the rationale.
 *
 * Design summary
 * --------------
 *	- The "notebook" is a per-backend hash table keyed by the query's 64-bit
 *	  fingerprint (Query->queryId, already computed by the core jumbler when
 *	  compute_query_id is on).  Each entry counts sightings and, once promoted,
 *	  owns a saved CachedPlanSource plus the parameter types captured at
 *	  promotion time.
 *	- Storage is process-local (CacheMemoryContext), NOT shared buffers: a plan
 *	  is a tree of C structs, not a disk page.
 *	- Reuse rides entirely on the existing plancache machinery
 *	  (CreateCachedPlanForQuery / CompleteCachedPlan / SaveCachedPlan /
 *	  GetCachedPlan), so DDL/stat invalidation and the custom-vs-generic plan
 *	  decision come for free.
 *
 * Space management
 * ----------------
 *	dbblue_autoprepare_limit caps all entries.  Promoted and declined entries
 *	("fixed" entries) may use at most limit minus a 10% reserve
 *	(aprep_fixed_cap()), so new shapes always have room to be counted.
 *	- A new shape arriving at a full table takes the slot of the tracking
 *	  entry seen least recently (aprep_tracking_lru).
 *	- A shape reaching the threshold while the fixed share is full takes the
 *	  slot of the fixed entry with the lowest value: its recent reuse rate
 *	  (from a count that halves every APREP_REUSE_HALF_LIFE statements)
 *	  times what one reuse saves (planning time for a promoted entry, the
 *	  build attempt for a declined one).  Reuse is compared as a rate, so new
 *	  plans are not crowded out by old ones' long histories.  See
 *	  aprep_entry_score().
 *	All eviction happens inside AutoprepareConsult(), when no entry is in use.
 *
 * Planner settings
 * -----------------
 *	A cached plan keeps the planner settings (enable_*, work_mem, the cost
 *	settings, jit, parallel query, ...) it was planned under.  Changing one
 *	later does not re-plan a shape that is already cached.  This is the same
 *	as an ordinary PREPAREd statement: the plan cache re-plans only for
 *	changes to the objects a plan depends on, search_path and role, not for
 *	planner settings.  Its first few executions of a shape are planned afresh
 *	each time, so they do see the current settings; later ones reuse the
 *	generic plan.  To test or force a plan after changing such a setting, run
 *	DISCARD PLANS (or dbblue_autoprepare_reset()) first.  We deliberately do
 *	not check the settings on every statement, to keep the lookup cheap;
 *	normal workloads do not change them.
 *
 * Shapes that are not cached
 * --------------------------
 *	A shape is declined, once, when it is first promoted, if it has no
 *	constants, more than APREP_MAX_PARAMS of them, does not rewrite to a single
 *	query, is larger than the memory budget, or matches a pattern (LIKE, ILIKE,
 *	regular expression, SIMILAR TO) against a constant.  The last one is there
 *	because the planner cannot estimate a pattern's selectivity once it is a
 *	parameter, so a reused plan can be much slower for a rare pattern; see
 *	aprep_is_pattern_operator().  An INSERT ... ON CONFLICT whose arbiter
 *	has an index predicate or an expression is declined too: the generic plan
 *	cannot match it to the index and fails.
 *
 * Correctness stance
 * ------------------
 *	The 64-bit queryId only selects a candidate entry; it is not trusted for
 *	shape identity, since it is built for pg_stat_statements grouping and
 *	ignores aliases and all constants.  On every reuse we re-parameterize the
 *	incoming query and require it to be equal() to the cached parameterized
 *	query, and then verify that extracting this query's constants reproduces
 *	the exact parameter count and types recorded at promotion.  If either check
 *	fails (a queryId collision, or any build/extract divergence) we fall back
 *	to normal planning.  Wrong results are therefore not possible from a
 *	mismatch -- only a missed optimization.
 *
 * src/backend/tcop/autoprepare.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>
#include <unistd.h>
#include <errno.h>

#include "tcop/autoprepare.h"

#include "fmgr.h"
#include "funcapi.h"
#include "lib/ilist.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/params.h"
#include "nodes/queryjumble.h"
#include "portability/instr_time.h"
#include "rewrite/rewriteHandler.h"
#include "storage/bufmgr.h"
#include "storage/dsm.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/procsignal.h"
#include "storage/shm_mq.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "storage/subsystems.h"
#include "utils/array.h"
#include "utils/backend_status.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/guc_hooks.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/ruleutils.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

/*
 * Decline shapes with more parameters than this (e.g. huge multi-row INSERTs).
 * Large generated reports (many UNION ALL branches) can legitimately carry
 * over a thousand constants and are exactly the statements that are costly
 * to plan, so the ceiling is generous; the per-statement cost is one Oid per
 * parameter.
 */
#define APREP_MAX_PARAMS 2000

/* ---- GUCs ---- */
bool		autoprepare_enabled = false;	/* off by default -- opt in */
int			autoprepare_threshold = 2;		/* cache once seen this many times */
int			autoprepare_limit = 256;		/* cap entries per backend */
static int	autoprepare_limit_ceiling = -1; /* set at startup by AutoprepareCapLimit */
int			autoprepare_memory_limit = 65536;	/* kB of cached plans per
												 * backend; 0 = no limit */

/* ---- the notebook ---- */
typedef struct AutoprepareEntry
{
	uint64		fingerprint;	/* hash key: Query->queryId */
	uint32		seen_count;		/* how many times this shape has appeared */
	bool		promoted;		/* true once plansource is built */
	bool		declined;		/* true if this shape can't be cached -- never
								 * re-attempt the (expensive) build */

	/* NULL until promoted; lives in CacheMemoryContext via SaveCachedPlan(). */
	CachedPlanSource *plansource;

	/* Parameter types captured at promotion, in $1..$n order, for binding and
	 * for the reuse-time consistency check.  Allocated in AutoprepareContext. */
	Oid		   *param_types;
	int			num_params;

	/*
	 * Position in aprep_tracking_lru; linked only while the entry is neither
	 * promoted nor declined.  (dynahash never moves an entry, so linking it
	 * in place is safe.)
	 */
	dlist_node	lru_node;

	/* ---- value, for choosing which fixed entry to evict ---- */
	Size		bytes;			/* memory held by the cached plan source and its
								 * generic plan, as last measured; 0 if not
								 * promoted */
	double		plan_ms;		/* fastest normal planning seen; 0 = unknown */
	double		build_ms;		/* time of the promotion build attempt */

	/* ---- reported only: planning cost without and with the cached plan ---- */
	double		normal_plan_total_ms;	/* all normal planning runs */
	uint32		normal_plans;
	double		reuse_plan_total_ms;	/* GetCachedPlan() on every reuse */
	uint32		reuse_plans;
	double		check_total_ms;	/* autoprepare's own shape check (re-
								 * parameterize, equal(), extract), summed over
								 * the first APREP_USELESS_MIN_REUSES reuses
								 * only: clock reads are not free */
	uint64		retry_at;		/* declined as useless: aprep_clock at which
								 * to try the shape again; 0 = never */
	double		reuse;			/* decaying reuse count, as of last_used */
	uint64		last_used;		/* aprep_clock at the last reuse */
	uint64		first_seen;		/* aprep_clock when the entry was created */
}			AutoprepareEntry;

static HTAB *autoprepare_table = NULL;
static MemoryContext AutoprepareContext = NULL;

/*
 * Tracking entries, least recently seen at the head.  When the table is full,
 * a new shape takes the slot of the head entry: a shape that has not
 * reappeared for the longest time.  Promoted and declined entries are never
 * evicted this way.
 */
static dlist_head aprep_tracking_lru = DLIST_STATIC_INIT(aprep_tracking_lru);

/*
 * Per-backend counters for the lifetime of the backend (not cleared by
 * DISCARD PLANS), reported by dbblue_autoprepare_stats() and
 * dbblue_log_autoprepare_shapes().
 */
static uint64 aprep_hits = 0;			/* cached plan reused */
static uint64 aprep_stale_dropped = 0;	/* entries dropped: their table changed */
static uint64 aprep_fallbacks = 0;		/* promoted shape, reuse checks failed */
static uint64 aprep_promotions = 0;		/* plan built and cached */
static uint64 aprep_declines = 0;		/* shape found uncacheable at promotion */
static uint64 aprep_rejected_full = 0;	/* statements of untracked shapes
										 * turned away: limit reached */
static uint64 aprep_tracking_evictions = 0;	/* tracking entries dropped to
												 * make room for a new shape */
static uint64 aprep_fixed_evictions = 0;	/* promoted/declined entries
											 * dropped for a newly
											 * qualifying shape */

/* Promoted + declined entries currently in the table. */
static int	aprep_num_fixed = 0;

/*
 * Memory held by all cached plans of this backend (the sum of the entries'
 * 'bytes'), and how many entries were dropped to keep it within
 * dbblue_autoprepare_memory_limit.
 */
static Size aprep_total_bytes = 0;
static uint64 aprep_memory_evictions = 0;

/* Promoted shapes given up because reusing the plan saved nothing. */
static uint64 aprep_useless_demotions = 0;

/*
 * Statement clock: +1 per statement consulted.  Reuse counts decay by half
 * every APREP_REUSE_HALF_LIFE ticks, so a plan that was hot long ago loses to
 * one that is hot now.
 */
static uint64 aprep_clock = 0;
#define APREP_REUSE_HALF_LIFE	10000.0

/*
 * Entries are compared by reuse *rate* (see aprep_entry_score()), so a new
 * plan with a short history is not judged against old plans' long ones.
 * Ages below this many statements are rounded up, so one or two early
 * sightings do not look like an enormous rate.
 */
#define APREP_MIN_AGE			100.0

/*
 * A promoted entry's first few reuses are always a forced custom-plan
 * rebuild (the plancache's own choose_custom_plan() does this for its first
 * 5 reuses, "arbitrary" per its own comment, before it will even consider the
 * generic plan).  Below this many reuses, aprep_entry_score() assumes the
 * best case (full plan_ms saved per reuse) rather than judging the entry by
 * a measured average that is still entirely from that forced-custom window --
 * otherwise a shape that is about to become a big win, once it reaches the
 * generic plan, could be evicted before it gets the chance.
 */
#define APREP_SCORE_MATURE_HITS	5

/*
 * A promoted shape whose plancache keeps choosing a custom plan saves no
 * planning (each reuse re-plans) yet still pays autoprepare's own shape check
 * on every statement.  After this many reuses -- the plancache's 5 forced
 * custom plans plus a margin -- AutoprepareConsult() compares the measured
 * cost of a reuse with a normal planning run and gives the shape up if reuse
 * is no cheaper; see aprep_reuse_saves_nothing().
 */
#define APREP_USELESS_MIN_REUSES	20

/*
 * A shape given up that way is tried again after this many statements, since
 * data growth or fresh statistics can make the generic plan worth using
 * later.  The retry costs APREP_USELESS_MIN_REUSES slightly slower statements
 * for a shape that is still stuck, once per this many statements.
 */
#define APREP_USELESS_RETRY_STATEMENTS	100000

/* Sighting-count sketch; see aprep_sketch_add(). */
#define APREP_SKETCH_ROWS		4
#define APREP_SKETCH_WIDTH		2048	/* power of 2 */
#define APREP_SKETCH_AGE_EVERY	(APREP_SKETCH_WIDTH * 8)

static uint8 aprep_sketch[APREP_SKETCH_ROWS][APREP_SKETCH_WIDTH];
static uint32 aprep_sketch_adds = 0;

/*
 * Shape of the statement being planned normally right now, so that
 * AutoprepareNotePlanTime() can credit the planning time to it; 0 if none.
 */
static bool aprep_warned_no_queryid = false;	/* logged compute_query_id=off */
static uint64 aprep_note_fp = 0;

/* guards against recursion via CHECK_FOR_INTERRUPTS() inside ereport() */
static bool LogAutoprepareShapesInProgress = false;

/*
 * Set by dbblue_autoprepare_reset() (via PROCSIG_AUTOPREPARE_RESET, or
 * directly for our own backend); applied at the start of the next
 * AutoprepareConsult().
 */
static volatile sig_atomic_t AutoprepareResetPending = false;

/* Longest query text written per shape by dbblue_log_autoprepare_shapes(). */
#define APREP_LOG_QUERY_MAXLEN 1024

/* ---- forward decls ---- */
static bool query_is_cacheable(Query *query);
static CachedPlanSource *build_parameterized_plansource(Query *query,
														const char *query_string,
														Oid **param_types_out,
														int *num_params_out);
static ParamListInfo extract_bound_params(Query *query,
										  Oid *param_types, int num_params);
static CommandTag aprep_cmdtag(CmdType c);


/* ----------------------------------------------------------------
 *		shape transform: shared predicates (build & extract agree)
 * ---------------------------------------------------------------- */

/* A scalar literal we are willing to fold into a parameter. */
static inline bool
const_is_parameterizable(Const *c)
{
	/* Folding a NULL gains nothing and can perturb NULL-aware plans. */
	if (c->constisnull)
		return false;
	return true;
}

/*
 * Is this ARRAY[const, const, ...] with >= 2 constant elements?  The core
 * jumbler squashes such an array into one fingerprint whatever its length,
 * wherever it appears, so we collapse it into a single array-typed parameter
 * to match.  Otherwise each element would get its own parameter, and arrays
 * of different lengths -- which share a queryId -- would never match the
 * cached shape (Odoo's "unnest(ARRAY[...]) WITH ORDINALITY" id lists).
 */
static bool
arrayexpr_is_squashable(ArrayExpr *a)
{
	ListCell   *lc;

	if (a->multidims)
		return false;
	if (list_length(a->elements) < 2)	/* matches IsSquashableConstantList */
		return false;
	foreach(lc, a->elements)
	{
		if (!IsA(lfirst(lc), Const))
			return false;
	}
	return true;
}

/* Is this "x op ANY (ARRAY[const, const, ...])" with a squashable array? */
static bool
saop_is_squashable(ScalarArrayOpExpr *s, ArrayExpr **arr_out)
{
	ArrayExpr  *a;

	if (list_length(s->args) != 2)
		return false;
	if (!IsA(lsecond(s->args), ArrayExpr))
		return false;
	a = (ArrayExpr *) lsecond(s->args);
	if (!arrayexpr_is_squashable(a))
		return false;
	*arr_out = a;
	return true;
}

static Param *
make_extern_param(int paramid, Oid type, int32 typmod, Oid collid)
{
	Param	   *p = makeNode(Param);

	p->paramkind = PARAM_EXTERN;
	p->paramid = paramid;
	p->paramtype = type;
	p->paramtypmod = typmod;
	p->paramcollid = collid;
	p->location = -1;
	return p;
}

/*
 * A few SQL constructs are represented internally as ordinary function calls
 * whose *deparse* (get_func_sql_syntax() in ruleutils.c) requires a particular
 * argument to remain a bare literal Const -- the field name of
 * EXTRACT('epoch' FROM x), and the form argument of NORMALIZE(x, NFC) /
 * x IS NFC NORMALIZED.  If we fold that literal into a $n Param, deparsing any
 * plan derived from the cached shape (auto_explain, EXPLAIN VERBOSE,
 * pg_get_viewdef, a stored view, ...) casts the Param to Const and trips an
 * Assert on assert builds -- or reads a bad pointer in TextDatumGetCString()
 * on production builds -- crashing the backend and restarting the cluster.
 *
 * So these particular arguments must be left literal.  Returns the 0-based
 * index of the argument that must stay Const, or -1 if this function imposes
 * no such requirement.
 *
 * MUST be kept in sync with the Const-asserting cases of get_func_sql_syntax()
 * in src/backend/utils/adt/ruleutils.c.
 */
static int
aprep_literal_only_argno(Oid funcid)
{
	switch (funcid)
	{
		case F_EXTRACT_TEXT_DATE:
		case F_EXTRACT_TEXT_TIME:
		case F_EXTRACT_TEXT_TIMETZ:
		case F_EXTRACT_TEXT_TIMESTAMP:
		case F_EXTRACT_TEXT_TIMESTAMPTZ:
		case F_EXTRACT_TEXT_INTERVAL:
			return 0;			/* EXTRACT(field FROM x) -- the field name */
		case F_IS_NORMALIZED:
		case F_NORMALIZE:
			return 1;			/* NORMALIZE(x, form) / x IS form NORMALIZED */
		default:
			return -1;
	}
}

/*
 * Bitmask of the argument positions of this call that must stay literal.
 *
 * Besides the functions in aprep_literal_only_argno(), this covers length
 * coercions such as x::numeric(10,2) or x::varchar(5).  Those are function
 * calls whose second argument is the typmod, and exprTypmod() /
 * exprIsLengthCoercion() only recognise them while that argument is a Const.
 * If we turned it into a $n Param, the result column's typmod would silently
 * become -1 whenever the statement is served from the cache, while the same
 * statement planned normally reports the real typmod.  The third argument
 * (the "is explicit" flag) is kept literal too so explicit and implicit casts
 * can never share one cached plan.
 *
 * The typmod stays part of the shape: the equal() guard in AutoprepareConsult
 * compares non-parameterized literals, so numeric(10,2) and numeric(8,3) do
 * not match each other.
 */
static uint32
aprep_literal_only_mask(FuncExpr *f)
{
	int			argno = aprep_literal_only_argno(f->funcid);
	int32		typmod;

	if (argno >= 0)
		return ((uint32) 1) << argno;

	if (exprIsLengthCoercion((Node *) f, &typmod))
		return (((uint32) 1) << 1) | (((uint32) 1) << 2);

	return 0;
}


/* ----------------------------------------------------------------
 *		shape transform: BUILD (Const -> Param, collect types)
 * ---------------------------------------------------------------- */

/*
 * Pattern matching (LIKE, ILIKE, regular expressions, SIMILAR TO) with a
 * constant pattern is not cached.
 *
 * The planner estimates how many rows a pattern matches from the pattern
 * itself and the column's statistics.  Once the pattern is a $n parameter it
 * cannot: it falls back to a fixed guess (a few hundred rows).  For a query
 * with ORDER BY ... LIMIT that guess favours walking an index in sort order
 * until enough rows are found, which is quick for a common pattern and reads
 * the whole table for a rare one.  Measured on an Odoo database, such a
 * statement ran 41% to 45% slower with the cached plan, and a pattern that
 * matches nothing ran 7 times slower.  These statements are cheap to plan, so
 * not caching them costs little.
 *
 * A pattern operator is recognised by its selectivity estimator, which covers
 * every type (text, name, bpchar, bytea) and ~~, ~~*, !~~, !~~*, ~, ~*, !~ and
 * !~*.  SIMILAR TO is a regular expression operator over similar_to_escape().
 */
static bool
aprep_is_pattern_operator(Oid opno)
{
	switch (get_oprrest(opno))
	{
		case F_LIKESEL:
		case F_NLIKESEL:
		case F_ICLIKESEL:
		case F_ICNLIKESEL:
		case F_REGEXEQSEL:
		case F_REGEXNESEL:
		case F_ICREGEXEQSEL:
		case F_ICREGEXNESEL:
			return true;
		default:
			return false;
	}
}

/* Does this expression contain a constant we would turn into a parameter? */
static bool
aprep_contains_const(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Const))
		return const_is_parameterizable((Const *) node);
	return expression_tree_walker(node, aprep_contains_const, context);
}

typedef struct AprepBuildCtx
{
	int			next_paramid;	/* 0-based running counter */
	Oid			types[APREP_MAX_PARAMS];
	bool		too_many;
	bool		decline_shape;	/* not cacheable (pattern match, ON CONFLICT
								 * with an index predicate/expression) */
}			AprepBuildCtx;

static Node *
aprep_build_mutator(Node *node, void *context)
{
	AprepBuildCtx *ctx = (AprepBuildCtx *) context;

	if (node == NULL || ctx->too_many || ctx->decline_shape)
		return node;

	/* Descend into sub-queries explicitly. */
	if (IsA(node, Query))
		return (Node *) query_tree_mutator((Query *) node,
										   aprep_build_mutator, ctx, 0);

	/*
	 * ON CONFLICT whose arbiter has an index predicate (ON CONFLICT (a) WHERE
	 * ...) or an expression (ON CONFLICT ((coalesce(b, 0)))) is not cached.
	 * The planner matches the arbiter against the unique indexes, and that
	 * only works while the constants in it are still constants.  The generic
	 * plan, which the plancache builds after a few reuses, has them as
	 * parameters and fails with "there is no unique or exclusion constraint
	 * matching the ON CONFLICT specification".
	 */
	if (IsA(node, OnConflictExpr))
	{
		OnConflictExpr *oc = (OnConflictExpr *) node;
		ListCell   *lc;

		if (oc->arbiterWhere != NULL)
		{
			ctx->decline_shape = true;
			return node;
		}
		foreach(lc, oc->arbiterElems)
		{
			InferenceElem *ie = (InferenceElem *) lfirst(lc);

			if (!IsA(ie->expr, Var))
			{
				ctx->decline_shape = true;
				return node;
			}
		}
	}

	/*
	 * WITH RECURSIVE ... CYCLE is not cached.  The CYCLE clause stores its mark
	 * values as Consts (cycle_mark_value, cycle_mark_default), and ruleutils.c
	 * casts them back to Const when it deparses the query.  Turning them into
	 * Params makes that cast read a Param as a Const: an assertion failure in
	 * assert builds, undefined behaviour otherwise.  Such queries are rare, so
	 * they simply run uncached.
	 */
	if (IsA(node, CommonTableExpr) &&
		((CommonTableExpr *) node)->cycle_clause != NULL)
	{
		ctx->decline_shape = true;
		return node;
	}

	/* LIKE, ILIKE, regex ... with a constant pattern: see above */
	if (IsA(node, OpExpr))
	{
		OpExpr	   *o = (OpExpr *) node;

		if (list_length(o->args) == 2 && aprep_is_pattern_operator(o->opno) &&
			aprep_contains_const((Node *) lsecond(o->args), NULL))
		{
			ctx->decline_shape = true;
			return node;
		}
	}
	if (IsA(node, ScalarArrayOpExpr))
	{
		ScalarArrayOpExpr *so = (ScalarArrayOpExpr *) node;

		if (list_length(so->args) == 2 && aprep_is_pattern_operator(so->opno) &&
			aprep_contains_const((Node *) lsecond(so->args), NULL))
		{
			ctx->decline_shape = true;
			return node;
		}
	}

	if (IsA(node, Const))
	{
		Const	   *c = (Const *) node;
		int			id;

		if (!const_is_parameterizable(c))
			return node;
		if (ctx->next_paramid >= APREP_MAX_PARAMS)
		{
			ctx->too_many = true;
			return node;
		}
		id = ++ctx->next_paramid;
		ctx->types[id - 1] = c->consttype;
		return (Node *) make_extern_param(id, c->consttype,
										  c->consttypmod, c->constcollid);
	}

	if (IsA(node, ScalarArrayOpExpr))
	{
		ScalarArrayOpExpr *s = (ScalarArrayOpExpr *) node;
		ArrayExpr  *arr;

		if (saop_is_squashable(s, &arr))
		{
			Node	   *newleft;
			Param	   *p;
			ScalarArrayOpExpr *ns;
			int			id;

			if (ctx->next_paramid >= APREP_MAX_PARAMS)
			{
				ctx->too_many = true;
				return node;
			}
			/* Walk the left arg FIRST so its param ids precede the array's. */
			newleft = aprep_build_mutator((Node *) linitial(s->args), ctx);
			if (ctx->too_many || ctx->decline_shape)
				return node;
			id = ++ctx->next_paramid;
			ctx->types[id - 1] = arr->array_typeid;
			p = make_extern_param(id, arr->array_typeid, -1, InvalidOid);
			ns = copyObject(s);
			ns->args = list_make2(newleft, p);
			return (Node *) ns;		/* do NOT recurse into array elements */
		}
	}

	/*
	 * Any other constant array (a function argument such as unnest(ARRAY[...]),
	 * an INSERT value, an array operator's operand): one array parameter, as
	 * above.  It keeps the array's typmod and collation, so the result column
	 * type and the sort order of the elements are as before.
	 */
	if (IsA(node, ArrayExpr) && arrayexpr_is_squashable((ArrayExpr *) node))
	{
		ArrayExpr  *arr = (ArrayExpr *) node;
		int			id;

		if (ctx->next_paramid >= APREP_MAX_PARAMS)
		{
			ctx->too_many = true;
			return node;
		}
		id = ++ctx->next_paramid;
		ctx->types[id - 1] = arr->array_typeid;
		return (Node *) make_extern_param(id, arr->array_typeid,
										  exprTypmod((Node *) arr),
										  arr->array_collid);
	}

	if (IsA(node, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) node;
		uint32		litmask = aprep_literal_only_mask(f);

		if (litmask != 0)
		{
			FuncExpr   *nf = copyObject(f);
			ListCell   *lc;
			int			i = 0;

			/*
			 * Parameterize the value arguments but leave the literal-only
			 * argument (e.g. EXTRACT's field name) exactly as its original
			 * Const -- see aprep_literal_only_argno().
			 */
			foreach(lc, nf->args)
			{
				if (!(litmask & (((uint32) 1) << i)))
				{
					lfirst(lc) = aprep_build_mutator((Node *) lfirst(lc), ctx);
					if (ctx->too_many || ctx->decline_shape)
						return node;
				}
				i++;
			}
			return (Node *) nf;
		}
	}

	return expression_tree_mutator(node, aprep_build_mutator, ctx);
}

/*
 * Parameterize an analyzed query.  Returns the parameterized copy and fills
 * types_out and nparams_out, or NULL to decline (no constants, or too many).
 * LIMIT/OFFSET literals are parameterized like any other constant.
 */
static Query *
aprep_parameterize_build(Query *analyzed, Oid **types_out, int *nparams_out)
{
	AprepBuildCtx ctx;
	Query	   *mutated;

	ctx.next_paramid = 0;
	ctx.too_many = false;
	ctx.decline_shape = false;

	/*
	 * Parameterize the ENTIRE query, including LIMIT/OFFSET.  We must
	 * parameterize these (not keep them literal) because the queryId we key on
	 * normalizes constants away -- so "LIMIT 10" and "LIMIT 20" share a
	 * queryId.  If the limit stayed literal, the cached plan would bake in one
	 * limit and hand it to the other query, returning the wrong number of
	 * rows.  Turning the limit into a $n bound fresh at execution keeps the
	 * result correct while the shapes still share one cached plan.
	 */
	mutated = query_tree_mutator(analyzed, aprep_build_mutator, &ctx, 0);

	if (ctx.too_many || ctx.decline_shape || ctx.next_paramid == 0)
		return NULL;

	/*
	 * Detach the source-text bounds of the promoting statement.  This
	 * parameterized query is cached once and then reused across many different
	 * literal statements that share its shape (e.g. Odoo's varying-length IN
	 * lists, or the same query written with a shorter literal).  Those source
	 * strings differ in length, but query_tree_mutator() copied the promoter's
	 * stmt_location/stmt_len onto this tree -- and those bounds flow into every
	 * PlannedStmt derived from the cached plan.  At reuse time
	 * pg_stat_statements / the query jumbler feed (current source string, the
	 * cached stmt_location/stmt_len) into CleanQuerytext(); if the cached
	 * stmt_len exceeds the length of a shorter current statement, CleanQuerytext
	 * reads past end-of-string -- an assertion failure ("query_len <=
	 * strlen(query)") on assert builds and an out-of-bounds read otherwise.
	 *
	 * Odoo (and exec_simple_query in general for our hook) runs one statement
	 * per query, so 0 location / 0 length ("the whole current source string is
	 * the statement") is always the correct, safe bound for the reused plan.
	 */
	mutated->stmt_location = 0;
	mutated->stmt_len = 0;

	*types_out = (Oid *) palloc(sizeof(Oid) * ctx.next_paramid);
	memcpy(*types_out, ctx.types, sizeof(Oid) * ctx.next_paramid);
	*nparams_out = ctx.next_paramid;
	return mutated;
}


/* ----------------------------------------------------------------
 *		shape transform: EXTRACT (collect this query's values)
 * ---------------------------------------------------------------- */

typedef struct AprepExtractCtx
{
	int			next_paramid;
	ParamListInfo params;
	Oid		   *expected;
	int			nexpected;
	bool		mismatch;
}			AprepExtractCtx;

static void
set_param(ParamListInfo p, int idx, Oid type, Datum value, bool isnull)
{
	ParamExternData *prm = &p->params[idx];

	prm->value = value;
	prm->isnull = isnull;
	prm->pflags = PARAM_FLAG_CONST;
	prm->ptype = type;
}

/* Build a 1-D array Datum from a squashable ArrayExpr's constant elements. */
static Datum
build_array_datum(ArrayExpr *arr)
{
	int			n = list_length(arr->elements);
	Datum	   *elems = (Datum *) palloc(sizeof(Datum) * n);
	bool	   *nulls = (bool *) palloc(sizeof(bool) * n);
	int			dims[1];
	int			lbs[1];
	int16		elmlen;
	bool		elmbyval;
	char		elmalign;
	ListCell   *lc;
	int			i = 0;

	foreach(lc, arr->elements)
	{
		Const	   *c = lfirst_node(Const, lc);

		elems[i] = c->constvalue;
		nulls[i] = c->constisnull;
		i++;
	}
	get_typlenbyvalalign(arr->element_typeid, &elmlen, &elmbyval, &elmalign);
	dims[0] = n;
	lbs[0] = 1;
	return PointerGetDatum(construct_md_array(elems, nulls, 1, dims, lbs,
											  arr->element_typeid,
											  elmlen, elmbyval, elmalign));
}

static bool
aprep_extract_walker(Node *node, void *context)
{
	AprepExtractCtx *ctx = (AprepExtractCtx *) context;

	if (node == NULL || ctx->mismatch)
		return ctx->mismatch;	/* true aborts the walk */

	if (IsA(node, Query))
		return query_tree_walker((Query *) node,
								 aprep_extract_walker, ctx, 0);

	if (IsA(node, Const))
	{
		Const	   *c = (Const *) node;
		int			id;

		if (!const_is_parameterizable(c))
			return false;
		id = ++ctx->next_paramid;
		if (id > ctx->nexpected || ctx->expected[id - 1] != c->consttype)
		{
			ctx->mismatch = true;
			return true;
		}
		set_param(ctx->params, id - 1, c->consttype, c->constvalue,
				  c->constisnull);
		return false;
	}

	if (IsA(node, ScalarArrayOpExpr))
	{
		ScalarArrayOpExpr *s = (ScalarArrayOpExpr *) node;
		ArrayExpr  *arr;

		if (saop_is_squashable(s, &arr))
		{
			int			id;

			/* Match build order: left arg first, then the array param. */
			if (aprep_extract_walker((Node *) linitial(s->args), ctx))
				return true;
			id = ++ctx->next_paramid;
			if (id > ctx->nexpected || ctx->expected[id - 1] != arr->array_typeid)
			{
				ctx->mismatch = true;
				return true;
			}
			set_param(ctx->params, id - 1, arr->array_typeid,
					  build_array_datum(arr), false);
			return false;		/* do NOT walk into array elements */
		}
	}

	/* Mirror aprep_build_mutator: any other constant array is one parameter. */
	if (IsA(node, ArrayExpr) && arrayexpr_is_squashable((ArrayExpr *) node))
	{
		ArrayExpr  *arr = (ArrayExpr *) node;
		int			id;

		id = ++ctx->next_paramid;
		if (id > ctx->nexpected || ctx->expected[id - 1] != arr->array_typeid)
		{
			ctx->mismatch = true;
			return true;
		}
		set_param(ctx->params, id - 1, arr->array_typeid,
				  build_array_datum(arr), false);
		return false;
	}

	if (IsA(node, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) node;
		uint32		litmask = aprep_literal_only_mask(f);

		if (litmask != 0)
		{
			ListCell   *lc;
			int			i = 0;

			/* Mirror aprep_build_mutator: skip the literal-only arguments. */
			foreach(lc, f->args)
			{
				if (!(litmask & (((uint32) 1) << i)) &&
					aprep_extract_walker((Node *) lfirst(lc), ctx))
					return true;
				i++;
			}
			return false;
		}
	}

	return expression_tree_walker(node, aprep_extract_walker, ctx);
}

/*
 * Recover this query's literal values into a ParamListInfo matching the
 * promoted plan's $1..$n.  Returns NULL (fail-safe) if the recovered parameter
 * count/types don't exactly match what was recorded at promotion.
 */
static ParamListInfo
extract_bound_params(Query *query, Oid *param_types, int num_params)
{
	AprepExtractCtx ctx;

	ctx.next_paramid = 0;
	ctx.params = makeParamList(num_params);
	ctx.expected = param_types;
	ctx.nexpected = num_params;
	ctx.mismatch = false;

	/* Walk the whole query (incl. LIMIT/OFFSET) so the limit value is bound,
	 * exactly mirroring aprep_parameterize_build. */
	(void) query_tree_walker(query, aprep_extract_walker, &ctx, 0);

	if (ctx.mismatch || ctx.next_paramid != num_params)
		return NULL;			/* fail safe -> caller plans normally */
	return ctx.params;
}


/* ----------------------------------------------------------------
 *		plansource construction
 * ---------------------------------------------------------------- */

static bool
query_is_cacheable(Query *query)
{
	if (query->utilityStmt != NULL)
		return false;
	switch (query->commandType)
	{
		case CMD_SELECT:
		case CMD_INSERT:
		case CMD_UPDATE:
		case CMD_DELETE:
		case CMD_MERGE:
			break;
		default:
			return false;
	}
	return true;
}

static CommandTag
aprep_cmdtag(CmdType c)
{
	switch (c)
	{
		case CMD_SELECT:
			return CMDTAG_SELECT;
		case CMD_INSERT:
			return CMDTAG_INSERT;
		case CMD_UPDATE:
			return CMDTAG_UPDATE;
		case CMD_DELETE:
			return CMDTAG_DELETE;
		case CMD_MERGE:
			return CMDTAG_MERGE;
		default:
			return CMDTAG_UNKNOWN;
	}
}

/*
 * Build a reusable, parameterized CachedPlanSource for this shape.
 * Returns NULL to decline (nothing to parameterize, too many params, or a
 * query whose rewrite does not yield exactly one query).
 *
 * We are called with the analyzed but not-yet-rewritten query (see the hook in
 * exec_simple_query).  CreateCachedPlanForQuery stores the parameterized tree
 * as the "analyzed" tree, and the plancache re-runs the rewrite itself on
 * invalidation.  We rewrite a copy here only to supply the initial query list
 * to CompleteCachedPlan.  We conservatively DECLINE any query whose rewrite
 * expands to other than one query (DO ALSO / INSTEAD rules and the like).
 */
static CachedPlanSource *
build_parameterized_plansource(Query *analyzed, const char *query_string,
							   Oid **param_types_out, int *num_params_out)
{
	Query	   *pquery;
	Oid		   *ptypes;
	int			nparams;
	List	   *rewritten;
	CachedPlanSource *plansource;

	pquery = aprep_parameterize_build(analyzed, &ptypes, &nparams);
	if (pquery == NULL)
		return NULL;

	rewritten = QueryRewrite(copyObject(pquery));
	if (list_length(rewritten) != 1)
		return NULL;			/* rule-rewritten / multi -> skip (see caveat) */

	/*
	 * Keep the statement text of the parameterized tree, not the promoting
	 * statement's own text.  The cached plan stores one text for its whole
	 * life and for every statement of this shape; the original would carry
	 * that one statement's literal values (an e-mail address, a password in an
	 * UPDATE) into memory, the shapes view and the server log long after the
	 * statement is gone.  The deparsed tree reads "... WHERE c = $1".  Running
	 * statements are unaffected: they execute and log with their own text.
	 *
	 * Deparse a copy: get_query_def() scribbles on the tree it is given (it
	 * flattens GROUP BY Vars in the target list and HAVING, and fixes up JOIN
	 * RTEs).  Deparsing pquery itself would store that altered tree as the
	 * plan's analyzed tree, and the equal() check in AutoprepareConsult()
	 * would then fail on every reuse of any GROUP BY query.
	 */
	query_string = pg_get_querydef(copyObject(pquery), false);

	plansource = CreateCachedPlanForQuery(pquery, query_string,
										  aprep_cmdtag(analyzed->commandType));
	CompleteCachedPlan(plansource,
					   rewritten,
					   NULL,	/* querytree_context: use current */
					   ptypes,
					   nparams,
					   NULL,	/* no parserSetup */
					   NULL,
					   CURSOR_OPT_PARALLEL_OK,
					   true);	/* fixed_result */

	*param_types_out = ptypes;
	*num_params_out = nparams;
	return plansource;
}


/* ----------------------------------------------------------------
 *		infrastructure
 * ---------------------------------------------------------------- */

static void
autoprepare_init(void)
{
	HASHCTL		ctl;

	if (autoprepare_table != NULL)
		return;

	AutoprepareContext = AllocSetContextCreate(CacheMemoryContext,
											   "Autoprepare cache",
											   ALLOCSET_DEFAULT_SIZES);
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(AutoprepareEntry);
	ctl.hcxt = AutoprepareContext;
	autoprepare_table = hash_create("Autoprepare shapes", 64, &ctl,
									HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

/*
 * Remove one entry, releasing its cached plan and parameter types.  Only call
 * where no entry is in use: inside AutoprepareConsult() or DISCARD PLANS.
 */
static void
aprep_remove_entry(AutoprepareEntry *entry)
{
	if (entry->promoted || entry->declined)
		aprep_num_fixed--;
	else
		dlist_delete(&entry->lru_node);
	aprep_total_bytes -= Min(entry->bytes, aprep_total_bytes);
	if (entry->plansource)
		DropCachedPlan(entry->plansource);
	if (entry->param_types)
		pfree(entry->param_types);
	hash_search(autoprepare_table, &entry->fingerprint, HASH_REMOVE, NULL);
}

void
AutoprepareReset(void)
{
	HASH_SEQ_STATUS seq;
	AutoprepareEntry *entry;

	if (autoprepare_table == NULL)
		return;

	hash_seq_init(&seq, autoprepare_table);
	while ((entry = (AutoprepareEntry *) hash_seq_search(&seq)) != NULL)
		aprep_remove_entry(entry);
	Assert(aprep_num_fixed == 0 && dlist_is_empty(&aprep_tracking_lru));

	memset(aprep_sketch, 0, sizeof(aprep_sketch));
	aprep_sketch_adds = 0;
}

/*
 * How many promoted + declined entries the table may hold: the limit minus a
 * 10% reserve (at least one slot) kept for counting new shapes.  A limit of 1
 * has no room for a reserve.
 */
static int	aprep_effective_limit(void);

static int
aprep_fixed_cap(void)
{
	int			limit = aprep_effective_limit();

	if (limit < 2)
		return limit;
	return limit - Max(1, limit / 10);
}

/* Reuse count as of now: halves every APREP_REUSE_HALF_LIFE statements. */
static double
aprep_current_reuse(AutoprepareEntry *entry)
{
	return entry->reuse * exp2(-(double) (aprep_clock - entry->last_used) /
							   APREP_REUSE_HALF_LIFE);
}

/* Record one reuse of a fixed entry. */
static void
aprep_note_reuse(AutoprepareEntry *entry)
{
	entry->reuse = aprep_current_reuse(entry) + 1.0;
	entry->last_used = aprep_clock;
}

/*
 * Value of keeping a fixed entry: how often it is reused (per statement)
 * times what one reuse saves -- i.e. milliseconds saved per statement.
 *
 * The rate is the decaying reuse count divided by the count a steady rate of
 * one reuse per statement would have built up over the entry's age.  So a
 * plan cached 100 statements ago and reused 5 times rates the same as one
 * reused 50 times over 1000 statements, a formerly hot plan's rate sinks
 * once it stops being reused, and newcomers are not crowded out by old
 * plans' large accumulated counts.
 *
 * A promoted entry saves a normal planning run; a declined one only saves
 * re-attempting the promotion build.  The small constant keeps the rate
 * deciding when the time is unknown or rounds to zero.
 *
 * For a promoted entry, "saves" is not always the full plan_ms: once there
 * have been enough reuses to get past the plancache's forced-custom-plan
 * window (APREP_SCORE_MATURE_HITS), it is the *measured* average saving,
 * plan_ms minus avg reuse cost (reuse_plan_total_ms / reuse_plans) -- a shape
 * stuck permanently rebuilding a custom plan on every reuse (never reaching
 * the generic plan) measures close to zero here, or even negative, and is
 * scored accordingly, rather than being credited the full plan_ms it is not
 * actually saving.  Before that many reuses, the measured average is still
 * entirely from the forced-custom window and would unfairly judge a shape
 * that has not yet had the chance to reach the generic plan, so plan_ms (the
 * optimistic assumption) is used instead.
 */
static double
aprep_entry_score(AutoprepareEntry *entry)
{
	double		saves_ms;
	double		age;
	double		window;

	if (entry->promoted)
	{
		if (entry->reuse_plans >= APREP_SCORE_MATURE_HITS)
			saves_ms = entry->plan_ms -
				(entry->reuse_plan_total_ms / entry->reuse_plans);
		else
			saves_ms = entry->plan_ms;
	}
	else
		saves_ms = entry->build_ms;

	age = Max((double) (aprep_clock - entry->first_seen),
			 APREP_MIN_AGE);
	window = APREP_REUSE_HALF_LIFE / M_LN2 *
		(1.0 - exp2(-age / APREP_REUSE_HALF_LIFE));

	return aprep_current_reuse(entry) / window * (saves_ms + 0.001);
}

/*
 * Evict the lowest-value promoted or declined entry.  Returns false if there
 * is none.  O(table size), but runs only when a shape is promoted into a full
 * fixed share.
 */
static bool
aprep_evict_lowest_fixed(void)
{
	HASH_SEQ_STATUS seq;
	AutoprepareEntry *entry;
	AutoprepareEntry *victim = NULL;
	double		victim_score = 0;

	hash_seq_init(&seq, autoprepare_table);
	while ((entry = (AutoprepareEntry *) hash_seq_search(&seq)) != NULL)
	{
		double		score;

		if (!entry->promoted && !entry->declined)
			continue;
		score = aprep_entry_score(entry);
		if (victim == NULL || score < victim_score)
		{
			victim = entry;
			victim_score = score;
		}
	}
	if (victim == NULL)
		return false;

	aprep_remove_entry(victim);
	aprep_fixed_evictions++;
	return true;
}

/* ----------------------------------------------------------------
 *		memory budget
 *
 * dbblue_autoprepare_memory_limit caps the memory all cached plans of a
 * backend may hold.  A cached entry owns two memory contexts: the plan
 * source's (with the stored query trees below it) and, once the plancache has
 * built one, the generic plan's.  Their sizes are read from the allocation
 * counters the memory contexts keep anyway -- no walking of blocks, no
 * planning -- so measuring is nearly free.  It happens when an entry is
 * built, and again after each reuse (when a generic plan may have appeared or
 * been dropped).
 *
 * Over budget, the entry with the least value for its size is dropped.  The
 * value is the one aprep_entry_score() gives (reuse rate times what a reuse
 * saves); dividing by size means a huge, rarely reused plan goes before many
 * small, frequently reused ones.  Sizes below APREP_DENSITY_UNIT_BYTES count
 * as that size, so tiny entries are not favoured without bound.
 * ---------------------------------------------------------------- */

#define APREP_DENSITY_UNIT_BYTES	((double) 16384)

static inline Size
aprep_budget_bytes(void)
{
	return (Size) autoprepare_memory_limit * 1024;	/* 0 = no limit */
}

/* Memory held by a cached plan source and its generic plan, if any. */
static Size
aprep_measure_bytes(CachedPlanSource *ps)
{
	Size		bytes = MemoryContextMemAllocated(ps->context, true);

	if (ps->gplan != NULL)
		bytes += MemoryContextMemAllocated(ps->gplan->context, true);
	return bytes;
}

/* Re-measure a promoted entry and keep the backend total in step. */
static void
aprep_refresh_bytes(AutoprepareEntry *entry)
{
	Size		now;

	if (entry->plansource == NULL)
		return;
	now = aprep_measure_bytes(entry->plansource);
	aprep_total_bytes += now;
	aprep_total_bytes -= Min(entry->bytes, aprep_total_bytes);
	entry->bytes = now;
}

/* Value per size; see the comment above. */
static double
aprep_entry_density(AutoprepareEntry *entry)
{
	double		units = Max(1.0, (double) entry->bytes / APREP_DENSITY_UNIT_BYTES);

	return aprep_entry_score(entry) / units;
}

/*
 * Turn a promoted entry into a declined one: free its plan, keep the entry as
 * a marker so the shape is not built and cached again.  It stays in the fixed
 * share, so aprep_num_fixed does not change.
 */
static void
aprep_demote_to_declined(AutoprepareEntry *entry)
{
	Assert(entry->promoted);

	aprep_total_bytes -= Min(entry->bytes, aprep_total_bytes);
	entry->bytes = 0;
	if (entry->plansource)
		DropCachedPlan(entry->plansource);
	entry->plansource = NULL;
	if (entry->param_types)
		pfree(entry->param_types);
	entry->param_types = NULL;
	entry->num_params = 0;
	entry->promoted = false;
	entry->declined = true;
}

/*
 * Drop promoted entries until the backend is within its memory budget.
 * 'keep' (may be NULL) is never dropped: it is the entry being built or used.
 * Declined entries hold no plan and are left alone.  Call only where no entry
 * is in use.
 *
 * An entry that is bigger than the whole budget by itself (its stored query
 * plus the generic plan the plancache built later) can never fit, so it
 * becomes a declined marker: simply removing it would let its next sighting
 * promote it again, grow it again and evict it again.  Those go first, so
 * smaller entries are not dropped for nothing.  Otherwise the entry with the
 * least value per size is removed: it fits alone and only lost out to the
 * others, so it may return later.
 */
static void
aprep_enforce_memory_limit(AutoprepareEntry *keep)
{
	while (autoprepare_memory_limit > 0 &&
		   aprep_total_bytes > aprep_budget_bytes())
	{
		HASH_SEQ_STATUS seq;
		AutoprepareEntry *entry;
		AutoprepareEntry *victim = NULL;
		AutoprepareEntry *too_big = NULL;
		double		victim_density = 0;

		hash_seq_init(&seq, autoprepare_table);
		while ((entry = (AutoprepareEntry *) hash_seq_search(&seq)) != NULL)
		{
			double		density;

			if (entry == keep || !entry->promoted)
				continue;
			if (entry->bytes > aprep_budget_bytes())
			{
				too_big = entry;
				hash_seq_term(&seq);
				break;
			}
			density = aprep_entry_density(entry);
			if (victim == NULL || density < victim_density)
			{
				victim = entry;
				victim_density = density;
			}
		}
		if (too_big != NULL)
		{
			aprep_demote_to_declined(too_big);
			aprep_memory_evictions++;
			continue;
		}
		if (victim == NULL)
			return;				/* nothing left that we may drop */

		aprep_remove_entry(victim);
		aprep_memory_evictions++;
	}
}

/*
 * Sighting counts that outlive tracking entries.
 *
 * The tracking share can be small (the 10% reserve), and a shape that
 * recurs only after more distinct shapes than that would lose its entry
 * before its next sighting, never reach the threshold, and never be cached.
 * So every sighting of a not-yet-cached shape is also counted here: a
 * count-min sketch (4 rows x 2048 one-byte counters, 8kB), which estimates a
 * shape's count from the minimum of its 4 counters.  Collisions can only
 * make an estimate too high, so a recurring shape is never missed; now and
 * then a shape is promoted a sighting early, which is harmless.  All
 * counters are halved every APREP_SKETCH_AGE_EVERY additions, so old counts
 * fade.  Conservative update (raise only the counters at the minimum) keeps
 * the overestimate small.
 */
static inline uint32
aprep_sketch_slot(uint64 fp, int row)
{
	/* splitmix64 finalizer over a per-row offset of the fingerprint */
	uint64		h = fp + (uint64) (row + 1) * UINT64CONST(0x9E3779B97F4A7C15);

	h ^= h >> 30;
	h *= UINT64CONST(0xBF58476D1CE4E5B9);
	h ^= h >> 27;
	h *= UINT64CONST(0x94D049BB133111EB);
	h ^= h >> 31;
	return (uint32) (h & (APREP_SKETCH_WIDTH - 1));
}

/* Count one sighting of fp; returns its estimated sightings, this one included. */
static uint32
aprep_sketch_add(uint64 fp)
{
	uint32		slot[APREP_SKETCH_ROWS];
	uint8		min = PG_UINT8_MAX;

	for (int r = 0; r < APREP_SKETCH_ROWS; r++)
	{
		slot[r] = aprep_sketch_slot(fp, r);
		min = Min(min, aprep_sketch[r][slot[r]]);
	}
	if (min < PG_UINT8_MAX)
	{
		for (int r = 0; r < APREP_SKETCH_ROWS; r++)
			if (aprep_sketch[r][slot[r]] == min)
				aprep_sketch[r][slot[r]]++;
		min++;
	}

	if (++aprep_sketch_adds >= APREP_SKETCH_AGE_EVERY)
	{
		for (int r = 0; r < APREP_SKETCH_ROWS; r++)
			for (int i = 0; i < APREP_SKETCH_WIDTH; i++)
				aprep_sketch[r][i] >>= 1;
		aprep_sketch_adds = 0;
	}
	return min;
}

/*
 * AutoprepareNotePlanTime
 *		Called by exec_simple_query() after normally planning a statement that
 *		AutoprepareConsult() returned APREP_MISS for; credits the planning time
 *		to that statement's shape.  The minimum is kept, so one slow run (cold
 *		caches, a busy machine) does not inflate a shape's value.
 */
void
AutoprepareNotePlanTime(double plan_ms)
{
	AutoprepareEntry *entry;
	uint64		fp = aprep_note_fp;

	aprep_note_fp = 0;
	if (fp == 0 || autoprepare_table == NULL)
		return;

	entry = (AutoprepareEntry *) hash_search(autoprepare_table, &fp,
											 HASH_FIND, NULL);
	if (entry == NULL)
		return;
	if (entry->plan_ms == 0 || plan_ms < entry->plan_ms)
		entry->plan_ms = plan_ms;
	entry->normal_plan_total_ms += plan_ms;
	entry->normal_plans++;
}

/*
 * AutoprepareNoteReuseTime
 *		Called by exec_simple_query() after GetCachedPlan() for a statement
 *		that AutoprepareConsult() returned APREP_HIT for: how long getting the
 *		plan took on reuse.  Near zero when the plancache used its generic
 *		plan; about a normal planning run when it built a custom plan.
 *		Reported per shape next to the normal planning time.
 */
void
AutoprepareNoteReuseTime(double plan_ms)
{
	AutoprepareEntry *entry;
	uint64		fp = aprep_note_fp;

	aprep_note_fp = 0;
	if (fp == 0 || autoprepare_table == NULL)
		return;

	entry = (AutoprepareEntry *) hash_search(autoprepare_table, &fp,
											 HASH_FIND, NULL);
	if (entry == NULL)
		return;
	entry->reuse_plan_total_ms += plan_ms;
	entry->reuse_plans++;

	/* a generic plan may just have been built (or dropped): re-measure */
	if (autoprepare_memory_limit > 0)
		aprep_refresh_bytes(entry);
}


/*
 * aprep_reuse_saves_nothing
 *		Does reusing this entry's plan save no planning time?
 *
 * Reuse costs GetCachedPlan() plus autoprepare's own shape check.  Two
 * signs say it is not worth that:
 *
 *	- The plancache has built a custom plan for nearly every reuse
 *	  (num_custom_plans against num_generic_plans).  A custom plan is a full
 *	  planning run, so there is no saving at all, and the check is overhead.
 *	  This is the exact signal; it is what happens when the generic plan is
 *	  estimated much costlier than the custom ones.
 *	- The measured average cost of a reuse (GetCachedPlan() plus the check,
 *	  which is timed over the first reuses only) reaches the fastest normal
 *	  planning time seen (plan_ms).  This also catches shapes so cheap to
 *	  plan that the check alone costs as much as planning.  plan_ms is a minimum over the first sightings, which are often
 *	  cold, so this test alone is too lenient to find the first case.
 *
 * Judged only once a shape has been reused APREP_USELESS_MIN_REUSES times:
 * the plancache always builds custom plans for the first 5 reuses, whatever
 * the costs.
 */
static bool
aprep_reuse_saves_nothing(AutoprepareEntry *entry)
{
	CachedPlanSource *ps = entry->plansource;
	int64		custom;
	int64		total;

	if (entry->reuse_plans < APREP_USELESS_MIN_REUSES || ps == NULL)
		return false;

	custom = ps->num_custom_plans;
	total = custom + ps->num_generic_plans;
	if (total > 0 && custom * 10 >= total * 9)
		return true;

	/* check_total_ms covers the first APREP_USELESS_MIN_REUSES reuses */
	if (entry->plan_ms > 0 &&
		entry->reuse_plan_total_ms / entry->reuse_plans +
		entry->check_total_ms / APREP_USELESS_MIN_REUSES >= entry->plan_ms)
		return true;

	return false;
}


/* ----------------------------------------------------------------
 *		main entry point
 * ---------------------------------------------------------------- */

/*
 * Promote a tracking entry that reached the threshold: build its cached plan,
 * or mark it declined if it cannot have one.  Makes room in the fixed share
 * first.  Called only from AutoprepareConsult(), when no entry is in use.
 */
static void
aprep_promote(AutoprepareEntry *entry, Query *analyzed_query,
			  const char *query_string, uint64 fp)
{
	/*
	 * Build in a short-lived context so the scratch produced while
	 * parameterizing the query (a copyObject of the whole query tree plus
	 * the QueryRewrite output) is freed immediately.  Only two things must
	 * outlive this block: the finished CachedPlanSource -- which
	 * SaveCachedPlan reparents to CacheMemoryContext -- and a copy of the
	 * parameter types, which we stash in AutoprepareContext.  Without this,
	 * every promotion (and every promotion attempt) leaked its scratch
	 * into the long-lived cache context.
	 */
	MemoryContext build_cxt = AllocSetContextCreate(CurrentMemoryContext,
													"Autoprepare build",
													ALLOCSET_DEFAULT_SIZES);
	MemoryContext old = MemoryContextSwitchTo(build_cxt);
	Oid		   *ptypes = NULL;
	int			nparams = 0;
	CachedPlanSource *ps;
	instr_time	build_start;
	instr_time	build_time;

	/*
	 * The fixed share is full: this shape has just shown it is in use, so
	 * it replaces the promoted/declined entry that is worth least.
	 */
	while (aprep_num_fixed >= aprep_fixed_cap() &&
		   aprep_evict_lowest_fixed())
		;

	INSTR_TIME_SET_CURRENT(build_start);
	ps = build_parameterized_plansource(analyzed_query, query_string,
										&ptypes, &nparams);
	INSTR_TIME_SET_CURRENT(build_time);
	INSTR_TIME_SUBTRACT(build_time, build_start);
	entry->build_ms = INSTR_TIME_GET_MILLISEC(build_time);

	/* Its sightings so far count as reuse. */
	entry->reuse = entry->seen_count;
	entry->last_used = aprep_clock;

	/*
	 * The entry leaves the tracking list only together with setting
	 * promoted/declined, after anything that can fail, so an error on the
	 * way leaves it a consistent tracking entry.
	 */
	/*
	 * A plan that alone exceeds the memory budget could only ever be built
	 * and dropped again; decline it so the build is not repeated.  (Its
	 * generic plan, built later, is not counted yet.)
	 */
	if (ps != NULL && autoprepare_memory_limit > 0 &&
		aprep_measure_bytes(ps) > aprep_budget_bytes())
		ps = NULL;

	if (ps != NULL)
	{
		ps->keep_on_discard = true; /* survive DISCARD ALL (pool resets) */
		SaveCachedPlan(ps); /* reparents the plan to CacheMemoryContext +
							 * registers it for invalidation callbacks */
		entry->plansource = ps;
		entry->num_params = nparams;
		/* copy param types into the long-lived cache context */
		entry->param_types = (Oid *) MemoryContextAlloc(AutoprepareContext,
														sizeof(Oid) * nparams);
		memcpy(entry->param_types, ptypes, sizeof(Oid) * nparams);
		entry->promoted = true;
		dlist_delete(&entry->lru_node);
		aprep_num_fixed++;
		aprep_promotions++;
		aprep_refresh_bytes(entry);
		aprep_enforce_memory_limit(entry);
	}
	else
	{
		/*
		 * This shape can't be parameterized/cached (too many params,
		 * rule-rewritten, etc.).  Mark it so we never pay the build cost
		 * again -- otherwise every future execution would redo the
		 * copyObject + QueryRewrite.
		 */
		entry->declined = true;
		dlist_delete(&entry->lru_node);
		aprep_num_fixed++;
		aprep_declines++;
	}
	MemoryContextSwitchTo(old);
	MemoryContextDelete(build_cxt);		/* frees all build scratch */
}

AutoprepareResult
AutoprepareConsult(Query *analyzed_query, const char *query_string,
				   CachedPlanSource **plansource_out,
				   ParamListInfo *boundParams_out)
{
	AutoprepareEntry *entry;
	uint64		fp;
	bool		found;

	*plansource_out = NULL;
	*boundParams_out = NULL;
	aprep_note_fp = 0;

	/*
	 * Apply a dbblue_autoprepare_reset() request here, before the table is
	 * touched, and never from the signal's interrupt: an interrupt can arrive
	 * while an entry is being built or its cached plan is executing, and
	 * freeing the table then would leave dangling pointers.  Here no entry is
	 * in use (the previous statement released its plan), so this is as safe
	 * as DISCARD PLANS.  Checked ahead of the enabled test so a backend with
	 * autoprepare off still clears its table.
	 */
	if (AutoprepareResetPending)
	{
		AutoprepareResetPending = false;
		AutoprepareReset();
	}

	if (!autoprepare_enabled)
		return APREP_UNCACHEABLE;
	if (!query_is_cacheable(analyzed_query))
		return APREP_UNCACHEABLE;

	/* The fingerprint is the queryId the core jumbler already computed. */
	fp = (uint64) analyzed_query->queryId;
	if (fp == UINT64CONST(0))
	{
		/*
		 * Without a query id nothing can be cached.  compute_query_id = auto
		 * is switched on for us (EnableQueryId), but an explicit "off" is not
		 * overridden, and then autoprepare would silently do nothing.  Say so
		 * once per backend, in the server log only: a message to the client
		 * would reach every Odoo session.
		 */
		if (!aprep_warned_no_queryid && compute_query_id == COMPUTE_QUERY_ID_OFF)
		{
			aprep_warned_no_queryid = true;
			ereport(LOG,
					(errmsg("dbblue_autoprepare_enabled is on but compute_query_id is off, so no query is cached"),
					 errhint("Set compute_query_id to auto or on.")));
		}
		return APREP_UNCACHEABLE;	/* query-id computation disabled */
	}

	if (autoprepare_table == NULL)
		autoprepare_init();
	aprep_clock++;

	/*
	 * A generic plan built since the last statement may have taken the
	 * backend over its memory budget (entries are also checked when built).
	 * Here no entry is in use, so dropping one is safe.
	 */
	if (autoprepare_memory_limit > 0 && aprep_total_bytes > aprep_budget_bytes())
		aprep_enforce_memory_limit(NULL);

	entry = (AutoprepareEntry *) hash_search(autoprepare_table, &fp,
											 HASH_FIND, &found);

	/* ---- first sighting ---- */
	if (!found)
	{
		/*
		 * Table full: make room by dropping the tracking entry that has gone
		 * longest without reappearing.  Fixed entries use at most
		 * aprep_fixed_cap(), so normally one exists; if not (the limit was
		 * lowered below what the fixed entries already use), drop the
		 * lowest-value fixed entry instead.  Looping also shrinks the table
		 * after the limit is lowered.  Safe here: no entry is in use.
		 */
		while (hash_get_num_entries(autoprepare_table) >= aprep_effective_limit())
		{
			if (!dlist_is_empty(&aprep_tracking_lru))
			{
				aprep_remove_entry(dlist_head_element(AutoprepareEntry, lru_node,
													  &aprep_tracking_lru));
				aprep_tracking_evictions++;
			}
			else if (aprep_num_fixed <= aprep_fixed_cap() ||
					 !aprep_evict_lowest_fixed())
			{
				aprep_rejected_full++;
				return APREP_MISS;
			}
		}

		entry = (AutoprepareEntry *) hash_search(autoprepare_table, &fp,
												 HASH_ENTER, &found);
		/* earlier sightings may survive in the sketch although the entry did not */
		entry->seen_count = aprep_sketch_add(fp);
		entry->promoted = false;
		entry->declined = false;
		entry->plansource = NULL;
		entry->param_types = NULL;
		entry->num_params = 0;
		entry->bytes = 0;
		entry->plan_ms = 0;
		entry->normal_plan_total_ms = 0;
		entry->normal_plans = 0;
		entry->reuse_plan_total_ms = 0;
		entry->reuse_plans = 0;
		entry->check_total_ms = 0;
		entry->retry_at = 0;
		entry->build_ms = 0;
		entry->reuse = 0;
		entry->last_used = aprep_clock;
		entry->first_seen = aprep_clock;
		dlist_push_tail(&aprep_tracking_lru, &entry->lru_node);
		aprep_note_fp = fp;		/* planned normally: time it */
		if (entry->seen_count >= autoprepare_threshold)
			aprep_promote(entry, analyzed_query, query_string, fp);
		return APREP_MISS;
	}

	/* ---- already promoted: try to reuse ---- */
	if (entry->promoted && entry->plansource != NULL)
	{
		ParamListInfo boundParams;
		Query	   *ipquery;
		Oid		   *itypes = NULL;
		int			inparams = 0;
		instr_time	check_start;
		instr_time	check_time;
		bool		time_check;

		entry->seen_count++;

		/*
		 * Reusing this plan has cost no less than planning afresh: give the
		 * shape up (it stays as a declined marker) and plan this statement
		 * normally.  Safe here: no entry is in use.
		 */
		if (aprep_reuse_saves_nothing(entry))
		{
			aprep_useless_demotions++;
			aprep_demote_to_declined(entry);
			entry->retry_at = aprep_clock + APREP_USELESS_RETRY_STATEMENTS;
			aprep_note_fp = fp;		/* planned normally: time it */
			return APREP_MISS;
		}

		/*
		 * Time the shape check only while the entry is being judged (its first
		 * APREP_USELESS_MIN_REUSES reuses): two clock reads cost more than
		 * 1us each on some machines, too much to add to every cached
		 * statement for good.
		 */
		time_check = (entry->reuse_plans < APREP_USELESS_MIN_REUSES);
		INSTR_TIME_SET_ZERO(check_start);
		if (time_check)
			INSTR_TIME_SET_CURRENT(check_start);

		/*
		 * Comprehensive collision guard.  Our hash key is Query->queryId (the
		 * core jumble), which is built for pg_stat_statements *grouping*: it
		 * ignores column aliases and normalizes out ALL constants -- including
		 * the ones we deliberately keep literal (NULLs, and the literal-only
		 * arguments of aprep_literal_only_argno()).  So two genuinely
		 * different queries can share a queryId, and reusing the cached plan
		 * for the wrong one yields wrong column names or wrong results.
		 * Defend against that here: re-parameterize the incoming query and
		 * require it to be equal() to the cached parameterized query
		 * (plansource->analyzed_parse_tree).  That holds exactly when the two
		 * differ only in the values we bind as parameters.  equal() ignores
		 * token locations and queryId but compares aliases, parameter types
		 * and non-parameterized literals, so it catches alias-, type- and
		 * NULL-style collisions.  On any mismatch we fall back to normal
		 * planning rather than return a wrong answer.
		 */
		ipquery = aprep_parameterize_build(analyzed_query, &itypes, &inparams);
		(void) itypes;
		(void) inparams;
		if (ipquery == NULL ||
			!equal(ipquery, entry->plansource->analyzed_parse_tree))
		{
			/*
			 * Mismatch.  Normally that means two different queries share one
			 * queryId, and the entry stays for the one it was built from.
			 * But if the plan cache has marked the entry invalid, a table it
			 * depends on was dropped, recreated or altered (a temp table
			 * recreated per transaction, DROP/CREATE TABLE, ...), so the
			 * cached tree points at objects that no longer exist and will
			 * never match again.  Left alone it would fail this check, and
			 * cost a full re-parameterization, on every statement for the
			 * rest of the session.  Drop it and look the statement up again:
			 * its earlier sightings are still in the sketch, so it is
			 * promoted again at once from this query.
			 */
			if (!entry->plansource->is_valid)
			{
				aprep_stale_dropped++;
				aprep_remove_entry(entry);
				return AutoprepareConsult(analyzed_query, query_string,
										  plansource_out, boundParams_out);
			}
			aprep_fallbacks++;
			aprep_note_fp = fp;		/* planned normally: time it */
			return APREP_MISS;	/* queryId collision -> plan normally */
		}

		boundParams = extract_bound_params(analyzed_query,
										   entry->param_types,
										   entry->num_params);
		if (boundParams == NULL)
		{
			aprep_fallbacks++;
			aprep_note_fp = fp;		/* planned normally: time it */
			return APREP_MISS;	/* divergence -> plan normally */
		}

		if (time_check)
		{
			INSTR_TIME_SET_CURRENT(check_time);
			INSTR_TIME_SUBTRACT(check_time, check_start);
			entry->check_total_ms += INSTR_TIME_GET_MILLISEC(check_time);
		}

		*plansource_out = entry->plansource;
		*boundParams_out = boundParams;
		aprep_hits++;
		aprep_note_reuse(entry);
		aprep_note_fp = fp;		/* reused: time GetCachedPlan() */
		return APREP_HIT;
	}

	/* ---- known-uncacheable shape: never re-attempt the build ---- */
	if (entry->declined)
	{
		/*
		 * Given up as useless long enough ago: forget the marker and look the
		 * statement up again.  Its earlier sightings are still in the sketch,
		 * so it is promoted again at once if it qualifies, and judged afresh.
		 */
		if (entry->retry_at != 0 && aprep_clock >= entry->retry_at)
		{
			aprep_remove_entry(entry);
			return AutoprepareConsult(analyzed_query, query_string,
									  plansource_out, boundParams_out);
		}
		aprep_note_reuse(entry);	/* a build attempt saved */
		aprep_note_fp = fp;		/* planned normally: time it */
		return APREP_MISS;
	}

	/* ---- seen before, not yet promoted: bump and maybe promote ---- */
	{
		/* not inside Max(): that macro would count the sighting twice */
		uint32		sketched = aprep_sketch_add(fp);

		entry->seen_count = Max(entry->seen_count + 1, sketched);
	}
	dlist_move_tail(&aprep_tracking_lru, &entry->lru_node);	/* just seen */
	aprep_note_fp = fp;			/* planned normally: time it */
	if (entry->seen_count >= autoprepare_threshold)
		aprep_promote(entry, analyzed_query, query_string, fp);

	return APREP_MISS;			/* plan normally on the promoting call */
}


/* ----------------------------------------------------------------
 *		backend startup
 * ---------------------------------------------------------------- */

void
AutoprepareRegisterGUCs(void)
{
	/*
	 * The autoprepare parameters (dbblue_autoprepare_enabled,
	 * dbblue_autoprepare_threshold, dbblue_autoprepare_limit) are now core
	 * GUCs defined in src/backend/utils/misc/guc_parameters.dat, so there is
	 * nothing to register here at backend start.
	 *
	 * Our fingerprint is the query jumble (Query->queryId), so query-id
	 * computation must be on while autoprepare is.  The assign hook below
	 * turns it on when the setting is changed; this covers the value the
	 * backend starts with, once compute_query_id is final too.
	 */
	if (autoprepare_enabled)
		EnableQueryId();
}

/*
 * assign_dbblue_autoprepare_enabled
 *		Turn query-id computation on (under compute_query_id = auto) when
 *		autoprepare is enabled, and only then: computing query ids makes
 *		EXPLAIN VERBOSE print a Query Identifier line, which would otherwise
 *		appear in every backend even with autoprepare off.  Once on, it stays
 *		on for the backend, like pg_stat_statements' request.
 */
void
assign_dbblue_autoprepare_enabled(bool newval, void *extra)
{
	if (newval)
		EnableQueryId();
}


/* ----------------------------------------------------------------
 *		safe-limit check
 *
 * dbblue_autoprepare_limit caps entries per *backend*, and the cache is
 * private per-process memory: with N concurrent backends, the worst case
 * (every backend's table full of the biggest shapes we've measured) is
 * roughly N * limit * (bytes per cached shape).  check_dbblue_autoprepare_limit
 * rejects a value whose worst case would eat too far into memory beyond
 * shared_buffers, using two fixed, conservative assumptions documented here
 * rather than any live memory accounting (so there is no ongoing runtime
 * cost -- this only runs when the GUC is actually set or reloaded):
 *
 *	- APREP_ASSUMED_BYTES_PER_SHAPE: measured cached shapes range from about
 *	  37kB (simple queries) to 200-320kB (6-11 way joins with many columns);
 *	  we assume 128kB, a middle figure for Odoo-style queries.
 *	- APREP_MEM_SAFETY_FRACTION: of the RAM left after shared_buffers, the
 *	  fraction the worst case above may use, leaving the rest for work_mem,
 *	  OS cache, and everything else running on the box.
 *
 * Both are deliberately fixed constants, not GUCs: this is a coarse safety
 * net against an obviously dangerous value, not a precise budget.
 * ---------------------------------------------------------------- */

#define APREP_ASSUMED_BYTES_PER_SHAPE	(128 * 1024)	/* 128kB */
#define APREP_MEM_SAFETY_FRACTION		0.10			/* 10% */

/*
 * Total physical RAM on this machine, in bytes, or -1 if it cannot be
 * determined on this platform (the check is then skipped -- fail open,
 * rather than guess).
 */
static int64
aprep_host_memory_bytes(void)
{
#ifdef WIN32
	MEMORYSTATUSEX status;

	status.dwLength = sizeof(status);
	if (GlobalMemoryStatusEx(&status))
		return (int64) status.ullTotalPhys;
	return -1;
#elif defined(_SC_PHYS_PAGES) && defined(_SC_PAGESIZE)
	long		pages = sysconf(_SC_PHYS_PAGES);
	long		page_size = sysconf(_SC_PAGESIZE);

	if (pages > 0 && page_size > 0)
		return (int64) pages * (int64) page_size;
	return -1;
#else
	return -1;
#endif
}

#ifdef __linux__
/*
 * Memory limit of the control group (cgroup) this process runs in, if any.
 *
 * sysconf() reports the host's RAM, but a container or a systemd service with
 * MemoryMax= is killed by the kernel when it goes over its cgroup limit, which
 * can be far below the host's RAM.  Without a limit the files say "max" (or do
 * not exist), and none is reported, so an ordinary host is unaffected.
 */

/* Read one limit file: bytes, or -1 if missing, "max", or not a number. */
static int64
aprep_read_limit_file(const char *path)
{
	FILE	   *f = fopen(path, "r");
	char		buf[64];
	int64		val = -1;

	if (f == NULL)
		return -1;
	if (fgets(buf, sizeof(buf), f) != NULL)
	{
		char	   *end;

		errno = 0;
		val = strtoll(buf, &end, 10);
		if (errno != 0 || end == buf || val <= 0)
			val = -1;
	}
	fclose(f);
	return val;
}

/*
 * Smallest limit on the path from the process's own cgroup up to the root:
 * a limit set on a parent (a systemd slice, say) applies to its children.
 * The root's file is always tried last, which is also where a container's
 * own cgroup appears when it cannot see the host's hierarchy.
 */
static int64
aprep_cgroup_walk(const char *root, const char *subpath, const char *leaf)
{
	char		dir[MAXPGPATH];
	int64		best = -1;
	int			depth;

	strlcpy(dir, subpath, sizeof(dir));
	for (depth = 0; depth < 64; depth++)
	{
		char		file[MAXPGPATH + 128];
		char	   *slash;
		int64		v;

		snprintf(file, sizeof(file), "%s%s/%s", root, dir, leaf);
		v = aprep_read_limit_file(file);
		if (v > 0 && (best < 0 || v < best))
			best = v;

		slash = strrchr(dir, '/');
		if (slash == NULL)
			break;
		*slash = '\0';			/* "/a/b" -> "/a" -> "" (the root) */
	}
	return best;
}

/* The limit for this process: cgroup v2 and/or v1, whichever is present. */
static int64
aprep_cgroup_memory_limit(void)
{
	FILE	   *f = fopen("/proc/self/cgroup", "r");
	char		line[MAXPGPATH + 128];
	int64		best = -1;

	if (f == NULL)
		return -1;

	/* lines look like "0::/path" (v2) or "4:memory:/path" (v1) */
	while (fgets(line, sizeof(line), f) != NULL)
	{
		char	   *c1 = strchr(line, ':');
		char	   *c2;
		char	   *path;
		int64		v = -1;

		if (c1 == NULL)
			continue;
		c2 = strchr(c1 + 1, ':');
		if (c2 == NULL)
			continue;
		*c2 = '\0';
		path = c2 + 1;
		path[strcspn(path, "\n")] = '\0';
		if (path[0] != '\0' && path[strlen(path) - 1] == '/')
			path[strlen(path) - 1] = '\0';	/* "/" is the root: "" */

		if (c1[1] == '\0')
			v = aprep_cgroup_walk("/sys/fs/cgroup", path, "memory.max");
		else
		{
			char	   *save;
			char	   *tok;

			for (tok = strtok_r(c1 + 1, ",", &save); tok != NULL;
				 tok = strtok_r(NULL, ",", &save))
			{
				if (strcmp(tok, "memory") == 0)
				{
					v = aprep_cgroup_walk("/sys/fs/cgroup/memory", path,
										  "memory.limit_in_bytes");
					break;
				}
			}
		}
		if (v > 0 && (best < 0 || v < best))
			best = v;
	}
	fclose(f);
	return best;
}
#endif							/* __linux__ */

/*
 * Memory this server can use, in bytes: the host's RAM, or the cgroup memory
 * limit when that is lower.  -1 if neither is known.  Computed once and kept:
 * the postmaster does it at startup (see AutoprepareCapLimit), so backends
 * inherit the answer and read no files.
 */
static bool aprep_sysmem_known = false;
static int64 aprep_sysmem_bytes = -1;
static bool aprep_sysmem_from_cgroup = false;

static int64
aprep_total_system_memory_bytes(void)
{
	if (!aprep_sysmem_known)
	{
		int64		host = aprep_host_memory_bytes();

#ifdef __linux__
		int64		cg = aprep_cgroup_memory_limit();

		if (cg > 0 && (host <= 0 || cg < host))
		{
			host = cg;
			aprep_sysmem_from_cgroup = true;
		}
#endif
		aprep_sysmem_bytes = host;
		aprep_sysmem_known = true;
	}
	return aprep_sysmem_bytes;
}

/*
 * aprep_safe_limit
 *		The largest per-backend limit whose worst case (every one of
 *		max_connections backends filling its table with
 *		APREP_ASSUMED_BYTES_PER_SHAPE-sized plans) stays within
 *		APREP_MEM_SAFETY_FRACTION of the RAM left after shared_buffers.
 *		Returns INT_MAX if system memory cannot be determined (fail open).
 *		Also reports the figures used, for the error message.
 */
static int
aprep_safe_limit(int64 *total_ram_out, double *sb_bytes_out)
{
	int64		total_ram = aprep_total_system_memory_bytes();
	double		shared_buffers_bytes = (double) NBuffers * BLCKSZ;
	double		usable_bytes;
	int			safe_limit;

	if (total_ram_out)
		*total_ram_out = total_ram;
	if (sb_bytes_out)
		*sb_bytes_out = shared_buffers_bytes;

	if (total_ram <= 0)
		return INT_MAX;

	usable_bytes = ((double) total_ram - shared_buffers_bytes) *
		APREP_MEM_SAFETY_FRACTION;
	if (usable_bytes < 0)
		usable_bytes = 0;

	safe_limit = (int) Min(usable_bytes /
						   ((double) Max(MaxConnections, 1) *
							APREP_ASSUMED_BYTES_PER_SHAPE),
						   (double) INT_MAX);
	return Max(safe_limit, 1);
}

/*
 * aprep_effective_limit
 *		The limit actually enforced: dbblue_autoprepare_limit, clamped to the
 *		safe ceiling.  The check hook below cannot reject the compiled-in
 *		default (that would be FATAL at startup), so the clamp is what makes
 *		the safety net apply to the default and to values from before the
 *		ceiling was known.  The ceiling depends only on settings fixed at
 *		server start, so it is computed once per backend.
 */
static int
aprep_effective_limit(void)
{
	static int	ceiling = 0;

	if (ceiling == 0)
		ceiling = aprep_safe_limit(NULL, NULL);
	return Min(autoprepare_limit, ceiling);
}

/*
 * check_dbblue_autoprepare_limit
 *		Reject a limit above the safe ceiling.
 *
 * Only applied to values a user asked for in a session (SET, ALTER SYSTEM),
 * where max_connections and shared_buffers are final and the person gets an
 * immediate error with a hint.  It is not applied:
 *
 * - to the compiled-in boot_val: InitializeOneGUCOption() treats a check-hook
 *   failure there as FATAL, since there is no prior good value to fall back
 *   to -- see guc.c; the default is clamped at use instead, see
 *   aprep_effective_limit().
 *
 * - in the postmaster (!IsUnderPostmaster), that is while it reads
 *   postgresql.conf and the command line at startup, or reloads them.  An
 *   invalid value there is FATAL at startup ("configuration file contains
 *   errors"): a limit that was fine yesterday would stop the server from
 *   starting after max_connections or shared_buffers was raised, or the
 *   machine or its cgroup memory limit was made smaller.  The settings are
 *   also applied in file order, so max_connections and shared_buffers may
 *   still have their defaults when this runs and the ceiling would be wrong.
 *   The value is accepted instead, aprep_effective_limit() clamps it when
 *   plans are cached, and AutoprepareCapLimit() logs the limit in force
 *   once shared memory is sized and the figures are final.
 */
bool
check_dbblue_autoprepare_limit(int *newval, void **extra, GucSource source)
{
	int64		total_ram;
	double		shared_buffers_bytes;
	int			safe_limit;

	if (source <= PGC_S_DEFAULT)
		return true;			/* never reject our own compiled-in default */
	if (!IsUnderPostmaster)
	{
		/*
		 * The postmaster reading its config.  Before startup has computed the
		 * ceiling the settings it depends on may not be applied yet, so accept
		 * the value as is; AutoprepareCapLimit() caps it afterwards.
		 * Once the ceiling is known (a reload), apply it here so the setting
		 * keeps showing the value in use.
		 */
		if (autoprepare_limit_ceiling > 0)
			*newval = Min(*newval, autoprepare_limit_ceiling);
		return true;
	}

	safe_limit = aprep_safe_limit(&total_ram, &shared_buffers_bytes);
	if (total_ram <= 0)
		return true;			/* can't tell on this platform: don't guess */

	if (*newval > safe_limit)
	{
		GUC_check_errmsg("\"dbblue_autoprepare_limit\" (%d) exceeds the estimated safe ceiling (%d) for this server",
						  *newval, safe_limit);
		GUC_check_errdetail("Worst case, each of the %d possible connections (\"max_connections\") could cache this many query shapes at roughly %dkB each, which would leave too little of the %.1fGB of memory beyond shared_buffers (%dMB) for everything else running on this machine.",
							 MaxConnections,
							 APREP_ASSUMED_BYTES_PER_SHAPE / 1024,
							 Max(total_ram - shared_buffers_bytes, 0) / (1024.0 * 1024 * 1024),
							 (int) (shared_buffers_bytes / (1024 * 1024)));
		GUC_check_errhint("Lower \"dbblue_autoprepare_limit\" to %d or less, or reduce \"max_connections\".",
						   safe_limit);
		return false;
	}
	return true;
}

/*
 * AutoprepareCapLimit
 *		Lower dbblue_autoprepare_limit to the safe ceiling when it is above it,
 *		so that SHOW displays the limit in use, and log it once, at postmaster
 *		startup (when autoprepare is enabled).
 *
 * aprep_effective_limit() clamps the limit to the ceiling without a word,
 * because the check hook cannot reject the compiled-in default and does not
 * run while the postmaster reads its config.  Left alone, SHOW
 * dbblue_autoprepare_limit would read higher than what is used.  The ceiling
 * depends only on settings fixed at server start (RAM, shared_buffers,
 * max_connections), so it is computed once here, after shared memory is
 * sized, and remembered for the check hook, which applies it on a reload.
 * Backends inherit the lowered setting.  A session may still SET it lower
 * than the ceiling.  The cap is logged at LOG level only when autoprepare is
 * enabled, otherwise at DEBUG1.  When system memory cannot be determined
 * nothing is changed or logged.
 */
void
AutoprepareCapLimit(void)
{
	int64		total_ram;
	double		shared_buffers_bytes;
	int			safe_limit;
	char		buf[32];

	safe_limit = aprep_safe_limit(&total_ram, &shared_buffers_bytes);

	if (total_ram <= 0)
		return;
	autoprepare_limit_ceiling = safe_limit;

	if (autoprepare_limit <= safe_limit)
		return;

	/*
	 * Only worth a LOG line when autoprepare is on.  With it off the cap is
	 * still applied, so SHOW is right if it is turned on later, but a line at
	 * every startup of a server that does not use the feature is noise.
	 */
	ereport(autoprepare_enabled ? LOG : DEBUG1,
			(errmsg("\"dbblue_autoprepare_limit\" (%d) is capped to %d cached shapes per backend on this server",
					autoprepare_limit, safe_limit),
			 errdetail("The cap is 10%% of the %s beyond shared_buffers (%.1fGB), divided by \"max_connections\" (%d) times an assumed %dkB per cached shape.",
					   aprep_sysmem_from_cgroup ? "memory (the cgroup memory limit of this server)" : "RAM",
					   Max(total_ram - shared_buffers_bytes, 0) / (1024.0 * 1024 * 1024),
					   MaxConnections,
					   APREP_ASSUMED_BYTES_PER_SHAPE / 1024),
			 errhint("Reduce \"max_connections\" to raise the cap, or set \"dbblue_autoprepare_limit\" to %d or less to silence this message.",
					 safe_limit)));

	/*
	 * Make the setting itself show the limit in use, as shared_memory_size and
	 * num_os_semaphores show what they computed.  Written with the lowest
	 * source that takes effect, so a later reload can still change it: first
	 * as if from postgresql.conf, and if the value came from the command line
	 * (a higher source, which would ignore that) as if from there.  The
	 * original value stays in postgresql.conf and is in the log line above.
	 */
	{
		static const GucSource sources[] = {PGC_S_FILE, PGC_S_ARGV};

		snprintf(buf, sizeof(buf), "%d", safe_limit);

		for (int i = 0; i < lengthof(sources) && autoprepare_limit > safe_limit; i++)
			SetConfigOption("dbblue_autoprepare_limit", buf,
							PGC_POSTMASTER, sources[i]);
	}
}

/* ----------------------------------------------------------------
 *		introspection
 *
 * The shape table is process-local, so reporting another backend's table
 * works by request and reply:
 *
 *	- The requester creates a DSM segment holding a shm_mq, makes itself the
 *	  receiver, posts the segment handle into the target's AprepReportSlot
 *	  (one per ProcNumber, in shared memory) and signals the target with
 *	  PROCSIG_AUTOPREPARE_REPORT.
 *	- At its next CHECK_FOR_INTERRUPTS() -- which idle backends reach too --
 *	  the target takes the handle, attaches as sender, and streams a summary
 *	  message, one message per shape (unless only the summary was asked for)
 *	  and an end marker.
 *
 * The requesting backend's own table goes through the same emit code
 * without the queue.  A backend waiting for a reply defers any request made
 * to it meanwhile, so two backends asking each other cannot deadlock (both
 * time out instead).  To keep concurrent all-backends requests from stalling
 * on each other that way, such a request skips backends that are themselves
 * waiting on a reply -- those are monitoring sessions, not application ones.
 * ---------------------------------------------------------------- */

/* Give up on a target that makes no progress for this long. */
#define APREP_REPORT_TIMEOUT_MS		5000
#define APREP_REPORT_QUEUE_SIZE		65536

typedef struct AprepReportSlot
{
	slock_t		mutex;			/* protects the fields below */
	dsm_handle	handle;			/* DSM_HANDLE_INVALID: no request pending */
	int			target_pid;		/* backend the request is addressed to */
	int			requester_pid;	/* backend waiting for the reply */
	bool		want_shapes;	/* false: summary only */
	int			requesting_pid; /* owner of this slot while it waits on
								 * another backend's reply, else 0 */
} AprepReportSlot;

static AprepReportSlot *AprepReportSlots = NULL;	/* MaxBackends entries */

static bool AprepRequestInProgress = false;	/* waiting on another backend */
static bool AprepReportInProgress = false;	/* sending our own report */

/* report message kinds */
#define APREP_MSG_SUMMARY	'S'
#define APREP_MSG_SHAPE		'E'
#define APREP_MSG_END		'Z'

typedef struct AprepMsgSummary
{
	char		kind;
	bool		enabled;
	int32		limit;
	int32		fixed_cap;
	int64		entries;
	int64		promoted;
	int64		tracking;
	int64		declined;
	uint64		hits;
	uint64		fallbacks;
	uint64		promotions;
	uint64		declines;
	uint64		rejected_full;
	uint64		tracking_evictions;
	uint64		fixed_evictions;
	uint64		cached_bytes;	/* memory held by all cached plans */
	uint64		memory_evictions;	/* entries dropped for the memory budget */
	uint64		stale_dropped;	/* entries dropped: their table changed */
	uint64		useless_demotions;	/* given up: reuse saved no planning */
} AprepMsgSummary;

typedef struct AprepMsgShape
{
	char		kind;
	char		state;			/* 'p'romoted, 't'racking, 'd'eclined */
	int32		num_params;
	uint32		seen_count;
	int64		queryid;
	double		plan_ms;		/* < 0: unknown */
	double		avg_plan_before_ms;	/* < 0: no normal planning timed */
	double		avg_plan_after_ms;	/* < 0: no reuse timed */
	int64		num_custom_plans;	/* -1: not promoted */
	int64		num_generic_plans;	/* -1: not promoted */
	double		generic_cost;	/* plancache's own field; < 0: not known/not promoted */
	double		avg_custom_cost;	/* total_custom_cost / num_custom_plans; < 0: none yet */
	double		score;			/* NaN: not applicable (tracking) -- unlike the
								 * other fields above, this one can legitimately
								 * be negative (a mature entry saving nothing),
								 * so -1 cannot be used as its sentinel */
	int64		plan_bytes;		/* memory held by the cached plan; -1: not promoted */
	int32		query_len;		/* -1: no text; else text follows */
} AprepMsgShape;

/* Where a report goes: into a shm_mq, or straight to a consumer. */
typedef bool (*AprepEmitFn) (void *arg, const void *data, Size len);

/* Receiving side: turns report messages into result rows. */
typedef struct AprepConsumer
{
	ReturnSetInfo *rsinfo;
	bool		want_shapes;	/* shape rows, else one stats row */
	int			pid;			/* backend currently being reported */
	bool		got_end;
} AprepConsumer;

typedef enum AprepRequestResult
{
	APREP_REQ_OK,
	APREP_REQ_GONE,				/* target exited before it was signalled */
	APREP_REQ_NO_REPLY,			/* timed out, or reply was cut short */
	APREP_REQ_SKIPPED,			/* target began waiting on a reply itself */
} AprepRequestResult;


static void
AutoprepareShmemRequest(void *arg)
{
	ShmemRequestStruct(.name = "Autoprepare report slots",
					   .size = mul_size(MaxBackends, sizeof(AprepReportSlot)),
					   .ptr = (void **) &AprepReportSlots,
		);
}

static void
AutoprepareShmemInit(void *arg)
{
	for (int i = 0; i < MaxBackends; i++)
	{
		AprepReportSlot *slot = &AprepReportSlots[i];

		SpinLockInit(&slot->mutex);
		slot->handle = DSM_HANDLE_INVALID;
		slot->target_pid = 0;
		slot->requester_pid = 0;
		slot->want_shapes = false;
		slot->requesting_pid = 0;
	}
}

/*
 * Advertise in our own slot that we are waiting on another backend, so that
 * an all-backends request skips us instead of waiting out our deferral.
 */
static void
aprep_set_requesting(bool on)
{
	AprepReportSlot *slot;

	if (MyProcNumber < 0 || MyProcNumber >= MaxBackends)
		return;
	slot = &AprepReportSlots[MyProcNumber];
	SpinLockAcquire(&slot->mutex);
	slot->requesting_pid = on ? MyProcPid : 0;
	SpinLockRelease(&slot->mutex);
}

/* Is backend pid (at procno) currently waiting on another backend's reply? */
static bool
aprep_is_requesting(int pid, ProcNumber procno)
{
	AprepReportSlot *slot = &AprepReportSlots[procno];
	bool		requesting;

	SpinLockAcquire(&slot->mutex);
	requesting = (slot->requesting_pid == pid);
	SpinLockRelease(&slot->mutex);
	return requesting;
}

const ShmemCallbacks AutoprepareShmemCallbacks = {
	.request_fn = AutoprepareShmemRequest,
	.init_fn = AutoprepareShmemInit,
};

static char
aprep_entry_state_code(AutoprepareEntry *entry)
{
	if (entry->promoted)
		return 'p';
	if (entry->declined)
		return 'd';
	return 't';
}

static const char *
aprep_state_name(char code)
{
	switch (code)
	{
		case 'p':
			return "promoted";
		case 'd':
			return "declined";
		default:
			return "tracking";
	}
}

static void
aprep_fill_summary(AprepMsgSummary *s)
{
	HASH_SEQ_STATUS seq;
	AutoprepareEntry *entry;

	memset(s, 0, sizeof(*s));
	s->kind = APREP_MSG_SUMMARY;
	s->enabled = autoprepare_enabled;
	s->limit = aprep_effective_limit();
	s->fixed_cap = aprep_fixed_cap();
	s->hits = aprep_hits;
	s->fallbacks = aprep_fallbacks;
	s->promotions = aprep_promotions;
	s->declines = aprep_declines;
	s->rejected_full = aprep_rejected_full;
	s->tracking_evictions = aprep_tracking_evictions;
	s->fixed_evictions = aprep_fixed_evictions;
	s->cached_bytes = aprep_total_bytes;
	s->memory_evictions = aprep_memory_evictions;
	s->stale_dropped = aprep_stale_dropped;
	s->useless_demotions = aprep_useless_demotions;

	if (autoprepare_table == NULL)
		return;

	s->entries = hash_get_num_entries(autoprepare_table);
	hash_seq_init(&seq, autoprepare_table);
	while ((entry = (AutoprepareEntry *) hash_seq_search(&seq)) != NULL)
	{
		switch (aprep_entry_state_code(entry))
		{
			case 'p':
				s->promoted++;
				break;
			case 'd':
				s->declined++;
				break;
			default:
				s->tracking++;
				break;
		}
	}
}

/*
 * Produce this backend's report through emit(): the summary, then (if
 * want_shapes) one message per shape, then the end marker.  Stops early if
 * emit() returns false, i.e. the receiver went away.
 */
static void
aprep_emit_report(bool want_shapes, AprepEmitFn emit, void *arg)
{
	AprepMsgSummary summary;
	char		end = APREP_MSG_END;

	aprep_fill_summary(&summary);
	if (!emit(arg, &summary, sizeof(summary)))
		return;

	if (want_shapes && autoprepare_table != NULL)
	{
		HASH_SEQ_STATUS seq;
		AutoprepareEntry *entry;
		StringInfoData buf;

		initStringInfo(&buf);
		hash_seq_init(&seq, autoprepare_table);
		while ((entry = (AutoprepareEntry *) hash_seq_search(&seq)) != NULL)
		{
			AprepMsgShape hdr;
			const char *qs = NULL;

			if (entry->plansource != NULL)
				qs = entry->plansource->query_string;

			memset(&hdr, 0, sizeof(hdr));
			hdr.kind = APREP_MSG_SHAPE;
			hdr.state = aprep_entry_state_code(entry);
			hdr.num_params = entry->num_params;
			hdr.seen_count = entry->seen_count;
			hdr.queryid = (int64) entry->fingerprint;
			hdr.plan_ms = (entry->plan_ms > 0) ? entry->plan_ms : -1;
			hdr.avg_plan_before_ms = (entry->normal_plans > 0) ?
				entry->normal_plan_total_ms / entry->normal_plans : -1;
			hdr.avg_plan_after_ms = (entry->reuse_plans > 0) ?
				entry->reuse_plan_total_ms / entry->reuse_plans : -1;
			if (entry->plansource != NULL)
			{
				CachedPlanSource *ps = entry->plansource;

				hdr.num_custom_plans = ps->num_custom_plans;
				hdr.num_generic_plans = ps->num_generic_plans;
				hdr.generic_cost = ps->generic_cost;	/* -1 if not yet built */
				hdr.avg_custom_cost = (ps->num_custom_plans > 0) ?
					ps->total_custom_cost / ps->num_custom_plans : -1;
			}
			else
			{
				hdr.num_custom_plans = -1;
				hdr.num_generic_plans = -1;
				hdr.generic_cost = -1;
				hdr.avg_custom_cost = -1;
			}
			hdr.score = (entry->promoted || entry->declined) ?
				aprep_entry_score(entry) : NAN;
			hdr.plan_bytes = entry->promoted ? (int64) entry->bytes : -1;
			hdr.query_len = (qs != NULL) ? (int32) strlen(qs) : -1;

			resetStringInfo(&buf);
			appendBinaryStringInfo(&buf, &hdr, sizeof(hdr));
			if (qs != NULL)
				appendBinaryStringInfo(&buf, qs, hdr.query_len);

			if (!emit(arg, buf.data, buf.len))
			{
				hash_seq_term(&seq);
				pfree(buf.data);
				return;
			}
		}
		pfree(buf.data);
	}

	(void) emit(arg, &end, sizeof(end));
}

/* AprepEmitFn for the target side: send over the requester's shm_mq. */
static bool
aprep_emit_mq(void *arg, const void *data, Size len)
{
	shm_mq_handle *mqh = (shm_mq_handle *) arg;
	bool		is_end = (*(const char *) data == APREP_MSG_END);

	return shm_mq_send(mqh, len, data, false, is_end) == SHM_MQ_SUCCESS;
}

/*
 * AprepEmitFn for the receiving side: add a result row.  Returns false on a
 * malformed message.
 */
static bool
aprep_consume(void *arg, const void *data, Size len)
{
	AprepConsumer *c = (AprepConsumer *) arg;

	if (len < 1)
		return false;

	switch (*(const char *) data)
	{
		case APREP_MSG_SUMMARY:
			{
				AprepMsgSummary s;
				Datum		values[18];
				bool		nulls[18] = {0};

				if (len != sizeof(s))
					return false;
				if (c->want_shapes)
					return true;
				memcpy(&s, data, sizeof(s));

				values[0] = Int32GetDatum(c->pid);
				values[1] = BoolGetDatum(s.enabled);
				values[2] = Int64GetDatum(s.entries);
				values[3] = Int32GetDatum(s.limit);
				values[4] = Int32GetDatum(s.fixed_cap);
				values[5] = Int64GetDatum(s.promoted);
				values[6] = Int64GetDatum(s.tracking);
				values[7] = Int64GetDatum(s.declined);
				values[8] = Int64GetDatum((int64) s.hits);
				values[9] = Int64GetDatum((int64) s.fallbacks);
				values[10] = Int64GetDatum((int64) s.promotions);
				values[11] = Int64GetDatum((int64) s.declines);
				values[12] = Int64GetDatum((int64) s.rejected_full);
				values[13] = Int64GetDatum((int64) s.tracking_evictions);
				values[14] = Int64GetDatum((int64) s.fixed_evictions);
				values[15] = Int64GetDatum((int64) s.cached_bytes);
				values[16] = Int64GetDatum((int64) s.memory_evictions);
				values[17] = Int64GetDatum((int64) s.stale_dropped);
				tuplestore_putvalues(c->rsinfo->setResult, c->rsinfo->setDesc,
									 values, nulls);
				return true;
			}

		case APREP_MSG_SHAPE:
			{
				AprepMsgShape h;
				Datum		values[15];
				bool		nulls[15] = {0};

				if (len < sizeof(h))
					return false;
				memcpy(&h, data, sizeof(h));
				if (h.query_len >= 0 ? len != sizeof(h) + h.query_len
					: len != sizeof(h))
					return false;
				if (!c->want_shapes)
					return true;

				values[0] = Int32GetDatum(c->pid);
				values[1] = Int64GetDatum(h.queryid);
				values[2] = CStringGetTextDatum(aprep_state_name(h.state));
				values[3] = Int64GetDatum((int64) h.seen_count);
				values[4] = Int32GetDatum(h.num_params);
				if (h.plan_ms >= 0)
					values[5] = Float8GetDatum(h.plan_ms);
				else
					nulls[5] = true;
				if (h.avg_plan_before_ms >= 0)
					values[6] = Float8GetDatum(h.avg_plan_before_ms);
				else
					nulls[6] = true;
				if (h.avg_plan_after_ms >= 0)
					values[7] = Float8GetDatum(h.avg_plan_after_ms);
				else
					nulls[7] = true;
				if (h.num_custom_plans >= 0)
					values[8] = Int64GetDatum(h.num_custom_plans);
				else
					nulls[8] = true;
				if (h.num_generic_plans >= 0)
					values[9] = Int64GetDatum(h.num_generic_plans);
				else
					nulls[9] = true;
				if (h.generic_cost >= 0)
					values[10] = Float8GetDatum(h.generic_cost);
				else
					nulls[10] = true;
				if (h.avg_custom_cost >= 0)
					values[11] = Float8GetDatum(h.avg_custom_cost);
				else
					nulls[11] = true;
				if (!isnan(h.score))
					values[12] = Float8GetDatum(h.score);
				else
					nulls[12] = true;
				if (h.query_len >= 0)
					values[13] = PointerGetDatum(cstring_to_text_with_len((const char *) data + sizeof(h),
																		  h.query_len));
				else
					nulls[13] = true;
				if (h.plan_bytes >= 0)
					values[14] = Int64GetDatum(h.plan_bytes);
				else
					nulls[14] = true;
				tuplestore_putvalues(c->rsinfo->setResult, c->rsinfo->setDesc,
									 values, nulls);
				return true;
			}

		case APREP_MSG_END:
			c->got_end = true;
			return true;

		default:
			return false;
	}
}

/*
 * Ask backend pid (with ProcNumber procno) for its report and feed the reply
 * to the consumer.  skip_requesters: give up as soon as the target is seen
 * waiting on a reply itself, since it would only answer after that wait.
 */
static AprepRequestResult
aprep_request_report(int pid, ProcNumber procno, AprepConsumer *consumer,
					 bool skip_requesters)
{
	AprepReportSlot *slot = &AprepReportSlots[procno];
	dsm_segment *seg;
	shm_mq	   *mq;
	shm_mq_handle *mqh;
	dsm_handle	handle;
	AprepRequestResult result = APREP_REQ_NO_REPLY;

	seg = dsm_create(APREP_REPORT_QUEUE_SIZE, 0);
	handle = dsm_segment_handle(seg);
	mq = shm_mq_create(dsm_segment_address(seg), APREP_REPORT_QUEUE_SIZE);
	shm_mq_set_receiver(mq, MyProc);
	mqh = shm_mq_attach(mq, seg, NULL);

	AprepRequestInProgress = true;
	aprep_set_requesting(true);
	PG_TRY();
	{
		TimestampTz last_progress = GetCurrentTimestamp();
		bool		posted = false;

		/* Post the request, waiting while another requester holds the slot. */
		for (;;)
		{
			dsm_handle	busy_handle;
			int			busy_requester;

			SpinLockAcquire(&slot->mutex);
			busy_handle = slot->handle;
			busy_requester = slot->requester_pid;
			if (busy_handle == DSM_HANDLE_INVALID)
			{
				slot->handle = handle;
				slot->target_pid = pid;
				slot->requester_pid = MyProcPid;
				slot->want_shapes = consumer->want_shapes;
				posted = true;
			}
			SpinLockRelease(&slot->mutex);

			if (posted)
				break;

			/* A requester that died mid-request leaves its request behind. */
			if (BackendPidGetProc(busy_requester) == NULL)
			{
				SpinLockAcquire(&slot->mutex);
				if (slot->handle == busy_handle)
					slot->handle = DSM_HANDLE_INVALID;
				SpinLockRelease(&slot->mutex);
				elog(DEBUG1, "autoprepare: discarded stale report request to PID %d left by exited PID %d",
					 pid, busy_requester);
				continue;
			}

			if (TimestampDifferenceExceeds(last_progress, GetCurrentTimestamp(),
										   APREP_REPORT_TIMEOUT_MS))
				break;
			(void) WaitLatch(MyLatch,
							 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 10, WAIT_EVENT_MESSAGE_QUEUE_RECEIVE);
			ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
		}

		if (posted &&
			SendProcSignal(pid, PROCSIG_AUTOPREPARE_REPORT, procno) < 0)
		{
			result = APREP_REQ_GONE;
			posted = false;
		}

		/* Collect the reply. */
		last_progress = GetCurrentTimestamp();
		while (posted)
		{
			Size		nbytes;
			void	   *data;
			shm_mq_result res;

			res = shm_mq_receive(mqh, &nbytes, &data, true);
			if (res == SHM_MQ_SUCCESS)
			{
				if (!aprep_consume(consumer, data, nbytes))
					break;		/* malformed */
				if (consumer->got_end)
				{
					result = APREP_REQ_OK;
					break;
				}
				last_progress = GetCurrentTimestamp();
				continue;
			}
			if (res == SHM_MQ_DETACHED)
				break;			/* sender went away before the end marker */

			/* SHM_MQ_WOULD_BLOCK */
			if (skip_requesters && aprep_is_requesting(pid, procno))
			{
				result = APREP_REQ_SKIPPED;
				break;
			}

			/*
			 * A target that exits after being signalled never attaches, so
			 * no detach will tell us; notice it gone instead of timing out.
			 */
			if (shm_mq_get_sender(mq) == NULL && BackendPidGetProc(pid) == NULL)
			{
				result = APREP_REQ_GONE;
				break;
			}
			if (TimestampDifferenceExceeds(last_progress, GetCurrentTimestamp(),
										   APREP_REPORT_TIMEOUT_MS))
				break;
			(void) WaitLatch(MyLatch,
							 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 100, WAIT_EVENT_MESSAGE_QUEUE_RECEIVE);
			ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
		}
	}
	PG_FINALLY();
	{
		AprepRequestInProgress = false;
		aprep_set_requesting(false);

		/* Withdraw the request if the target never picked it up. */
		SpinLockAcquire(&slot->mutex);
		if (slot->handle == handle)
			slot->handle = DSM_HANDLE_INVALID;
		SpinLockRelease(&slot->mutex);

		/* Serve a request made to us while we were waiting. */
		if (AutoprepareReportPending)
			InterruptPending = true;
	}
	PG_END_TRY();

	shm_mq_detach(mqh);
	dsm_detach(seg);
	return result;
}

/*
 * Add backend pid's rows to the consumer's result.  explicit_pid: the caller
 * named this pid, so report a pid that is not a backend.
 */
static void
aprep_report_backend(int pid, AprepConsumer *consumer, bool explicit_pid)
{
	PGPROC	   *proc;
	ProcNumber	procno = INVALID_PROC_NUMBER;
	AprepRequestResult res;

	consumer->pid = pid;
	consumer->got_end = false;

	if (pid == MyProcPid)
	{
		aprep_emit_report(consumer->want_shapes, aprep_consume, consumer);
		return;
	}

	proc = BackendPidGetProc(pid);
	if (proc != NULL)
		procno = GetNumberFromPGProc(proc);
	if (proc == NULL || procno < 0 || procno >= MaxBackends)
		res = APREP_REQ_GONE;
	else if (!explicit_pid && aprep_is_requesting(pid, procno))
	{
		/*
		 * Another monitoring session, itself waiting on a report: it would
		 * only answer after its own wait, so skip it rather than stall.
		 */
		return;
	}
	else
		res = aprep_request_report(pid, procno, consumer, !explicit_pid);

	if (res == APREP_REQ_GONE && explicit_pid)
		ereport(WARNING,
				(errmsg("PID %d is not a PostgreSQL backend process", pid)));
	else if (res == APREP_REQ_NO_REPLY)
		ereport(WARNING,
				(errmsg("backend with PID %d did not answer the autoprepare report request",
						pid),
				 errdetail("Its rows are missing or incomplete.  A backend answers at its next interrupt check; one that is itself waiting on another backend's report answers after that.")));
}

/* Shared body of dbblue_autoprepare_shapes() and dbblue_autoprepare_stats(). */
static void
aprep_report_srf(FunctionCallInfo fcinfo, bool want_shapes)
{
	AprepConsumer consumer;
	int			nbackends;

	InitMaterializedSRF(fcinfo, 0);
	consumer.rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	consumer.want_shapes = want_shapes;

	if (!PG_ARGISNULL(0))
	{
		aprep_report_backend(PG_GETARG_INT32(0), &consumer, true);
		return;
	}

	/* No pid given: every client backend, ourselves included. */
	nbackends = pgstat_fetch_stat_numbackends();
	for (int i = 1; i <= nbackends; i++)
	{
		LocalPgBackendStatus *local = pgstat_get_local_beentry_by_index(i);

		if (local == NULL ||
			local->backendStatus.st_backendType != B_BACKEND ||
			local->backendStatus.st_procpid <= 0)
			continue;
		aprep_report_backend(local->backendStatus.st_procpid, &consumer, false);
	}
}

/*
 * dbblue_autoprepare_shapes([target_pid])
 *		One row per shape in the autoprepare table of target_pid, or of every
 *		client backend when target_pid is NULL.
 *
 * queryid matches pg_stat_statements.queryid.  query is the text of the
 * statement that promoted the shape, or NULL if it has no cached plan.
 */
Datum
dbblue_autoprepare_shapes(PG_FUNCTION_ARGS)
{
	aprep_report_srf(fcinfo, true);
	return (Datum) 0;
}

/*
 * dbblue_autoprepare_stats([target_pid])
 *		One summary row for target_pid, or for every client backend when
 *		target_pid is NULL: table size against the limit, per-state counts
 *		and lifetime counters.
 */
Datum
dbblue_autoprepare_stats(PG_FUNCTION_ARGS)
{
	aprep_report_srf(fcinfo, false);
	return (Datum) 0;
}

/*
 * HandleAutoprepareReportInterrupt
 *		Signal-handler side of a report request: just set the flag.
 */
void
HandleAutoprepareReportInterrupt(void)
{
	InterruptPending = true;
	AutoprepareReportPending = true;
	/* latch will be set by procsignal_sigusr1_handler */
}

/*
 * ProcessAutoprepareReportInterrupt
 *		Answer a pending report request, called from ProcessInterrupts().
 */
void
ProcessAutoprepareReportInterrupt(void)
{
	AprepReportSlot *slot;
	dsm_handle	handle = DSM_HANDLE_INVALID;
	bool		want_shapes = false;
	MemoryContext report_cxt;
	MemoryContext oldcxt;

	/*
	 * While we are ourselves waiting on another backend, or already sending a
	 * report, leave the flag set; the request is served once that finishes.
	 */
	if (AprepRequestInProgress || AprepReportInProgress)
		return;
	AutoprepareReportPending = false;

	if (AprepReportSlots == NULL || MyProcNumber < 0 ||
		MyProcNumber >= MaxBackends)
		return;

	slot = &AprepReportSlots[MyProcNumber];
	SpinLockAcquire(&slot->mutex);
	if (slot->handle != DSM_HANDLE_INVALID && slot->target_pid == MyProcPid)
	{
		handle = slot->handle;
		want_shapes = slot->want_shapes;
		slot->handle = DSM_HANDLE_INVALID;
	}
	SpinLockRelease(&slot->mutex);

	if (handle == DSM_HANDLE_INVALID)
		return;

	AprepReportInProgress = true;
	report_cxt = AllocSetContextCreate(TopMemoryContext,
									   "Autoprepare report",
									   ALLOCSET_SMALL_SIZES);
	oldcxt = MemoryContextSwitchTo(report_cxt);
	PG_TRY();
	{
		/* NULL if the requester already gave up and destroyed the segment */
		dsm_segment *seg = dsm_attach(handle);

		if (seg != NULL)
		{
			shm_mq	   *mq = (shm_mq *) dsm_segment_address(seg);
			shm_mq_handle *mqh;

			shm_mq_set_sender(mq, MyProc);
			mqh = shm_mq_attach(mq, seg, NULL);
			aprep_emit_report(want_shapes, aprep_emit_mq, mqh);
			shm_mq_detach(mqh);
			dsm_detach(seg);
		}
	}
	PG_FINALLY();
	{
		MemoryContextSwitchTo(oldcxt);
		MemoryContextDelete(report_cxt);
		AprepReportInProgress = false;
		if (AutoprepareReportPending)
			InterruptPending = true;
	}
	PG_END_TRY();
}

/*
 * dbblue_log_autoprepare_shapes
 *		Signal a backend to write its autoprepare table to the server log.
 *
 * Modeled on pg_log_backend_memory_contexts(): superuser-only by default
 * (the dump can be long), and the target does the work at its next
 * CHECK_FOR_INTERRUPTS().  Only regular backends run queries, so auxiliary
 * processes are not accepted.
 */
Datum
dbblue_log_autoprepare_shapes(PG_FUNCTION_ARGS)
{
	int			pid = PG_GETARG_INT32(0);
	PGPROC	   *proc;

	proc = BackendPidGetProc(pid);
	if (proc == NULL)
	{
		/* just a warning, so a loop over pg_stat_activity won't abort */
		ereport(WARNING,
				(errmsg("PID %d is not a PostgreSQL backend process", pid)));
		PG_RETURN_BOOL(false);
	}

	if (SendProcSignal(pid, PROCSIG_LOG_AUTOPREPARE_SHAPES,
					   GetNumberFromPGProc(proc)) < 0)
	{
		ereport(WARNING,
				(errmsg("could not send signal to process %d: %m", pid)));
		PG_RETURN_BOOL(false);
	}

	PG_RETURN_BOOL(true);
}

/*
 * Ask backend pid to clear its autoprepare table.  Returns true if the
 * request was delivered.  explicit_pid: the caller named this pid, so warn
 * when it is not a backend.
 */
static bool
aprep_request_reset(int pid, bool explicit_pid)
{
	PGPROC	   *proc;

	/*
	 * Our own table is not cleared here either: the statement calling us may
	 * itself be running one of its cached plans.
	 */
	if (pid == MyProcPid)
	{
		AutoprepareResetPending = true;
		return true;
	}

	proc = BackendPidGetProc(pid);
	if (proc == NULL)
	{
		if (explicit_pid)
			ereport(WARNING,
					(errmsg("PID %d is not a PostgreSQL backend process", pid)));
		return false;
	}

	if (SendProcSignal(pid, PROCSIG_AUTOPREPARE_RESET,
					   GetNumberFromPGProc(proc)) < 0)
	{
		if (explicit_pid)
			ereport(WARNING,
					(errmsg("could not send signal to process %d: %m", pid)));
		return false;
	}
	return true;
}

/*
 * dbblue_autoprepare_reset([target_pid])
 *		Clear the autoprepare table of target_pid, or of every client backend
 *		when target_pid is NULL.  Returns the number of backends asked.
 *
 * Each backend clears its table at the start of its next query (see
 * AutoprepareConsult()), so an idle backend keeps showing its entries until
 * it runs one.  Lifetime counters are kept, as with DISCARD PLANS.
 */
Datum
dbblue_autoprepare_reset(PG_FUNCTION_ARGS)
{
	int			nrequested = 0;
	int			nbackends;

	if (!PG_ARGISNULL(0))
		PG_RETURN_INT32(aprep_request_reset(PG_GETARG_INT32(0), true) ? 1 : 0);

	nbackends = pgstat_fetch_stat_numbackends();
	for (int i = 1; i <= nbackends; i++)
	{
		LocalPgBackendStatus *local = pgstat_get_local_beentry_by_index(i);

		if (local == NULL ||
			local->backendStatus.st_backendType != B_BACKEND ||
			local->backendStatus.st_procpid <= 0)
			continue;
		if (aprep_request_reset(local->backendStatus.st_procpid, false))
			nrequested++;
	}

	PG_RETURN_INT32(nrequested);
}

/*
 * HandleAutoprepareResetInterrupt
 *		Signal-handler side of dbblue_autoprepare_reset(): only set the flag.
 */
void
HandleAutoprepareResetInterrupt(void)
{
	AutoprepareResetPending = true;
}

/*
 * HandleLogAutoprepareShapesInterrupt
 *		Signal-handler side: just set the flag; logging happens later.
 */
void
HandleLogAutoprepareShapesInterrupt(void)
{
	InterruptPending = true;
	LogAutoprepareShapesPending = true;
	/* latch will be set by procsignal_sigusr1_handler */
}

/*
 * ProcessLogAutoprepareShapesInterrupt
 *		Write this backend's autoprepare table to the server log.
 *
 * One summary line (entries vs. limit, per-state counts, lifetime counters),
 * then one line per shape.  Query text is clipped to APREP_LOG_QUERY_MAXLEN
 * bytes; dbblue_autoprepare_shapes() returns the full text.
 */
void
ProcessLogAutoprepareShapesInterrupt(void)
{
	LogAutoprepareShapesPending = false;

	if (LogAutoprepareShapesInProgress)
		return;
	LogAutoprepareShapesInProgress = true;

	PG_TRY();
	{
		AprepMsgSummary s;

		aprep_fill_summary(&s);
		ereport(LOG_SERVER_ONLY,
				(errhidestmt(true),
				 errhidecontext(true),
				 errmsg("autoprepare shapes of PID %d: %lld entries (limit %d, enabled %s): %lld promoted, %lld tracking, %lld declined",
						MyProcPid, (long long) s.entries, s.limit,
						s.enabled ? "on" : "off",
						(long long) s.promoted, (long long) s.tracking,
						(long long) s.declined),
				 errdetail("At most %d promoted or declined entries.  Since backend start: %llu hits, %llu reuse fallbacks, %llu promotions, %llu declines, %llu tracking entries evicted, %llu cached entries evicted, %llu statements not tracked because the limit was reached, %llu shapes given up because reusing the plan saved no planning.",
						   s.fixed_cap,
						   (unsigned long long) s.hits,
						   (unsigned long long) s.fallbacks,
						   (unsigned long long) s.promotions,
						   (unsigned long long) s.declines,
						   (unsigned long long) s.tracking_evictions,
						   (unsigned long long) s.fixed_evictions,
						   (unsigned long long) s.rejected_full,
						   (unsigned long long) s.useless_demotions)));

		if (autoprepare_table != NULL)
		{
			HASH_SEQ_STATUS seq;
			AutoprepareEntry *entry;

			hash_seq_init(&seq, autoprepare_table);
			while ((entry = (AutoprepareEntry *) hash_seq_search(&seq)) != NULL)
			{
				const char *state = aprep_state_name(aprep_entry_state_code(entry));

				if (entry->plansource != NULL)
				{
					const char *qs = entry->plansource->query_string;
					int			qlen = strlen(qs);
					int			cliplen = pg_mbcliplen(qs, qlen,
													   APREP_LOG_QUERY_MAXLEN);

					ereport(LOG_SERVER_ONLY,
							(errhidestmt(true),
							 errhidecontext(true),
							 errmsg_internal("autoprepare shape: queryid=%lld state=%s seen=%u params=%d plan_ms=%.3f avg_plan_ms_before=%.3f avg_plan_ms_after=%.3f num_custom=%lld num_generic=%lld generic_cost=%.1f avg_custom_cost=%.1f score=%.3f query: %.*s%s",
											 (long long) entry->fingerprint,
											 state,
											 entry->seen_count,
											 entry->num_params,
											 entry->plan_ms,
											 entry->normal_plans > 0 ?
											 entry->normal_plan_total_ms / entry->normal_plans : 0,
											 entry->reuse_plans > 0 ?
											 entry->reuse_plan_total_ms / entry->reuse_plans : 0,
											 (long long) entry->plansource->num_custom_plans,
											 (long long) entry->plansource->num_generic_plans,
											 entry->plansource->generic_cost,
											 entry->plansource->num_custom_plans > 0 ?
											 entry->plansource->total_custom_cost / entry->plansource->num_custom_plans : 0,
											 aprep_entry_score(entry),
											 cliplen, qs,
											 cliplen < qlen ? "..." : "")));
				}
				else
					ereport(LOG_SERVER_ONLY,
							(errhidestmt(true),
							 errhidecontext(true),
							 errmsg_internal("autoprepare shape: queryid=%lld state=%s seen=%u",
											 (long long) entry->fingerprint,
											 state,
											 entry->seen_count)));
			}
		}
	}
	PG_FINALLY();
	{
		LogAutoprepareShapesInProgress = false;
	}
	PG_END_TRY();
}
