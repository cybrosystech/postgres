/*-------------------------------------------------------------------------
 *
 * dbblue_predfingerprint.c
 *	  Value-sensitive fingerprint of a predicate subtree, used as the key
 *	  for the DBblue COUNT cache.
 *
 * The fingerprint is computed by walking the qual tree to reject
 * uncacheable shapes (Params, sublinks, volatile functions) and then
 * delegating to JumbleExpr() with include_consts = true so that two
 * predicates differing only in their literal values produce distinct
 * hashes.  The relation OID is mixed in so the same predicate against
 * two different tables cannot collide.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/utils/cache/dbblue_predfingerprint.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "catalog/catalog.h"
#include "catalog/pg_class.h"
#include "catalog/pg_class_d.h"
#include "catalog/pg_inherits.h"
#include "nodes/nodeFuncs.h"
#include "nodes/queryjumble.h"
#include "optimizer/optimizer.h"
#include "parser/parse_clause.h"
#include "utils/dbblue_predfingerprint.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"

typedef struct CacheabilityCtx
{
	bool		rejected;
} CacheabilityCtx;

static bool
predicate_cacheability_walker(Node *node, CacheabilityCtx *ctx)
{
	if (node == NULL)
		return false;

	/*
	 * A Param means the predicate's literal value is supplied at execute
	 * time; caching a row count under a key that has not seen the bound
	 * value would be unsafe.  In practice Odoo's psycopg2 path produces
	 * custom plans where Params are folded to Consts by
	 * eval_const_expressions before we ever look at the tree, so this
	 * branch is the safety net for the generic-plan case.
	 */
	if (IsA(node, Param))
	{
		ctx->rejected = true;
		return true;			/* stop walking */
	}

	/* Subqueries are out of scope for the COUNT cache. */
	if (IsA(node, SubLink) || IsA(node, SubPlan))
	{
		ctx->rejected = true;
		return true;
	}

	return expression_tree_walker(node, predicate_cacheability_walker, ctx);
}

int64
dbblue_predicate_fingerprint(Oid reloid, Node *quals)
{
	CacheabilityCtx ctx = {false};
	int64		hash;

	if (quals == NULL || !OidIsValid(reloid))
		return INT64CONST(0);

	/*
	 * System catalogs are written through paths that bypass the table AM --
	 * CatalogTupleInsert/Update/Delete reach heap_* directly, and
	 * heap_inplace_update bypasses even that -- so their modification stamps
	 * are not reliably maintained.  Rather than chase every catalog write
	 * site, refuse to cache counts over catalogs; no paginated application
	 * query counts them anyway.
	 */
	if (IsCatalogRelationOid(reloid))
		return INT64CONST(0);

	/*
	 * A count over a partitioned table or an inheritance parent aggregates
	 * rows that physically live in child relations, and writes bump the
	 * child's stamp, not the parent's.  Tracking the whole ancestry on every
	 * write would make the common case pay for the rare one, so exclude
	 * these instead.
	 */
	if (get_rel_relkind(reloid) == RELKIND_PARTITIONED_TABLE ||
		has_subclass(reloid))
		return INT64CONST(0);

	/*
	 * A foreign table's rows do not live here.  Writes go through the FDW
	 * rather than the tableam wrappers, so no stamp ever moves -- and the
	 * remote side can be changed by something outside this cluster entirely,
	 * which no amount of local tracking could observe.
	 *
	 * Aggregate pushdown hides this most of the time: the plan root becomes a
	 * ForeignScan rather than an Agg, and the shape gate declines it for that
	 * reason.  But a qual the FDW cannot ship -- a plpgsql function, say --
	 * keeps the Agg local, and then the count is captured and served stale.
	 */
	if (get_rel_relkind(reloid) == RELKIND_FOREIGN_TABLE)
		return INT64CONST(0);

	/*
	 * Row-level security makes the set of visible rows depend on the
	 * current role, while the cache key carries no role or policy
	 * component: a count captured under one role would be served to
	 * another sharing this backend (SET ROLE, connection pooling).
	 * Policies can also read GUCs, so keying by role alone would not be
	 * sound either.  The relcache callback already drops entries when
	 * RLS is enabled by DDL, but role switches are not invalidations,
	 * so refuse to fingerprint RLS relations outright.
	 */
	{
		HeapTuple	tuple;
		Form_pg_class classform;
		bool		rls_enabled;

		tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(reloid));
		if (!HeapTupleIsValid(tuple))
			return INT64CONST(0);
		classform = (Form_pg_class) GETSTRUCT(tuple);
		rls_enabled = (classform->relrowsecurity ||
					   classform->relforcerowsecurity);
		ReleaseSysCache(tuple);

		if (rls_enabled)
			return INT64CONST(0);
	}

	(void) predicate_cacheability_walker(quals, &ctx);
	if (ctx.rejected)
		return INT64CONST(0);

	/*
	 * Reject anything that is not IMMUTABLE, not merely anything VOLATILE.
	 *
	 * The fingerprint hashes the *expression*, so two evaluations that read
	 * differently but look identical collapse onto one cache key.  A STABLE
	 * function is exactly that case: "WHERE owner = current_user" has one
	 * fingerprint but a different answer per role, and "WHERE ts > now() -
	 * interval '1 day'" has one fingerprint but a different answer per day.
	 * contain_mutable_functions() also covers SQLValueFunction, which is how
	 * current_user and friends are represented.
	 */
	if (contain_mutable_functions(quals))
		return INT64CONST(0);

	hash = JumbleExpr(quals, true);

	/*
	 * Fold the relation OID in so the same predicate against a different
	 * base relation cannot share a cache slot.  hash_combine64 is overkill
	 * for a single 32-bit input; a rotate + xor is plenty given the
	 * jumble buffer already hashed everything else.
	 */
	hash ^= ((int64) reloid) * INT64CONST(0x9E3779B97F4A7C15);

	/*
	 * Reserve 0 as the "uncacheable" sentinel returned above.  Map a
	 * spurious zero result to 1.
	 */
	if (hash == INT64CONST(0))
		hash = INT64CONST(1);

	return hash;
}

/* ------------------------------------------------------------------ */
/*	Total-order check for the OFFSET flip                             */
/* ------------------------------------------------------------------ */

/*
 * The flip equates DESC position p with ASC position N+1-p, which holds only
 * if no two qualifying rows tie.  Tied rows have no defined order, and the
 * plans on either side of the flip pick different ones (a top-N sort for the
 * unflipped pages, an index scan for the flipped ones), so walking the pages
 * repeats some rows and skips others.  The flip must therefore be refused
 * unless the ORDER BY provably determines the order completely.
 */

/*
 * Does this index make the ordering total?  It must be a usable unique index
 * (valid, live, immediate, non-partial, no expression columns) whose every key
 * column appears in the ORDER BY as a plain column, with a sort operator from
 * that index column's own operator family and the same collation, so that
 * "tie under the sort" and "equal under the index" are the same relation.
 * Each such column must be NOT NULL, since a unique index admits any number of
 * NULLs, unless the index is NULLS NOT DISTINCT.
 */
static bool
unique_index_covered(Relation heap, Relation idx, int nsort,
					 const AttrNumber *sattno, const Oid *sop,
					 const Oid *scoll)
{
	Form_pg_index ind = idx->rd_index;

	if (!ind->indisunique || !ind->indisvalid || !ind->indislive ||
		!ind->indimmediate)
		return false;
	if (RelationGetIndexPredicate(idx) != NIL)
		return false;

	for (int i = 0; i < ind->indnkeyatts; i++)
	{
		AttrNumber	attno = ind->indkey.values[i];
		bool		covered = false;

		if (attno <= 0)
			return false;		/* expression column */

		for (int j = 0; j < nsort && !covered; j++)
		{
			int			strat;

			if (sattno[j] != attno || scoll[j] != idx->rd_indcollation[i])
				continue;
			strat = get_op_opfamily_strategy(sop[j], idx->rd_opfamily[i]);
			if (strat != BTLessStrategyNumber &&
				strat != BTGreaterStrategyNumber)
				continue;
			if (!ind->indnullsnotdistinct &&
				TupleDescCompactAttr(RelationGetDescr(heap),
									 attno - 1)->attnullability !=
				ATTNULLABLE_VALID)
				continue;
			covered = true;
		}
		if (!covered)
			return false;
	}
	return true;
}

/*
 * dbblue_order_is_total
 *
 * Called by the planner only when the flip is otherwise about to fire, so the
 * (relcache-resident) index list is consulted on that path alone.  The check
 * is conservative: an ORDER BY item that is not a plain column of the relation
 * contributes nothing (it does not block the flip -- "lower(name), id" is
 * total through id), and anything unrecognised counts as not covered, which
 * can only cost a flip, never produce a wrong page.
 */
bool
dbblue_order_is_total(Query *parse, Oid reloid)
{
	int			nsort = list_length(parse->sortClause);
	AttrNumber *sattno;
	Oid		   *sop;
	Oid		   *scoll;
	int			n = 0;
	ListCell   *lc;
	List	   *indexes;
	Relation	heap;
	bool		total = false;

	if (list_length(parse->rtable) != 1 || nsort == 0)
		return false;

	sattno = palloc(nsort * sizeof(AttrNumber));
	sop = palloc(nsort * sizeof(Oid));
	scoll = palloc(nsort * sizeof(Oid));

	foreach(lc, parse->sortClause)
	{
		SortGroupClause *sgc = (SortGroupClause *) lfirst(lc);
		Node	   *expr = (Node *) get_sortgroupclause_tle(sgc, parse->targetList)->expr;
		Oid			collid = exprCollation(expr);	/* COLLATE is a RelabelType */

		while (IsA(expr, RelabelType))
			expr = (Node *) ((RelabelType *) expr)->arg;
		if (IsA(expr, Var))
		{
			Var		   *var = (Var *) expr;

			if (var->varno == 1 && var->varlevelsup == 0 && var->varattno > 0)
			{
				sattno[n] = var->varattno;
				sop[n] = sgc->sortop;
				scoll[n] = collid;
				n++;
			}
		}
	}

	/* the parser already holds this lock; re-taking it is free */
	heap = table_open(reloid, AccessShareLock);
	indexes = RelationGetIndexList(heap);
	foreach(lc, indexes)
	{
		Relation	idx = index_open(lfirst_oid(lc), AccessShareLock);

		total = unique_index_covered(heap, idx, n, sattno, sop, scoll);
		index_close(idx, NoLock);
		if (total)
			break;
	}
	list_free(indexes);
	table_close(heap, NoLock);

	if (!total)
		ereport(DEBUG1,
				(errmsg("dbblue offset-flip: refusing flip (ORDER BY is not a total order: no unique key is covered by the sort columns)")));
	return total;
}
