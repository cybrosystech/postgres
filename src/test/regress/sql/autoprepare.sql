--
-- dbblue autoprepare: shape tracking, promotion, limit, introspection
--
-- The shape table is per-backend.  Every check turns autoprepare off first
-- so the checking query itself is not tracked as a shape.
--

CREATE TEMP TABLE aprep_t (a int, b int, c int, d int);

-- dbblue_autoprepare_limit rejects a value whose worst case (max_connections
-- backends each caching this many ~32kB shapes) would leave too little of
-- the machine's RAM for everything else.  2 billion exceeds that ceiling on
-- any real machine; the exact ceiling itself is host-dependent, so only the
-- fact of rejection is checked here, not the specific numbers in the error.
DO $$
BEGIN
	BEGIN
		EXECUTE 'SET dbblue_autoprepare_limit = 2000000000';
		RAISE EXCEPTION 'expected dbblue_autoprepare_limit to be rejected, but it was accepted';
	EXCEPTION
		WHEN OTHERS THEN
			IF SQLERRM LIKE '%exceeds the estimated safe ceiling%' THEN
				RAISE NOTICE 'rejected, as expected';
			ELSE
				RAISE;
			END IF;
	END;
END
$$;

SET dbblue_autoprepare_threshold = 2;
SET dbblue_autoprepare_limit = 4;
DISCARD PLANS;
SET dbblue_autoprepare_enabled = on;

-- shape A: seen 3 times -> promoted on the 2nd, reused on the 3rd
SELECT a FROM aprep_t WHERE a = 1;
SELECT a FROM aprep_t WHERE a = 2;
SELECT a FROM aprep_t WHERE a = 3;

-- shape B: same, with an IN list squashed into one array parameter
SELECT b FROM aprep_t WHERE b IN (1, 2);
SELECT b FROM aprep_t WHERE b IN (3, 4, 5);
SELECT b FROM aprep_t WHERE b IN (6, 7, 8, 9);

-- shape C: no constants -> declined at promotion
SELECT c FROM aprep_t;
SELECT c FROM aprep_t;

-- shape D: seen once -> still tracking
SELECT d FROM aprep_t WHERE d = 1;

-- tracking/declined entries (D, C) have no plancache counters
SET dbblue_autoprepare_enabled = off;
SELECT bool_and(num_custom_plans IS NULL AND num_generic_plans IS NULL
                AND generic_cost IS NULL AND avg_custom_cost IS NULL)
FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state <> 'promoted';
SET dbblue_autoprepare_enabled = on;

-- The limit is 4, of which 10% (at least one slot) is reserved for counting
-- new shapes: at most 3 promoted/declined entries (max_cached).

-- shape E: the table is full (4 entries), so E takes the slot of D, the
-- only tracking entry.  On its 2nd sighting E qualifies, but A, B and C
-- already fill the 3 cached slots, so E replaces the one worth least: C,
-- declined, whose reuse only ever saved a (cheap) failed build attempt.
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 2;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 2;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 2;

SET dbblue_autoprepare_enabled = off;

SELECT entries, max_entries, max_cached, entries <= max_entries AS within_limit,
       promoted, tracking, declined,
       hits, reuse_fallbacks, promotions, declines, not_tracked,
       tracking_evicted, cached_evicted
FROM dbblue_autoprepare_stats(pg_backend_pid());

-- promoted entries carry a measured planning time and a value score, plus
-- average planning time before caching and plan-fetch time on reuse (each
-- of A, B and E has been reused once), and the plancache's own custom/
-- generic-plan counters (every reuse so far is a custom plan: < 5 of them)
SELECT state, plan_ms > 0 AS timed, score > 0 AS scored,
       avg_plan_ms_before >= plan_ms AS before_timed,
       avg_plan_ms_after >= 0 AS after_timed,
       num_custom_plans, num_generic_plans, avg_custom_cost > 0 AS costed,
       query
FROM dbblue_autoprepare_shapes(pg_backend_pid())
ORDER BY query COLLATE "C";

-- A and E are reused heavily, B is not.  A new shape F that qualifies then
-- replaces B, the cached plan with the least recent reuse.
SET dbblue_autoprepare_enabled = on;
SELECT a FROM aprep_t WHERE a = 11; SELECT a FROM aprep_t WHERE a = 12;
SELECT a FROM aprep_t WHERE a = 13; SELECT a FROM aprep_t WHERE a = 14;
SELECT a FROM aprep_t WHERE a = 15; SELECT a FROM aprep_t WHERE a = 16;
SELECT a FROM aprep_t WHERE a = 17; SELECT a FROM aprep_t WHERE a = 18;
SELECT a FROM aprep_t WHERE a = 19; SELECT a FROM aprep_t WHERE a = 20;
SELECT a FROM aprep_t WHERE a = 21; SELECT a FROM aprep_t WHERE a = 22;
SELECT a FROM aprep_t WHERE a = 23; SELECT a FROM aprep_t WHERE a = 24;
SELECT a FROM aprep_t WHERE a = 25; SELECT a FROM aprep_t WHERE a = 26;
SELECT a FROM aprep_t WHERE a = 27; SELECT a FROM aprep_t WHERE a = 28;
SELECT a FROM aprep_t WHERE a = 29; SELECT a FROM aprep_t WHERE a = 30;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 3; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 4;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 5; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 6;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 7; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 8;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 9; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 10;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 11; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 12;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 13; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 14;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 15; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 16;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 17; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 18;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 19; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 20;
SELECT a, b FROM aprep_t WHERE a = 1 AND b = 21; SELECT a, b FROM aprep_t WHERE a = 1 AND b = 22;
SELECT c, d FROM aprep_t WHERE c = 1;					-- F
SELECT c, d FROM aprep_t WHERE c = 2;					-- F qualifies
SET dbblue_autoprepare_enabled = off;

-- Which shapes survive the eviction depends on measured planning times, so
-- only the counts are shown, not the shape texts.  They are also not split
-- into promoted and declined: a plan reused 20 times is judged by whether
-- reusing it costs less than planning the query again, a wall-clock
-- comparison that these trivial queries decide either way on a busy machine,
-- and the entry becomes declined.  The number of cached entries (promoted or
-- declined) does not depend on that.
SELECT CASE WHEN state IN ('promoted', 'declined') THEN 'cached' ELSE state END AS state,
       count(*)
FROM dbblue_autoprepare_shapes(pg_backend_pid())
GROUP BY 1 ORDER BY 1;
SELECT promoted + declined AS cached, tracking, not_tracked, tracking_evicted,
       cached_evicted
FROM dbblue_autoprepare_stats(pg_backend_pid());

SELECT pid = pg_backend_pid() AS own,
       CASE WHEN state IN ('promoted', 'declined') THEN 'cached' ELSE state END AS state,
       count(*) AS shapes
FROM dbblue_autoprepare_shapes(pg_backend_pid())
GROUP BY 1, 2 ORDER BY 2;

-- queryid is the core query jumble, so it is never 0 here
SELECT count(*) FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE queryid = 0;

-- with no pid, every client backend is reported, including this one
-- (other tests' backends may be slow to answer; only our own row is checked)
SET client_min_messages = error;
SELECT count(*) FROM dbblue_autoprepare_stats() WHERE pid = pg_backend_pid();
RESET client_min_messages;

-- DISCARD PLANS empties the table but keeps the lifetime counters
DISCARD PLANS;
SELECT count(*) FROM dbblue_autoprepare_shapes(pg_backend_pid());
SELECT entries, promotions FROM dbblue_autoprepare_stats(pg_backend_pid());

-- eviction picks the tracking entry seen least recently, not the oldest:
-- G and H fill the table, G is seen again, so I evicts H and G survives
SET dbblue_autoprepare_threshold = 3;
SET dbblue_autoprepare_limit = 2;
SET dbblue_autoprepare_enabled = on;
SELECT a FROM aprep_t WHERE a = 1 AND b = 1;			-- G
SELECT a FROM aprep_t WHERE a = 1 AND c = 1;			-- H
SELECT a FROM aprep_t WHERE a = 2 AND b = 2;			-- G again
SELECT a FROM aprep_t WHERE a = 1 AND d = 1;			-- I, evicts H
SET dbblue_autoprepare_enabled = off;
SELECT state, seen_count FROM dbblue_autoprepare_shapes(pg_backend_pid())
ORDER BY seen_count DESC;
SELECT entries, tracking_evicted FROM dbblue_autoprepare_stats(pg_backend_pid());

-- lowering the limit shrinks the table by evicting tracking entries
SET dbblue_autoprepare_limit = 1;
SET dbblue_autoprepare_enabled = on;
SELECT a FROM aprep_t WHERE b = 1 AND c = 1;			-- J
SET dbblue_autoprepare_enabled = off;
SELECT entries, tracking_evicted FROM dbblue_autoprepare_stats(pg_backend_pid());

-- a shape still gets cached when its tracking entry is evicted between
-- sightings: limit 3 leaves one tracking slot once P1 and P2 are cached, K1
-- and K2 keep evicting each other from it, but the sketch remembers K1's
-- first sighting, so its second one promotes it
DISCARD PLANS;
SET dbblue_autoprepare_threshold = 2;
SET dbblue_autoprepare_limit = 3;
SET dbblue_autoprepare_enabled = on;
SELECT a FROM aprep_t WHERE b = 1; SELECT a FROM aprep_t WHERE b = 2;	-- P1
SELECT a FROM aprep_t WHERE c = 1; SELECT a FROM aprep_t WHERE c = 2;	-- P2
SELECT b FROM aprep_t WHERE d = 1;			-- K1
SELECT c FROM aprep_t WHERE d = 1;			-- K2, evicts K1
SELECT b FROM aprep_t WHERE d = 2;			-- K1 again: promoted
SET dbblue_autoprepare_enabled = off;
SELECT state, seen_count, query FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE query LIKE '%d = %' OR state = 'tracking';
SELECT tracking_evicted, cached_evicted FROM dbblue_autoprepare_stats(pg_backend_pid());
SET dbblue_autoprepare_threshold = 2;
SET dbblue_autoprepare_limit = 4;
DISCARD PLANS;

-- a pid that is not a backend
SELECT count(*) FROM dbblue_autoprepare_shapes(0);

-- dbblue_autoprepare_reset(): applied at the start of the next statement,
-- even with autoprepare off
SET dbblue_autoprepare_enabled = on;
SELECT a FROM aprep_t WHERE a = 1;
SELECT a FROM aprep_t WHERE a = 2;
SET dbblue_autoprepare_enabled = off;
SELECT entries, promoted FROM dbblue_autoprepare_stats(pg_backend_pid());
SELECT dbblue_autoprepare_reset(pg_backend_pid());
SELECT entries, promotions FROM dbblue_autoprepare_stats(pg_backend_pid());
SELECT dbblue_autoprepare_reset(0);
SELECT dbblue_autoprepare_reset() >= 1 AS reached_this_backend;

-- memory budget: dbblue_autoprepare_memory_limit (kB per backend)
DISCARD PLANS;
SET dbblue_autoprepare_threshold = 2;
SET dbblue_autoprepare_limit = 4;
SET dbblue_autoprepare_enabled = on;

-- a plan larger than the whole budget is declined, not cached
SET dbblue_autoprepare_memory_limit = 1;
SELECT a FROM aprep_t WHERE a = 11;
SELECT a FROM aprep_t WHERE a = 12;
SELECT state, plan_bytes IS NULL AS no_plan_kept
FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state IN ('promoted', 'declined') ORDER BY 1;
SELECT cached_bytes, memory_evicted FROM dbblue_autoprepare_stats(pg_backend_pid());

-- 0 means no limit: promoted, and its size is reported
DISCARD PLANS;
SET dbblue_autoprepare_memory_limit = 0;
SELECT a FROM aprep_t WHERE a = 21;
SELECT a FROM aprep_t WHERE a = 22;
SELECT state, plan_bytes > 0 AS has_size
FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state = 'promoted';
SELECT cached_bytes > 0 AS counted, memory_evicted
FROM dbblue_autoprepare_stats(pg_backend_pid());

-- a budget that fits one shape but not two: caching the second drops one
DISCARD PLANS;
SELECT a FROM aprep_t WHERE a = 31;
SELECT a FROM aprep_t WHERE a = 32;
SELECT set_config('dbblue_autoprepare_memory_limit',
                  ((max(plan_bytes) * 3 / 2) / 1024 + 1)::text, false) IS NOT NULL AS limit_set
FROM dbblue_autoprepare_shapes(pg_backend_pid()) WHERE state = 'promoted';
SELECT b FROM aprep_t WHERE b = 41;
SELECT b FROM aprep_t WHERE b = 42;
SELECT count(*) FILTER (WHERE state = 'promoted') AS promoted
FROM dbblue_autoprepare_shapes(pg_backend_pid());
SELECT memory_evicted, cached_bytes <= 1024 * (SELECT setting::int FROM pg_settings
                          WHERE name = 'dbblue_autoprepare_memory_limit') AS within_budget
FROM dbblue_autoprepare_stats(pg_backend_pid());
RESET dbblue_autoprepare_memory_limit;
SET dbblue_autoprepare_enabled = off;
DISCARD PLANS;

-- an entry that is over the whole budget by itself (as happens when its
-- generic plan is built after it was cached) becomes a declined marker: it is
-- freed, and not cached again on its next sighting
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;
SET dbblue_autoprepare_memory_limit = 0;
SELECT a FROM aprep_t WHERE a = 51;
SELECT a FROM aprep_t WHERE a = 52;
SELECT state, count(*) AS shapes FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state <> 'tracking' GROUP BY state ORDER BY state;
SELECT promotions AS promotions_before, memory_evicted AS evicted_before
FROM dbblue_autoprepare_stats(pg_backend_pid()) \gset
SET dbblue_autoprepare_memory_limit = 1;
SELECT a FROM aprep_t WHERE a = 53;
SELECT a FROM aprep_t WHERE a = 54;
SELECT a FROM aprep_t WHERE a = 55;
SELECT a FROM aprep_t WHERE a = 56;
SELECT state, count(*) AS shapes, bool_and(plan_bytes IS NULL) AS no_plan
FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state <> 'tracking' GROUP BY state ORDER BY state;
SELECT memory_evicted - :evicted_before AS evicted,
       promotions - :promotions_before AS promoted_again,
       cached_bytes
FROM dbblue_autoprepare_stats(pg_backend_pid());
RESET dbblue_autoprepare_memory_limit;
SET dbblue_autoprepare_enabled = off;
DISCARD PLANS;

-- compute_query_id = off leaves autoprepare without a fingerprint: nothing is
-- cached, and the server log (shown here as LOG) says so, once per backend
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;
SET compute_query_id = off;
-- client_min_messages = log shows every LOG-level message, including the
-- "statement:" line of each query when log_statement is on (the TAP tests turn
-- it on for every cluster), so turn that off for the three queries.
SET log_statement = none;
SET client_min_messages = log;
SELECT a FROM aprep_t WHERE a = 61;
SELECT a FROM aprep_t WHERE a = 62;
SELECT a FROM aprep_t WHERE a = 63;
RESET client_min_messages;
RESET log_statement;
SELECT count(*) AS cached FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state <> 'tracking';
RESET compute_query_id;
SET dbblue_autoprepare_enabled = off;
DISCARD PLANS;

-- pattern matching against a constant is not cached: once the pattern is a
-- parameter the planner cannot estimate how many rows it matches, and a
-- reused plan can be far slower for a rare pattern.  Shapes that only use a
-- column as the pattern, or that do no pattern matching, are cached as usual.
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;
CREATE TEMP TABLE aprep_p (n text, b int);
INSERT INTO aprep_p VALUES ('alpha', 1), ('Beta', 2), ('gamma', 3);
SELECT declines AS declines_before, promotions AS promotions_before
FROM dbblue_autoprepare_stats(pg_backend_pid()) \gset
SELECT b FROM aprep_p WHERE n ILIKE '%a%' ORDER BY b LIMIT 5;
SELECT b FROM aprep_p WHERE n ILIKE '%b%' ORDER BY b LIMIT 6;
SELECT b FROM aprep_p WHERE n LIKE 'a%' ORDER BY b LIMIT 5;
SELECT b FROM aprep_p WHERE n LIKE 'g%' ORDER BY b LIMIT 6;
SELECT b FROM aprep_p WHERE n NOT ILIKE '%a%' ORDER BY b LIMIT 5;
SELECT b FROM aprep_p WHERE n NOT ILIKE '%b%' ORDER BY b LIMIT 6;
SELECT b FROM aprep_p WHERE n ~ '^a' ORDER BY b LIMIT 5;
SELECT b FROM aprep_p WHERE n ~ '^g' ORDER BY b LIMIT 6;
SELECT b FROM aprep_p WHERE n SIMILAR TO 'a%' ORDER BY b LIMIT 5;
SELECT b FROM aprep_p WHERE n SIMILAR TO 'g%' ORDER BY b LIMIT 6;
SELECT b FROM aprep_p WHERE n ILIKE lower('%A%') ORDER BY b LIMIT 5;
SELECT b FROM aprep_p WHERE n ILIKE lower('%B%') ORDER BY b LIMIT 6;
SELECT b FROM aprep_p WHERE n ILIKE ANY (ARRAY['%a%', '%b%']) ORDER BY b LIMIT 5;
SELECT b FROM aprep_p WHERE n ILIKE ANY (ARRAY['%g%', '%b%']) ORDER BY b LIMIT 6;
SELECT b FROM aprep_p WHERE n ILIKE n AND b = 1;
SELECT b FROM aprep_p WHERE n ILIKE n AND b = 2;
SELECT b FROM aprep_p WHERE b = 1;
SELECT b FROM aprep_p WHERE b = 2;
-- counted from the cumulative counters: the table itself may already have
-- dropped some entries to stay within the limit set earlier in this file
SELECT declines - :declines_before AS pattern_shapes_declined,
       promotions - :promotions_before AS other_shapes_cached
FROM dbblue_autoprepare_stats(pg_backend_pid());
DROP TABLE aprep_p;
SET dbblue_autoprepare_enabled = off;
DISCARD PLANS;

-- WITH RECURSIVE ... CYCLE is not cached.  The CYCLE clause keeps its mark
-- values as constants and the query is deparsed with them as constants, so
-- turning them into parameters crashed an assert-enabled server (and read a
-- Param as a Const otherwise).  The query must run, give the same rows each
-- time, and count as a declined shape.
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;
CREATE TEMP TABLE aprep_g (f int, t int);
INSERT INTO aprep_g VALUES (1, 2), (2, 3), (3, 1), (3, 4);
SELECT declines AS declines_before, promotions AS promotions_before
FROM dbblue_autoprepare_stats(pg_backend_pid()) \gset
WITH RECURSIVE s(f, t) AS (
    SELECT f, t FROM aprep_g WHERE f = 1
  UNION ALL
    SELECT g.f, g.t FROM aprep_g g, s WHERE g.f = s.t
) CYCLE f, t SET is_cycle USING path
SELECT f, t, is_cycle FROM s ORDER BY path;
WITH RECURSIVE s(f, t) AS (
    SELECT f, t FROM aprep_g WHERE f = 2
  UNION ALL
    SELECT g.f, g.t FROM aprep_g g, s WHERE g.f = s.t
) CYCLE f, t SET is_cycle USING path
SELECT f, t, is_cycle FROM s ORDER BY path;
WITH RECURSIVE s(f, t) AS (
    SELECT f, t FROM aprep_g WHERE f = 3
  UNION ALL
    SELECT g.f, g.t FROM aprep_g g, s WHERE g.f = s.t
) CYCLE f, t SET is_cycle TO 'Y' DEFAULT 'N' USING path
SELECT f, t, is_cycle FROM s ORDER BY path;
WITH RECURSIVE s(f, t) AS (
    SELECT f, t FROM aprep_g WHERE f = 3
  UNION ALL
    SELECT g.f, g.t FROM aprep_g g, s WHERE g.f = s.t
) CYCLE f, t SET is_cycle TO 'Y' DEFAULT 'N' USING path
SELECT f, t, is_cycle FROM s ORDER BY path;
SELECT declines - :declines_before AS cycle_shapes_declined,
       promotions - :promotions_before AS cycle_shapes_cached
FROM dbblue_autoprepare_stats(pg_backend_pid());
DROP TABLE aprep_g;
SET dbblue_autoprepare_enabled = off;
DISCARD PLANS;

-- the text kept with a cached shape is the parameterized statement, never the
-- literal values of the statement that happened to promote it
SELECT current_setting('dbblue_autoprepare_limit') AS saved_limit \gset
SET dbblue_autoprepare_limit = 100;
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;
SELECT a FROM aprep_t WHERE c = 424242 AND d = 313131;
SELECT a FROM aprep_t WHERE c = 424243 AND d = 313132;
UPDATE aprep_t SET d = 777001 WHERE c = 777002;
UPDATE aprep_t SET d = 777003 WHERE c = 777004;
INSERT INTO aprep_t VALUES (888001, 888002, 888003, 888004);
INSERT INTO aprep_t VALUES (888011, 888012, 888013, 888014);
SELECT a FROM aprep_t WHERE a IN (SELECT b FROM aprep_t WHERE c = 999001) AND d = 999002;
SELECT a FROM aprep_t WHERE a IN (SELECT b FROM aprep_t WHERE c = 999011) AND d = 999012;
SELECT count(*) FILTER (WHERE query ~ '[0-9]{6}') AS with_literal,
       count(*) FILTER (WHERE query LIKE '%$1%') AS with_parameter,
       count(*) AS cached
FROM dbblue_autoprepare_shapes(pg_backend_pid()) WHERE state = 'promoted';
SELECT query FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state = 'promoted' ORDER BY query COLLATE "C";
DELETE FROM aprep_t;
SET dbblue_autoprepare_enabled = off;
DISCARD PLANS;
SET dbblue_autoprepare_limit = :saved_limit;

-- length-coercion casts: the size in x::numeric(p,s) / x::varchar(n) is part of
-- the shape, not a parameter.  Casts that differ only in that size must never
-- share one cached plan (and a cached plan must keep reporting the real size).
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;
SELECT 1.2345::numeric(10,2) AS n, 'abcdefgh'::varchar(3) AS v;
SELECT 1.2345::numeric(10,2) AS n, 'abcdefgh'::varchar(3) AS v;
SELECT 1.2345::numeric(10,2) AS n, 'abcdefgh'::varchar(3) AS v;
SELECT 1.2345::numeric(10,3) AS n, 'abcdefgh'::varchar(5) AS v;
SELECT 1.2345::numeric(10,3) AS n, 'abcdefgh'::varchar(5) AS v;
SELECT 1.2345::numeric(10,2) AS n, 'abcdefgh'::varchar(3) AS v;
SET dbblue_autoprepare_enabled = off;
DISCARD PLANS;

-- a table dropped and recreated: the cached entry points at the old table and
-- can never match again, so it is dropped and the shape is cached afresh,
-- instead of failing the check (and costing a lookup) on every statement
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;
CREATE TABLE aprep_stale (id int, v int);
INSERT INTO aprep_stale SELECT i, i * 10 FROM generate_series(1, 20) i;
SELECT v FROM aprep_stale WHERE id = 1;
SELECT v FROM aprep_stale WHERE id = 2;
SELECT v FROM aprep_stale WHERE id = 3;
SELECT hits AS hits_before, stale_dropped AS stale_before
FROM dbblue_autoprepare_stats(pg_backend_pid()) \gset
DROP TABLE aprep_stale;
CREATE TABLE aprep_stale (id int, v int);
INSERT INTO aprep_stale SELECT i, i * 100 FROM generate_series(1, 20) i;
SELECT v FROM aprep_stale WHERE id = 4;
SELECT v FROM aprep_stale WHERE id = 5;
SELECT v FROM aprep_stale WHERE id = 6;
SELECT v FROM aprep_stale WHERE id = 7;
SELECT stale_dropped - :stale_before AS stale_dropped,
       hits - :hits_before AS hits_after_recreate,
       promoted
FROM dbblue_autoprepare_stats(pg_backend_pid());
-- a changed table that still matches (index added, statistics refreshed)
-- keeps its entry: nothing is dropped
CREATE INDEX aprep_stale_id ON aprep_stale (id);
ANALYZE aprep_stale;
SELECT v FROM aprep_stale WHERE id = 8;
SELECT v FROM aprep_stale WHERE id = 9;
SELECT stale_dropped - :stale_before AS stale_dropped_total
FROM dbblue_autoprepare_stats(pg_backend_pid());
DROP TABLE aprep_stale;
SET dbblue_autoprepare_enabled = off;
DISCARD PLANS;

-- GROUP BY and HAVING queries are reused, not sent back to normal planning
-- on every run.  (Deparsing the cached tree for its text used to alter it,
-- so the reuse check never matched a GROUP BY query again.)
SELECT hits AS hits_before, reuse_fallbacks AS fallbacks_before
FROM dbblue_autoprepare_stats(pg_backend_pid()) \gset
SET dbblue_autoprepare_enabled = on;
SELECT b, count(*) FROM aprep_t WHERE a = 1 GROUP BY b;
SELECT b, count(*) FROM aprep_t WHERE a = 2 GROUP BY b;
SELECT b, count(*) FROM aprep_t WHERE a = 3 GROUP BY b;
SELECT b, count(*) FROM aprep_t WHERE a = 4 GROUP BY b;
SELECT b, max(c) FROM aprep_t WHERE a > 0 GROUP BY b HAVING count(*) > 0 ORDER BY b;
SELECT b, max(c) FROM aprep_t WHERE a > 1 GROUP BY b HAVING count(*) > 0 ORDER BY b;
SELECT b, max(c) FROM aprep_t WHERE a > 2 GROUP BY b HAVING count(*) > 0 ORDER BY b;
SET dbblue_autoprepare_enabled = off;
SELECT hits - :hits_before AS hits, reuse_fallbacks - :fallbacks_before AS fallbacks
FROM dbblue_autoprepare_stats(pg_backend_pid());
DISCARD PLANS;

-- A constant ARRAY[...] outside "x = ANY (...)" (Odoo reads records in a
-- given order with unnest(ARRAY[...]) WITH ORDINALITY) is one parameter, so
-- arrays of any length (two or more) reuse the plan, and each statement still
-- gets its own elements, in its own order.
SELECT hits AS hits_before, reuse_fallbacks AS fallbacks_before
FROM dbblue_autoprepare_stats(pg_backend_pid()) \gset
SET dbblue_autoprepare_enabled = on;
SELECT u.v, u.ord FROM unnest(ARRAY[30, 10]) WITH ORDINALITY AS u(v, ord) ORDER BY u.ord;
SELECT u.v, u.ord FROM unnest(ARRAY[5, 4, 3]) WITH ORDINALITY AS u(v, ord) ORDER BY u.ord;
SELECT u.v, u.ord FROM unnest(ARRAY[7, 9, 8, 6]) WITH ORDINALITY AS u(v, ord) ORDER BY u.ord;
SELECT u.v, u.ord FROM unnest(ARRAY[2, 1, 3, 5, 4]) WITH ORDINALITY AS u(v, ord) ORDER BY u.ord;
-- in the target list and as an operator's operand, with text elements
SELECT ARRAY['b', 'a'] AS arr, ARRAY['b', 'a'] && ARRAY['a', 'z'] AS overlaps;
SELECT ARRAY['x', 'y', 'z'] AS arr, ARRAY['x', 'y', 'z'] && ARRAY['q', 'r'] AS overlaps;
SELECT ARRAY['m', 'n', 'o', 'p'] AS arr, ARRAY['m', 'n', 'o', 'p'] && ARRAY['p', 'q', 'r'] AS overlaps;
SET dbblue_autoprepare_enabled = off;
SELECT hits - :hits_before AS hits, reuse_fallbacks - :fallbacks_before AS fallbacks
FROM dbblue_autoprepare_stats(pg_backend_pid());
SELECT num_params, query FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state = 'promoted' ORDER BY query;
DISCARD PLANS;

-- DISCARD ALL must NOT clear it: poolers and psycopg2 send it on every
-- connection reuse (it resets the GUCs, so set them again)
SET dbblue_autoprepare_enabled = on;
SELECT a FROM aprep_t WHERE a = 1;
SELECT a FROM aprep_t WHERE a = 2;
DISCARD ALL;
SET dbblue_autoprepare_enabled = off;
SELECT state, num_params, query FROM dbblue_autoprepare_shapes(pg_backend_pid())
WHERE state = 'promoted';
SET dbblue_autoprepare_threshold = 2;
SET dbblue_autoprepare_limit = 4;

-- the per-backend log request
SELECT dbblue_log_autoprepare_shapes(pg_backend_pid());
SELECT dbblue_log_autoprepare_shapes(0);

-- not callable by ordinary roles by default; pg_read_all_stats may read
CREATE ROLE regress_aprep_user;
SET ROLE regress_aprep_user;
SELECT dbblue_log_autoprepare_shapes(pg_backend_pid());
SELECT count(*) FROM dbblue_autoprepare_shapes(pg_backend_pid());
SELECT count(*) FROM dbblue_autoprepare_stats(pg_backend_pid());
SELECT dbblue_autoprepare_reset(pg_backend_pid());
RESET ROLE;
GRANT pg_read_all_stats TO regress_aprep_user;
SET ROLE regress_aprep_user;
SELECT count(*) FROM dbblue_autoprepare_stats(pg_backend_pid());
RESET ROLE;
DROP ROLE regress_aprep_user;

RESET dbblue_autoprepare_enabled;
RESET dbblue_autoprepare_threshold;
RESET dbblue_autoprepare_limit;
