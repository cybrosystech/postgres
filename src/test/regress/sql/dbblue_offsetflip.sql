--
-- DBblue OFFSET-flip
--
-- The flip rewrites OFFSET (N-K-L) with reversed sort directions when the
-- cached count N says the requested page is past the midpoint.  Every check
-- here asserts on the *answer*: the flipped plan must return exactly the rows
-- the plain plan would.  The COUNT cache itself is covered by
-- dbblue_countcache.sql; the flip only fires when the cache can supply N, so
-- this file sets both GUCs.
--

SET dbblue_count_cache = on;
SET dbblue_offset_flip = on;

--
-- OFFSET-flip: the rewritten plan must return exactly the rows the plain plan
-- would.  Compared as a set difference in both directions, so a shifted window
-- shows up as non-zero.
--
CREATE TABLE dbb_pg (id int PRIMARY KEY, payload text);
INSERT INTO dbb_pg SELECT g, 'r' || g FROM generate_series(1, 200) g;
ANALYZE dbb_pg;

-- warm N for the predicate the paginated query uses
SELECT count(*) FROM dbb_pg WHERE id > 0;

-- deep page, well past the midpoint so the flip is eligible
SELECT id FROM dbb_pg WHERE id > 0 ORDER BY id LIMIT 5 OFFSET 180;

-- last partial page: fewer rows remain than LIMIT
SELECT id FROM dbb_pg WHERE id > 0 ORDER BY id LIMIT 5 OFFSET 197;

-- descending order, and a multi-key sort
SELECT id FROM dbb_pg WHERE id > 0 ORDER BY id DESC LIMIT 5 OFFSET 180;
SELECT id FROM dbb_pg WHERE id > 0 ORDER BY payload, id LIMIT 3 OFFSET 190;

-- differential check against the same query with the feature off
CREATE TEMP TABLE flip_on AS
    SELECT id FROM dbb_pg WHERE id > 0 ORDER BY id LIMIT 5 OFFSET 180;
SET dbblue_offset_flip = off;
SET dbblue_count_cache = off;
CREATE TEMP TABLE flip_off AS
    SELECT id FROM dbb_pg WHERE id > 0 ORDER BY id LIMIT 5 OFFSET 180;
SELECT (SELECT count(*) FROM (SELECT id FROM flip_on EXCEPT SELECT id FROM flip_off) a)
     + (SELECT count(*) FROM (SELECT id FROM flip_off EXCEPT SELECT id FROM flip_on) b)
    AS rows_differing;
SET dbblue_count_cache = on;
SET dbblue_offset_flip = on;

--
-- The GUCs must be independently controllable, and the flip must be inert
-- without the cache to supply N.
--
SET dbblue_count_cache = off;
SET dbblue_offset_flip = on;
SELECT id FROM dbb_pg WHERE id > 0 ORDER BY id LIMIT 5 OFFSET 180;
SET dbblue_offset_flip = off;
SET dbblue_count_cache = on;
SELECT id FROM dbb_pg WHERE id > 0 ORDER BY id LIMIT 5 OFFSET 180;
SET dbblue_offset_flip = on;
SET dbblue_count_cache = on;

--
-- Direction-aware prefix statistics & bounded probing:
--
-- Check the result windows for low and high selectivity, with probing enabled
-- and disabled. Results stay the same whether the postmaster has enabled
-- relation-write tracking and offset-flip or not.
--
CREATE TABLE dbb_sel (
    id int PRIMARY KEY,
    cat int,
    val text
);

-- 10000 rows:
--   cat = 1: 100 rows at id 1..100       (sel = 0.01 < 0.2, dense prefix at ASC start)
--   cat = 4: 500 rows at id 9501..10000  (sel = 0.05 < 0.2, empty prefix at ASC start)
--   cat = 2: 9400 rows at id 101..9500   (sel = 0.94 >= 0.2, high selectivity)
INSERT INTO dbb_sel
SELECT g,
       (CASE WHEN g <= 100 THEN 1 WHEN g > 9500 THEN 4 ELSE 2 END),
       'val' || g
FROM generate_series(1, 10000) g;
CREATE INDEX dbb_sel_id_idx ON dbb_sel (id);
ANALYZE dbb_sel;

SET dbblue_count_cache = on;
SET dbblue_offset_flip = on;

-- 1. Dense low-selectivity predicate (cat = 1, sel = 0.01).
SELECT count(*) FROM dbb_sel WHERE cat = 1;
SELECT id FROM dbb_sel WHERE cat = 1 ORDER BY id DESC LIMIT 10 OFFSET 80;

-- 2. Sparse low-selectivity predicate (cat = 4, sel = 0.05).
SELECT count(*) FROM dbb_sel WHERE cat = 4;
SELECT id FROM dbb_sel WHERE cat = 4 ORDER BY id DESC LIMIT 10 OFFSET 400;

-- 3. The result window is unchanged with parallel planning enabled.
SET max_parallel_workers_per_gather = 2;
SET min_parallel_table_scan_size = '8kB';
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;

SELECT id FROM dbb_sel WHERE cat = 4 ORDER BY id DESC LIMIT 10 OFFSET 400;

RESET max_parallel_workers_per_gather;
RESET min_parallel_table_scan_size;
RESET parallel_setup_cost;
RESET parallel_tuple_cost;

-- 4. The result window is unchanged with prefix probing disabled.
SET dbblue_prefix_probe_time = 0;
SELECT id FROM dbb_sel WHERE cat = 1 ORDER BY id DESC LIMIT 10 OFFSET 80;
RESET dbblue_prefix_probe_time;

-- 5. High-selectivity predicate (cat = 2, sel = 0.94).
SELECT count(*) FROM dbb_sel WHERE cat = 2;
SELECT id FROM dbb_sel WHERE cat = 2 ORDER BY id DESC LIMIT 10 OFFSET 9300;

--
-- Subqueries in the target list must not break the flip.
--
-- The flip state is per planner invocation and restricted to the top-level
-- query, so a subquery's own index paths are never probed with the outer
-- relation's OID (previously "could not read blocks" or a planner error).
-- initPlans are hoisted onto the restoring Sort so SS_finalize_plan accepts
-- the plan (previously "plan should not reference subplan's variable").
-- Each query below must return the same rows the unflipped plan would.
--
CREATE TABLE dbb_sq (id int PRIMARY KEY, cat int);
CREATE TABLE dbb_sq_i (id int PRIMARY KEY, cat int);
INSERT INTO dbb_sq SELECT g, 1 FROM generate_series(1, 5000) g;
INSERT INTO dbb_sq_i SELECT g, CASE WHEN g <= 5 THEN 1 ELSE 2 END
  FROM generate_series(1, 20000) g;
CREATE INDEX dbb_sq_id_idx ON dbb_sq (id);
CREATE INDEX dbb_sq_i_cat_idx ON dbb_sq_i (cat);
ANALYZE dbb_sq;
ANALYZE dbb_sq_i;

-- warm N for the flipped predicate
SELECT count(*) FROM dbb_sq WHERE cat = 1;

-- uncorrelated scalar subquery in the target list (an initPlan)
SELECT s.id, (SELECT max(i.id) FROM dbb_sq_i i WHERE i.cat = 1)
  FROM dbb_sq s WHERE s.cat = 1 ORDER BY s.id DESC LIMIT 3 OFFSET 4000;

-- subquery with its own ORDER BY/LIMIT in the target list
SELECT s.id, (SELECT i.id FROM dbb_sq_i i WHERE i.cat = 1
              ORDER BY i.id DESC LIMIT 1)
  FROM dbb_sq s WHERE s.cat = 1 ORDER BY s.id DESC LIMIT 3 OFFSET 4000;

-- correlated subquery in the target list
SELECT s.id, (SELECT count(*) FROM dbb_sq_i i WHERE i.cat = s.cat)
  FROM dbb_sq s WHERE s.cat = 1 ORDER BY s.id DESC LIMIT 3 OFFSET 4000;

-- differential check: same queries with the flip disabled must agree
CREATE TEMP TABLE subq_flip_on AS
    SELECT s.id, (SELECT max(i.id) FROM dbb_sq_i i WHERE i.cat = 1) AS m
      FROM dbb_sq s WHERE s.cat = 1 ORDER BY s.id DESC LIMIT 3 OFFSET 4000;
SET dbblue_offset_flip = off;
CREATE TEMP TABLE subq_flip_off AS
    SELECT s.id, (SELECT max(i.id) FROM dbb_sq_i i WHERE i.cat = 1) AS m
      FROM dbb_sq s WHERE s.cat = 1 ORDER BY s.id DESC LIMIT 3 OFFSET 4000;
SELECT (SELECT count(*) FROM (SELECT * FROM subq_flip_on
                              EXCEPT SELECT * FROM subq_flip_off) a)
     + (SELECT count(*) FROM (SELECT * FROM subq_flip_off
                              EXCEPT SELECT * FROM subq_flip_on) b)
    AS rows_differing;
SET dbblue_offset_flip = on;

DROP TABLE dbb_sq, dbb_sq_i;
DROP TABLE dbb_sel;
DROP TABLE dbb_pg;

RESET dbblue_count_cache;
RESET dbblue_offset_flip;
