--
-- DBblue COUNT cache
--
-- Every check here asserts on the *answer*, never on log output or timing, so
-- the expected file stays deterministic.  The cache is only ever correct if a
-- cached count equals what a fresh scan would return, so comparing answers is
-- also exactly the property that matters.
--
-- The OFFSET-flip rewrite lives in dbblue_offsetflip.sql; the flip needs a
-- cached count to fire, but every count-cache check below is independent of
-- it, so this file only sets dbblue_count_cache.
--

SET dbblue_count_cache = on;

CREATE TABLE dbb_cc (id int PRIMARY KEY, grp int, payload text);
INSERT INTO dbb_cc SELECT g, g % 10, 'row' || g FROM generate_series(1, 100) g;

-- Warm the cache, then confirm each kind of local write is reflected.
SELECT count(*) FROM dbb_cc WHERE id > 0;

INSERT INTO dbb_cc SELECT g, g % 10, 'row' || g FROM generate_series(101, 120) g;
SELECT count(*) AS after_insert FROM dbb_cc WHERE id > 0;

DELETE FROM dbb_cc WHERE id > 110;
SELECT count(*) AS after_delete FROM dbb_cc WHERE id > 0;

-- An UPDATE that moves rows across the predicate boundary must be reflected.
SELECT count(*) FROM dbb_cc WHERE grp = 3;
UPDATE dbb_cc SET grp = 3 WHERE grp = 4;
SELECT count(*) AS after_update FROM dbb_cc WHERE grp = 3;

--
-- A count captured by a transaction that then rolls back must not be cached:
-- it counted rows that no longer exist.
--
BEGIN;
INSERT INTO dbb_cc SELECT g, 0, 'x' FROM generate_series(500, 560) g;
SELECT count(*) AS inside_txn FROM dbb_cc WHERE id > 0;
ROLLBACK;
SELECT count(*) AS after_rollback FROM dbb_cc WHERE id > 0;

-- Same, via subtransaction rollback.
BEGIN;
SAVEPOINT sp;
INSERT INTO dbb_cc SELECT g, 0, 'x' FROM generate_series(600, 660) g;
SELECT count(*) AS inside_subxact FROM dbb_cc WHERE id > 0;
ROLLBACK TO SAVEPOINT sp;
COMMIT;
SELECT count(*) AS after_rollback_to_savepoint FROM dbb_cc WHERE id > 0;

-- Same, via a PL/pgSQL EXCEPTION block (an implicit subtransaction).
DO $$
BEGIN
    INSERT INTO dbb_cc SELECT g, 0, 'x' FROM generate_series(700, 760) g;
    PERFORM count(*) FROM dbb_cc WHERE id > 0;
    RAISE EXCEPTION 'rollback me';
EXCEPTION WHEN OTHERS THEN
    NULL;
END $$;
SELECT count(*) AS after_plpgsql_exception FROM dbb_cc WHERE id > 0;

--
-- TRUNCATE changes the count drastically and must invalidate.
--
CREATE TABLE dbb_cc_tr (id int);
INSERT INTO dbb_cc_tr SELECT generate_series(1, 50);
SELECT count(*) FROM dbb_cc_tr WHERE id > 0;
TRUNCATE dbb_cc_tr;
SELECT count(*) AS after_truncate FROM dbb_cc_tr WHERE id > 0;

--
-- A STABLE function in the predicate must not be cached: the fingerprint
-- hashes the expression, so one key would serve every role.
--
CREATE ROLE regress_dbb_alice;
CREATE ROLE regress_dbb_bob;
CREATE TABLE dbb_cc_own (id int, owner name);
INSERT INTO dbb_cc_own VALUES
    (1, 'regress_dbb_alice'), (2, 'regress_dbb_alice'), (3, 'regress_dbb_alice'),
    (4, 'regress_dbb_bob'), (5, 'regress_dbb_bob');
GRANT SELECT ON dbb_cc_own TO regress_dbb_alice, regress_dbb_bob;

SET ROLE regress_dbb_alice;
SELECT count(*) AS alice_sees FROM dbb_cc_own WHERE owner = current_user;
SET ROLE regress_dbb_bob;
SELECT count(*) AS bob_sees FROM dbb_cc_own WHERE owner = current_user;
RESET ROLE;

--
-- Table-level RLS: the visible row set depends on the role, and the cache
-- key has no role component, so counts over RLS relations must never be
-- cached or served.  The predicate here is immutable and would otherwise
-- fingerprint cleanly; each role must get its own ground-truth count even
-- though both run in this same backend.
--
CREATE TABLE dbb_rls (id int, owner name);
INSERT INTO dbb_rls VALUES
    (1, 'regress_dbb_alice'), (2, 'regress_dbb_alice'),
    (4, 'regress_dbb_bob'), (5, 'regress_dbb_bob'), (6, 'regress_dbb_bob');
ALTER TABLE dbb_rls ENABLE ROW LEVEL SECURITY;
CREATE POLICY dbb_rls_owner ON dbb_rls USING (owner = current_user);
GRANT SELECT ON dbb_rls TO regress_dbb_alice, regress_dbb_bob;

SET ROLE regress_dbb_alice;
SELECT count(*) AS rls_alice FROM dbb_rls WHERE id > 0;
SET ROLE regress_dbb_bob;
SELECT count(*) AS rls_bob FROM dbb_rls WHERE id > 0;
SET ROLE regress_dbb_alice;
SELECT count(*) AS rls_alice_again FROM dbb_rls WHERE id > 0;
RESET ROLE;

--
-- Parameterised predicates are rejected, so distinct parameter values must not
-- collide on one cache entry.
--
PREPARE dbb_p(int) AS SELECT count(*) FROM dbb_cc WHERE grp = $1;
EXECUTE dbb_p(3);
EXECUTE dbb_p(5);
EXECUTE dbb_p(3);
DEALLOCATE dbb_p;

--
-- Shapes that must be rejected, and must still answer correctly.
--
-- no WHERE clause at all
SELECT count(*) AS unfiltered FROM dbb_cc;
-- volatile function
SELECT count(*) AS volatile_qual FROM dbb_cc WHERE id > 0 AND random() <= 1.0;
-- subquery in the predicate
SELECT count(*) AS sublink FROM dbb_cc WHERE id IN (SELECT id FROM dbb_cc);
-- join
SELECT count(*) AS joined FROM dbb_cc c1 JOIN dbb_cc c2 ON c2.id = c1.id;
-- a system catalog
SELECT count(*) > 0 AS catalog_ok FROM pg_class WHERE relkind = 'r';

--
-- Partitioned tables are excluded; writes bump the leaf's stamp, not the
-- parent's, so the parent must never serve a cached count.
--
CREATE TABLE dbb_part (id int, val int) PARTITION BY RANGE (id);
CREATE TABLE dbb_part_1 PARTITION OF dbb_part FOR VALUES FROM (1) TO (100);
CREATE TABLE dbb_part_2 PARTITION OF dbb_part FOR VALUES FROM (100) TO (200);
INSERT INTO dbb_part SELECT g, g FROM generate_series(1, 150) g;
SELECT count(*) FROM dbb_part WHERE id > 0;
INSERT INTO dbb_part_1 SELECT g, g FROM generate_series(50, 59) g;
SELECT count(*) AS after_leaf_insert FROM dbb_part WHERE id > 0;

--
-- Paths where rows change without any tableam tuple write happening on the
-- relation being counted.  These are covered by the relcache callback rather
-- than by write stamps, so they get their own checks.
--
-- REFRESH MATERIALIZED VIEW swaps in a whole new relfilenode.
CREATE TABLE dbb_mvsrc (id int);
INSERT INTO dbb_mvsrc SELECT generate_series(1, 100);
CREATE MATERIALIZED VIEW dbb_mv AS SELECT id FROM dbb_mvsrc;
SELECT count(*) FROM dbb_mv WHERE id > 0;
INSERT INTO dbb_mvsrc SELECT generate_series(101, 150);
REFRESH MATERIALIZED VIEW dbb_mv;
SELECT count(*) AS after_refresh FROM dbb_mv WHERE id > 0;

-- A rewrite that changes how the predicate evaluates.  numeric 50.6 satisfies
-- "> 50.5"; after rounding to int it still does, but the rewrite must not let a
-- pre-rewrite count survive regardless.
CREATE TABLE dbb_alt (id int, v numeric);
INSERT INTO dbb_alt SELECT g, g + 0.6 FROM generate_series(1, 100) g;
SELECT count(*) FROM dbb_alt WHERE v > 50.5;
ALTER TABLE dbb_alt ALTER COLUMN v TYPE int;
SELECT count(*) AS after_type_change FROM dbb_alt WHERE v > 50.5;

-- VACUUM FULL rewrites the heap; the count must reflect the preceding DELETE.
SELECT count(*) FROM dbb_alt WHERE id > 0;
DELETE FROM dbb_alt WHERE id > 60;
VACUUM FULL dbb_alt;
SELECT count(*) AS after_vacuum_full FROM dbb_alt WHERE id > 0;

--
-- A cache-served count must behave like an executed one for SPI, command
-- tags, cursors and EXPLAIN ANALYZE (es_processed accounting).
--
CREATE TABLE dbb_srv (a int);
INSERT INTO dbb_srv SELECT generate_series(1, 20);
SELECT count(*) FROM dbb_srv WHERE a < 7;
SELECT count(*) FROM dbb_srv WHERE a < 7;	-- hit

-- PL/pgSQL and SPI on a hit
DO $$
DECLARE n bigint;
BEGIN
  SELECT count(*) INTO n FROM dbb_srv WHERE a < 7;
  RAISE NOTICE 'select into: %', n;
  FOR n IN SELECT count(*) FROM dbb_srv WHERE a < 7 LOOP
    RAISE NOTICE 'for loop: %', n;
  END LOOP;
END $$;
CREATE FUNCTION dbb_srv_f() RETURNS bigint LANGUAGE plpgsql AS
$$ DECLARE n bigint; BEGIN SELECT count(*) INTO n FROM dbb_srv WHERE a < 7; RETURN n; END $$;
SELECT dbb_srv_f();
SELECT dbb_srv_f();

-- command tags must say SELECT 1
CREATE TABLE dbb_srv_ctas AS SELECT count(*) FROM dbb_srv WHERE a < 7;
SELECT count(*) INTO dbb_srv_into FROM dbb_srv WHERE a < 7;
CREATE MATERIALIZED VIEW dbb_srv_mv AS SELECT count(*) AS c FROM dbb_srv WHERE a < 7;
SELECT * FROM dbb_srv_ctas, dbb_srv_into, dbb_srv_mv;
DROP TABLE dbb_srv_ctas;
DO $$
DECLARE rc bigint;
BEGIN
  EXECUTE 'CREATE TABLE dbb_srv_ctas AS SELECT count(*) FROM dbb_srv WHERE a < 7';
  GET DIAGNOSTICS rc = ROW_COUNT;
  RAISE NOTICE 'ctas rows: %', rc;
END $$;

-- a cursor returns the single row once, whatever the fetch size
BEGIN;
DECLARE dbb_c1 CURSOR FOR SELECT count(*) FROM dbb_srv WHERE a < 7;
FETCH 1 FROM dbb_c1;
FETCH 1 FROM dbb_c1;
FETCH ALL FROM dbb_c1;
COMMIT;
BEGIN;
DECLARE dbb_c2 CURSOR FOR SELECT count(*) FROM dbb_srv WHERE a < 7;
FETCH ALL FROM dbb_c2;
FETCH ALL FROM dbb_c2;
COMMIT;

-- EXPLAIN ANALYZE shows the aggregate producing its row
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT count(*) FROM dbb_srv WHERE a < 7;

DROP FUNCTION dbb_srv_f();
DROP MATERIALIZED VIEW dbb_srv_mv;
DROP TABLE dbb_srv, dbb_srv_ctas, dbb_srv_into;

RESET dbblue_count_cache;

DROP MATERIALIZED VIEW dbb_mv;
DROP TABLE dbb_cc, dbb_cc_tr, dbb_cc_own, dbb_rls, dbb_part, dbb_mvsrc, dbb_alt;
DROP ROLE regress_dbb_alice, regress_dbb_bob;
