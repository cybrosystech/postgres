--
-- DBblue safe mode (dbblue_safe_mode): refuses UPDATE/DELETE that would change
-- every row.  Two fixes are exercised here:
--
--   Bug 1: an UPDATE on an INSTEAD OF trigger view WITH a real WHERE is allowed
--          (it used to be wrongly refused), while a no-WHERE one, or one whose
--          WHERE never names the view (a forgotten join), is still refused.
--   Bug 2: a DO INSTEAD rule that rewrites a restricted statement into a
--          whole-table change is refused even after AutoPrepare caches the
--          plan (the post-rewrite guard used to be skipped once cached).
--
-- Self-contained: dsu_ objects.

SET client_min_messages = warning;
\set VERBOSITY terse

-- ---------- Bug 1: INSTEAD OF trigger view ----------
CREATE TABLE dsu_acct (id int PRIMARY KEY, bal int);
INSERT INTO dsu_acct VALUES (1, 100), (2, 200), (3, 300);
CREATE VIEW dsu_vacct AS SELECT id, bal FROM dsu_acct;
CREATE FUNCTION dsu_vacct_upd() RETURNS trigger LANGUAGE plpgsql AS
  $$ BEGIN UPDATE dsu_acct SET bal = NEW.bal WHERE id = OLD.id; RETURN NEW; END $$;
CREATE TRIGGER dsu_vacct_io INSTEAD OF UPDATE ON dsu_vacct
  FOR EACH ROW EXECUTE FUNCTION dsu_vacct_upd();
CREATE TABLE dsu_branch (id int);
INSERT INTO dsu_branch VALUES (1);

SET dbblue_safe_mode = on;

-- restricted view update: ALLOWED (Bug 1 fix), changes only id = 2
UPDATE dsu_vacct SET bal = 999 WHERE id = 2;
SELECT id, bal FROM dsu_acct ORDER BY id;

-- no-WHERE view update: still REFUSED
UPDATE dsu_vacct SET bal = 0;

-- forgotten join through the view: REFUSED, as on the table itself; the
-- trigger would fire for every row of the view
UPDATE dsu_vacct SET bal = 0 FROM dsu_branch b WHERE b.id = 1;
UPDATE dsu_acct SET bal = 0 FROM dsu_branch b WHERE b.id = 1;
-- joined to the view's rows: ALLOWED
UPDATE dsu_vacct SET bal = bal FROM dsu_branch b WHERE b.id = dsu_vacct.id;

-- plain table: WHERE allowed, no-WHERE refused, always-true refused
UPDATE dsu_acct SET bal = 111 WHERE id = 1;
UPDATE dsu_acct SET bal = 0;
UPDATE dsu_acct SET bal = 0 WHERE true;

RESET dbblue_safe_mode;

-- ---------- Bug 2: DO INSTEAD rule + AutoPrepare ----------
CREATE TABLE dsu_t (id int, flag bool);
INSERT INTO dsu_t SELECT g, false FROM generate_series(1, 5) g;
CREATE VIEW dsu_vt AS SELECT id, flag FROM dsu_t;
-- a rule that turns any update on the view into a whole-table update
CREATE RULE dsu_vt_upd AS ON UPDATE TO dsu_vt DO INSTEAD UPDATE dsu_t SET flag = true;

SET dbblue_safe_mode = on;
SET compute_query_id = on;
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;

-- Same statement repeated: must be refused every time, whether or not
-- AutoPrepare has cached a plan by now.
UPDATE dsu_vt SET flag = true WHERE id = 3;
UPDATE dsu_vt SET flag = true WHERE id = 3;
UPDATE dsu_vt SET flag = true WHERE id = 3;
UPDATE dsu_vt SET flag = true WHERE id = 3;

-- No row of dsu_t may have changed.
SELECT count(*) FILTER (WHERE flag) AS changed, count(*) AS total FROM dsu_t;

RESET dbblue_autoprepare_enabled;
RESET compute_query_id;

-- ---------- Rule rewriting on every route ----------
-- The same rule-widened statement reached through EXPLAIN ANALYZE (which runs
-- it), a data-modifying WITH, and CREATE TABLE AS: each command rewrites the
-- statement itself, and WITH hides it below a SELECT.  All must be refused.
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
  UPDATE dsu_vt SET flag = true WHERE id = 3;
WITH u AS (UPDATE dsu_vt SET flag = true WHERE id = 3) SELECT 1 AS x;
CREATE TABLE dsu_ctas AS
  WITH u AS (UPDATE dsu_vt SET flag = true WHERE id = 3) SELECT 1 AS x;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
  WITH u AS (UPDATE dsu_vt SET flag = true WHERE id = 3) SELECT 1 AS x;

-- Still no row of dsu_t may have changed.
SELECT count(*) FILTER (WHERE flag) AS changed, count(*) AS total FROM dsu_t;

-- A restricted statement on the table itself still runs on every route.
WITH u AS (UPDATE dsu_t SET flag = false WHERE id = 1) SELECT 'ran' AS restricted_with;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
  UPDATE dsu_t SET flag = false WHERE id = 1;

RESET dbblue_safe_mode;

-- ---------- Plans cached before safe mode was turned on ----------
-- Turning safe mode on invalidates the session's cached plans, so a statement
-- prepared, planned by PL/pgSQL, or cached by AutoPrepare while it was off is
-- parsed and rewritten -- and so checked -- again on its next use.
SET dbblue_safe_mode = off;
PREPARE dsu_wipe AS UPDATE dsu_t SET flag = true;
CREATE FUNCTION dsu_wipe_fn() RETURNS void LANGUAGE plpgsql AS
  $$ BEGIN UPDATE dsu_t SET flag = true; END $$;
SELECT dsu_wipe_fn();	-- plans its UPDATE, and runs it
UPDATE dsu_t SET flag = false WHERE flag;
SET compute_query_id = on;
SET dbblue_autoprepare_enabled = on;
SET dbblue_autoprepare_threshold = 2;
UPDATE dsu_vt SET flag = true WHERE id = 4 AND flag IS NOT NULL;
UPDATE dsu_vt SET flag = true WHERE id = 4 AND flag IS NOT NULL;
UPDATE dsu_vt SET flag = true WHERE id = 4 AND flag IS NOT NULL;
UPDATE dsu_vt SET flag = true WHERE id = 4 AND flag IS NOT NULL;
SELECT state FROM dbblue_autoprepare_shapes(pg_backend_pid())
  WHERE query LIKE 'UPDATE dsu_vt%IS NOT NULL%';
UPDATE dsu_t SET flag = false WHERE flag;

SET dbblue_safe_mode = on;
EXECUTE dsu_wipe;
SELECT dsu_wipe_fn();
UPDATE dsu_vt SET flag = true WHERE id = 4 AND flag IS NOT NULL;
SELECT count(*) FILTER (WHERE flag) AS changed, count(*) AS total FROM dsu_t;

-- Switching it off again needs no re-check: the same statements run.
SET dbblue_safe_mode = off;
EXECUTE dsu_wipe;
SELECT count(*) FILTER (WHERE flag) AS changed FROM dsu_t;
UPDATE dsu_t SET flag = false WHERE flag;
DEALLOCATE dsu_wipe;
RESET dbblue_autoprepare_enabled;
RESET compute_query_id;
RESET dbblue_safe_mode;

-- ---------- Storing a statement is not running it ----------
-- A rule action or a function body is only stored when it is created, so
-- safe mode lets it be created (and restored by pg_restore) and checks it
-- when it runs instead.
SET dbblue_safe_mode = on;
CREATE TABLE dsu_s (id int, v int);
INSERT INTO dsu_s VALUES (1, 0), (2, 0);
CREATE VIEW dsu_vs AS SELECT * FROM dsu_s;
CREATE RULE dsu_vs_del AS ON DELETE TO dsu_vs DO INSTEAD DELETE FROM dsu_s;
CREATE FUNCTION dsu_atomic() RETURNS void LANGUAGE sql
  BEGIN ATOMIC UPDATE dsu_s SET v = 1; END;
-- a string body, validated now because check_function_bodies is on
CREATE FUNCTION dsu_string() RETURNS void LANGUAGE sql AS 'UPDATE dsu_s SET v = 1';
-- ... but none of them can change every row
DELETE FROM dsu_vs WHERE id = 1;
SELECT dsu_atomic();
SELECT dsu_string();
SELECT count(*) AS rows_left, count(*) FILTER (WHERE v <> 0) AS changed FROM dsu_s;
-- a failure while storing a body does not leave safe mode switched off
CREATE FUNCTION dsu_broken() RETURNS void LANGUAGE sql
  BEGIN ATOMIC UPDATE dsu_no_such_table SET v = 1; END;
UPDATE dsu_s SET v = 1;
RESET dbblue_safe_mode;

-- ---------- A view's own WHERE is not the statement's ----------
-- A stored statement on a view is checked before the view's WHERE clause is
-- merged into it, which would make it look restricted: a function body or a
-- rule action that changes every row the view shows is refused like a typed
-- statement.
SET dbblue_safe_mode = on;
CREATE TABLE dsu_p (id int, active bool);
INSERT INTO dsu_p SELECT g, true FROM generate_series(1, 4) g;
CREATE VIEW dsu_p_active AS SELECT * FROM dsu_p WHERE active;
CREATE FUNCTION dsu_p_archive_all() RETURNS void LANGUAGE sql
  BEGIN ATOMIC UPDATE dsu_p_active SET active = false; END;
CREATE FUNCTION dsu_p_archive(p int) RETURNS void LANGUAGE sql
  BEGIN ATOMIC UPDATE dsu_p_active SET active = false WHERE id = p; END;
CREATE TABLE dsu_p_req (id int, p_id int);
INSERT INTO dsu_p_req VALUES (1, 2);
CREATE VIEW dsu_p_req_v AS SELECT * FROM dsu_p_req;
CREATE RULE dsu_p_req_del AS ON DELETE TO dsu_p_req_v DO INSTEAD
  UPDATE dsu_p_active SET active = false;
SELECT dsu_p_archive_all();	-- refused
DELETE FROM dsu_p_req_v WHERE id = 1;	-- the rule's action: refused
UPDATE dsu_p_active SET active = false FROM dsu_p_req r WHERE r.id = 1;	-- refused
SELECT dsu_p_archive(1);	-- restricted: runs
UPDATE dsu_p_active SET active = false WHERE id = 3;	-- runs
SELECT id, active FROM dsu_p ORDER BY id;
RESET dbblue_safe_mode;

-- ---------- TRUNCATE ----------
-- Outside safe mode unless dbblue_safe_mode_truncate is on, like MySQL's safe
-- updates.  Even then a table without data may be truncated: nothing is lost,
-- and a parallel pg_restore truncates each table it has just created.
CREATE TABLE dsu_tr (id int);
INSERT INTO dsu_tr VALUES (1), (2);
CREATE TABLE dsu_tr_empty (id int);
CREATE TABLE dsu_tr_parent (id int) PARTITION BY RANGE (id);
CREATE TABLE dsu_tr_p1 PARTITION OF dsu_tr_parent FOR VALUES FROM (0) TO (10);
CREATE TABLE dsu_tr_p2 PARTITION OF dsu_tr_parent FOR VALUES FROM (10) TO (20);
INSERT INTO dsu_tr_parent VALUES (15);
CREATE TABLE dsu_tr_ref (id int PRIMARY KEY);
CREATE TABLE dsu_tr_fk (ref int REFERENCES dsu_tr_ref);
INSERT INTO dsu_tr_fk VALUES (NULL);

SET dbblue_safe_mode = on;
-- by default TRUNCATE is not checked
TRUNCATE dsu_tr;
SELECT count(*) AS rows_after_default_truncate FROM dsu_tr;
INSERT INTO dsu_tr VALUES (1), (2);

SET dbblue_safe_mode_truncate = on;
TRUNCATE dsu_tr;				-- has data: refused
TRUNCATE dsu_tr_empty;			-- no data: allowed
TRUNCATE dsu_tr_parent;			-- partition dsu_tr_p2 has data: refused
TRUNCATE dsu_tr_ref CASCADE;	-- empty, but cascades to dsu_tr_fk: refused
SELECT (SELECT count(*) FROM dsu_tr) AS tr,
       (SELECT count(*) FROM dsu_tr_parent) AS parent,
       (SELECT count(*) FROM dsu_tr_fk) AS fk;
-- A named table with data is refused before CASCADE opens, and exclusively
-- locks, the tables that reference it: no "truncate cascades" notice.
INSERT INTO dsu_tr_ref VALUES (1);
SET client_min_messages = notice;
TRUNCATE dsu_tr_ref CASCADE;	-- has data: refused at once
SET client_min_messages = warning;

-- it only acts together with dbblue_safe_mode
SET dbblue_safe_mode = off;
TRUNCATE dsu_tr;
SELECT count(*) AS rows_after_unguarded_truncate FROM dsu_tr;
RESET dbblue_safe_mode_truncate;
RESET dbblue_safe_mode;
DROP TABLE dsu_tr, dsu_tr_empty, dsu_tr_parent, dsu_tr_fk, dsu_tr_ref;

-- ---------- The error code ----------
-- Every refusal reports SQLSTATE 0A000 (feature_not_supported), never an
-- integrity-constraint code: psycopg2 turns class 23 into IntegrityError,
-- which Odoo shows as a validation error and logs without a traceback.
CREATE FUNCTION dsu_sqlstate(stmt text) RETURNS text LANGUAGE plpgsql AS
  $$ BEGIN EXECUTE stmt; RETURN 'no error'; EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE; END $$;
SET dbblue_safe_mode = on;
SET dbblue_safe_mode_truncate = on;
SELECT dsu_sqlstate('UPDATE dsu_acct SET bal = 0') AS no_where,
       dsu_sqlstate('UPDATE dsu_acct SET bal = 0 WHERE true') AS always_true,
       dsu_sqlstate('DELETE FROM dsu_acct WHERE false') AS not_referring,
       dsu_sqlstate('MERGE INTO dsu_acct USING (VALUES (1)) v(id) ON true WHEN MATCHED THEN DELETE') AS merge,
       dsu_sqlstate('TRUNCATE dsu_acct') AS truncate,
       dsu_sqlstate('UPDATE dsu_acct SET bal = bal WHERE id = 1') AS restricted;
RESET dbblue_safe_mode_truncate;
RESET dbblue_safe_mode;

-- ---------- A subquery does not hide an unrestricted target ----------
-- The WHERE clause must refer to the table being changed whether or not it,
-- the SET list or RETURNING contains a subquery, so a forgotten join is still
-- caught.  A reference to the table inside a subquery counts.
CREATE TABLE dsu_src (id int, x int);
INSERT INTO dsu_src VALUES (1, 1);
SET dbblue_safe_mode = on;
UPDATE dsu_acct SET bal = (SELECT 7) FROM dsu_src WHERE dsu_src.id = 1;
DELETE FROM dsu_acct WHERE now() > '2000-01-01' RETURNING (SELECT 1);
-- a forgotten join whose WHERE has a subquery, and a WHERE that is only one
UPDATE dsu_acct SET bal = 0 FROM dsu_src
  WHERE dsu_src.x = (SELECT max(x) FROM dsu_src);
DELETE FROM dsu_acct WHERE (SELECT 1) = 1;
-- a rule that changes the whole table, reached with a subquery in the WHERE
UPDATE dsu_vt SET flag = true WHERE id IN (SELECT 3);
-- a subquery that refers to the table, or is compared with one of its
-- columns, is accepted, and so is a proper join
UPDATE dsu_acct SET bal = bal
  WHERE EXISTS (SELECT 1 FROM dsu_src WHERE dsu_src.id = dsu_acct.id);
DELETE FROM dsu_acct WHERE id IN (SELECT id FROM dsu_src WHERE x = 99);
UPDATE dsu_acct SET bal = (SELECT 7) FROM dsu_src WHERE dsu_acct.id = dsu_src.id;
RESET dbblue_safe_mode;
SELECT id, bal FROM dsu_acct ORDER BY id;
DROP TABLE dsu_src;

-- ---------- Temporary tables ----------
-- Only the session that created a temporary table can see it, and it is
-- dropped with the session, so safe mode leaves it alone.  Normal and
-- unlogged tables are still guarded, and so is a normal table reached through
-- a temporary view or through a rule on a temporary table.
CREATE TEMP TABLE dsu_tmp (id int, v int);
INSERT INTO dsu_tmp VALUES (1, 0), (2, 0);
CREATE TEMP TABLE dsu_tmp_part (id int, v int) PARTITION BY RANGE (id);
CREATE TEMP TABLE dsu_tmp_p1 PARTITION OF dsu_tmp_part FOR VALUES FROM (0) TO (10);
INSERT INTO dsu_tmp_part VALUES (1, 0);
CREATE UNLOGGED TABLE dsu_unlogged (id int, v int);
INSERT INTO dsu_unlogged VALUES (1, 0);
CREATE TABLE dsu_perm (id int, v int);
INSERT INTO dsu_perm VALUES (1, 0), (2, 0);
CREATE TEMP VIEW dsu_tmp_view AS SELECT * FROM dsu_perm WHERE v = 0;
CREATE TEMP TABLE dsu_tmp_ruled (id int, v int);
INSERT INTO dsu_tmp_ruled VALUES (1, 0);
CREATE RULE dsu_tmp_ruled_upd AS ON UPDATE TO dsu_tmp_ruled
  DO INSTEAD UPDATE dsu_perm SET v = 9;
SET dbblue_safe_mode = on;
SET dbblue_safe_mode_truncate = on;
-- temporary tables: allowed
UPDATE dsu_tmp SET v = 1;
MERGE INTO dsu_tmp USING (VALUES (1)) s(id) ON true WHEN MATCHED THEN UPDATE SET v = 2;
SELECT count(*) FILTER (WHERE v = 2) AS merged FROM dsu_tmp;
WITH d AS (DELETE FROM dsu_tmp RETURNING *) SELECT count(*) AS deleted FROM d;
DELETE FROM dsu_tmp_part;
INSERT INTO dsu_tmp VALUES (1, 0);
TRUNCATE dsu_tmp;
-- unlogged and normal tables: refused
DELETE FROM dsu_unlogged;
TRUNCATE dsu_unlogged;
UPDATE dsu_perm SET v = 1;
-- a normal table reached through a temporary view or a rule: refused
DELETE FROM dsu_tmp_view;
UPDATE dsu_tmp_ruled SET v = 1 WHERE id = 1;
RESET dbblue_safe_mode_truncate;
RESET dbblue_safe_mode;
SELECT (SELECT count(*) FROM dsu_tmp) AS tmp,
       (SELECT count(*) FROM dsu_tmp_part) AS tmp_part,
       (SELECT count(*) FROM dsu_unlogged) AS unlogged,
       (SELECT count(*) FILTER (WHERE v <> 0) FROM dsu_perm) AS perm_changed;
DROP VIEW dsu_tmp_view;
DROP TABLE dsu_tmp, dsu_tmp_part, dsu_unlogged, dsu_perm, dsu_tmp_ruled;

-- ---------- What a "does not refer to the table" refusal says ----------
-- Shown in full: such a restriction selects every row or none, and the hint
-- depends on whether the user wrote the statement (a forgotten join, so join
-- it) or a rule produced it.
\set VERBOSITY default
CREATE TABLE dsu_imp (partner_id int, new_bal int);
INSERT INTO dsu_imp VALUES (1, 50);
SET dbblue_safe_mode = on;
UPDATE dsu_acct a SET bal = i.new_bal FROM dsu_imp i WHERE i.partner_id = 1;
DELETE FROM dsu_acct a USING dsu_imp i WHERE i.partner_id = 1;
MERGE INTO dsu_acct a USING dsu_imp i ON i.partner_id = 1
  WHEN MATCHED THEN UPDATE SET bal = i.new_bal;
UPDATE dsu_vt SET flag = true WHERE id = 3;
RESET dbblue_safe_mode;
DROP TABLE dsu_imp;
\set VERBOSITY terse

-- ---------- A user cannot switch it off ----------
-- Safe mode is enabled per role, for the people who run SQL by hand, and only
-- guards anything if they cannot turn it off: SET, SET LOCAL, RESET,
-- set_config(), a function's SET clause and their own role settings all need
-- superuser.
CREATE ROLE regress_dsu_consultant;
GRANT SELECT, UPDATE ON dsu_acct TO regress_dsu_consultant;
GRANT CREATE ON SCHEMA public TO regress_dsu_consultant;
ALTER ROLE regress_dsu_consultant SET dbblue_safe_mode = on;
SELECT setconfig FROM pg_db_role_setting
  WHERE setrole = 'regress_dsu_consultant'::regrole;
SET dbblue_safe_mode = on;		-- what logging in as the role does
SET SESSION AUTHORIZATION regress_dsu_consultant;
SHOW dbblue_safe_mode;
SET dbblue_safe_mode = off;
BEGIN;
SET LOCAL dbblue_safe_mode = off;
ROLLBACK;
RESET dbblue_safe_mode;
SELECT set_config('dbblue_safe_mode', 'off', false);
CREATE FUNCTION dsu_unguarded() RETURNS void LANGUAGE sql
  SET dbblue_safe_mode = off AS 'UPDATE dsu_acct SET bal = 0';
ALTER ROLE regress_dsu_consultant SET dbblue_safe_mode = off;
ALTER ROLE regress_dsu_consultant RESET dbblue_safe_mode;
-- still on: an unrestricted statement is refused, a restricted one runs
SHOW dbblue_safe_mode;
UPDATE dsu_acct SET bal = 0;
UPDATE dsu_acct SET bal = bal WHERE id = 1;
RESET SESSION AUTHORIZATION;
RESET dbblue_safe_mode;
DROP OWNED BY regress_dsu_consultant;
DROP ROLE regress_dsu_consultant;

-- ---------- MERGE ... WHEN NOT MATCHED BY SOURCE ----------
-- Such an action changes the target rows the ON condition does NOT match, so
-- for it "ON false" reaches every row, and so does an ON condition that never
-- mentions the target.  One that joins the target is fine.
SET dbblue_safe_mode = on;
MERGE INTO dsu_acct a USING (VALUES (1)) s(id) ON false
  WHEN NOT MATCHED BY SOURCE THEN DELETE;
MERGE INTO dsu_acct a USING (VALUES (1)) s(id) ON s.id = 1
  WHEN NOT MATCHED BY SOURCE THEN UPDATE SET bal = 0;
WITH m AS (
  MERGE INTO dsu_acct a USING (VALUES (1)) s(id) ON a.id = s.id
    WHEN NOT MATCHED BY SOURCE THEN UPDATE SET bal = bal
    RETURNING a.id)
SELECT id AS not_matched_by_source FROM m ORDER BY id;
RESET dbblue_safe_mode;

-- ---------- WITH and EXPLAIN on a normal table ----------
-- A data-modifying WITH is checked like the statement on its own, and so is a
-- statement under EXPLAIN: with ANALYZE it really runs, and without it the
-- same statement is refused too, so the plan of a refused statement is never
-- shown as if it were acceptable.
SET dbblue_safe_mode = on;
WITH gone AS (DELETE FROM dsu_acct RETURNING *) SELECT count(*) FROM gone;
WITH gone AS (UPDATE dsu_acct SET bal = 0 WHERE true RETURNING *)
  SELECT count(*) FROM gone;
EXPLAIN (COSTS OFF) DELETE FROM dsu_acct;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
  DELETE FROM dsu_acct;
WITH gone AS (DELETE FROM dsu_acct WHERE id = 99 RETURNING *)
  SELECT count(*) AS deleted FROM gone;
RESET dbblue_safe_mode;
SELECT count(*) AS rows_left FROM dsu_acct;

-- cleanup
DROP FUNCTION dsu_p_archive_all(), dsu_p_archive(int);
DROP VIEW dsu_p_req_v, dsu_p_active;
DROP TABLE dsu_p_req, dsu_p;
DROP VIEW dsu_vs;
DROP FUNCTION dsu_atomic(), dsu_string();
DROP TABLE dsu_s;
DROP FUNCTION dsu_wipe_fn();
DROP FUNCTION dsu_sqlstate(text);
DROP VIEW dsu_vt;
DROP TABLE dsu_t;
DROP VIEW dsu_vacct;
DROP TABLE dsu_acct;
DROP TABLE dsu_branch;
DROP FUNCTION dsu_vacct_upd();
