--
-- DBblue dedicated audit log: which Odoo user a change is credited to.
--
-- Odoo's ORM stamps write_uid and write_date (the transaction's now() in
-- UTC) on every create and write, so write_uid names the user acting now.
-- Odoo code that changes rows with plain SQL, such as the partner merge
-- wizard, stamps neither, so write_uid still names whoever last edited the
-- row.  Such a change is credited to no one, as a DELETE is, rather than to
-- that colleague.
--
-- Self-contained: daa_ objects, res_users and res_partner, plus a dbblue
-- schema that is dropped again.

SET client_min_messages = warning;      -- hide the one-time audit DDL notices
DROP SCHEMA IF EXISTS dbblue CASCADE;
SET dbblue_audit_operations = 'all';

-- Odoo-shaped identity tables: user 2 is Alice, user 3 is Bob.
CREATE TABLE res_partner (id int PRIMARY KEY, name text);
CREATE TABLE res_users (id int PRIMARY KEY, partner_id int);
INSERT INTO res_partner VALUES (12, 'Alice'), (13, 'Bob');
INSERT INTO res_users VALUES (2, 12), (3, 13);

-- A sale order Bob created and last edited through Odoo, days ago.
CREATE TABLE daa_order (id int PRIMARY KEY, partner_id int, amount numeric,
                        create_uid int, write_uid int, write_date timestamp);
INSERT INTO daa_order VALUES (1, 8, 100, 3, 3, '2026-11-20 09:00:00');
SET dbblue_audit_tables = 'public.daa_order';

-- (1) Alice merges customer 8 into customer 7.  The merge wizard moves the
-- order with plain SQL, which stamps nothing: credited to no one, not to
-- Bob, whose id stays in the row's data.
UPDATE daa_order SET partner_id = 7 WHERE partner_id IN (8);

-- (2) Alice edits the order through the ORM, which stamps it: credited to her.
UPDATE daa_order SET amount = 120, write_uid = 2,
       write_date = now() AT TIME ZONE 'UTC' WHERE id = 1;

-- (3) Alice creates an order, and Odoo then writes a recomputed field in the
-- same transaction.  Both carry this transaction's write_date, so both are
-- credited to her.
BEGIN;
INSERT INTO daa_order VALUES (2, 7, 0, 2, 2, now() AT TIME ZONE 'UTC');
UPDATE daa_order SET amount = 50, write_uid = 2,
       write_date = now() AT TIME ZONE 'UTC' WHERE id = 2;
COMMIT;

-- (4) A delete is credited to no one, as before.
DELETE FROM daa_order WHERE id = 2;

SELECT id, dml_op,
       coalesce(old_data->>'partner_id', '-') || ' -> ' ||
           coalesce(new_data->>'partner_id', '-') AS partner,
       coalesce(new_data, old_data)->>'write_uid' AS row_write_uid,
       odoo_write_uid, odoo_changed_by, odoo_created_by
  FROM dbblue.dbblue_audit_log ORDER BY id;

-- cleanup
RESET dbblue_audit_tables;
RESET dbblue_audit_operations;
DROP SCHEMA dbblue CASCADE;
DROP TABLE daa_order, res_users, res_partner;
