--
-- DBblue dedicated audit log: dbblue_audit_exclude_columns.
--
-- A masked column keeps its key in old_data and new_data, but its value is
-- written as ***.  A bare column name applies to every audited table, as
-- *.column does: it used to be skipped without a word, so 'password' looked
-- accepted while every password was logged in plain text.  An entry that can
-- never match a column is refused when the setting is changed.
--
-- Self-contained: dae_ objects plus a dbblue schema that is dropped again.

SET client_min_messages = warning;      -- hide the one-time audit DDL notices
\set VERBOSITY terse
DROP SCHEMA IF EXISTS dbblue CASCADE;
SET dbblue_audit_operations = 'all';

CREATE TABLE dae_users (id int PRIMARY KEY, login text, password text);
CREATE TABLE dae_partner (id int PRIMARY KEY, name text, vat text);
SET dbblue_audit_tables = 'public.dae_users, public.dae_partner';

-- A bare name masks the column in every audited table.
SET dbblue_audit_exclude_columns = 'password, vat';
INSERT INTO dae_users VALUES (1, 'alice', 'secret-hash');
INSERT INTO dae_partner VALUES (1, 'Acme', 'BE0477472799');
UPDATE dae_users SET password = 'new-hash' WHERE id = 1;
UPDATE dae_partner SET vat = 'BE0999999999' WHERE id = 1;
SELECT rel_name, dml_op,
       old_data->>'password' AS old_password, new_data->>'password' AS new_password,
       old_data->>'vat' AS old_vat, new_data->>'vat' AS new_vat,
       coalesce(new_data->>'login', new_data->>'name') AS not_masked
  FROM dbblue.dbblue_audit_log ORDER BY id;

-- The qualified forms work as before, and a blank entry is ignored.
SET dbblue_audit_exclude_columns = 'dae_users.password, public.dae_partner.vat, *.login, ';
TRUNCATE dbblue.dbblue_audit_log;
UPDATE dae_users SET login = 'alice2', password = 'hash3' WHERE id = 1;
UPDATE dae_partner SET name = 'Acme NV', vat = 'BE0111111111' WHERE id = 1;
SELECT rel_name, new_data->>'login' AS login, new_data->>'password' AS password,
       new_data->>'name' AS name, new_data->>'vat' AS vat
  FROM dbblue.dbblue_audit_log ORDER BY id;

-- Entries that can never match a column are refused, naming the entry.
\set VERBOSITY default
SET dbblue_audit_exclude_columns = 'password, public.dae_users.password.extra';
SET dbblue_audit_exclude_columns = 'dae_users.';
SET dbblue_audit_exclude_columns = 'password, .vat';
SET dbblue_audit_exclude_columns = 'dae_users.*';
SET dbblue_audit_exclude_columns = '*';
SET dbblue_audit_exclude_columns = '"password';
\set VERBOSITY terse
-- and leave the setting as it was
SHOW dbblue_audit_exclude_columns;

-- cleanup
RESET dbblue_audit_exclude_columns;
RESET dbblue_audit_tables;
RESET dbblue_audit_operations;
DROP SCHEMA dbblue CASCADE;
DROP TABLE dae_users, dae_partner;
