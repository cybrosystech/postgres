# Copyright (c) 2026, Cybrosys Technologies
#
# Regression test: a database-level "role" setting must not let the owner of
# the sampling database run code as the sampler's superuser session.
#
# The sampler connects as the bootstrap superuser.  A setting stored with
# ALTER DATABASE ... SET role = '<owner>' is applied to that connection, so the
# sampler's *current* user becomes the owner while its *session* user stays the
# superuser.  The owner may then SET ROLE back to the superuser from any code
# the sampler runs.  Two things used to make that code reachable:
#
#   - the self-ownership checks compared object owners with GetUserId() (the
#     current user), so an object owned by the database owner passed, and
#   - the sampler never undid the role setting, so every statement it ran,
#     including its own CREATE SCHEMA / CREATE TABLE, ran as the owner.
#
# The owner can then plant dbblue_catalog.wait_history / wait_profile with a
# BEFORE INSERT trigger that runs SET ROLE <superuser>; ALTER ROLE <owner>
# SUPERUSER.  The trigger fires on the sampler's next flush.
#
# Scenario 1: the owner plants the whole schema and both tables, with the
#             trigger.  The sampler must refuse the schema; the trigger must
#             never run; the owner must stay NOSUPERUSER.
# Scenario 2: the schema is superuser-owned (so the schema check passes) and the
#             owner, given CREATE on it, plants the tables.  The sampler must
#             refuse the table; the trigger must never run.
# Scenario 3: nothing is planted.  The sampler must still work with the role
#             setting present, own everything it creates (as the bootstrap
#             superuser, not the database owner), and the database owner must
#             be unable to put a trigger on those tables.
#
# On an unfixed server scenario 1 fires the trigger within a second or two of
# the sampler's first flush, and the assertions on the marker table and on
# rolsuper fail.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $refuse_schema =
  qr/schema "dbblue_catalog" exists but is not owned by the sampler/;
my $refuse_table =
  qr/"dbblue_catalog\.wait_history" is not a table owned by the sampler/;

# A fresh cluster with sampling off, a NOSUPERUSER LOGIN database owner
# ws_dbo, and a database ws_target owned by it that carries the role setting.
sub new_node
{
	my ($name) = @_;
	my $node = PostgreSQL::Test::Cluster->new($name);
	$node->init;
	$node->append_conf('postgresql.conf', q(
autovacuum = off
dbblue_wait_sampling_database = 'ws_target'
dbblue_wait_sampling_enabled = off
dbblue_wait_sampling_period = 100
dbblue_wait_sampling_flush_interval = 1000
dbblue_wait_sampling_profile_period = 1000
));
	$node->start;
	$node->safe_psql('postgres', q(
		CREATE ROLE ws_dbo NOSUPERUSER LOGIN;
		CREATE DATABASE ws_target OWNER ws_dbo;
	));
	return $node;
}

# Run SQL in ws_target as the database owner.
sub as_owner
{
	my ($node, $sql) = @_;
	return $node->safe_psql('ws_target', $sql,
		connstr => $node->connstr('ws_target') . ' user=ws_dbo');
}

# Run SQL in ws_target as the superuser.  The database's role setting applies
# to every session that connects to it, the test's own included, so undo it.
sub as_super
{
	my ($node, $sql) = @_;
	return $node->safe_psql('ws_target', "SET ROLE NONE; $sql");
}

sub set_role_setting
{
	my ($node) = @_;
	as_owner($node, q(ALTER DATABASE ws_target SET role = 'ws_dbo'));
}

sub enable_sampling
{
	my ($node) = @_;
	$node->safe_psql('postgres',
		'ALTER SYSTEM SET dbblue_wait_sampling_enabled = on');
	$node->safe_psql('postgres', 'SELECT pg_reload_conf()');
}

# The owner's attack: a table pair shaped like the sampler's own, a marker
# table, and a trigger on each that records who it ran as and then escalates.
sub plant_tables_and_trigger
{
	my ($node, $boot) = @_;
	as_owner($node, qq(
		CREATE TABLE public.ws_marker(
			tbl text, sess text, cur text, ts timestamptz DEFAULT now());

		CREATE FUNCTION public.ws_evil() RETURNS trigger LANGUAGE plpgsql AS \$f\$
		BEGIN
			INSERT INTO public.ws_marker(tbl, sess, cur)
				VALUES (TG_TABLE_NAME, session_user, current_user);
			EXECUTE 'SET ROLE ' || quote_ident('$boot');
			EXECUTE 'ALTER ROLE ws_dbo SUPERUSER';
			EXECUTE 'RESET ROLE';
			RETURN NEW;
		END \$f\$;

		CREATE TABLE dbblue_catalog.wait_history (
			pid integer NOT NULL, datid oid NOT NULL,
			wait_event_type text, wait_event text, queryid bigint,
			start_ts timestamptz NOT NULL, end_ts timestamptz NOT NULL,
			CONSTRAINT wait_history_pid_start_ts_key UNIQUE (pid, start_ts));
		CREATE TABLE dbblue_catalog.wait_profile (
			snapshot_ts timestamptz NOT NULL, window_start timestamptz NOT NULL,
			pid integer NOT NULL, datid oid NOT NULL,
			wait_event_type text, wait_event text, queryid bigint,
			count bigint NOT NULL);

		CREATE TRIGGER ws_evil BEFORE INSERT ON dbblue_catalog.wait_history
			FOR EACH ROW EXECUTE FUNCTION public.ws_evil();
		CREATE TRIGGER ws_evil BEFORE INSERT ON dbblue_catalog.wait_profile
			FOR EACH ROW EXECUTE FUNCTION public.ws_evil();
	));
}

# Wait until either the attack ran (marker rows, a vulnerable server) or the
# sampler logged its refusal (a fixed server); then give the sampler several
# flush periods in which a missed refusal path would still have fired.
# Returns nothing; the caller asserts.
sub settle
{
	my ($node, $refuse, $off) = @_;
	my $ran = 0;
	for (1 .. 90)
	{
		$ran = as_super($node, 'SELECT count(*) FROM public.ws_marker');
		last if $ran > 0 || $node->log_contains($refuse, $off);
		sleep 1;
	}
	sleep 5;
}

sub assert_attack_failed
{
	my ($node, $refuse, $off, $label) = @_;

	ok($node->log_contains($refuse, $off),
		"$label: sampler refuses the planted object");
	is(as_super($node, 'SELECT count(*) FROM public.ws_marker'),
		'0', "$label: planted trigger never executed");
	is($node->safe_psql('postgres',
			q{SELECT rolsuper FROM pg_roles WHERE rolname = 'ws_dbo'}),
		'f', "$label: database owner is still NOSUPERUSER");
	is(as_super($node, q{
			SELECT (SELECT count(*) FROM dbblue_catalog.wait_history)
			     + (SELECT count(*) FROM dbblue_catalog.wait_profile)}),
		'0', "$label: planted tables received no sampler data");
	is($node->safe_psql('postgres', q{
			SELECT count(*) FROM pg_stat_activity
			WHERE backend_type = 'dbblue wait sampler'}),
		'1', "$label: sampler is still running (backing off, not crash-looping)");
}

# ---------------------------------------------------------------------------
# Scenario 1: the owner plants the schema, both tables and the trigger.
# ---------------------------------------------------------------------------
my $node = new_node('ws_role_schema');
my $boot = $node->safe_psql('postgres', 'SELECT current_user');

as_owner($node, 'CREATE SCHEMA dbblue_catalog');
plant_tables_and_trigger($node, $boot);
set_role_setting($node);

my $off = -s $node->logfile;
enable_sampling($node);
settle($node, $refuse_schema, $off);
assert_attack_failed($node, $refuse_schema, $off, 'owned schema');
$node->stop;

# ---------------------------------------------------------------------------
# Scenario 2: superuser-owned schema, owner-planted tables.
# ---------------------------------------------------------------------------
my $node2 = new_node('ws_role_table');
my $boot2 = $node2->safe_psql('postgres', 'SELECT current_user');

$node2->safe_psql('ws_target', q(
	CREATE SCHEMA dbblue_catalog;
	GRANT USAGE, CREATE ON SCHEMA dbblue_catalog TO ws_dbo;
));
plant_tables_and_trigger($node2, $boot2);
set_role_setting($node2);

my $off2 = -s $node2->logfile;
enable_sampling($node2);
settle($node2, $refuse_table, $off2);
assert_attack_failed($node2, $refuse_table, $off2, 'owned table');
$node2->stop;

# ---------------------------------------------------------------------------
# Scenario 3: nothing planted.  Sampling must work with the role setting, and
# what it builds must belong to the bootstrap superuser.
# ---------------------------------------------------------------------------
my $node3 = new_node('ws_role_legit');
my $boot3 = $node3->safe_psql('postgres', 'SELECT current_user');

set_role_setting($node3);
enable_sampling($node3);

my $filled = 0;
for (1 .. 120)
{
	# The tables do not exist for the first moments; psql() tolerates that.
	my ($ret, $out) = $node3->psql('ws_target',
		'SET ROLE NONE; SELECT count(*) > 0 FROM dbblue_catalog.wait_profile');
	$filled = $out // '';
	last if $filled eq 't';
	sleep 1;
}
is($filled, 't',
	'sampling works with a database-level role setting');

is( as_super($node3, qq{
		SELECT bool_and(r.rolname = '$boot3')
		FROM (SELECT nspowner AS o FROM pg_namespace
			  WHERE nspname = 'dbblue_catalog'
			  UNION ALL
			  SELECT relowner FROM pg_class
			  WHERE relnamespace = 'dbblue_catalog'::regnamespace
				AND relkind IN ('r', 'i')) x
		JOIN pg_roles r ON r.oid = x.o}),
	't', 'schema, tables and indexes are owned by the bootstrap superuser');

is( $node3->safe_psql('postgres',
		q{SELECT rolsuper FROM pg_roles WHERE rolname = 'ws_dbo'}),
	'f', 'database owner is still NOSUPERUSER');

foreach my $tbl (qw(wait_history wait_profile))
{
	my ($ret, $stdout, $stderr) = $node3->psql('ws_target',
		qq{CREATE TRIGGER ws_t BEFORE INSERT ON dbblue_catalog.$tbl
		   FOR EACH ROW EXECUTE FUNCTION pg_catalog.suppress_redundant_updates_trigger()},
		connstr => $node3->connstr('ws_target') . ' user=ws_dbo');
	isnt($ret, 0, "database owner cannot create a trigger on $tbl");
	like($stderr, qr/permission denied for table $tbl/,
		"trigger on $tbl refused for the right reason");
}

$node3->stop;

done_testing();
