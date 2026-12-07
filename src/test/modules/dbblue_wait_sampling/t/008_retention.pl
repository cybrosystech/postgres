# Copyright (c) 2026, Cybrosys Technologies
#
# Regression test for the wait sampler's history/profile retention.
#
# Covers:
#  - retention semantics: expired rows are deleted; a wait_history row whose
#    interval began before the cutoff but ended after it (still open) is kept
#  - deletion in batches (more than one batch)
#  - a backlog larger than one invocation's batch cap is drained by
#    continuation, without waiting for the next hourly sweep
#  - retention runs even though probe_waits() fails on every pass
#  - a failure inside retention is recovered locally: the sampler keeps
#    running and sampling, and cleanup succeeds after a worker restart (the
#    60 second retry timer itself is not exercised)
#  - the first sweep happens promptly after the worker (re)starts
#
# No production setting is needed to make this fast: a sweep runs right after
# the worker starts, so each case forces one by restarting the worker.  The
# tables are created by the worker, so the first start (which finds nothing
# to delete) creates them and the test then plants rows.  Rows planted by the
# test use negative pids, which no real backend has, so they never collide
# with the sampler's own rows.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $have_ip = ($ENV{enable_injection_points} // '') eq 'yes';

my $node = PostgreSQL::Test::Cluster->new('ws_retention');
$node->init;
$node->append_conf('postgresql.conf', q(
dbblue_wait_sampling_database = 'ws_sampledb'
dbblue_wait_sampling_enabled = off
dbblue_wait_sampling_history_retention = 60
));
$node->start;
$node->safe_psql('postgres', 'CREATE DATABASE ws_sampledb');
$node->safe_psql('ws_sampledb', 'CREATE EXTENSION injection_points')
  if $have_ip;
$node->safe_psql('postgres', 'ALTER SYSTEM SET dbblue_wait_sampling_enabled = on');
$node->safe_psql('postgres', 'SELECT pg_reload_conf()');

my $sampler_q = q{SELECT pid FROM pg_stat_activity
	WHERE backend_type = 'dbblue wait sampler' AND datname = 'ws_sampledb'};

sub sampler_pid
{
	$node->poll_query_until('postgres',
		"SELECT count(*) = 1 FROM ($sampler_q) s", 't')
	  or die "timed out waiting for the sampler to attach";
	return $node->safe_psql('postgres', $sampler_q);
}

# Restart the sampler worker; its first pass runs a retention sweep.
sub restart_sampler
{
	my $old = sampler_pid();
	$node->safe_psql('postgres', "SELECT pg_terminate_backend($old)");
	$node->poll_query_until('postgres',
		"SELECT count(*) = 1 FROM ($sampler_q) s WHERE pid <> $old", 't')
	  or die "timed out waiting for the sampler to restart";
	return $node->safe_psql('postgres', $sampler_q);
}

sub sql { return $node->safe_psql('ws_sampledb', $_[0]); }

sub fake_count
{
	my ($table) = @_;
	return sql("SELECT count(*) FROM dbblue_catalog.$table WHERE pid < 0");
}

sub clear_fake
{
	sql('DELETE FROM dbblue_catalog.wait_history WHERE pid < 0');
	sql('DELETE FROM dbblue_catalog.wait_profile WHERE pid < 0');
}

# $n expired rows (3 days old, far beyond the 60 minute retention) per table.
sub plant_expired
{
	my ($n) = @_;
	sql(qq{
		INSERT INTO dbblue_catalog.wait_history
		  (pid, datid, wait_event_type, wait_event, queryid, start_ts, end_ts)
		SELECT -100, 0, 'T', 'E', NULL,
		       now() - interval '3 days' + i * interval '1 second',
		       now() - interval '3 days' + i * interval '1 second'
		FROM generate_series(1, $n) i;
		INSERT INTO dbblue_catalog.wait_profile
		  (snapshot_ts, window_start, pid, datid, wait_event_type, wait_event,
		   queryid, count)
		SELECT now() - interval '3 days' + i * interval '1 second',
		       now() - interval '3 days', -100, 0, 'T', 'E', NULL, 1
		FROM generate_series(1, $n) i;
	});
}

# The tables exist once the sampler has written a profile snapshot.
sampler_pid();
$node->poll_query_until('ws_sampledb',
	'SELECT count(*) > 0 FROM dbblue_catalog.wait_profile', 't')
  or die "timed out waiting for the sampler to write wait_profile";

# --------------------------------------------------------------------------
# 1. Semantics, and a sweep promptly after a restart.
# --------------------------------------------------------------------------
sql(q{
	INSERT INTO dbblue_catalog.wait_history
	  (pid, datid, wait_event_type, wait_event, queryid, start_ts, end_ts)
	VALUES
	  (-1, 0, 'T', 'E', NULL, now() - interval '3 days', now() - interval '2 days'),
	  (-2, 0, 'T', 'E', NULL, now() - interval '3 days', now() - interval '1 minute'),
	  (-3, 0, 'T', 'E', NULL, now() - interval '10 minutes', now());
	INSERT INTO dbblue_catalog.wait_profile
	  (snapshot_ts, window_start, pid, datid, wait_event_type, wait_event, queryid, count)
	VALUES
	  (now() - interval '2 days', now() - interval '2 days', -1, 0, 'T', 'E', NULL, 1),
	  (now() - interval '1 minute', now() - interval '1 minute', -2, 0, 'T', 'E', NULL, 1);
});

my $off = -s $node->logfile;
restart_sampler();
ok( $node->poll_query_until('ws_sampledb',
		'SELECT count(*) = 0 FROM dbblue_catalog.wait_history WHERE pid = -1', 't'),
	'expired wait_history row is deleted shortly after the worker restarts');
is(sql('SELECT string_agg(pid::text, $$,$$ ORDER BY pid) FROM dbblue_catalog.wait_history WHERE pid < 0'),
	'-3,-2', 'old-start/recent-end and recent wait_history rows survive');
is(sql('SELECT count(*) FROM dbblue_catalog.wait_profile WHERE pid = -1'),
	'0', 'expired wait_profile row is deleted');
is(sql('SELECT count(*) FROM dbblue_catalog.wait_profile WHERE pid = -2'),
	'1', 'recent wait_profile row survives');
ok( $node->log_contains(
		qr/retention removed 1 wait_history and 1 wait_profile rows in 2 batches/,
		$off),
	'retention logs what it removed');
clear_fake();

# --------------------------------------------------------------------------
# 2. More than one batch (10000 rows per batch).
# --------------------------------------------------------------------------
plant_expired(25000);
$off = -s $node->logfile;
restart_sampler();
ok( $node->poll_query_until('ws_sampledb',
		'SELECT count(*) = 0 FROM dbblue_catalog.wait_history WHERE pid < 0', 't')
	  && $node->poll_query_until('ws_sampledb',
		'SELECT count(*) = 0 FROM dbblue_catalog.wait_profile WHERE pid < 0', 't'),
	'25000 expired rows per table are all deleted');
ok( $node->log_contains(
		qr/retention removed 25000 wait_history and 25000 wait_profile rows in 6 batches\s*$/m,
		$off),
	'deletion took three batches per table (10000 + 10000 + 5000)');

# --------------------------------------------------------------------------
# 3. A backlog beyond one invocation's cap (20 batches = 200000 rows per
#    table) is continued shortly after, not after the hourly sweep interval.
# --------------------------------------------------------------------------
plant_expired(250000);
$off = -s $node->logfile;
restart_sampler();
$node->wait_for_log(
	qr/retention removed 200000 wait_history and 200000 wait_profile rows in 40 batches, more remain/,
	$off);
pass('first invocation stops at the batch cap and reports that more remain');
ok( $node->poll_query_until('ws_sampledb',
		'SELECT count(*) = 0 FROM dbblue_catalog.wait_history WHERE pid < 0', 't')
	  && $node->poll_query_until('ws_sampledb',
		'SELECT count(*) = 0 FROM dbblue_catalog.wait_profile WHERE pid < 0', 't'),
	'the remainder of the backlog is deleted by a continuation invocation');
ok( $node->log_contains(
		qr/retention removed 50000 wait_history and 50000 wait_profile rows in 12 batches\s*$/m,
		$off),
	'the continuation ran as a separate, later invocation');

SKIP:
{
	skip 'injection points not supported by this build', 7 unless $have_ip;

	# ----------------------------------------------------------------------
	# 4. Retention runs although probe_waits() fails on every pass.
	# ----------------------------------------------------------------------
	my $probe = 'dbblue-wait-sampler-probe-start';
	plant_expired(100);
	$node->safe_psql('ws_sampledb',
		"SELECT injection_points_attach('$probe', 'error')");
	$off = -s $node->logfile;
	my $pid = restart_sampler();
	ok( $node->poll_query_until('ws_sampledb',
			'SELECT count(*) = 0 FROM dbblue_catalog.wait_history WHERE pid < 0', 't')
		  && $node->poll_query_until('ws_sampledb',
			'SELECT count(*) = 0 FROM dbblue_catalog.wait_profile WHERE pid < 0', 't'),
		'retention deletes expired rows while probe_waits() keeps failing');
	$node->wait_for_log(
		qr/dbblue wait sampler\[$pid\].*ERROR:\s+error triggered for injection point \Q$probe\E/,
		$off);
	pass('probe_waits() really was failing');
	$node->safe_psql('ws_sampledb',
		"SELECT injection_points_detach('$probe')");

	# ----------------------------------------------------------------------
	# 5. A failure inside retention does not disturb the sampler.
	# ----------------------------------------------------------------------
	my $ret = 'dbblue-wait-sampler-retention';
	plant_expired(100);
	$node->safe_psql('ws_sampledb',
		"SELECT injection_points_attach('$ret', 'error')");
	$off = -s $node->logfile;
	$pid = restart_sampler();
	$node->wait_for_log(
		qr/dbblue wait sampler\[$pid\].*ERROR:\s+error triggered for injection point \Q$ret\E/,
		$off);
	$node->safe_psql('ws_sampledb', "SELECT injection_points_detach('$ret')");
	$node->wait_for_log(
		qr/dbblue wait sampler: retention failed, will retry in 60 seconds/,
		$off);
	pass('retention error was caught inside retention (not the outer recovery)');
	is(sampler_pid(), $pid, 'sampler process survived the retention failure');

	my $before = sql('SELECT max(snapshot_ts) FROM dbblue_catalog.wait_profile WHERE pid >= 0');
	ok( $node->poll_query_until('ws_sampledb',
			"SELECT max(snapshot_ts) > '$before'::timestamptz
			 FROM dbblue_catalog.wait_profile WHERE pid >= 0", 't'),
		'sampling continues after the failed retention');
	cmp_ok(fake_count('wait_history'), '==', 100,
		'the failed sweep deleted nothing');

	# A worker restart sweeps again (the retry itself is 60 s away).
	restart_sampler();
	ok( $node->poll_query_until('ws_sampledb',
			'SELECT count(*) = 0 FROM dbblue_catalog.wait_history WHERE pid < 0', 't'),
		'after a restart the sweep succeeds and removes the rows');
}

$node->stop;
done_testing();
