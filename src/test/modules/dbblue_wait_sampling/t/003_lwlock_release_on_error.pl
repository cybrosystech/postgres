# Copyright (c) 2026, Cybrosys Technologies
#
# Regression test: the sampler's ERROR handler must not leave LWLocks held.
#
# probe_waits() holds ProcArrayLock (shared) while it scans the PGPROC array.
# The sampler recovers from an ERROR locally (sigsetjmp) instead of exiting,
# and AbortOutOfAnyTransaction() only releases LWLocks when a transaction is
# open -- which it is not inside probe_waits().  Unless the handler calls
# LWLockReleaseAll(), the shared lock therefore stays held for the life of the
# worker, and any backend that needs ProcArrayLock exclusively (for instance a
# COMMIT of a transaction that has an xid) blocks indefinitely.
#
# An injection point placed inside the locked region forces the ERROR.
#
# Safety: every statement that could wait on a leaked lock is issued through a
# session that was connected *before* the ERROR (a new connection would itself
# block in ProcArrayAdd) and that has a per-query timeout.  If the lock has
# leaked, the test fails after at most $bound seconds, stops the node with an
# immediate shutdown and exits; it never waits on a wedged server.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time);

if ($ENV{enable_injection_points} ne 'yes')
{
	plan skip_all => 'Injection points not supported by this build';
}

my $point = 'dbblue-wait-sampler-probe-locked';
my $bound = 30;		# seconds any single wait on the possibly-leaked lock may take

my $node = PostgreSQL::Test::Cluster->new('ws_lwlock');
$node->init;

# Start with the sampler idle (feature off, so it does not connect), then turn
# it on by reload once the sampling database exists.
$node->append_conf('postgresql.conf', q(
dbblue_wait_sampling_database = 'ws_sampledb'
dbblue_wait_sampling_enabled = off
));
$node->start;

$node->safe_psql('postgres', 'CREATE DATABASE ws_sampledb');
$node->safe_psql('ws_sampledb', 'CREATE EXTENSION injection_points');
$node->safe_psql('postgres', 'ALTER SYSTEM SET dbblue_wait_sampling_enabled = on');
$node->safe_psql('postgres', 'SELECT pg_reload_conf()');

my $sampler_pid_q = q{SELECT pid FROM pg_stat_activity
	WHERE backend_type = 'dbblue wait sampler' AND datname = 'ws_sampledb'};

$node->poll_query_until('postgres',
	"SELECT count(*) = 1 FROM ($sampler_pid_q) s", 't')
  or die "timed out waiting for the sampler to attach to ws_sampledb";
my $sampler_pid = $node->safe_psql('postgres', $sampler_pid_q);
like($sampler_pid, qr/^\d+$/, 'sampler is running');

# Reach normal sampling: the profile table exists and is being written.
$node->poll_query_until('ws_sampledb',
	'SELECT count(*) > 0 FROM dbblue_catalog.wait_profile', 't')
  or die "timed out waiting for the sampler to write wait_profile";

# Connect the sessions we will need *before* triggering the ERROR.
my $commit_sess = $node->background_psql('postgres', timeout => $bound);
my $ctl_sess = $node->background_psql('ws_sampledb', timeout => $bound);
$commit_sess->set_query_timer_restart();
$ctl_sess->set_query_timer_restart();

# A transaction with an xid needs ProcArrayLock exclusively at COMMIT.
my $commit_sql =
  "BEGIN;\nSELECT pg_current_xact_id();\nCOMMIT;\n\\echo commit_done\n";

# Control: with no ERROR in flight the commit is immediate.
ok( eval { $commit_sess->query_until(qr/commit_done/, $commit_sql); 1 },
	'control: COMMIT completes before any ERROR is injected')
  or diag($@);

# Force the ERROR while the sampler holds ProcArrayLock, then detach so it
# fires only once (the sampler backs off for several seconds after an ERROR).
my $log_offset = -s $node->logfile;
$ctl_sess->query_safe("SELECT injection_points_attach('$point', 'error')");
ok( eval {
		$node->wait_for_log(
			qr/dbblue wait sampler\[$sampler_pid\].*ERROR:\s+error triggered for injection point \Q$point\E/,
			$log_offset);
		1;
	},
	'sampler raised the injected ERROR while holding ProcArrayLock')
  or diag($@);
$ctl_sess->query_safe("SELECT injection_points_detach('$point')");

# The sampler has now run its ERROR recovery.  If it still held ProcArrayLock,
# this COMMIT could never obtain it exclusively.
my $t0 = time();
my $committed =
  eval { $commit_sess->query_until(qr/commit_done/, $commit_sql); 1 };
my $err = $@;
my $elapsed = sprintf("%.3f", time() - $t0);
note "COMMIT after sampler ERROR recovery took ${elapsed}s (completed=" . ($committed ? 1 : 0) . ")";

if (!$committed)
{
	fail("COMMIT completes within ${bound}s after the sampler recovered from an ERROR");
	diag("COMMIT is blocked: the sampler's ERROR handler left ProcArrayLock held ($err)");
	# Do not wait on a wedged server: stop the node hard and bail out.
	$node->stop('immediate');
	done_testing();
	exit;
}
pass("COMMIT completes within ${bound}s after the sampler recovered from an ERROR");

# Remember the latest profile snapshot written before/around the recovery.
my $before = $ctl_sess->query_safe(
	'SELECT max(snapshot_ts) FROM dbblue_catalog.wait_profile');
chomp($before);

# The sampler survived the ERROR: same process, still attached.
my $pid_now = $ctl_sess->query_safe($sampler_pid_q);
chomp($pid_now);
is($pid_now, $sampler_pid, 'sampler process is still alive after the ERROR');
ok( !$node->log_contains(
		qr/background worker "dbblue wait sampler" \(PID $sampler_pid\) exited/,
		$log_offset),
	'sampler did not exit or restart');

# Sampling resumes once the post-ERROR backoff expires: a profile snapshot newer
# than any written before the recovery appears.
ok( $node->poll_query_until('ws_sampledb',
		"SELECT max(snapshot_ts) > '$before'::timestamptz FROM dbblue_catalog.wait_profile",
		't'),
	'sampling resumes after the recovery/backoff period');

$commit_sess->quit;
$ctl_sess->quit;
$node->stop;
done_testing();
