# Copyright (c) 2026, Cybrosys Technologies
#
# Regression test: a wait sample must carry the QueryID the backend has *now*,
# not one read from an earlier snapshot of the backend-status array.
#
# probe_waits() runs outside any transaction.  If it obtains the QueryID via
# pgstat_get_beentry_by_proc_number(), the status array is copied once and that
# copy is reused until the worker's next transaction ends (the next flush),
# so a backend that moved from query Q1 to query Q2 keeps being sampled under
# Q1.  The sampler must read the QueryID live instead.
#
# How the ordering is forced (no sleeps, no timing assumptions):
#
#  * Injection point "dbblue-wait-sampler-probe-start" sits at the top of
#    probe_waits(), outside ProcArrayLock.  Attached with the 'wait' action it
#    parks the sampler between probe passes.  It is attached before sampling is
#    enabled, so the very first pass parks ("pass 1").
#
#  * Backend B runs Q1 (nonzero QueryID) and goes idle while pass 1 is parked.
#    An idle backend keeps its last st_query_id (it is cleared only when the
#    next query starts), so when pass 1 is released and takes its snapshot, a
#    cached copy holds B's entry with Q1.
#
#  * The sampler is single-threaded and commits a transaction only in the flush
#    phases that follow a probe, which decide whether they are due from a
#    timestamp taken before the probe.  Pass 1 therefore ends with no flush,
#    and nothing commits before pass 2 starts: whatever pass 1 cached is what
#    pass 2 would see if it used a cached snapshot.  The test checks this
#    precondition (nothing flushed yet) before releasing pass 2.
#
#  * After pass 1 is released we wait until the sampler has gone to sleep (pass
#    1 finished) and parked again at the point (pass 2).  Both are positive
#    observations, so pass 2 cannot be confused with pass 1.
#
#  * Only then does B start Q2, which blocks on an advisory lock.  Q2 blocks in
#    the executor, i.e. after parse analysis has assigned its QueryID; blocking
#    on a table lock would block *during* analysis, before the QueryID exists.
#    We wait until B shows a Lock wait with a QueryID, then release pass 2,
#    which therefore samples B's Lock wait while B's live QueryID is Q2.
#
#  * The point is detached before pass 2 is released, so nothing parks again.
#
# The profile is the observable: the Lock samples must be charged to Q2.  With
# the stale snapshot, pass 2 puts a (Lock, Q1) bucket in the profile; with the
# live read there is never one.  Every wait is a poll on a condition that stays
# true until the test itself changes something, so a slow machine can only time
# out the test, never make it pass wrongly.
#
# Cleanup: whatever happens, the injection point is detached, a parked sampler
# is released, and the lock holder is closed before the blocked backend.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

if ($ENV{enable_injection_points} ne 'yes')
{
	plan skip_all => 'Injection points not supported by this build';
}

my $point = 'dbblue-wait-sampler-probe-start';

my $node = PostgreSQL::Test::Cluster->new('ws_stale_queryid');
$node->init;

# Sampler off until the injection point is attached.  The period is long
# enough that the sampler's idle sleep is observable between passes; flush and
# profile intervals are long enough that no flush can intervene between pass 1
# and pass 2, yet short enough that profile rows appear promptly afterwards.
$node->append_conf('postgresql.conf', q(
compute_query_id = on
dbblue_wait_sampling_database = 'ws_sampledb'
dbblue_wait_sampling_enabled = off
dbblue_wait_sampling_period = 1000
dbblue_wait_sampling_flush_interval = 5000
dbblue_wait_sampling_profile_period = 5000
));
$node->start;

$node->safe_psql('postgres', 'CREATE DATABASE ws_sampledb');
$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');

my $sampler_state = sub {
	my ($type, $event) = @_;
	return "SELECT count(*) = 1 FROM pg_stat_activity
		WHERE backend_type = 'dbblue wait sampler'
		  AND wait_event_type = '$type' AND wait_event = '$event'";
};
my $sampler_parked = $sampler_state->('InjectionPoint', $point);
my $sampler_asleep = $sampler_state->('Extension', 'DbblueWaitSamplerMain');

my ($b, $l);
my $attached = 0;

# Leave nothing behind: detach the point, release a parked sampler, then close
# the lock holder (which unblocks B) before B.
my $cleanup = sub {
	if ($attached)
	{
		$node->psql('postgres', "SELECT injection_points_detach('$point')");
		$attached = 0;
	}
	if ($node->safe_psql('postgres', $sampler_parked) eq 't')
	{
		$node->psql('postgres', "SELECT injection_points_wakeup('$point')");
	}
	$l->quit if defined $l;
	$b->quit if defined $b;
};

my $ok = eval {
	# Park the first pass, then turn sampling on.
	$node->safe_psql('postgres',
		"SELECT injection_points_attach('$point', 'wait')");
	$attached = 1;

	# Sessions, connected before anything can matter.  B is the backend we
	# sample; L holds the advisory lock B will block on.
	$b = $node->background_psql('postgres');
	$l = $node->background_psql('postgres');
	my $b_pid = $b->query_safe('SELECT pg_backend_pid()');
	chomp($b_pid);

	$node->safe_psql('postgres',
		'ALTER SYSTEM SET dbblue_wait_sampling_enabled = on');
	$node->safe_psql('postgres', 'SELECT pg_reload_conf()');

	# Pass 1 is parked.
	$node->poll_query_until('postgres', $sampler_parked)
	  or die "timed out waiting for the sampler to park in pass 1";

	# B runs Q1 and goes idle; a snapshot taken by pass 1 would hold Q1.
	$b->query_safe('SELECT count(*) FROM pg_class');
	my $q1 = $node->safe_psql('postgres',
		"SELECT query_id FROM pg_stat_activity WHERE pid = $b_pid");
	like($q1, qr/^-?[1-9]\d*$/, 'Q1 has a nonzero query identifier')
	  or die "Q1 has no query identifier";

	# Release pass 1; the sleep state is reachable only after it finished.
	# Then pass 2 parks.
	$node->safe_psql('postgres', "SELECT injection_points_wakeup('$point')");
	$node->poll_query_until('postgres', $sampler_asleep)
	  or die "timed out waiting for the sampler to finish pass 1";
	$node->poll_query_until('postgres', $sampler_parked)
	  or die "timed out waiting for the sampler to park in pass 2";

	# Precondition: the sampler has not committed anything since pass 1, so a
	# cached snapshot would still be pass 1's.  A flush would have written
	# rows (the profile hash is never empty with idle backends sampled).
	is( $node->safe_psql('ws_sampledb',
			"SELECT (SELECT count(*) FROM dbblue_catalog.wait_history)
			      + (SELECT count(*) FROM dbblue_catalog.wait_profile)"),
		'0',
		'precondition: sampler has not flushed between pass 1 and pass 2')
	  or die "sampler flushed between passes; the test cannot show the bug";

	# Q2: blocks in the executor on an advisory lock held by L, after parse
	# analysis has assigned a QueryID different from Q1's.
	$l->query_safe('SELECT pg_advisory_lock(42)');
	$b->query_until(qr/q2_started/,
		"\\echo q2_started\nSELECT pg_advisory_lock(42);\n");
	$node->poll_query_until('postgres',
		"SELECT wait_event_type = 'Lock' AND wait_event = 'advisory'
		        AND query_id IS NOT NULL
		   FROM pg_stat_activity WHERE pid = $b_pid")
	  or die "timed out waiting for B to block with a query identifier";
	my $q2 = $node->safe_psql('postgres',
		"SELECT query_id FROM pg_stat_activity WHERE pid = $b_pid");
	like($q2, qr/^-?[1-9]\d*$/, 'Q2 has a nonzero query identifier')
	  or die "Q2 has no query identifier";
	isnt($q2, $q1, 'Q1 and Q2 have different query identifiers');

	# Release pass 2 (detached first, so no later pass parks): it samples B's
	# Lock wait while B's live QueryID is Q2.
	$node->safe_psql('postgres',
		"SELECT injection_points_detach('$point')");
	$attached = 0;
	$node->safe_psql('postgres',
		"SELECT injection_points_wakeup('$point')");

	# Let the profile reach the table.  Only B can be in an advisory-lock wait
	# here, and each (wait event, QueryID) pair is its own profile bucket, so a
	# sample charged to the wrong query cannot be hidden by aggregation.
	my $lock_rows = "FROM dbblue_catalog.wait_profile
	                  WHERE wait_event_type = 'Lock' AND wait_event = 'advisory'";
	$node->poll_query_until('ws_sampledb', "SELECT count(*) > 0 $lock_rows", 't')
	  or die "timed out waiting for advisory Lock samples in wait_profile";

	cmp_ok($node->safe_psql('ws_sampledb',
			"SELECT count(*) $lock_rows AND queryid = $q2"),
		'>=', 1, 'lock wait samples are attributed to Q2');
	is($node->safe_psql('ws_sampledb',
			"SELECT count(*) $lock_rows AND queryid = $q1"),
		'0', 'no lock wait sample is attributed to the stale Q1');
	is($node->safe_psql('ws_sampledb',
			"SELECT count(*) $lock_rows AND queryid IS NULL"),
		'0', 'no lock wait sample is left without a query identifier');

	1;
};
my $err = $@;

# Always clean up; report the original failure first if there was one.
my $cleanup_err;
eval { $cleanup->(); 1 } or $cleanup_err = $@;
die $err unless $ok;
die $cleanup_err if defined $cleanup_err;

$node->stop;
done_testing();
