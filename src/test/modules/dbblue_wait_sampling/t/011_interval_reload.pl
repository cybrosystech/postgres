# Copyright (c) 2026, Cybrosys Technologies
#
# Regression test for BUG-012: changing dbblue_wait_sampling_flush_interval or
# dbblue_wait_sampling_profile_period and reloading must apply at once.
#
# The sampler used to remember *when the next flush is due*, computed from the
# interval in force at the last flush.  Lowering the interval from an hour to
# 100 ms therefore changed nothing until the old, hour-away deadline had
# passed.  It now remembers when the last flush happened and compares against
# the current interval on every pass.
#
# Covers, with no injection points (so on any build):
#  1  lowering both intervals makes both tables fill promptly
#  2  normal periodic flushing: profile snapshots keep arriving, spaced by
#     about the interval and not on every sampling pass
#  3  raising both intervals stops further flushing
#  4  each interval is independent of the other, in both directions
#  5  recovery: an error in the profile flush (its table dropped) re-arms the
#     timers rather than leaving them stale, and a later reload still applies
#  6  disabling and re-enabling sampling re-arms them, and a later reload
#     still applies
#  7  only on a build that shrinks the queue limits (like 009's second
#     cluster): the early flush still fires with a one hour flush_interval
#
# Waits are produced by short pg_sleep() calls in separate sessions.  Each
# shows up in wait_history as a row with wait_event 'PgSleep'; counting those
# rows tells flushes of history from flushes of profile, which is counted as
# distinct snapshot_ts values.  Nothing here depends on a particular flush
# happening at a particular moment: a "flush happened" check polls with the
# usual timeout, and a "no flush happened" check waits several multiples of
# the interval that was replaced.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $HOUR = 3600000;			# ms
my $FAST = 100;				# ms

my $node = PostgreSQL::Test::Cluster->new('ws_interval_reload');
$node->init;
$node->append_conf('postgresql.conf', qq(
autovacuum = off
dbblue_wait_sampling_database = 'ws_sampledb'
dbblue_wait_sampling_enabled = off
dbblue_wait_sampling_period = 20
dbblue_wait_sampling_flush_interval = $HOUR
dbblue_wait_sampling_profile_period = $HOUR
dbblue_wait_sampling_history_retention = 1440
));
$node->start;
$node->safe_psql('postgres', 'CREATE DATABASE ws_sampledb');

# The sampler logs its queue limits when it starts, enabled or not.
$node->wait_for_log(qr/dbblue wait sampler history queue: limit \d+ entries/);
my ($qmax, $early) = slurp_file($node->logfile) =~
  /history queue: limit (\d+) entries, early flush at (\d+),/;
die "could not read the queue limits from the log" unless defined $early;

sub set_gucs
{
	my (%g) = @_;
	foreach my $k (sort keys %g)
	{
		$node->safe_psql('postgres',
			"ALTER SYSTEM SET dbblue_wait_sampling_$k = $g{$k}");
	}
	$node->safe_psql('postgres', 'SELECT pg_reload_conf()');
}

sub sql { return $node->safe_psql('ws_sampledb', $_[0]); }

# Rows of wait_history left by churn(), and distinct profile snapshots.
sub hist_n
{
	return sql(q{SELECT count(*) FROM dbblue_catalog.wait_history
				 WHERE wait_event = 'PgSleep'});
}

# With the queue limits shrunk (see scenario 7), the early flush is reachable
# by the closing intervals of ordinary background processes, so "history was
# not written" cannot be asserted there.  Profile snapshots have no early
# path and are always asserted.
my $small = $early <= 20;

sub no_history_write
{
	my ($expected, $name) = @_;
SKIP:
	{
		skip 'the early flush is reachable in this build', 1 if $small;
		is(hist_n(), $expected, $name);
	}
}

sub snap_n
{
	return sql(
		'SELECT count(DISTINCT snapshot_ts) FROM dbblue_catalog.wait_profile');
}

# $n closed PgSleep intervals, each in its own short session, one after the
# other.  Each lasts 0.4 s, many sampling periods, so the sampler sees it open
# and then closed.
sub churn
{
	my ($n) = @_;
	$node->safe_psql('postgres', 'SELECT pg_sleep(0.4)') for 1 .. $n;
}

sub wait_until
{
	my ($sql, $what) = @_;
	$node->poll_query_until('ws_sampledb', $sql, 't')
	  or die "timed out waiting for $what";
}

# Turn sampling on and wait for the worker to create its tables.
set_gucs(enabled => 'on');
$node->poll_query_until('ws_sampledb',
	q{SELECT to_regclass('dbblue_catalog.wait_profile') IS NOT NULL
	     AND to_regclass('dbblue_catalog.wait_history') IS NOT NULL}, 't')
  or die "timed out waiting for the sampler to create its tables";

# ---------------------------------------------------------------------------
# 1. Lowering both intervals applies at once.  Before the fix the sampler
#    waited out the hour that had been armed when it started.
# ---------------------------------------------------------------------------
churn(3);
no_history_write('0', 'both intervals an hour: nothing in wait_history yet');
is(snap_n(), '0', 'both intervals an hour: nothing in wait_profile yet');

set_gucs(flush_interval => $FAST, profile_period => $FAST);

wait_until(
	"SELECT (SELECT count(*) FROM dbblue_catalog.wait_history
	          WHERE wait_event = 'PgSleep') >= 3",
	'wait_history to fill after flush_interval was lowered');
wait_until(
	'SELECT count(DISTINCT snapshot_ts) >= 1 FROM dbblue_catalog.wait_profile',
	'wait_profile to fill after profile_period was lowered');
pass('lowering both intervals from an hour to 100 ms flushes both promptly');

# ---------------------------------------------------------------------------
# 2. Normal periodic behaviour at 100 ms: snapshots keep coming, and are
#    spaced by about the interval, not once per 20 ms sampling pass.
# ---------------------------------------------------------------------------
wait_until(
	'SELECT count(DISTINCT snapshot_ts) >= 6 FROM dbblue_catalog.wait_profile',
	'six profile snapshots at a 100 ms period');
my $min_gap = sql(q{
	SELECT coalesce(min(extract(epoch FROM gap)) * 1000, 0)::int FROM (
	  SELECT snapshot_ts - lag(snapshot_ts) OVER (ORDER BY snapshot_ts) AS gap
	  FROM (SELECT DISTINCT snapshot_ts FROM dbblue_catalog.wait_profile) s
	) g WHERE gap IS NOT NULL});
cmp_ok($min_gap, '>=', 35,
	"profile snapshots are spaced by the period (shortest gap $min_gap ms, not one per sampling pass)");

# ---------------------------------------------------------------------------
# 3. Raising both intervals stops flushing.  The deadline that was a few
#    milliseconds away is replaced by one an hour after the last flush.
# ---------------------------------------------------------------------------
set_gucs(flush_interval => $HOUR, profile_period => $HOUR);
sleep 1;				# let a flush that was already under way finish
my ($h0, $s0) = (hist_n(), snap_n());
churn(3);
sleep 3;				# thirty of the old intervals
no_history_write($h0, 'raised flush_interval: wait_history is not written');
is(snap_n(), $s0, 'raised profile_period: wait_profile is not written');

# ---------------------------------------------------------------------------
# 4. The two intervals are independent.
# ---------------------------------------------------------------------------
set_gucs(flush_interval => $FAST);
wait_until(
	"SELECT count(*) >= $h0 + 3 FROM dbblue_catalog.wait_history
	  WHERE wait_event = 'PgSleep'",
	'wait_history after only flush_interval was lowered');
sleep 1;
is(snap_n(), $s0, 'only flush_interval lowered: wait_profile still not written');

set_gucs(flush_interval => $HOUR, profile_period => $FAST);
sleep 1;
my $h1 = hist_n();
churn(3);
wait_until(
	"SELECT count(DISTINCT snapshot_ts) > $s0 FROM dbblue_catalog.wait_profile",
	'wait_profile after only profile_period was lowered');
sleep 1;
no_history_write($h1, 'only profile_period lowered: wait_history still not written');

# ---------------------------------------------------------------------------
# 5. Recovery from an error.  Dropping wait_profile makes the next profile
#    flush fail; the sampler backs off for a few seconds, recreates the
#    schema and starts the timers again from there.  flush_interval is still
#    an hour, so wait_history must stay unwritten, and a later reload must
#    still take effect.
# ---------------------------------------------------------------------------
sql('DROP TABLE dbblue_catalog.wait_profile');
wait_until(
	q{SELECT to_regclass('dbblue_catalog.wait_profile') IS NOT NULL}
	  . q{ AND (SELECT count(DISTINCT snapshot_ts) FROM dbblue_catalog.wait_profile) >= 2},
	'the sampler to recover and write profile snapshots again');
pass('after an error in the profile flush the profile timer keeps running');
my $h2 = hist_n();
sleep 1;
no_history_write($h2, 'after recovery the hour-long flush_interval is still honoured');
churn(2);
set_gucs(flush_interval => $FAST);
wait_until(
	"SELECT count(*) >= $h2 + 2 FROM dbblue_catalog.wait_history
	  WHERE wait_event = 'PgSleep'",
	'wait_history after lowering flush_interval following the recovery');
pass('a reload after error recovery still applies');

# ---------------------------------------------------------------------------
# 6. Disable and re-enable.  Both intervals are an hour again; the worker
#    leaves and returns, and the reload that follows must still apply.
# ---------------------------------------------------------------------------
set_gucs(flush_interval => $HOUR, profile_period => $HOUR, enabled => 'off');
$node->poll_query_until('postgres',
	q{SELECT count(*) = 0 FROM pg_stat_activity
	   WHERE backend_type = 'dbblue wait sampler' AND datname = 'ws_sampledb'},
	't')
  or die "timed out waiting for the sampler to release its connection";
set_gucs(enabled => 'on');
$node->poll_query_until('postgres',
	q{SELECT count(*) = 1 FROM pg_stat_activity
	   WHERE backend_type = 'dbblue wait sampler' AND datname = 'ws_sampledb'},
	't')
  or die "timed out waiting for the sampler to reconnect";
sleep 1;
my ($h3, $s3) = (hist_n(), snap_n());
churn(2);
sleep 2;
no_history_write($h3, 're-enabled with an hour interval: wait_history not written');
is(snap_n(), $s3, 're-enabled with an hour interval: wait_profile not written');
set_gucs(flush_interval => $FAST, profile_period => $FAST);
wait_until(
	"SELECT count(*) >= $h3 + 2 FROM dbblue_catalog.wait_history
	  WHERE wait_event = 'PgSleep'",
	'wait_history after lowering flush_interval following a re-enable');
wait_until(
	"SELECT count(DISTINCT snapshot_ts) > $s3 FROM dbblue_catalog.wait_profile",
	'wait_profile after lowering profile_period following a re-enable');
pass('a reload after disable and re-enable still applies');

# ---------------------------------------------------------------------------
# 7. The early flush, which does not wait for flush_interval.  Needs the
#    queue limit to be small enough to reach, as in 009's second cluster.
# ---------------------------------------------------------------------------
SKIP:
{
	skip 'queue limits are not reduced in this build', 1 unless $small;

	set_gucs(flush_interval => $HOUR, profile_period => $HOUR);
	sleep 1;
	my $h4 = hist_n();
	churn($early + 2);
	wait_until(
		"SELECT count(*) >= $h4 + $early FROM dbblue_catalog.wait_history
		  WHERE wait_event = 'PgSleep'",
		'the early flush to write the queued intervals');
	pass('the early flush still fires with an hour-long flush_interval');
}

$node->stop;
done_testing();
