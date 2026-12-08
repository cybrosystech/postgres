# Copyright (c) 2026, Cybrosys Technologies
#
# Regression tests for WS-08: wait_history must keep intervals that open and
# close between two flushes, must stamp them with the sampler's observation of
# the transition, and the profile window must start when its first sample was
# taken.
#
# The sampling period is long (1 s) so that the sampler's sleep between two
# passes is observable: a pass is known to be complete only when the sampler
# is seen sleeping again, then parked at the next pass.
#
# Technique.  The probe runs in passes.  The injection point
# "dbblue-wait-sampler-probe-start" sits at the top of a pass; attached in
# 'wait' mode it parks the sampler there until the test wakes it, so the test
# decides exactly what each pass sees.  A flush is decided *after* a pass from
# a deadline (flush_interval after the last flush / after the schema was
# ensured), so the stepping below is arranged to finish inside one flush
# window; every scenario checks that precondition (nothing written yet) before
# it proceeds and dies with a clear message otherwise, so a slow machine can
# time the test out but never make it pass wrongly.  Only persistent sessions
# are used while stepping, so no short-lived backend adds transitions.
#
# Flush errors are injected with "dbblue-wait-sampler-flush-precommit" (after
# the writes, before COMMIT) and "dbblue-wait-sampler-flush-committed" (after
# COMMIT, before the queue head advances).
#
# The first cluster (any build) runs, in successive flush windows:
#   1-3  a wait that opens and closes between two flushes is persisted, with the
#        sampler's observation times, several intervals in one flush
#   6    the profile window starts at its first sample
#   4,5  an ERROR before / after COMMIT loses and duplicates nothing
#   7    disabling drops the queue; re-enabling does not resurrect it
#   8    the prepared upsert plan survives DROP TABLE + re-creation
#   9    an upsert that stores no row fails the flush instead of being lost
# The second cluster needs the queue limits to be reachable, so it runs only
# when the server was built with small DBBLUE_WS_QUEUE_MAX / _EARLY_FLUSH /
# FLUSH_CHUNK values (the sampler logs its limits at start-up); otherwise it is
# skipped.  It covers the early flush, chunked flushing with a failing later
# chunk, and queue overflow.  On a default build those are NOT exercised.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

our $reached_end = 0;

if (($ENV{enable_injection_points} // '') ne 'yes')
{
	$reached_end = 1;
	plan skip_all => 'Injection points not supported by this build';
}

my $probe = 'dbblue-wait-sampler-probe-start';
my $precommit = 'dbblue-wait-sampler-flush-precommit';
my $committed = 'dbblue-wait-sampler-flush-committed';

# Flush and profile interval of the first cluster, in ms.
my $flush_ms = 15000;

my $sampler_q = q{SELECT pid FROM pg_stat_activity
	WHERE backend_type = 'dbblue wait sampler' AND datname = 'ws_sampledb'};

sub new_node
{
	my ($name, $flush, $profile) = @_;
	my $node = PostgreSQL::Test::Cluster->new($name);
	$node->init;
	$node->append_conf('postgresql.conf', qq(
compute_query_id = on
autovacuum = off
dbblue_wait_sampling_database = 'ws_sampledb'
dbblue_wait_sampling_enabled = off
dbblue_wait_sampling_period = 1000
dbblue_wait_sampling_flush_interval = $flush
dbblue_wait_sampling_profile_period = $profile
dbblue_wait_sampling_history_retention = 1440
));
	$node->start;
	$node->safe_psql('postgres', 'CREATE DATABASE ws_sampledb');
	$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');
	return $node;
}

sub set_enabled
{
	my ($node, $value) = @_;
	$node->safe_psql('postgres',
		"ALTER SYSTEM SET dbblue_wait_sampling_enabled = $value");
	$node->safe_psql('postgres', 'SELECT pg_reload_conf()');
}

sub state_q
{
	my ($type, $event) = @_;
	return "SELECT count(*) = 1 FROM pg_stat_activity
		WHERE backend_type = 'dbblue wait sampler'
		  AND wait_event_type = '$type' AND wait_event = '$event'";
}

sub attach
{
	my ($node, $name, $mode) = @_;
	$node->safe_psql('postgres',
		"SELECT injection_points_attach('$name', '$mode')");
}

sub detach
{
	my ($node, $name) = @_;
	$node->safe_psql('postgres', "SELECT injection_points_detach('$name')");
}

sub wakeup
{
	my ($node, $name) = @_;
	$node->safe_psql('postgres', "SELECT injection_points_wakeup('$name')");
}

sub parked
{
	my ($node, $name) = @_;
	$node->poll_query_until('postgres', state_q('InjectionPoint', $name))
	  or die "timed out waiting for the sampler to park at $name";
}

sub hist
{
	my ($node, $sql) = @_;
	return $node->safe_psql('ws_sampledb', $sql);
}

# The current time on the server, for bracketing events.
sub now_ts
{
	my ($node) = @_;
	return $node->safe_psql('postgres', "SELECT clock_timestamp()");
}

# Sessions that block on an advisory lock and sessions that hold the locks.
# Each blocked session runs one statement and stays blocked until the holder
# releases; afterwards it is idle (waiting for the next client command).
sub start_waiters
{
	my ($node, $holder, @keys) = @_;
	my @w;
	$holder->query_safe('SELECT ' . join(', ', map { "pg_advisory_lock($_)" } @keys));
	foreach my $k (@keys)
	{
		my $s = $node->background_psql('postgres', timeout => 1200);
		my $pid = $s->query_safe('SELECT pg_backend_pid()');
		chomp($pid);
		push @w, { sess => $s, pid => $pid, key => $k };
	}
	foreach my $w (@w)
	{
		$w->{sess}->query_until(qr/started_$w->{key}/,
			"\\echo started_$w->{key}\nSELECT pg_advisory_lock($w->{key});\n");
	}
	foreach my $w (@w)
	{
		$node->poll_query_until('postgres',
			"SELECT wait_event_type = 'Lock' AND wait_event = 'advisory'
			   FROM pg_stat_activity WHERE pid = $w->{pid}")
		  or die "timed out waiting for backend $w->{pid} to block";
	}
	return @w;
}

sub pidlist
{
	return join(',', map { $_->{pid} } @_);
}

# Park the sampler at the first pass of a window, let that pass see a backend
# blocked on advisory lock $key, end the wait, and return with the sampler
# parked at the next pass -- the one that will observe the wait closed.  The
# waiter is returned; nothing has been flushed (checked).
sub open_then_end_wait
{
	my ($node, $holder, $key) = @_;
	my @w = start_waiters($node, $holder, $key);
	my $pid = $w[0]{pid};

	attach($node, $probe, 'wait');
	parked($node, $probe);
	wakeup($node, $probe);
	$node->poll_query_until('postgres', state_q('Extension', 'DbblueWaitSamplerMain'))
	  or die "timed out waiting for the sampler to finish a pass";
	parked($node, $probe);

	$holder->query_safe('SELECT pg_advisory_unlock_all()');
	$node->poll_query_until('postgres',
		"SELECT wait_event IS DISTINCT FROM 'advisory' FROM pg_stat_activity WHERE pid = $pid",
		't')
	  or die "timed out waiting for the wait to end";
	is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history WHERE pid = $pid"), '0',
		"precondition: the wait of backend $pid has not been flushed")
	  or die "a flush happened inside the stepping window; cannot run";
	return $w[0];
}

my @cleanup;
# The die handler installed by PostgreSQL::Test::Utils calls done_testing(),
# which would let a script that died part-way report success.  Remember
# whether the end of the script was reached, and fail otherwise.
END
{
	$_->() for reverse @cleanup;
	$? = 1 if !$reached_end;
}

# ===========================================================================
# Cluster 1: scenarios 1-3, in successive flush windows.
# ===========================================================================
my $node = new_node('ws_history_intervals', $flush_ms, $flush_ms);

# The sampler logs its queue limits when it starts, enabled or not.
my $limits;
$node->wait_for_log(qr/dbblue wait sampler history queue: limit \d+ entries/);
if (PostgreSQL::Test::Utils::slurp_file($node->logfile) =~
	/history queue: limit (\d+) entries, early flush at (\d+), (\d+) per transaction/)
{
	$limits = { max => $1, early => $2, chunk => $3 };
}
die "could not read the queue limits from the log" unless defined $limits;

my $holder = $node->background_psql('postgres', timeout => 1200);
push @cleanup, sub { eval { $holder->quit } };

# Wait for the sampler to be enabled, park its first pass, and turn it on.  B
# sessions are already blocked before sampling starts, so that the whole
# stepping sequence fits into the window that opens when the schema is ready.
my @w = start_waiters($node, $holder, 101, 102, 103);
push @cleanup, sub { eval { $_->{sess}->quit } for @w };
my $wpids = pidlist(@w);

attach($node, $probe, 'wait');
set_enabled($node, 'on');

# ---------------------------------------------------------------------------
# Window 1.  Pass 1 sees the three waits open; the waits end; pass 2 sees them
# closed.  No flush happens in between, so under the old code the intervals
# are lost.  Also covers the end_ts semantics, multiple closed intervals in
# one flush, and the profile window start.
# ---------------------------------------------------------------------------
parked($node, $probe);

# Hold the first pass for a while.  The profile window must then start at the
# first *sample*, which is after this hold, whereas "profile_period before the
# snapshot" would land near the moment the sampler was enabled.  The hold is
# well above the sampler's scheduling jitter (one period, 1 s) so the two
# cannot coincide, and well inside the flush window.
sleep 3;

my $m_wake1 = now_ts($node);
wakeup($node, $probe);

# Pass 1 is complete when the sampler has slept and then parked for pass 2.
$node->poll_query_until('postgres', state_q('Extension', 'DbblueWaitSamplerMain'))
  or die "timed out waiting for the sampler to finish pass 1";
parked($node, $probe);
my $m_pass1_done = now_ts($node);

# The waits end.
$holder->query_safe('SELECT pg_advisory_unlock_all()');
$node->poll_query_until('postgres',
	"SELECT count(*) = 0 FROM pg_stat_activity
	  WHERE pid IN ($wpids) AND wait_event_type = 'Lock'")
  or die "timed out waiting for the waits to end";

is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history"), '0',
	'precondition: nothing flushed between pass 1 and pass 2')
  or die "a flush happened inside the stepping window; cannot run";

# Release pass 2 and let the sampler run freely from here on.  Pass 2 is
# complete once the sampler is seen sleeping again (it was parked, not
# sleeping, before the wake-up).
my $m_wake2 = now_ts($node);
detach($node, $probe);
wakeup($node, $probe);
$node->poll_query_until('postgres', state_q('Extension', 'DbblueWaitSamplerMain'))
  or die "timed out waiting for the sampler to finish pass 2";
my $m_pass2_done = now_ts($node);

# The flush that follows writes the queued intervals.
$node->poll_query_until('ws_sampledb',
	"SELECT count(*) = 3 FROM dbblue_catalog.wait_history
	  WHERE pid IN ($wpids) AND wait_event = 'advisory'", 't')
  or die "closed advisory-lock waits never reached wait_history";

is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history
	  WHERE pid IN ($wpids) AND wait_event_type = 'Lock'
	    AND wait_event = 'advisory' AND end_ts > start_ts"), '3',
	'scenario 1: waits that opened and closed between two flushes are persisted');

# Scenario 2: timestamps are the sampler's observations, taken inside the
# pass (after the lock, so after the wake-up), not the flush time.
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history
	  WHERE pid IN ($wpids) AND wait_event = 'advisory'
	    AND start_ts >= '$m_wake1' AND start_ts <= '$m_pass1_done'
	    AND end_ts >= '$m_wake2' AND end_ts <= '$m_pass2_done'"), '3',
	'scenario 2: start_ts is pass 1\'s observation, end_ts is pass 2\'s');

# Adjacency: the interval after a closed one starts where it ended.
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history a
	  WHERE a.pid IN ($wpids) AND a.wait_event = 'advisory'
	    AND (SELECT count(*) FROM dbblue_catalog.wait_history b
	          WHERE b.pid = a.pid AND b.start_ts = a.end_ts) = 1"), '3',
	'scenario 2: a closed interval ends where the next one of that pid starts');

# Scenario 3: the three intervals were queued before one flush, so they were
# written by one transaction.
SKIP:
{
	skip 'chunk size is reduced in this build', 1 if $limits->{chunk} < 100;
	is(hist($node, "SELECT count(DISTINCT xmin::text) FROM dbblue_catalog.wait_history
		  WHERE pid IN ($wpids) AND wait_event = 'advisory'"), '1',
		'scenario 3: several closed intervals are written by a single flush');
}

# Scenario 6: the first profile window started at the first sample (pass 1),
# not "profile_period before the snapshot".  The sampler was parked for a
# while before pass 1, so the old reconstruction (snapshot_ts - period) would
# land before the wake-up.
$node->poll_query_until('ws_sampledb',
	"SELECT count(*) > 0 FROM dbblue_catalog.wait_profile", 't')
  or die "no profile snapshot appeared";
is(hist($node, "SELECT count(*) FROM (
	SELECT window_start FROM dbblue_catalog.wait_profile
	 WHERE snapshot_ts = (SELECT min(snapshot_ts) FROM dbblue_catalog.wait_profile)
	 GROUP BY window_start) s"), '1',
	'scenario 6: one window start per snapshot');
is(hist($node, "SELECT window_start >= '$m_wake1' AND window_start <= '$m_pass1_done'
	  FROM dbblue_catalog.wait_profile
	 WHERE snapshot_ts = (SELECT min(snapshot_ts) FROM dbblue_catalog.wait_profile)
	 LIMIT 1"), 't',
	'scenario 6: window_start is the time of the first sample in the window');
is(hist($node, "SELECT count(*) = 0 FROM dbblue_catalog.wait_profile
	 WHERE window_start > snapshot_ts"), 't',
	'scenario 6: window_start never follows snapshot_ts');

# The waiters are idle now; keep them for the later windows.
$_->{sess}->quit for @w;
@w = ();
$holder->query_safe('SELECT 1');

# ---------------------------------------------------------------------------
# Window 2: an ERROR before COMMIT loses nothing.  The window opens with the
# flush that just happened, so everything below must fit inside one interval.
# ---------------------------------------------------------------------------
my $holder2 = $node->background_psql('postgres', timeout => 1200);
push @cleanup, sub { eval { $holder2->quit } };
my @w2 = start_waiters($node, $holder2, 201);
push @cleanup, sub { eval { $_->{sess}->quit } for @w2 };
my $p2 = $w2[0]{pid};

attach($node, $precommit, 'error');
attach($node, $probe, 'wait');
parked($node, $probe);

# Pass A (parked) sees the wait open.
wakeup($node, $probe);
$node->poll_query_until('postgres', state_q('Extension', 'DbblueWaitSamplerMain'))
  or die "timed out waiting for the sampler to finish a pass";
parked($node, $probe);
$holder2->query_safe('SELECT pg_advisory_unlock_all()');
$node->poll_query_until('postgres',
	"SELECT wait_event IS DISTINCT FROM 'advisory' FROM pg_stat_activity WHERE pid = $p2",
	't')
  or die "timed out waiting for the wait to end";
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history WHERE pid = $p2"), '0',
	'precondition (window 2): the wait has not been flushed')
  or die "a flush happened inside the stepping window; cannot run";

my $off = -s $node->logfile;
detach($node, $probe);
wakeup($node, $probe);

$node->wait_for_log(
	qr/ERROR:\s+error triggered for injection point \Q$precommit\E/, $off);
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history WHERE pid = $p2"), '0',
	'scenario 4: nothing is visible after an ERROR before COMMIT');

detach($node, $precommit);
$node->poll_query_until('ws_sampledb',
	"SELECT count(*) = 1 FROM dbblue_catalog.wait_history
	  WHERE pid = $p2 AND wait_event = 'advisory'", 't')
  or die "the queued interval was lost after the failed flush";
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history
	  WHERE pid = $p2 AND wait_event = 'advisory'"), '1',
	'scenario 4: the queued interval is written exactly once by the retry');

# ---------------------------------------------------------------------------
# Window 3: an ERROR after COMMIT must not duplicate rows on retry.
# ---------------------------------------------------------------------------
$_->{sess}->quit for @w2;
@w2 = ();
my @w3 = start_waiters($node, $holder2, 301);
push @cleanup, sub { eval { $_->{sess}->quit } for @w3 };
my $p3 = $w3[0]{pid};

attach($node, $committed, 'error');
attach($node, $probe, 'wait');
parked($node, $probe);
wakeup($node, $probe);
$node->poll_query_until('postgres', state_q('Extension', 'DbblueWaitSamplerMain'))
  or die "timed out waiting for the sampler to finish a pass";
parked($node, $probe);
$holder2->query_safe('SELECT pg_advisory_unlock_all()');
$node->poll_query_until('postgres',
	"SELECT wait_event IS DISTINCT FROM 'advisory' FROM pg_stat_activity WHERE pid = $p3",
	't')
  or die "timed out waiting for the wait to end";
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history WHERE pid = $p3"), '0',
	'precondition (window 3): the wait has not been flushed')
  or die "a flush happened inside the stepping window; cannot run";

$off = -s $node->logfile;
detach($node, $probe);
wakeup($node, $probe);
$node->wait_for_log(
	qr/ERROR:\s+error triggered for injection point \Q$committed\E/, $off);

# With a normal chunk size the waiter's entry is in the first (only) chunk,
# so its row was committed before the ERROR.  A build with a tiny chunk size
# may put it in a later chunk, so the row-level checks need the large chunk.
my $one_chunk = $limits->{chunk} >= 100;
my ($before, $xmin_before) = ('', '');
if ($one_chunk)
{
	$before = hist($node, "SELECT string_agg(start_ts::text || '/' || end_ts::text, ',' ORDER BY start_ts)
		  FROM dbblue_catalog.wait_history WHERE pid = $p3 AND wait_event = 'advisory'");
	isnt($before, '', 'scenario 5: the rows are durable when the ERROR strikes after COMMIT');
	$xmin_before = hist($node, "SELECT string_agg(xmin::text, ',')
		  FROM dbblue_catalog.wait_history WHERE pid = $p3 AND wait_event = 'advisory'");
}

# The head did not advance, so the entries are still queued.  Let the retry
# run: it upserts them again.
detach($node, $committed);
if ($one_chunk)
{
	# The upsert gives the row a new xmin.
	$node->poll_query_until('ws_sampledb',
		"SELECT string_agg(xmin::text, ',') <> '$xmin_before'
		   FROM dbblue_catalog.wait_history WHERE pid = $p3 AND wait_event = 'advisory'",
		't')
	  or die "the retry never wrote the queued entry again";
}
else
{
	$node->poll_query_until('ws_sampledb',
		"SELECT count(*) >= 1 FROM dbblue_catalog.wait_history
		  WHERE pid = $p3 AND wait_event = 'advisory'", 't')
	  or die "the retry never wrote the queued entry";
}

is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history
	  WHERE pid = $p3 AND wait_event = 'advisory'"), '1',
	'scenario 5: no duplicate row after the retry');
# (pid, start_ts) is unique, so a retry that inserted instead of upserting would
# not make a duplicate row but fail with a unique violation: it must not have.
ok(!$node->log_contains(qr/duplicate key value violates unique constraint/, $off),
	'scenario 5: the retry upserted instead of failing on the existing row');
SKIP:
{
	skip 'chunk size is reduced in this build', 2 unless $one_chunk;
	is(hist($node, "SELECT string_agg(start_ts::text || '/' || end_ts::text, ',' ORDER BY start_ts)
		  FROM dbblue_catalog.wait_history WHERE pid = $p3 AND wait_event = 'advisory'"),
		$before, 'scenario 5: the retried row is identical to the committed one');
	pass('scenario 5: the entry was written a second time by the retry');
}

# ---------------------------------------------------------------------------
# Scenario 7: disabling drops queued intervals; re-enabling does not
# resurrect them.
# ---------------------------------------------------------------------------
$_->{sess}->quit for @w3;
@w3 = ();
my @w7 = start_waiters($node, $holder2, 701);
push @cleanup, sub { eval { $_->{sess}->quit } for @w7 };
my $p7 = $w7[0]{pid};

attach($node, $probe, 'wait');
parked($node, $probe);
wakeup($node, $probe);
$node->poll_query_until('postgres', state_q('Extension', 'DbblueWaitSamplerMain'))
  or die "timed out waiting for the sampler to finish a pass";
parked($node, $probe);
$holder2->query_safe('SELECT pg_advisory_unlock_all()');
$node->poll_query_until('postgres',
	"SELECT wait_event IS DISTINCT FROM 'advisory' FROM pg_stat_activity WHERE pid = $p7",
	't')
  or die "timed out waiting for the wait to end";
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history WHERE pid = $p7"), '0',
	'precondition (scenario 7): the wait has not been flushed')
  or die "a flush happened inside the stepping window; cannot run";

# Pass B closes the interval (it is now queued).  Park the next pass, so no
# flush can run before the disable is processed.
$off = -s $node->logfile;
wakeup($node, $probe);
$node->poll_query_until('postgres', state_q('Extension', 'DbblueWaitSamplerMain'))
  or die "timed out waiting for the sampler to finish a pass";
parked($node, $probe);
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history WHERE pid = $p7"), '0',
	'precondition (scenario 7): the closed interval is queued, not written')
  or die "a flush happened inside the stepping window; cannot run";

set_enabled($node, 'off');
detach($node, $probe);
wakeup($node, $probe);
$node->wait_for_log(
	qr/discarding \d+ closed wait interval\(s\) not yet written/, $off);
pass('scenario 7: disabling reports the queued intervals it discards');
$node->poll_query_until('postgres',
	"SELECT count(*) = 0 FROM ($sampler_q) s", 't')
  or die "timed out waiting for the sampler to release ws_sampledb";

my $m_reenable = now_ts($node);
set_enabled($node, 'on');
$node->poll_query_until('postgres',
	"SELECT count(*) = 1 FROM ($sampler_q) s", 't')
  or die "timed out waiting for the sampler to re-attach";
# Wait for a flush by the new sampler: only it can write end_ts values after
# the re-enable.
$node->poll_query_until('ws_sampledb',
	"SELECT count(*) > 0 FROM dbblue_catalog.wait_history
	  WHERE end_ts > '$m_reenable'", 't')
  or die "the re-enabled sampler never flushed";
# The backend itself is still alive and idle, so the new sampler may record a
# fresh interval for its pid; the stale advisory-lock interval must not appear.
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history
	  WHERE pid = $p7 AND wait_event = 'advisory'"), '0',
	'scenario 7: queued intervals from before the disable do not come back');

$_->{sess}->quit for @w7;
@w7 = ();

# ---------------------------------------------------------------------------
# Scenario 8: the prepared upsert plan survives dropping and re-creating
# wait_history.  The sampler has flushed since it (re)started, so the plan
# exists.  The table is dropped while a closed interval is queued: the flush
# fails, the sampler recovers and re-creates the table, and the queued interval
# is then written through the same, revalidated plan.
# ---------------------------------------------------------------------------
my $w8 = open_then_end_wait($node, $holder2, 801);
push @cleanup, sub { eval { $w8->{sess}->quit } };
my $p8 = $w8->{pid};

$node->safe_psql('ws_sampledb', 'DROP TABLE dbblue_catalog.wait_history');
$off = -s $node->logfile;
detach($node, $probe);
wakeup($node, $probe);	# the pass that queues the closed interval

$node->wait_for_log(qr/dbblue wait sampler\[\d+\].*ERROR:/, $off);
pass('scenario 8: the flush fails while the table is missing');
$node->poll_query_until('ws_sampledb',
	"SELECT count(*) = 1 FROM dbblue_catalog.wait_history
	  WHERE pid = $p8 AND wait_event = 'advisory'", 't')
  or die "the queued interval was not written after the table was re-created";
ok(!$node->log_contains(qr/dbblue wait sampler\[\d+\].*FATAL/, $off),
	'scenario 8: the sampler recovered from the dropped table without dying');
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history
	  WHERE pid = $p8 AND wait_event = 'advisory'"), '1',
	'scenario 8: the queued interval was written once, through the kept plan');

# ---------------------------------------------------------------------------
# Scenario 9: an upsert that "succeeds" without storing its row must fail the
# flush, not be committed and dropped from the queue.  A BEFORE INSERT trigger
# that returns NULL makes the INSERT report success with zero rows.
# ---------------------------------------------------------------------------
my $w9 = open_then_end_wait($node, $holder2, 901);
push @cleanup, sub { eval { $w9->{sess}->quit } };
my $p9 = $w9->{pid};

$node->safe_psql('ws_sampledb', qq(
	CREATE FUNCTION public.ws_skip_row() RETURNS trigger LANGUAGE plpgsql
	  AS \$\$ BEGIN RETURN NULL; END \$\$;
	CREATE TRIGGER ws_skip BEFORE INSERT ON dbblue_catalog.wait_history
	  FOR EACH ROW WHEN (NEW.pid = $p9) EXECUTE FUNCTION public.ws_skip_row();
));
$off = -s $node->logfile;
detach($node, $probe);
wakeup($node, $probe);

$node->wait_for_log(
	qr/wait_history upsert for pid $p9 did not write exactly one row/, $off);
pass('scenario 9: a row that was not stored fails the flush');
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history WHERE pid = $p9"), '0',
	'scenario 9: nothing of the failed chunk was committed');

# Remove the trigger: the interval is still queued, and the retry writes it.
$node->safe_psql('ws_sampledb', q(
	DROP TRIGGER ws_skip ON dbblue_catalog.wait_history;
	DROP FUNCTION public.ws_skip_row();
));
$node->poll_query_until('ws_sampledb',
	"SELECT count(*) = 1 FROM dbblue_catalog.wait_history
	  WHERE pid = $p9 AND wait_event = 'advisory'", 't')
  or die "the interval whose row was skipped was lost instead of retried";
is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history
	  WHERE pid = $p9 AND wait_event = 'advisory'"), '1',
	'scenario 9: the interval is written exactly once after the retry');

$w9->{sess}->quit;
$w8->{sess}->quit;
$holder2->quit;
$holder->quit;
$node->stop;

# ===========================================================================
# Cluster 2: the queue limits.  Only with a build that shrinks them.
# ===========================================================================
my $small = $limits->{max} <= 100 && $limits->{chunk} <= 4
  && $limits->{early} <= $limits->{max} - 4;
$node = undef;
if ($small)
{
	$node = new_node('ws_history_limits', 3600000, 3600000);
	set_enabled($node, 'on');
}

SKIP:
{
	skip 'queue limits are not reduced in this build', 6 unless defined $node;

	my ($max, $early, $chunk) = @{$limits}{qw(max early chunk)};
	my $n = $early + $chunk * 2 + 2;			# queued by one pass
	die "test limits unsuitable" if $n > $max;

	my $lh = $node->background_psql('postgres', timeout => 1200);
	push @cleanup, sub { eval { $lh->quit } };
	my @keys = (1001 .. 1000 + $max + 4);
	my @ws = start_waiters($node, $lh, @keys);
	push @cleanup, sub { eval { $_->{sess}->quit } for @ws };

	# One pass sees every waiter blocked; then they are all released and the
	# next pass closes all of them at once.
	attach($node, $probe, 'wait');
	attach($node, $precommit, 'wait');
	parked($node, $probe);
	wakeup($node, $probe);
	$node->poll_query_until('postgres', state_q('Extension', 'DbblueWaitSamplerMain'))
	  or die "timed out waiting for the sampler to finish a pass";
	parked($node, $probe);
	$lh->query_safe('SELECT pg_advisory_unlock_all()');
	my $all = pidlist(@ws);
	$node->poll_query_until('postgres',
		"SELECT count(*) = 0 FROM pg_stat_activity
		  WHERE pid IN ($all) AND wait_event_type = 'Lock'")
	  or die "timed out waiting for the waits to end";

	# Release the pass that sees all of them closed at once: more intervals are
	# queued than the limit allows, so the overflow is reached as well.
	detach($node, $probe);
	wakeup($node, $probe);

	# The early-flush threshold was crossed, so a flush starts although the
	# flush interval is an hour.  Its first chunk parks before COMMIT.
	parked($node, $precommit);
	is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history"), '0',
		'chunks: nothing is visible while the first chunk is uncommitted');

	# Release chunk 1; chunk 2 parks.  Then make the third chunk fail.
	wakeup($node, $precommit);
	$node->poll_query_until('ws_sampledb',
		"SELECT count(*) = $chunk FROM dbblue_catalog.wait_history", 't')
	  or die "the first chunk was never committed";
	parked($node, $precommit);
	detach($node, $precommit);
	attach($node, $precommit, 'error');
	$off = -s $node->logfile;
	wakeup($node, $precommit);
	$node->wait_for_log(
		qr/ERROR:\s+error triggered for injection point \Q$precommit\E/, $off);
	is(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history"), $chunk * 2,
		'chunks: committed chunks survive a failure of a later chunk');

	# The overflow: more intervals were closed than the queue can hold.
	$node->wait_for_log(
		qr/dropped \d+ closed wait interval\(s\) because the history queue is full/, $off);
	pass('overflow: the loss of intervals is reported');
	my $log = PostgreSQL::Test::Utils::slurp_file($node->logfile);
	my ($dropped) = $log =~ /dropped (\d+) closed wait interval\(s\) because the history queue is full/;
	cmp_ok($dropped, '>=', scalar(@ws) - $max,
		'overflow: at least the intervals beyond the limit are counted');

	detach($node, $precommit);

	# The retry drains what was queued.
	$node->poll_query_until('ws_sampledb',
		"SELECT count(*) >= $max - 4 FROM dbblue_catalog.wait_history
		  WHERE pid IN ($all) AND wait_event = 'advisory'", 't')
	  or die "the queue was not drained by the retry";
	ok(!$node->log_contains(qr/duplicate key value violates unique constraint/, $off),
		'retry: chunks that failed and were retried upserted without a unique violation');
	cmp_ok(hist($node, "SELECT count(*) FROM dbblue_catalog.wait_history
		  WHERE pid IN ($all) AND wait_event = 'advisory'"), '<=', $max,
		'overflow: no more than the queue limit was persisted');

	$_->{sess}->quit for @ws;
	$lh->quit;
	$node->stop;
}

$reached_end = 1;
done_testing();
