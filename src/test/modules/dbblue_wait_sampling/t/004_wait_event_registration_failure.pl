# Copyright (c) 2026, Cybrosys Technologies
#
# Regression test: registering the sampler's custom wait event is best-effort.
#
# The label is only passed to WaitLatch(); no sampling work depends on it.  If
# registration fails (e.g. custom wait event IDs are exhausted) the sampler must
# keep sampling, try only once, and not route the failure through its general
# ERROR recovery -- whose 5 s backoff does not cover the registration call, so
# a repeated failure there used to retry in a tight ERROR loop.
#
# Once the name has been registered by any worker it stays registered, so a
# restarted worker would simply find it.  To make registration fail we
# therefore use an injection point that raises an ERROR where the sampler
# registers, and bounce the sampler so that a fresh process attempts it.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

if ($ENV{enable_injection_points} ne 'yes')
{
	plan skip_all => 'Injection points not supported by this build';
}

my $point = 'dbblue-wait-sampler-register-wait-event';

my $node = PostgreSQL::Test::Cluster->new('ws_regfail');
$node->init;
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
my $pid1 = $node->safe_psql('postgres', $sampler_pid_q);

# Control: with nothing in the way the sampler carries its custom label.
ok( $node->poll_query_until('postgres',
		"SELECT count(*) > 0 FROM pg_stat_activity
		 WHERE pid = $pid1 AND wait_event = 'DbblueWaitSamplerMain'",
		't'),
	'control: sampler reports its custom wait event');

# Sampling is under way: the profile table exists and has been written to.
$node->poll_query_until('ws_sampledb',
	'SELECT count(*) > 0 FROM dbblue_catalog.wait_profile', 't')
  or die "timed out waiting for the sampler to write wait_profile";

# Force registration to fail, then bounce the sampler so a new process tries.
my $log_offset = -s $node->logfile;
$node->safe_psql('ws_sampledb',
	"SELECT injection_points_attach('$point', 'error')");
$node->safe_psql('postgres', "SELECT pg_terminate_backend($pid1)");

# The postmaster restarts the worker (after bgw_restart_time).
$node->poll_query_until('postgres',
	"SELECT count(*) = 1 FROM ($sampler_pid_q) s WHERE pid <> $pid1", 't')
  or die "timed out waiting for the sampler to be restarted";
my $pid2 = $node->safe_psql('postgres', $sampler_pid_q);
isnt($pid2, $pid1, 'sampler was restarted as a new process');

ok( eval {
		$node->wait_for_log(
			qr/dbblue wait sampler\[$pid2\].*WARNING:\s+dbblue wait sampler: could not register custom wait event, continuing without it: error triggered for injection point \Q$point\E/,
			$log_offset);
		1;
	},
	'registration failure was reported as a WARNING and tolerated')
  or diag($@);

# Sampling continues: profile snapshots keep arriving after the failure.
my $snap = $node->safe_psql('ws_sampledb',
	'SELECT max(snapshot_ts) FROM dbblue_catalog.wait_profile');
ok( $node->poll_query_until('ws_sampledb',
		"SELECT max(snapshot_ts) > '$snap'::timestamptz FROM dbblue_catalog.wait_profile",
		't'),
	'sampling continues after registration failed');

# ... and again, so that a retry loop (or a restart loop) has had time to show.
$snap = $node->safe_psql('ws_sampledb',
	'SELECT max(snapshot_ts) FROM dbblue_catalog.wait_profile');
ok( $node->poll_query_until('ws_sampledb',
		"SELECT max(snapshot_ts) > '$snap'::timestamptz FROM dbblue_catalog.wait_profile",
		't'),
	'sampling keeps progressing');

is($node->safe_psql('postgres', $sampler_pid_q),
	$pid2, 'sampler process was not restarted again');

my $log = PostgreSQL::Test::Utils::slurp_file($node->logfile, $log_offset);
my $attempts = () = $log =~ /could not register custom wait event/g;
is($attempts, 1, 'registration was attempted exactly once');
unlike($log, qr/dbblue wait sampler\[$pid2\].*\bERROR:/,
	'the failure did not go through the general ERROR recovery');
unlike($log, qr/background worker "dbblue wait sampler" \(PID $pid2\) exited/,
	'sampler did not exit after the failure');

is($node->safe_psql('postgres',
		"SELECT count(*) FROM pg_stat_activity
		 WHERE pid = $pid2 AND wait_event = 'DbblueWaitSamplerMain'"),
	'0', 'sampler runs without the custom wait event label');

$node->safe_psql('ws_sampledb', "SELECT injection_points_detach('$point')");
$node->stop;
done_testing();
