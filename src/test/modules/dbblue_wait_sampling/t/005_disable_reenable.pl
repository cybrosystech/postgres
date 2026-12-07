# Copyright (c) 2026, Cybrosys Technologies
#
# Regression test: sampling can be disabled and re-enabled by configuration
# reload, without restarting the server.
#
# Disabling while attached makes the sampler exit to release its database
# connection.  The postmaster treats exit status 0 as "terminate and forget" and
# never restarts such a worker, so exiting 0 left the sampler gone for good: a
# later re-enable did nothing until the server was restarted.  The sampler must
# exit non-zero so that the postmaster brings it back.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('ws_reenable');
$node->init;
$node->append_conf('postgresql.conf', q(
dbblue_wait_sampling_database = 'ws_sampledb'
dbblue_wait_sampling_enabled = off
));
$node->start;

$node->safe_psql('postgres', 'CREATE DATABASE ws_sampledb');

my $sampler_pid_q = q{SELECT pid FROM pg_stat_activity
	WHERE backend_type = 'dbblue wait sampler' AND datname = 'ws_sampledb'};
my $max_snapshot_q =
  'SELECT max(snapshot_ts) FROM dbblue_catalog.wait_profile';

sub set_enabled
{
	my ($value) = @_;
	$node->safe_psql('postgres',
		"ALTER SYSTEM SET dbblue_wait_sampling_enabled = $value");
	$node->safe_psql('postgres', 'SELECT pg_reload_conf()');
}

# 1. Enabled and operational.
set_enabled('on');
$node->poll_query_until('postgres',
	"SELECT count(*) = 1 FROM ($sampler_pid_q) s", 't')
  or die "timed out waiting for the sampler to attach to ws_sampledb";
my $pid1 = $node->safe_psql('postgres', $sampler_pid_q);
ok( $node->poll_query_until('ws_sampledb',
		'SELECT count(*) > 0 FROM dbblue_catalog.wait_profile', 't'),
	'sampling is operational when enabled');

# 2. Disable and reload: the sampler releases the database and exits.
my $log_offset = -s $node->logfile;
set_enabled('off');
ok( eval {
		$node->wait_for_log(
			qr/background worker "dbblue wait sampler" \(PID $pid1\) exited with exit code 1/,
			$log_offset);
		1;
	},
	'disabling makes the sampler exit with a non-zero status (it is restarted)')
  or diag($@);
$node->poll_query_until('postgres',
	"SELECT count(*) = 0 FROM ($sampler_pid_q) s", 't')
  or die "timed out waiting for the sampler to release ws_sampledb";

# 3. The postmaster restarts the worker into its idle state (disabled, so not
# connected).  Remember the newest snapshot as the baseline for step 4.
$node->wait_for_log(qr/dbblue wait sampler started/, $log_offset);
my $stopped_at = $node->safe_psql('ws_sampledb', $max_snapshot_q);
is($node->safe_psql('postgres', "SELECT count(*) FROM ($sampler_pid_q) s"),
	'0', 'the idle sampler holds no database connection');

# 4. Re-enable by reload only: sampling resumes without a server restart.
set_enabled('on');
$node->poll_query_until('postgres',
	"SELECT count(*) = 1 FROM ($sampler_pid_q) s", 't')
  or die "timed out waiting for the sampler to re-attach after re-enable";
my $pid2 = $node->safe_psql('postgres', $sampler_pid_q);
isnt($pid2, $pid1, 're-enabling brings the sampler back (new process)');
ok( $node->poll_query_until('ws_sampledb',
		"SELECT max(snapshot_ts) > '$stopped_at'::timestamptz
		 FROM dbblue_catalog.wait_profile",
		't'),
	'sampling resumes after re-enable without restarting PostgreSQL');

$node->stop;
done_testing();
