# Copyright (c) 2026, Cybrosys Technologies
#
# Regression test: dbblue_catalog.wait_history and wait_profile hold
# instance-wide data (PIDs, database OIDs, wait events, query IDs), so they must
# be readable only by pg_read_all_stats members and superusers, not by PUBLIC.
#
# Existing installations may carry a PUBLIC grant from earlier versions, and
# default privileges may add one at table creation; ensure_schema() must remove
# both.  ensure_schema() runs again whenever the sampler is restarted after being
# disabled, so that path is exercised here.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('ws_privs');
$node->init;
$node->append_conf('postgresql.conf', q(
dbblue_wait_sampling_database = 'ws_sampledb'
dbblue_wait_sampling_enabled = off
));
$node->start;

$node->safe_psql('postgres', 'CREATE DATABASE ws_sampledb');
$node->safe_psql('postgres', q(
	CREATE ROLE ws_plain LOGIN;
	CREATE ROLE ws_stats LOGIN;
	GRANT pg_read_all_stats TO ws_stats;
));

# Before the tables exist: default privileges that would hand SELECT on new
# tables to PUBLIC (item: the REVOKE must also undo these).
$node->safe_psql('ws_sampledb',
	'ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO PUBLIC');

my $sampler_pid_q = q{SELECT pid FROM pg_stat_activity
	WHERE backend_type = 'dbblue wait sampler' AND datname = 'ws_sampledb'};

sub set_enabled
{
	my ($value) = @_;
	$node->safe_psql('postgres',
		"ALTER SYSTEM SET dbblue_wait_sampling_enabled = $value");
	$node->safe_psql('postgres', 'SELECT pg_reload_conf()');
}

sub can_select
{
	my ($role, $table) = @_;
	return $node->safe_psql('ws_sampledb',
		"SELECT has_table_privilege('$role', 'dbblue_catalog.$table', 'SELECT')");
}

set_enabled('on');
$node->poll_query_until('ws_sampledb',
	'SELECT count(*) > 0 FROM dbblue_catalog.wait_profile', 't')
  or die "timed out waiting for the sampler to create and fill its tables";

# Verify privileges on tables created under PUBLIC default privileges.
is(can_select('ws_plain', 'wait_history'),
	'f', 'ordinary role cannot SELECT wait_history');
is(can_select('ws_plain', 'wait_profile'),
	'f', 'ordinary role cannot SELECT wait_profile');
is(can_select('ws_stats', 'wait_history'),
	't', 'pg_read_all_stats member can SELECT wait_history');
is(can_select('ws_stats', 'wait_profile'),
	't', 'pg_read_all_stats member can SELECT wait_profile');

# 4: actual access as an ordinary role is refused.
my ($ret, $stdout, $stderr) = $node->psql('ws_sampledb',
	'SELECT count(*) FROM dbblue_catalog.wait_profile',
	extra_params => [ '-U', 'ws_plain' ]);
isnt($ret, 0, 'SELECT as ordinary role fails');
like($stderr, qr/permission denied for table wait_profile/,
	'... with permission denied');

($ret, $stdout, $stderr) = $node->psql('ws_sampledb',
	'SELECT count(*) FROM dbblue_catalog.wait_history',
	extra_params => [ '-U', 'ws_plain' ]);
isnt($ret, 0, 'SELECT wait_history as ordinary role fails');
like($stderr, qr/permission denied for table wait_history/,
	'... with permission denied');

# 5: actual access as a pg_read_all_stats member works.
is( $node->safe_psql('ws_sampledb',
		'SELECT count(*) > 0 FROM dbblue_catalog.wait_profile',
		extra_params => [ '-U', 'ws_stats' ]),
	't', 'SELECT wait_profile as pg_read_all_stats member succeeds');
is( $node->safe_psql('ws_sampledb',
		'SELECT count(*) >= 0 FROM dbblue_catalog.wait_history',
		extra_params => [ '-U', 'ws_stats' ]),
	't', 'SELECT wait_history as pg_read_all_stats member succeeds');

# 6: schema USAGE is still granted to PUBLIC.
is( $node->safe_psql('ws_sampledb',
		"SELECT has_schema_privilege('ws_plain', 'dbblue_catalog', 'USAGE')"),
	't', 'PUBLIC keeps USAGE on schema dbblue_catalog');

# 7: an existing PUBLIC grant is removed when ensure_schema() runs again.
# Disabling makes the sampler exit and be restarted idle; re-enabling reattaches
# and re-runs ensure_schema().
$node->safe_psql('ws_sampledb', q(
	GRANT SELECT ON dbblue_catalog.wait_history TO PUBLIC;
	GRANT SELECT ON dbblue_catalog.wait_profile TO PUBLIC;
));
is(can_select('ws_plain', 'wait_history'),
	't', 'precondition: simulated old PUBLIC grant is in effect (wait_history)');
is(can_select('ws_plain', 'wait_profile'),
	't', 'precondition: simulated old PUBLIC grant is in effect (wait_profile)');

# Same lifecycle as t/005: wait for the attached sampler to exit and be
# restarted idle before re-enabling, so the revoke can only come from a fresh
# ensure_schema() run in a new sampler process.
my $pid1 = $node->safe_psql('postgres', $sampler_pid_q);
my $log_offset = -s $node->logfile;
set_enabled('off');
$node->wait_for_log(
	qr/background worker "dbblue wait sampler" \(PID $pid1\) exited with exit code 1/,
	$log_offset);
$node->poll_query_until('postgres',
	"SELECT count(*) = 0 FROM ($sampler_pid_q) s", 't')
  or die "timed out waiting for the sampler to release ws_sampledb";
$node->wait_for_log(qr/dbblue wait sampler started/, $log_offset);
set_enabled('on');
$node->poll_query_until('postgres',
	"SELECT count(*) = 1 FROM ($sampler_pid_q) s", 't')
  or die "timed out waiting for the sampler to re-attach";
isnt($node->safe_psql('postgres', $sampler_pid_q),
	$pid1, 're-enabling brought back a new sampler process');

ok( $node->poll_query_until('ws_sampledb',
		"SELECT NOT has_table_privilege('ws_plain', 'dbblue_catalog.wait_history', 'SELECT')
		 AND NOT has_table_privilege('ws_plain', 'dbblue_catalog.wait_profile', 'SELECT')",
		't'),
	're-running ensure_schema() revokes pre-existing PUBLIC grants');
is(can_select('ws_stats', 'wait_history'),
	't', '... and pg_read_all_stats keeps SELECT');

$node->stop;
done_testing();
