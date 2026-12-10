/*-------------------------------------------------------------------------
 *
 * dbblue_create_standby.c
 *	  dbblue Create Standby background worker.
 *
 * When dbblue_create_standby is on, this worker provisions and starts a
 * streaming-replication standby of the running cluster on the same host
 * (a build that is turned off, paused or pointed elsewhere while it copies
 * is stopped at once; see run_command()):
 *
 *   1. If the standby data directory (dbblue_standby_directory, default
 *      "<DataDir>_standby") does not exist yet, it is created with
 *      pg_basebackup -R against the local primary, together with the
 *      physical replication slot "dbblue_standby" it streams through --
 *      once there is room for it on disk; see standby_has_room().  A
 *      cluster with tablespaces gets none; see standby_copyable().
 *   2. A free TCP port is picked by probing PostPortNumber+1, +2, ...
 *      and written, along with the primary's unix_socket_directories,
 *      hot_standby_feedback = on, dbblue_create_standby = off,
 *      dbblue_backup_enabled = off, an empty
 *      dbblue_standby_directory, a log_filename of its own, half of the
 *      primary's shared_buffers, work_mem and effective_cache_size, and the
 *      settings a hot standby must have at least as high as its primary
 *      (max_connections and four more), to the standby's
 *      postgresql.auto.conf.  A running standby that has fallen short of
 *      those is restarted with them; see standby_limits_behind().
 *   3. The standby is started with pg_ctl on the primary's configuration
 *      files (which need not live in the copied data directory), and the
 *      chosen port is reported in the server log and written to
 *      <DataDir>/dbblue_standby.port so tooling (e.g. an odoo.conf
 *      generator setting db_replica_port) can pick it up.
 *
 * The worker then babysits the standby: every tick it checks the standby
 * postmaster is still alive and restarts it if not.  One that has stopped
 * streaming or replaying our WAL, or is more than dbblue_standby_max_lag
 * behind us, is restarted refusing connections, so that Odoo reads from us
 * instead of stale data, until it has caught up; one that has that much to
 * catch up on when it starts is started so.  See standby_fence_changes().  When we reload our configuration, which the
 * standby shares, it is reloaded too; see reload_standby().  It also checks the
 * standby is still usable: if our replication slot has been invalidated or
 * is gone, the standby can never catch up and is rebuilt; if the directory holds a
 * promoted copy of us or a different cluster altogether, it is left alone,
 * and neither started nor reported.  Nor is a standby that holds changes we
 * do not have, as after we were restored from a backup older than its data:
 * it is stopped and kept for the operator; see standby_lead().  The standby
 * is shut down along with the primary, cleanly, and started again when the
 * primary returns; see stop_standby_at_shutdown().
 *
 * Set to paused, the worker stops the standby but keeps its slot, so that it
 * resumes streaming when turned on again -- keeping the WAL, but not the
 * xmin the standby fed it, which would stop VACUUM from removing any row
 * since; see release_idle_slot_xmin().  Set to off, it also drops the
 * slot, which would otherwise hold back WAL for a standby not coming back,
 * and the standby is rebuilt if turned on again.  Its files are left in
 * place either way; see set_standby_aside().
 *
 * The directory last managed is remembered in <DataDir>/dbblue_standby.dir,
 * so that when dbblue_standby_directory changes, the standby in the old one
 * is stopped before the new one is built; see retire_previous_standby().
 * The directory our replication slot was made for is remembered in
 * <DataDir>/dbblue_standby.slot, so that a standby left in an old directory,
 * whose slot a build elsewhere has dropped and made anew, is rebuilt rather
 * than started on data it can never bring up to date; see
 * vet_existing_standby().
 *
 * The standby must not spawn standbys of its own, neither while it is one
 * nor once promoted, so its copy of dbblue_create_standby is turned off.
 * The worker also never runs on a cluster that is itself in recovery, which
 * covers standbys built by other means that still carry the setting.
 *
 * Portions Copyright (c) 2026, dbblue / Cybrosys Technologies.
 *
 * IDENTIFICATION
 *	  src/backend/postmaster/dbblue_create_standby.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <dirent.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/wait.h>
#include <unistd.h>

#include "access/parallel.h"
#include "access/timeline.h"
#include "access/twophase.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_control.h"
#include "common/file_perm.h"
#include "common/file_utils.h"
#include "common/ip.h"
#include "lib/stringinfo.h"
#include "libpq/pqsignal.h"
#include "miscadmin.h"
#include "optimizer/optimizer.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/dbblue_create_standby.h"
#include "postmaster/interrupt.h"
#include "port/pg_crc32c.h"
#include "postmaster/postmaster.h"
#include "postmaster/syslogger.h"
#include "replication/slot.h"
#include "replication/syncrep.h"
#include "replication/walsender.h"
#include "replication/walsender_private.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "utils/builtins.h"
#include "utils/conffiles.h"
#include "utils/guc.h"
#include "utils/guc_hooks.h"
#include "utils/memutils.h"
#include "utils/pidfile.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/varlena.h"
#include "utils/wait_event.h"

/* GUC-backed variables (real values come from guc_parameters.dat). */
int			dbblue_create_standby = DBBLUE_STANDBY_OFF;
char	   *dbblue_standby_directory = NULL;
char	   *dbblue_standby_user = NULL;
int			dbblue_standby_max_lag = 64;

/* How often the worker wakes up to check on the standby. */
#define DBBLUE_STANDBY_NAPTIME_MS	10000L

/* How many ports above PostPortNumber to probe before giving up. */
#define DBBLUE_STANDBY_PORT_ATTEMPTS	10

/* Where Debian's postgresql-common keeps each cluster's configuration. */
#ifndef DBBLUE_DEBIAN_CONF_DIR
#define DBBLUE_DEBIAN_CONF_DIR	"/etc/postgresql"
#endif

/*
 * Retry a failure on the next tick this many times in a row, then ever less
 * often: after DBBLUE_STANDBY_BACKOFF_MIN_MS, doubled with each further
 * failure up to DBBLUE_STANDBY_BACKOFF_MAX_MS.  See failure_retry_delay().
 */
#define DBBLUE_STANDBY_QUICK_RETRIES	5
#define DBBLUE_STANDBY_BACKOFF_MIN_MS	60000L
#define DBBLUE_STANDBY_BACKOFF_MAX_MS	3600000L

/* How often to look again for disk space to build the standby in. */
#define DBBLUE_STANDBY_SPACE_RECHECK_MS	60000L

/*
 * How often run_command() looks whether its command has exited, and how long
 * it waits for one it has asked to stop before killing it outright.
 */
#define DBBLUE_STANDBY_COMMAND_POLL_MS	100L
#define DBBLUE_STANDBY_COMMAND_KILL_MS	5000L

/*
 * How long the running standby may go without streaming or replaying our WAL
 * before standby_must_fence() has it refuse connections.
 */
#define DBBLUE_STANDBY_STALL_MS		60000L

/*
 * How long a running standby must stay more than dbblue_standby_max_lag
 * behind before it is fenced, so that a moment's spike does not restart it.
 * A time, not a number of checks: checks are DBBLUE_STANDBY_NAPTIME_MS apart
 * only when nothing wakes us sooner, and our latch is set as we start and on
 * every reload, so two checks may come milliseconds apart and see one spike
 * twice.
 *
 * Longer for a standby that does not stream from us at all, as its lag is
 * then measured from our slot's restart_lsn, which a restart of ours sets
 * back to what the last checkpoint saved: a standby still well within
 * dbblue_standby_max_lag looks far behind it until it has connected again,
 * which its walreceiver retries every wal_retrieve_retry_interval, 5 seconds
 * by default.  This gives it several tries, and still fences one that stays
 * away well before DBBLUE_STANDBY_STALL_MS.
 */
#define DBBLUE_STANDBY_LAG_MS			10000L
#define DBBLUE_STANDBY_UNSTREAMED_LAG_MS	30000L

/*
 * How long a fenced standby stays fenced at least, caught up or not.  Every
 * change of the fence is a restart, which kills the queries on the standby.
 * Under writes that come in waves, as during odoo -u all, it would otherwise
 * catch up in every lull and fall behind again in the next wave, and be
 * restarted every few ticks.  Meanwhile Odoo reads from us, which is right.
 */
#define DBBLUE_STANDBY_MIN_FENCE_MS		120000L

/*
 * How long drop_standby_slot() waits for our slot to be released by the
 * walsender of a standby just stopped, and how often it looks.
 */
#define DBBLUE_STANDBY_SLOT_RELEASE_MS	5000L
#define DBBLUE_STANDBY_SLOT_POLL_MS		100L

/*
 * How long stop_standby_at_shutdown() waits for the standby to finish its
 * shutdown restartpoint, as pg_ctl stop does by default, and how often it
 * looks.
 */
#define DBBLUE_STANDBY_STOP_WAIT_MS		60000L
#define DBBLUE_STANDBY_STOP_POLL_MS		100L

/*
 * How many lines of a failed command's output run_shell() quotes, how long
 * each may be, and how much of the end of that output it reads to find them.
 */
#define DBBLUE_STANDBY_OUTPUT_LINES		5
#define DBBLUE_STANDBY_OUTPUT_LINE_MAX	512
#define DBBLUE_STANDBY_OUTPUT_SCAN		65536

/*
 * pg_tde layout, as in src/include/tde/pg_tde.h.  Spelled out here rather
 * than included because that header drags in pg_tde's own definitions,
 * which the core backend does not otherwise need.
 */
#define DBBLUE_TDE_DIR				"pg_tde"
#define DBBLUE_TDE_WAL_KEYS			"wal_keys"
#define DBBLUE_TDE_GLOBAL_PROVIDERS	"1664_providers"

/*
 * File in DataDir naming the standby directory last managed, so that a change
 * of dbblue_standby_directory, across a restart too, still finds the standby
 * left in the old one; see retire_previous_standby().
 */
#define DBBLUE_STANDBY_DIR_FILE		"dbblue_standby.dir"

/*
 * File in DataDir naming the standby directory our replication slot was made
 * for.  The slot is known by its name alone, and a build elsewhere drops it
 * and makes it anew under the same name; this tells a standby whose slot it
 * still is from one whose slot has gone that way.  See
 * vet_existing_standby().
 */
#define DBBLUE_STANDBY_SLOT_FILE	"dbblue_standby.slot"

typedef enum
{
	STANDBY_SLOT_ABSENT,
	STANDBY_SLOT_IDLE,
	STANDBY_SLOT_ACTIVE,
	STANDBY_SLOT_INVALIDATED,	/* WAL it needed is gone; see
								 * vet_existing_standby() */
	STANDBY_SLOT_REPLACED,		/* made anew for a standby in another
								 * directory; only vet_existing_standby()
								 * tells, standby_slot_state() never does */
} StandbySlotState;

/*
 * Whether a standby of ours holds WAL that we do not; see standby_lead().
 */
typedef enum
{
	STANDBY_LEAD_NONE,			/* all it holds, we hold too */
	STANDBY_LEAD_AHEAD,			/* it holds WAL we do not have */
	STANDBY_LEAD_UNKNOWN,		/* its pg_control cannot be read */
} StandbyLead;

/* Whether a standby has been kept for the operator; see standby_kept(). */
typedef enum
{
	STANDBY_KEPT_NO,			/* no "<dir>.kept" marker */
	STANDBY_KEPT_YES,			/* the marker is there */
	STANDBY_KEPT_UNKNOWN,		/* cannot tell; standby_kept() has said why */
} StandbyKept;

/* What an existing standby directory holds; see standby_identity(). */
typedef enum
{
	STANDBY_OURS,				/* a standby of this cluster */
	STANDBY_PROMOTED,			/* a copy of this cluster, since promoted */
	STANDBY_FOREIGN,			/* a different cluster altogether */
	STANDBY_OTHER_PRIMARY,		/* a standby of another copy of this cluster */
	STANDBY_NOT_BUILT,			/* a standby of ours we did not build */
	STANDBY_UNREADABLE,			/* cannot tell; pg_control unreadable */
} StandbyIdentity;

/* How a command we ran ended; see run_command(). */
typedef enum
{
	COMMAND_OK,
	COMMAND_FAILED,				/* exited non-zero, or could not be run */
	COMMAND_INTERRUPTED,		/* stopped for our shutdown */
	COMMAND_CANCELLED,			/* stopped as no longer wanted */
} CommandResult;

/* How the running standby keeps up with us; see standby_replication(). */
typedef enum
{
	STANDBY_REPL_CAUGHT_UP,		/* has replayed what we had a tick ago */
	STANDBY_REPL_BEHIND,		/* behind, but replaying, or cannot tell yet */
	STANDBY_REPL_STALLED,		/* streaming, but not replaying */
	STANDBY_REPL_DISCONNECTED,	/* not streaming at all */
} StandbyReplication;

static int	consecutive_failures = 0;

/* No attempt before this, after a failure; 0 for at once. */
static TimestampTz retry_at = 0;

/* Whether warn_unlimited_slot_wal() has spoken since the last reload. */
static bool slot_wal_limit_warned = false;

/* Whether warn_synchronous_standby() has spoken since the last reload. */
static bool sync_standby_warned = false;

/*
 * While there is no room on disk for the standby, when standby_has_room()
 * looks again, and whether it has said so.  Both are cleared on reload.
 */
static TimestampTz space_recheck_at = 0;
static bool space_short_warned = false;

/* Whether standby_copyable() has spoken since the last reload. */
static bool tablespace_warned = false;

/*
 * Whether vet_existing_standby() has said, since the last reload, that it
 * keeps a standby it would rebuild, as no new one could be built yet.
 */
static bool old_standby_kept_noted = false;

/*
 * What standby_replication() saw at the last tick: how far the standby had
 * replayed, and how far we had flushed.  Invalid until it has looked once
 * since the standby was started.  And since when the standby has neither
 * streamed nor replayed, or 0.
 */
static XLogRecPtr standby_last_apply = InvalidXLogRecPtr;
static XLogRecPtr standby_last_flush = InvalidXLogRecPtr;
static TimestampTz standby_stalled_since = 0;
/*
 * Since when the running standby has been more than dbblue_standby_max_lag
 * behind, or 0; see standby_fence_changes().
 */
static TimestampTz standby_lagging_since = 0;

/*
 * Since when the running standby has been seen fenced, or 0; see
 * DBBLUE_STANDBY_MIN_FENCE_MS.
 */
static TimestampTz standby_fenced_since = 0;

/*
 * Whether the standby run_standby_tick() last saw running is fenced, and
 * since when our slot has had no standby streaming from it, or 0; see
 * release_idle_slot_xmin().
 */
static bool standby_running_fenced = false;
static TimestampTz slot_idle_since = 0;

/*
 * The fence the running standby was to be restarted with, 1 or 0, while
 * that restart is still to be made: its stop failed, pg_ctl giving up after
 * 60 seconds, say.  -1 when none is pending.  See run_standby_tick().
 */
static int	standby_fence_pending = -1;

/* Whether we have reloaded our configuration, but not the standby's yet. */
static bool standby_reload_pending = false;

/*
 * The process group of the command run_command() waits for, or 0, for
 * signal handlers and exit callbacks to pass our end on to; see there.
 */
static volatile pid_t command_pgid = 0;

/*
 * The dbblue_create_standby value last acted on, -1 for none yet; paused
 * and off are acted on once, see set_standby_aside().
 */
static int	standby_mode_applied = -1;

/*
 * standby_directory_path
 *		Return a palloc'd absolute path for the standby data directory named
 *		by the setting value dir.
 *
 * An empty value means "<DataDir>_standby".  Relative paths are interpreted
 * against the parent directory of DataDir, so the standby never ends up
 * inside the primary's data directory (which would bloat every future base
 * backup).
 */
static char *
standby_directory_path(const char *dir)
{
	char		parent[MAXPGPATH];
	char	   *result;

	if (dir == NULL || dir[0] == '\0')
		result = psprintf("%s_standby", DataDir);
	else if (is_absolute_path(dir))
		result = pstrdup(dir);
	else
	{
		strlcpy(parent, DataDir, sizeof(parent));
		get_parent_directory(parent);
		result = psprintf("%s/%s", parent, dir);
	}

	canonicalize_path(result);
	return result;
}

/*
 * real_path_of
 *		path with its symbolic links resolved, palloc'd.  A path that does not
 *		exist yet, such as the default standby directory before its first
 *		build, is resolved through its parent; failing that, path is returned
 *		as it is.
 */
static char *
real_path_of(const char *path)
{
	char	   *real = realpath(path, NULL);
	char	   *result;

	if (real == NULL && errno == ENOENT)
	{
		char		parent[MAXPGPATH];
		const char *last = last_dir_separator(path);

		strlcpy(parent, path, sizeof(parent));
		get_parent_directory(parent);
		if (last != NULL && parent[0] != '\0' &&
			(real = realpath(parent, NULL)) != NULL)
		{
			result = psprintf("%s/%s", real, last + 1);
			free(real);
			return result;
		}
	}

	if (real == NULL)
		return pstrdup(path);
	result = pstrdup(real);
	free(real);
	return result;
}

/*
 * path_inside_data_dir
 *		Is dir our data directory, or inside it?
 *
 * By its path, and also by where its symbolic links lead: a directory
 * elsewhere that is, or sits under, a link into our data directory is inside
 * it all the same, and every base backup would copy the standby into itself.
 */
static bool
path_inside_data_dir(const char *dir)
{
	char	   *real_data;
	char	   *real_dir;
	bool		inside;

	if (path_is_prefix_of_path(DataDir, dir))
		return true;

	real_data = real_path_of(DataDir);
	real_dir = real_path_of(dir);
	inside = path_is_prefix_of_path(real_data, real_dir);
	pfree(real_data);
	pfree(real_dir);
	return inside;
}

/*
 * same_directory
 *		Are a and b the same directory, by their paths or by where their
 *		symbolic links lead?
 */
static bool
same_directory(const char *a, const char *b)
{
	char	   *real_a;
	char	   *real_b;
	bool		same;

	if (strcmp(a, b) == 0)
		return true;

	real_a = real_path_of(a);
	real_b = real_path_of(b);
	same = (strcmp(real_a, real_b) == 0);
	pfree(real_a);
	pfree(real_b);
	return same;
}

/*
 * path_shell_unsafe_char
 *		The first character of path that pg_ctl's shell would act on, or NUL
 *		if there is none.
 *
 * pg_ctl starts postgres through /bin/sh, with the data directory and the
 * log file in double quotes (see start_postmaster() in pg_ctl.c).  There the
 * shell still expands $ and `, and \ and " end or escape the quoting, so a
 * path holding "$(cmd)" runs cmd.  shell_quote() cannot help: pg_ctl gets
 * the path after our own shell has removed those quotes.
 */
static char
path_shell_unsafe_char(const char *path)
{
	const char *p = strpbrk(path, "$`\"\\");

	return p ? *p : '\0';
}

/*
 * resolve_standby_directory
 *		Return a palloc'd absolute path for the standby data directory.
 */
static char *
resolve_standby_directory(void)
{
	char	   *result = standby_directory_path(dbblue_standby_directory);

	/*
	 * Validate path length: must leave room for suffixes like "/PG_VERSION",
	 * "/postgresql.auto.conf", "/postmaster.pid", etc. Reserve 32 bytes.
	 */
	if (strlen(result) >= MAXPGPATH - 32)
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: directory path is too long (exceeds %d bytes)",
						MAXPGPATH - 32),
				 errdetail("Path: %s", result)));
		pfree(result);
		return NULL;
	}

	/*
	 * check_dbblue_standby_directory() refuses this, but the default
	 * "<DataDir>_standby" never goes through it.
	 */
	if (path_shell_unsafe_char(result) != '\0')
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: directory \"%s\" contains the character '%c', which pg_ctl's shell would interpret",
						result, path_shell_unsafe_char(result)),
				 errhint("Point dbblue_standby_directory to a path without $, `, \" or \\.")));
		pfree(result);
		return NULL;
	}

	/*
	 * check_dbblue_standby_directory() refuses this for ALTER SYSTEM, but
	 * not for a value read from the configuration file.
	 */
	if (path_inside_data_dir(result))
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: directory \"%s\" is the data directory of this server or lies inside it",
						result),
				 errhint("Point dbblue_standby_directory elsewhere.")));
		pfree(result);
		return NULL;
	}

	return result;
}

/*
 * resolve_bin_path
 *		Compose an absolute path to a binary that ships in the same bindir
 *		as the running postgres binary.
 */
static void
resolve_bin_path(const char *prog, char *out, size_t outlen)
{
	char		bindir[MAXPGPATH];

	strlcpy(bindir, my_exec_path, sizeof(bindir));
	get_parent_directory(bindir);
	snprintf(out, outlen, "%s/%s", bindir, prog);
}

/*
 * shell_quote
 *		Wrap s in single quotes, escaping any embedded single quotes, so the
 *		result is safe to splice into a /bin/sh command line.  Result is
 *		palloc'd.
 */
static char *
shell_quote(const char *s)
{
	StringInfoData buf;
	const char *p;

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '\'');
	for (p = s; *p; p++)
	{
		if (*p == '\'')
			appendStringInfoString(&buf, "'\\''");
		else
			appendStringInfoChar(&buf, *p);
	}
	appendStringInfoChar(&buf, '\'');
	return buf.data;
}

/*
 * standby_has_data
 *		True if dir looks like an initialized cluster (has PG_VERSION).
 */
static bool
standby_has_data(const char *dir)
{
	char		path[MAXPGPATH];
	struct stat st;

	snprintf(path, sizeof(path), "%s/PG_VERSION", dir);
	return (stat(path, &st) == 0 && S_ISREG(st.st_mode));
}

/*
 * standby_dir_is_empty
 *		Set *empty to whether dir, which exists, holds nothing pg_basebackup
 *		would refuse to write over.  Returns false, with errno set, if dir
 *		cannot be read.
 *
 * Anything at all makes it not empty, a lone pg_tde too.  That used to count
 * as empty, as our own seed from a build that died before pg_basebackup
 * could clean up -- but without proof, so that an operator's pg_tde, or a
 * symbolic link to one, was taken for ours and cleared, keys and all.  Our
 * own is proven by the build marker now, written before the seed, and
 * cleared with the rest of an interrupted build before this is asked; see
 * standby_build_interrupted().
 */
static bool
standby_dir_is_empty(const char *dir, bool *empty)
{
	DIR		   *d;
	struct dirent *de;

	d = opendir(dir);
	if (d == NULL)
		return false;

	*empty = true;
	while ((de = readdir(d)) != NULL)
	{
		if (strcmp(de->d_name, ".") != 0 &&
			strcmp(de->d_name, "..") != 0)
		{
			*empty = false;
			break;
		}
	}
	closedir(d);
	return true;
}

static bool write_marker_file(const char *path, const char *dir);

/*
 * standby_build_marker_path
 *		"<dir>.building", palloc'd; see mark_standby_build().
 */
static char *
standby_build_marker_path(const char *dir)
{
	return psprintf("%s.building", dir);
}

/*
 * mark_standby_build
 *		Record, durably, that a build into dir is under way.  Reports a
 *		WARNING and returns false if that cannot be done.
 *
 * pg_basebackup -C makes our slot before it copies a single file, and a
 * copy that fails is cleared away after, files and slot; see
 * run_standby_tick().  But a crash or a SIGKILL -- of the server, of this
 * worker, or of pg_basebackup -- runs no cleanup.  The next tick would then
 * find a directory holding part of a cluster, which it must not take for
 * ours without being told, and refuse it for good, while the slot held back
 * WAL for a standby that never comes.  The marker tells it.
 *
 * It goes next to the directory, as the standby's log may, and not into our
 * data directory, which pg_basebackup would copy into the standby.
 *
 * It holds our data directory: another server sharing an absolute
 * dbblue_standby_directory with us -- a copy of us, with our system
 * identifier and our settings -- must not take our build for its own
 * interrupted one and clear it, nor we its; see standby_build_marker_owner().
 */
static bool
mark_standby_build(const char *dir)
{
	char	   *path = standby_build_marker_path(dir);
	bool		ok;

	ok = write_marker_file(path, dir);
	pfree(path);
	return ok;
}

/*
 * write_marker_file
 *		Create the file path, next to the standby directory dir, durably,
 *		holding our data directory.  Reports a WARNING and returns false if
 *		that cannot be done.
 */
static bool
write_marker_file(const char *path, const char *dir)
{
	char	   *contents = psprintf("%s\n", DataDir);
	char		parent[MAXPGPATH];
	int			fd;
	bool		ok;

	fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY,
			  pg_file_create_mode);
	if (fd >= 0 &&
		write(fd, contents, strlen(contents)) != (ssize_t) strlen(contents))
	{
		int			save_errno = errno ? errno : ENOSPC;

		close(fd);
		errno = save_errno;
		fd = -1;
	}
	pfree(contents);
	if (fd < 0 || close(fd) != 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not create \"%s\": %m",
						path)));
		return false;
	}

	/* it must outlive a crash that what it marks outlives */
	strlcpy(parent, dir, sizeof(parent));
	get_parent_directory(parent);
	ok = (fsync_fname_ext(path, false, false, WARNING) == 0 &&
		  fsync_fname_ext(parent, true, false, WARNING) == 0);

	return ok;
}

/*
 * unmark_standby_build
 *		Remove the marker of mark_standby_build(), once the build it marks
 *		has finished or been cleared away.  Reports a WARNING and returns
 *		false if that cannot be done.
 */
static bool
unmark_standby_build(const char *dir)
{
	char	   *path = standby_build_marker_path(dir);
	bool		ok;

	ok = (durable_unlink(path, WARNING) == 0);
	pfree(path);
	return ok;
}

/*
 * standby_build_marker_owner
 *		The data directory of the server whose build into dir the marker
 *		records, palloc'd, or NULL if there is no marker.  A marker left by an
 *		earlier version of this worker records none, and gives "".
 */
static char *
standby_build_marker_owner(const char *dir)
{
	char	   *path = standby_build_marker_path(dir);
	char		owner[MAXPGPATH] = "";
	FILE	   *fp;

	fp = AllocateFile(path, "r");
	pfree(path);
	if (fp == NULL)
		return NULL;
	if (fgets(owner, sizeof(owner), fp) == NULL)
		owner[0] = '\0';
	FreeFile(fp);
	owner[strcspn(owner, "\r\n")] = '\0';
	return pstrdup(owner);
}

/*
 * standby_build_interrupted
 *		Did a build of ours into dir begin, and never finish nor get cleared
 *		away?  A marker of another server's is not ours to act on.
 */
static bool
standby_build_interrupted(const char *dir)
{
	char	   *owner = standby_build_marker_owner(dir);
	bool		result;

	if (owner == NULL)
		return false;
	/* by where it leads: we may have been started through another path */
	result = (owner[0] == '\0' || same_directory(owner, DataDir));
	pfree(owner);
	return result;
}

/*
 * standby_kept_marker_path
 *		"<dir>.kept", palloc'd; see keep_standby_ahead().
 */
static char *
standby_kept_marker_path(const char *dir)
{
	return psprintf("%s.kept", dir);
}

/*
 * standby_kept
 *		Has the standby in dir been kept for the operator, as it held changes
 *		that we did not?  See keep_standby_ahead().
 *
 * Whoever wrote the marker, it is heeded: a standby kept as the last copy of
 * some data is not ours to delete on another server's word either.
 *
 * Only a marker known to be missing lets the standby be used, or rebuilt.
 * One that cannot be looked for -- the directory holding it unreadable to
 * us, an I/O error -- may well be there, and the standby is then neither
 * started, rebuilt nor deleted, as if it were, until it can be looked for
 * again; one already running is still watched, see watch_running_standby().
 * That is reported here, with the error, as STANDBY_KEPT_UNKNOWN, for the
 * caller not to blame a restore that may never have happened.
 */
static StandbyKept
standby_kept(const char *dir)
{
	char	   *path = standby_kept_marker_path(dir);
	struct stat st;
	StandbyKept result;

	if (stat(path, &st) == 0)
		result = STANDBY_KEPT_YES;
	else if (errno == ENOENT)
		result = STANDBY_KEPT_NO;
	else
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not check for \"%s\": %m",
						path),
				 errdetail("That file, if it is there, marks the standby in \"%s\" as holding changes this server does not have. Until it can be checked, the standby is neither started, rebuilt nor deleted; one already running goes on being watched.",
						   dir),
				 errhint("Check that the server can read the directory holding \"%s\".",
						 path)));
		result = STANDBY_KEPT_UNKNOWN;
	}
	pfree(path);
	return result;
}

/*
 * unmark_standby_kept
 *		Remove the marker of keep_standby_ahead(), if there is one, once the
 *		standby it marks is gone.  Reports a WARNING and returns false if that
 *		cannot be done.
 */
static bool
unmark_standby_kept(const char *dir)
{
	char	   *path = standby_kept_marker_path(dir);
	struct stat st;
	bool		ok = true;

	if (stat(path, &st) == 0)
		ok = (durable_unlink(path, WARNING) == 0);
	pfree(path);
	return ok;
}

/*
 * read_control_file
 *		Read dir's pg_control into *control.  Reports a WARNING and returns
 *		false if that cannot be done.
 *
 * get_controlfile() would do, but raises an ERROR on any problem, which
 * would cost us the worker rather than one tick.  Like its frontend flavor,
 * retry on a bad CRC: the standby may be rewriting the file as we read it.
 */
static bool
read_control_file(const char *dir, ControlFileData *control)
{
	char		path[MAXPGPATH];
	pg_crc32c	crc;

	snprintf(path, sizeof(path), "%s/%s", dir, XLOG_CONTROL_FILE);

	for (int attempt = 0; attempt < 10; attempt++)
	{
		int			fd;
		ssize_t		nread;

		fd = open(path, O_RDONLY | PG_BINARY, 0);
		if (fd < 0)
		{
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("dbblue create standby: could not open \"%s\": %m",
							path)));
			return false;
		}
		nread = read(fd, control, sizeof(*control));
		close(fd);
		if (nread != sizeof(*control))
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: could not read \"%s\"",
							path)));
			return false;
		}

		INIT_CRC32C(crc);
		COMP_CRC32C(crc, control, offsetof(ControlFileData, crc));
		FIN_CRC32C(crc);
		if (EQ_CRC32C(crc, control->crc))
			return true;

		pg_usleep(10000L);
	}

	ereport(WARNING,
			(errmsg("dbblue create standby: \"%s\" has an invalid checksum",
					path)));
	return false;
}

/*
 * read_system_identifier
 *		Read the system identifier from dir's pg_control.  Reports a WARNING
 *		and returns false if that cannot be done.
 */
static bool
read_system_identifier(const char *dir, uint64 *sysid)
{
	ControlFileData control;

	if (!read_control_file(dir, &control))
		return false;
	*sysid = control.system_identifier;
	return true;
}

/*
 * conninfo_value
 *		The value keyword has in the libpq connection string conninfo,
 *		palloc'd, or NULL if it is not set there.
 *
 * Values are unquoted and unescaped as libpq does, and, as there, the last
 * setting of a keyword wins.
 */
static char *
conninfo_value(const char *conninfo, const char *keyword)
{
	const char *p = conninfo;
	char	   *result = NULL;

	for (;;)
	{
		const char *key;
		size_t		keylen;
		StringInfoData val;

		while (isspace((unsigned char) *p))
			p++;
		if (*p == '\0')
			break;

		key = p;
		while (*p && *p != '=' && !isspace((unsigned char) *p))
			p++;
		keylen = p - key;
		while (isspace((unsigned char) *p))
			p++;
		/* not a connection string libpq would accept */
		if (*p != '=')
			break;
		p++;
		while (isspace((unsigned char) *p))
			p++;

		initStringInfo(&val);
		if (*p == '\'')
		{
			for (p++; *p && *p != '\''; p++)
			{
				if (*p == '\\' && p[1] != '\0')
					p++;
				appendStringInfoChar(&val, *p);
			}
			if (*p == '\'')
				p++;
		}
		else
		{
			for (; *p && !isspace((unsigned char) *p); p++)
			{
				if (*p == '\\' && p[1] != '\0')
					p++;
				appendStringInfoChar(&val, *p);
			}
		}

		if (keylen == strlen(keyword) && strncmp(key, keyword, keylen) == 0)
		{
			if (result)
				pfree(result);
			result = val.data;
		}
		else
			pfree(val.data);
	}

	return result;
}

/*
 * conf_file_value
 *		The value the configuration file at path, with the files it includes,
 *		gives name, the last one if it gives several, palloc'd, or NULL if it
 *		does not set it or cannot be read.
 *
 * The parser does not free all it allocates -- for each include_dir, the
 * list of the files found there, as every postgresql.conf of Debian's has
 * one -- and PostgreSQL only ever runs it in a context it then deletes; see
 * ProcessConfigFile().  So does this: run in our own long-lived one, as it
 * is on every start of the standby for every cluster on this host, and on
 * every tick for the standby's own postgresql.auto.conf, it would leak for
 * as long as we run.
 */
static char *
conf_file_value(const char *path, const char *name)
{
	MemoryContext parse_cxt;
	MemoryContext caller_cxt;
	FILE	   *fp;
	ConfigVariable *head = NULL;
	ConfigVariable *tail = NULL;
	const char *found = NULL;
	char	   *result;

	fp = AllocateFile(path, "r");
	if (fp == NULL)
		return NULL;

	parse_cxt = AllocSetContextCreate(CurrentMemoryContext,
									  "dbblue create standby config file",
									  ALLOCSET_SMALL_SIZES);
	caller_cxt = MemoryContextSwitchTo(parse_cxt);

	/* a file its server cannot parse either is for that server to report */
	if (ParseConfigFp(fp, path, CONF_FILE_START_DEPTH, DEBUG1, &head, &tail))
	{
		for (ConfigVariable *item = head; item != NULL; item = item->next)
		{
			if (item->name == NULL || item->ignore ||
				pg_strcasecmp(item->name, name) != 0)
				continue;
			found = item->value;
		}
	}

	/* the value is copied out before all the parser left is freed */
	MemoryContextSwitchTo(caller_cxt);
	result = found ? pstrdup(found) : NULL;
	MemoryContextDelete(parse_cxt);

	FreeFile(fp);
	return result;
}

/*
 * standby_conf_value
 *		The value the postgresql.auto.conf of the standby in dir gives name,
 *		the last one if it gives several, palloc'd, or NULL if that file does
 *		not set it or cannot be read.
 */
static char *
standby_conf_value(const char *dir, const char *name)
{
	char		path[MAXPGPATH];

	snprintf(path, sizeof(path), "%s/%s", dir, PG_AUTOCONF_FILENAME);
	return conf_file_value(path, name);
}

/*
 * standby_primary_conninfo
 *		The primary_conninfo of the standby in dir, as its postgresql.auto.conf
 *		sets it, palloc'd, or NULL if that file does not set it or cannot be
 *		read.
 *
 * pg_basebackup -R writes it there, and the standby's postgresql.conf, which
 * is ours (see standby_server_opts()), does not set it.
 */
static char *
standby_primary_conninfo(const char *dir)
{
	return standby_conf_value(dir, "primary_conninfo");
}

/*
 * conf_port_number
 *		The port number a configuration file gives as value, which is pfree'd,
 *		or -1 if value is NULL or not a port number.
 */
static int
conf_port_number(char *value)
{
	int			port = -1;

	if (value != NULL)
	{
		char	   *end;
		long		v = strtol(value, &end, 10);

		if (end != value && *end == '\0' && v > 0 && v <= 65535)
			port = (int) v;
		pfree(value);
	}
	return port;
}

/*
 * standby_previous_port
 *		The port the standby in dir was last started on, as
 *		write_standby_settings() left it in its postgresql.auto.conf, or -1.
 */
static int
standby_previous_port(const char *dir)
{
	return conf_port_number(standby_conf_value(dir, "port"));
}

/*
 * standby_follows_us
 *		Does the standby in dir stream from us, as far as its primary_conninfo
 *		tells?  If not, and their_host and their_port are given, set them to
 *		where it streams from instead, palloc'd.
 *
 * A copy of us -- a restored backup, a pg_basebackup taken by hand, or our
 * data directory copied -- keeps our system identifier, and our
 * dbblue_create_standby and dbblue_standby_directory with it.  On this host,
 * an absolute directory, or a relative one beside a copy kept next to us,
 * then names our standby for it too, and it would take that standby for its
 * own: report its port, so that its read-only traffic would read our data,
 * and start it, on a port of its choosing, whenever it found it stopped.
 *
 * The port tells the two apart, as two servers cannot listen on the same one;
 * the Unix socket directory, too, unless the standby connects over TCP.
 * What is not set falls back on libpq's defaults, in our environment, which
 * is also the standby's as we start it.  A standby with no primary_conninfo,
 * or one listing several hosts, as we never build, is left the benefit of the
 * doubt.
 *
 * This also refuses our own standby once our port or socket directory has
 * changed: that standby cannot stream from us either.
 */
static bool
standby_follows_us(const char *dir, char **their_host, char **their_port)
{
	char	   *conninfo = standby_primary_conninfo(dir);
	char	   *host;
	char	   *port;
	bool		tcp;
	bool		follows;

	if (conninfo == NULL)
		return true;

	host = conninfo_value(conninfo, "host");
	if (host == NULL || host[0] == '\0')
	{
		if (host)
			pfree(host);
		host = conninfo_value(conninfo, "hostaddr");
	}
	if (host == NULL || host[0] == '\0')
	{
		const char *env = getenv("PGHOST");

		if (host)
			pfree(host);
		if (env != NULL && env[0] != '\0')
			host = pstrdup(env);
		else
			host = pstrdup(DEFAULT_PGSOCKET_DIR[0] != '\0' ?
						   DEFAULT_PGSOCKET_DIR : "localhost");
	}

	port = conninfo_value(conninfo, "port");
	if (port == NULL || port[0] == '\0')
	{
		const char *env = getenv("PGPORT");

		if (port)
			pfree(port);
		port = (env != NULL && env[0] != '\0') ? pstrdup(env) :
			psprintf("%d", DEF_PGPORT);
	}
	pfree(conninfo);

	if (strchr(host, ',') != NULL || strchr(port, ',') != NULL)
	{
		pfree(host);
		pfree(port);
		return true;
	}

	follows = (atoi(port) == PostPortNumber);
	tcp = !(is_absolute_path(host) || host[0] == '@');

	if (follows && tcp)
		follows = (ListenAddresses != NULL && ListenAddresses[0] != '\0');
	else if (follows)
	{
		char	   *rawstring;
		List	   *elemlist;
		ListCell   *lc;

		/*
		 * One of our socket directories, however written: /var/run/postgresql
		 * and /run/postgresql are one on Debian, and the standby keeps the
		 * spelling it was built with while ours may change.  An abstract
		 * socket, "@name", has no path to resolve, and same_directory()
		 * compares it as written.
		 */
		if (host[0] != '@')
			canonicalize_path(host);
		follows = false;
		if (Unix_socket_directories != NULL)
		{
			rawstring = pstrdup(Unix_socket_directories);
			if (SplitDirectoriesString(rawstring, ',', &elemlist))
			{
				foreach(lc, elemlist)
				{
					if (same_directory((const char *) lfirst(lc), host))
					{
						follows = true;
						break;
					}
				}
			}
			list_free_deep(elemlist);
			pfree(rawstring);
		}
	}

	if (!follows && their_host != NULL && their_port != NULL)
	{
		*their_host = host;
		*their_port = port;
	}
	else
	{
		pfree(host);
		pfree(port);
	}
	return follows;
}

/*
 * standby_identity
 *		Is the cluster in dir really a standby of ours?
 *
 * Its PG_VERSION only says it is some cluster.  It may also be a copy of us
 * that has since been promoted -- leaving us, most likely, the old primary
 * of that failover -- or a different cluster entirely, typically the
 * standby of an earlier cluster that lived in our data directory before
 * this one was initialized.  Or it may be a standby of another copy of us,
 * which shares our system identifier; see standby_follows_us().  None can
 * stream from us, and none is ours to start, report, or delete.
 *
 * Nor is a standby of ours that streams without our slot, or through another
 * one: somebody built it by hand, as every standby we build streams through
 * DBBLUE_STANDBY_SLOT, and may have set it up as we never would -- delayed
 * with recovery_min_apply_delay, say, to undo a mistake on us.  Taken for
 * ours, it would be deleted and built anew as soon as our slot was found
 * missing, which it always is.
 *
 * On STANDBY_FOREIGN, *their_sysid is set to the identifier found.
 */
static StandbyIdentity
standby_identity(const char *dir, uint64 *their_sysid)
{
	char		path[MAXPGPATH];
	struct stat st;
	char	   *slot;
	bool		our_slot;

	if (!read_system_identifier(dir, their_sysid))
		return STANDBY_UNREADABLE;
	if (*their_sysid != GetSystemIdentifier())
		return STANDBY_FOREIGN;

	snprintf(path, sizeof(path), "%s/%s", dir, STANDBY_SIGNAL_FILE);
	if (stat(path, &st) != 0)
		return STANDBY_PROMOTED;

	if (!standby_follows_us(dir, NULL, NULL))
		return STANDBY_OTHER_PRIMARY;

	slot = standby_conf_value(dir, "primary_slot_name");
	our_slot = (slot != NULL && strcmp(slot, DBBLUE_STANDBY_SLOT) == 0);
	if (slot)
		pfree(slot);
	if (!our_slot)
		return STANDBY_NOT_BUILT;

	return STANDBY_OURS;
}

/*
 * forget_standby_port
 *		Remove <DataDir>/dbblue_standby.port, so that tooling reading it does
 *		not keep sending read-only traffic to a server that is no longer our
 *		standby.
 */
static void
forget_standby_port(void)
{
	char		path[MAXPGPATH];

	snprintf(path, sizeof(path), "%s/dbblue_standby.port", DataDir);
	if (unlink(path) != 0 && errno != ENOENT)
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not remove \"%s\": %m",
						path)));
}

/*
 * primary_uses_wal_encryption
 *		True if this cluster has pg_tde WAL keys, i.e. its WAL on disk is
 *		encrypted and a base backup of it must be taken with -E.
 */
static bool
primary_uses_wal_encryption(void)
{
	char		path[MAXPGPATH];
	struct stat st;

	snprintf(path, sizeof(path), "%s/%s/%s",
			 DataDir, DBBLUE_TDE_DIR, DBBLUE_TDE_WAL_KEYS);
	return (stat(path, &st) == 0 && S_ISREG(st.st_mode));
}

/*
 * copy_tde_file
 *		Copy one small pg_tde file.  Reports a WARNING and returns false on
 *		failure instead of raising an ERROR, so a transient problem costs one
 *		failed tick rather than the worker itself.
 */
static bool
copy_tde_file(const char *from, const char *to)
{
	char		buf[8192];
	int			srcfd;
	int			dstfd;
	ssize_t		nread;
	bool		ok = true;

	srcfd = open(from, O_RDONLY | PG_BINARY, 0);
	if (srcfd < 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not open \"%s\": %m", from)));
		return false;
	}

	dstfd = open(to, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY, S_IRUSR | S_IWUSR);
	if (dstfd < 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not create \"%s\": %m", to)));
		close(srcfd);
		return false;
	}

	while ((nread = read(srcfd, buf, sizeof(buf))) > 0)
	{
		if (write(dstfd, buf, nread) != nread)
		{
			if (errno == 0)
				errno = ENOSPC;
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("dbblue create standby: could not write \"%s\": %m", to)));
			ok = false;
			break;
		}
	}
	if (nread < 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not read \"%s\": %m", from)));
		ok = false;
	}

	close(srcfd);
	if (close(dstfd) != 0 && ok)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not close \"%s\": %m", to)));
		ok = false;
	}
	return ok;
}

/*
 * seed_standby_tde_dir
 *		Prepare dir for "pg_basebackup -E".
 *
 * -E re-encrypts the WAL streamed during the copy with a fresh WAL key, and
 * wraps that key with the server principal key.  It finds the server key
 * through <dir>/pg_tde before the backup starts, so the two files it reads
 * there must already be in place: wal_keys (whose header records the server
 * key) and 1664_providers (which says where the keyring is).  Every other
 * pg_tde file arrives with the backup itself and overwrites whatever is
 * seeded here, and pg_basebackup skips the server's wal_keys under -E and
 * writes its own, so it does not matter if a key file changes while we copy.
 *
 * A pg_tde directory left behind by an earlier failed attempt is replaced,
 * though dir is empty by now: one in it was cleared as part of an
 * interrupted build, and a directory holding anything else is refused before
 * this is reached; see standby_dir_is_empty().  Should one be there all the
 * same, only a real directory is removed, never what a symbolic link named
 * pg_tde leads to.
 */
static bool
seed_standby_tde_dir(const char *dir)
{
	char		dirbuf[MAXPGPATH];
	char		tdedir[MAXPGPATH];
	char		from[MAXPGPATH];
	char		to[MAXPGPATH];
	struct stat st;
	static const char *const files[] = {
		DBBLUE_TDE_WAL_KEYS,
		DBBLUE_TDE_GLOBAL_PROVIDERS,
	};

	/* pg_mkdir_p scribbles on its argument */
	strlcpy(dirbuf, dir, sizeof(dirbuf));
	if (pg_mkdir_p(dirbuf, S_IRWXU) != 0 && errno != EEXIST)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not create directory \"%s\": %m",
						dir)));
		return false;
	}
	/* pg_basebackup refuses a target directory with group/other access */
	if (chmod(dir, S_IRWXU) != 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not set permissions on \"%s\": %m",
						dir)));
		return false;
	}

	snprintf(tdedir, sizeof(tdedir), "%s/%s", dir, DBBLUE_TDE_DIR);
	/* lstat, as rmtree() would empty whatever a link leads to */
	if (lstat(tdedir, &st) == 0)
	{
		if (!S_ISDIR(st.st_mode))
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: \"%s\" is not a directory, and is left alone",
							tdedir),
					 errhint("Remove it, or point dbblue_standby_directory to an empty directory.")));
			return false;
		}
		if (!rmtree(tdedir, true))
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: could not remove stale \"%s\"",
							tdedir)));
			return false;
		}
	}
	if (mkdir(tdedir, S_IRWXU) != 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not create directory \"%s\": %m",
						tdedir)));
		return false;
	}

	for (int i = 0; i < lengthof(files); i++)
	{
		snprintf(from, sizeof(from), "%s/%s/%s", DataDir, DBBLUE_TDE_DIR, files[i]);
		snprintf(to, sizeof(to), "%s/%s", tdedir, files[i]);
		if (!copy_tde_file(from, to))
			return false;
	}

	return true;
}

/*
 * What dir/postmaster.pid tells of the process it names; see
 * standby_pid_state().
 */
typedef enum StandbyPidState
{
	STANDBY_PID_NONE,			/* no postmaster.pid */
	STANDBY_PID_RUNNING,		/* a live process working in dir */
	STANDBY_PID_GONE,			/* its process is gone */
	STANDBY_PID_OTHER,			/* its PID is now another process's */
	STANDBY_PID_UNKNOWN,		/* cannot tell */
} StandbyPidState;

/*
 * standby_pid_state
 *		What is the process dir/postmaster.pid names?
 *
 * Only RUNNING is the standby, and only GONE and OTHER are sure it is not:
 * an error reading the file, signalling the process, or looking at its
 * working directory tells nothing either way, and gives UNKNOWN.
 */
static StandbyPidState
standby_pid_state(const char *dir)
{
	char		path[MAXPGPATH];
	FILE	   *fp;
	long		pid = 0;

	snprintf(path, sizeof(path), "%s/postmaster.pid", dir);
	fp = fopen(path, "r");
	if (fp == NULL)
		return (errno == ENOENT) ? STANDBY_PID_NONE : STANDBY_PID_UNKNOWN;
	if (fscanf(fp, "%ld", &pid) != 1)
		pid = 0;
	fclose(fp);

	/*
	 * A standalone backend writes its PID negated (see
	 * CreateLockFile()), and is alive all the same: taken for gone, its
	 * postmaster.pid would be removed under it and a postmaster started
	 * on its directory.  As in socket_port_in_use().
	 */
	if (pid < 0)
		pid = -pid;

	/* a file a crash cut short names no process */
	if (pid <= 1)
		return STANDBY_PID_GONE;
	if (kill((pid_t) pid, 0) != 0)
	{
		if (errno == ESRCH)
			return STANDBY_PID_GONE;
		/* another user's process cannot be our standby */
		if (errno == EPERM)
			return STANDBY_PID_OTHER;
		return STANDBY_PID_UNKNOWN;
	}

#ifdef __linux__
	{
		char		proc[64];
		char		cwd[MAXPGPATH];
		char	   *real;
		ssize_t		len;
		bool		same;

		snprintf(proc, sizeof(proc), "/proc/%ld/cwd", pid);
		len = readlink(proc, cwd, sizeof(cwd) - 1);
		if (len < 0)
			return (errno == ENOENT || errno == ESRCH) ?
				STANDBY_PID_GONE : STANDBY_PID_UNKNOWN;
		cwd[len] = '\0';

		/* /proc shows the path with symbolic links resolved */
		real = realpath(dir, NULL);
		if (real == NULL)
			return STANDBY_PID_UNKNOWN;
		same = (strcmp(cwd, real) == 0);
		free(real);
		if (!same)
			return STANDBY_PID_OTHER;
	}
#endif

	return STANDBY_PID_RUNNING;
}

/*
 * standby_is_running
 *		True if dir/postmaster.pid names a live process running in dir.
 *
 * A standby that died hard -- power loss, SIGKILL, the OOM killer -- leaves
 * its postmaster.pid behind, and after a reboot its PID may belong to another
 * process of ours: the primary itself, one of its backends, or another
 * cluster's postmaster.  A live PID alone would then pass for the standby,
 * which would never be restarted, and stop_standby() would have pg_ctl send
 * its shutdown signal to that process.  So on Linux the process must also be
 * working in dir, as a postmaster is in its data directory from before it
 * writes postmaster.pid.  Elsewhere a live PID is all we check, as pg_ctl
 * status does.
 */
static bool
standby_is_running(const char *dir)
{
	return standby_pid_state(dir) == STANDBY_PID_RUNNING;
}

/*
 * first_socket_directory
 *		Our first Unix socket directory, palloc'd, or NULL if we have none.
 *		The standby is given the same ones; see write_standby_settings().
 */
static char *
first_socket_directory(void)
{
	char	   *dir = NULL;
	char	   *rawstring;
	List	   *elemlist;

	if (Unix_socket_directories == NULL || Unix_socket_directories[0] == '\0')
		return NULL;

	rawstring = pstrdup(Unix_socket_directories);
	if (SplitDirectoriesString(rawstring, ',', &elemlist) && elemlist != NIL)
		dir = pstrdup((char *) linitial(elemlist));
	list_free_deep(elemlist);
	pfree(rawstring);
	return dir;
}

/*
 * socket_port_in_use
 *		Does a live server hold the Unix socket for port in one of our socket
 *		directories, which the standby is given too?
 *
 * A server uses its port number twice: for TCP, and to name its socket,
 * "<dir>/.s.PGSQL.<port>", guarded by a ".lock" file beside it.  One that
 * listens on the socket alone, or on addresses other than the loopback one,
 * leaves the port free to bind on 127.0.0.1 but holds the lock, and a
 * standby started on that port fails with "lock file ... already exists" --
 * on every retry, as the TCP probe alone keeps choosing the same port.  As
 * PostgreSQL itself does, a lock whose process is gone counts as stale, and
 * the port as free.
 *
 * So does one of ours whose PID now belongs to another user's process, as
 * CreateLockFile() has it: the server that wrote it ran as us, and the
 * system has given its PID to something else since.  Counted as in use, it
 * moved the standby off a port it would have started on, the stale lock
 * being removed by the standby itself -- and off the port odoo.conf names,
 * for good.  We only read the file, though, and may read another user's
 * too, where its mode lets our group: a lock of theirs whose process is
 * theirs is their live server's.  Which of the two, the file's owner tells.
 * Any other answer from kill() tells nothing, and counts as in use.
 */
static bool
socket_port_in_use(int port)
{
	char	   *rawstring;
	List	   *elemlist;
	ListCell   *lc;
	bool		in_use = false;

	if (Unix_socket_directories == NULL || Unix_socket_directories[0] == '\0')
		return false;

	rawstring = pstrdup(Unix_socket_directories);
	if (SplitDirectoriesString(rawstring, ',', &elemlist))
	{
		foreach(lc, elemlist)
		{
			const char *dir = (const char *) lfirst(lc);
			char		path[MAXPGPATH];
			FILE	   *fp;
			long		pid = 0;
			struct stat st;
			bool		ours;

			/* an abstract socket (Linux "@name") has no lock file */
			if (dir[0] == '@')
				continue;

			snprintf(path, sizeof(path), "%s/.s.PGSQL.%d.lock", dir, port);
			fp = fopen(path, "r");
			if (fp == NULL)
				continue;
			if (fscanf(fp, "%ld", &pid) != 1)
				pid = 0;
			/* not known to be ours, it is taken for another user's */
			ours = (fstat(fileno(fp), &st) == 0 && st.st_uid == geteuid());
			fclose(fp);

			/* a standalone backend writes its PID negated */
			if (pid < 0)
				pid = -pid;
			/* a file a crash cut short names no process */
			if (pid <= 1)
				continue;

			if (kill((pid_t) pid, 0) == 0)
				in_use = true;
			else if (errno == EPERM)
				in_use = !ours;
			else if (errno != ESRCH)
				in_use = true;

			if (in_use)
				break;
		}
	}
	list_free_deep(elemlist);
	pfree(rawstring);
	return in_use;
}

/*
 * listen_port_taken
 *		Does something already listen on port at one of the addresses in our
 *		listen_addresses, which the standby is given too?  If so, set *where
 *		to that entry, palloc'd.
 *
 * The loopback probe in port_is_free() sees only 127.0.0.1.  With
 * listen_addresses naming another address, a daemon holding the port there
 * goes unseen, and the standby fails to start on it: "could not create any
 * TCP/IP sockets".  As that port is then the one it was last given, the next
 * tick would prefer it again, and so on for good.  So the addresses are
 * resolved and bound as the postmaster does (see ListenServerPort()),
 * with SO_REUSEADDR, and IPV6_V6ONLY for IPv6.  Only a port in use counts:
 * an address that is not on this host, or a name that does not resolve, is
 * no reason to move to another port, as the standby would fail on any.
 */
static bool
listen_port_taken(int port, char **where)
{
	char	   *rawstring;
	List	   *elemlist;
	ListCell   *lc;
	char		service[16];
	bool		taken = false;

	if (ListenAddresses == NULL || ListenAddresses[0] == '\0')
		return false;

	snprintf(service, sizeof(service), "%d", port);
	rawstring = pstrdup(ListenAddresses);
	if (!SplitGUCList(rawstring, ',', &elemlist))
	{
		pfree(rawstring);
		return false;
	}

	foreach(lc, elemlist)
	{
		char	   *host = (char *) lfirst(lc);
		struct addrinfo hints;
		struct addrinfo *addrs = NULL;

		memset(&hints, 0, sizeof(hints));
		hints.ai_family = AF_UNSPEC;
		hints.ai_flags = AI_PASSIVE;
		hints.ai_socktype = SOCK_STREAM;

		if (pg_getaddrinfo_all(strcmp(host, "*") == 0 ? NULL : host,
							   service, &hints, &addrs) != 0 || addrs == NULL)
		{
			if (addrs)
				pg_freeaddrinfo_all(hints.ai_family, addrs);
			continue;
		}

		for (struct addrinfo *ai = addrs; ai != NULL && !taken; ai = ai->ai_next)
		{
			int			sock;
			int			one = 1;

			if (ai->ai_family != AF_INET && ai->ai_family != AF_INET6)
				continue;
			sock = socket(ai->ai_family, SOCK_STREAM, 0);
			if (sock < 0)
				continue;
			(void) setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, (char *) &one,
							  sizeof(one));
#ifdef IPV6_V6ONLY
			if (ai->ai_family == AF_INET6)
				(void) setsockopt(sock, IPPROTO_IPV6, IPV6_V6ONLY,
								  (char *) &one, sizeof(one));
#endif
			if (bind(sock, ai->ai_addr, ai->ai_addrlen) != 0 &&
				errno == EADDRINUSE)
				taken = true;
			close(sock);
		}
		pg_freeaddrinfo_all(hints.ai_family, addrs);

		if (taken)
		{
			*where = pstrdup(host);
			break;
		}
	}

	list_free(elemlist);
	pfree(rawstring);
	return taken;
}

/*
 * port_is_free
 *		Is port free both over TCP on the loopback interface and at each of
 *		our listen_addresses, and for the Unix socket in each of our socket
 *		directories?
 *
 * The probe sets SO_REUSEADDR, as the postmaster does on its own sockets.
 * Without it, the connections a standby closed as it stopped hold its port
 * in TIME_WAIT for a minute, the port looks taken although the standby could
 * bind it, and a standby restarted within that minute -- by the next tick,
 * that is -- moves to another port, where Odoo's db_replica_port no longer
 * finds it.  A port that something listens on is refused all the same.
 */
static bool
port_is_free(int port)
{
	int			sock;
	int			one = 1;
	struct sockaddr_in addr;
	bool		free_port;

	sock = socket(AF_INET, SOCK_STREAM, 0);
	if (sock < 0)
	{
		ereport(DEBUG2,
				(errmsg("dbblue create standby: socket creation failed for port %d: %m",
						port)));
		return false;
	}
	(void) setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, (char *) &one,
					  sizeof(one));

	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	addr.sin_port = htons((uint16) port);

	free_port = (bind(sock, (struct sockaddr *) &addr, sizeof(addr)) == 0);
	close(sock);

	if (free_port)
	{
		char	   *where = NULL;

		if (listen_port_taken(port, &where))
		{
			ereport(LOG,
					(errmsg("dbblue create standby: port %d is free on 127.0.0.1, but taken at listen address \"%s\"; trying another port",
							port, where)));
			pfree(where);
			free_port = false;
		}
	}

	if (free_port && socket_port_in_use(port))
	{
		ereport(LOG,
				(errmsg("dbblue create standby: port %d is free over TCP, but another server holds its Unix socket; trying another port",
						port)));
		free_port = false;
	}

	return free_port;
}

/*
 * claim_configured_port
 *		Mark in claimed[] the port another cluster is configured to listen on,
 *		if find_free_port() could choose it: the port its autoconf sets, or
 *		else its conf, or the default port if a file is readable but sets
 *		none.  Either path may be NULL.
 */
static void
claim_configured_port(const char *conf, const char *autoconf, bool *claimed)
{
	int			port = -1;
	bool		readable = false;

	if (autoconf != NULL && access(autoconf, R_OK) == 0)
	{
		readable = true;
		port = conf_port_number(conf_file_value(autoconf, "port"));
	}
	if (port < 0 && conf != NULL && access(conf, R_OK) == 0)
	{
		readable = true;
		port = conf_port_number(conf_file_value(conf, "port"));
	}
	if (!readable)
		return;
	if (port < 0)
		port = DEF_PGPORT;

	if (port > PostPortNumber &&
		port <= PostPortNumber + DBBLUE_STANDBY_PORT_ATTEMPTS)
	{
		if (!claimed[port - PostPortNumber - 1])
			ereport(DEBUG1,
					(errmsg("dbblue create standby: port %d is configured for the cluster at \"%s\"; not using it",
							port, conf != NULL ? conf : autoconf)));
		claimed[port - PostPortNumber - 1] = true;
	}
}

/*
 * sibling_is_our_standby
 *		Is the cluster in dir, beside our data directory, a standby of ours?
 *
 * standby_identity() tells, but warns of a pg_control it cannot read, as
 * that of another major version: look first at what is cheap and silent.
 */
static bool
sibling_is_our_standby(const char *dir)
{
	char		path[MAXPGPATH];
	char		version[32] = "";
	FILE	   *fp;
	char	   *slot;
	bool		our_slot;
	uint64		sysid;

	snprintf(path, sizeof(path), "%s/PG_VERSION", dir);
	fp = AllocateFile(path, "r");
	if (fp == NULL)
		return false;
	if (fgets(version, sizeof(version), fp) == NULL)
		version[0] = '\0';
	FreeFile(fp);
	version[strcspn(version, "\r\n")] = '\0';
	if (strcmp(version, PG_MAJORVERSION) != 0)
		return false;

	slot = standby_conf_value(dir, "primary_slot_name");
	our_slot = (slot != NULL && strcmp(slot, DBBLUE_STANDBY_SLOT) == 0);
	if (slot)
		pfree(slot);
	if (!our_slot)
		return false;

	return standby_identity(dir, &sysid) == STANDBY_OURS;
}

/*
 * collect_configured_ports
 *		Mark in claimed[], one entry for each port find_free_port() probes,
 *		the ports other clusters on this host are configured for.
 *
 * A cluster that is stopped holds neither its TCP port nor its Unix socket,
 * and port_is_free() alone hands its port to the standby, which then keeps
 * it from starting.  Nor do Debian's pg_createcluster and pg_upgradecluster
 * look at live sockets: they give a new cluster the first port no
 * configuration under /etc/postgresql sets, which may be the standby's.
 * Look at both places such clusters are found:
 *
 *	- Debian's <DBBLUE_DEBIAN_CONF_DIR>/<version>/<cluster>/postgresql.conf,
 *	  the include_dir conf.d beside it included;
 *	- the data directories beside ours, by their postgresql.conf and
 *	  postgresql.auto.conf, which is where the standby itself is kept by
 *	  default, and where copies of us usually live.  A standby of ours is
 *	  passed over: its port is the standby's own, or one we are free to give
 *	  the standby now.
 *
 * Clusters kept elsewhere are seen only while they run, by port_is_free().
 */
static void
collect_configured_ports(bool *claimed)
{
	const char *root = DBBLUE_DEBIAN_CONF_DIR;
	char	   *parent;
	DIR		   *vdir;
	DIR		   *pdir;
	struct dirent *ve;
	struct dirent *pe;
	char		path[MAXPGPATH];

	memset(claimed, 0, sizeof(bool) * DBBLUE_STANDBY_PORT_ATTEMPTS);

	vdir = AllocateDir(root);
	while ((ve = ReadDirExtended(vdir, root, DEBUG1)) != NULL)
	{
		char		verdir[MAXPGPATH];
		DIR		   *cdir;
		struct dirent *ce;

		if (ve->d_name[0] == '.')
			continue;
		snprintf(verdir, sizeof(verdir), "%s/%s", root, ve->d_name);
		cdir = AllocateDir(verdir);
		while ((ce = ReadDirExtended(cdir, verdir, DEBUG1)) != NULL)
		{
			if (ce->d_name[0] == '.')
				continue;
			snprintf(path, sizeof(path), "%s/%s/postgresql.conf",
					 verdir, ce->d_name);
			claim_configured_port(path, NULL, claimed);
		}
		if (cdir)
			FreeDir(cdir);
	}
	if (vdir)
		FreeDir(vdir);

	parent = pstrdup(DataDir);
	get_parent_directory(parent);
	pdir = AllocateDir(parent);
	while ((pe = ReadDirExtended(pdir, parent, DEBUG1)) != NULL)
	{
		char		sib[MAXPGPATH];
		char		autoconf[MAXPGPATH];
		struct stat st;

		if (pe->d_name[0] == '.')
			continue;
		snprintf(sib, sizeof(sib), "%s/%s", parent, pe->d_name);
		if (strcmp(sib, DataDir) == 0)
			continue;
		snprintf(path, sizeof(path), "%s/PG_VERSION", sib);
		if (stat(path, &st) != 0 || !S_ISREG(st.st_mode))
			continue;
		if (sibling_is_our_standby(sib))
			continue;

		snprintf(path, sizeof(path), "%s/postgresql.conf", sib);
		snprintf(autoconf, sizeof(autoconf), "%s/%s",
				 sib, PG_AUTOCONF_FILENAME);
		claim_configured_port(path, autoconf, claimed);
	}
	if (pdir)
		FreeDir(pdir);
	pfree(parent);
}

/*
 * find_free_port
 *		Return preferred if it is one of ours to use and free, or else the
 *		first free port starting just above the primary's own, or -1.  A port
 *		another cluster is configured for is never one of ours, even while
 *		that cluster is stopped; see collect_configured_ports() and
 *		port_is_free().
 */
static int
find_free_port(int preferred)
{
	int			port;
	bool		claimed[DBBLUE_STANDBY_PORT_ATTEMPTS];

	collect_configured_ports(claimed);

	if (preferred > PostPortNumber &&
		preferred <= PostPortNumber + DBBLUE_STANDBY_PORT_ATTEMPTS &&
		preferred <= 65535 &&
		!claimed[preferred - PostPortNumber - 1] &&
		port_is_free(preferred))
		return preferred;

	for (port = PostPortNumber + 1;
		 port <= PostPortNumber + DBBLUE_STANDBY_PORT_ATTEMPTS;
		 port++)
	{
		/*
		 * Validate port is within valid TCP port range (1-65535).
		 * Prevents integer overflow when casting to uint16.
		 */
		if (port > 65535)
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: port %d exceeds maximum port 65535; cannot search further",
							port)));
			return -1;
		}

		if (port != preferred && !claimed[port - PostPortNumber - 1] &&
			port_is_free(port))
			return port;
	}

	return -1;
}

/*
 * conf_line_sets
 *		Does this postgresql.auto.conf line assign the named parameter?
 */
static bool
conf_line_sets(const char *line, const char *name)
{
	size_t		len = strlen(name);

	while (*line == ' ' || *line == '\t')
		line++;
	if (pg_strncasecmp(line, name, len) != 0)
		return false;
	line += len;
	while (*line == ' ' || *line == '\t')
		line++;
	return *line == '=';
}

/*
 * next_conf_line
 *		Return the start of the line after the one at line, or the end of the
 *		string if line is the last one.
 */
static const char *
next_conf_line(const char *line)
{
	const char *nl = strchr(line, '\n');

	return nl ? nl + 1 : line + strlen(line);
}

/*
 * append_conf_string
 *		Append "name = 'value'" to a postgresql.auto.conf being written,
 *		quoting value as the configuration file parser expects.
 *
 * Both ' and \ are doubled, as ALTER SYSTEM does: the parser reads
 * backslash escapes inside a quoted value, so a lone \ would reach the
 * standby altered, or swallow the character after it.
 */
static void
append_conf_string(StringInfo buf, const char *name, const char *value)
{
	appendStringInfo(buf, "%s = '", name);
	for (const char *s = value; *s; s++)
	{
		if (*s == '\'' || *s == '\\')
			appendStringInfoChar(buf, *s);
		appendStringInfoChar(buf, *s);
	}
	appendStringInfoString(buf, "'\n");
}

/*
 * standby_log_filename
 *		The log_filename the standby is given, palloc'd; see
 *		write_standby_settings().
 */
static char *
standby_log_filename(void)
{
	const char *name = Log_filename ? Log_filename : "";
	const char *base;

	if (Log_directory == NULL || !is_absolute_path(Log_directory))
		return pstrdup(name);

	/* log_filename may name a subdirectory; prefix the file itself */
	base = last_dir_separator(name);
	base = base ? base + 1 : name;
	return psprintf("%.*sstandby-%s", (int) (base - name), name, base);
}

/*
 * standby_memory_kb
 *		The standby's value, in kB, of a memory setting that is primary_kb for
 *		us: half of ours, but not below stock_kb, PostgreSQL's default, unless
 *		ours is lower still; see write_standby_settings().
 */
static int64
standby_memory_kb(int64 primary_kb, int64 stock_kb)
{
	return Max(primary_kb / 2, Min(primary_kb, stock_kb));
}

/*
 * The settings a hot standby must have at least as high as the primary whose
 * WAL it replays.  Lower, it pauses replay at the first WAL that records the
 * primary's values, and once restarted refuses to start at all; see
 * CheckRequiredParameterValues().  standby_limit_values() fills an array in
 * this order.
 */
static const char *const standby_limit_names[] = {
	"max_connections",
	"max_worker_processes",
	"max_wal_senders",
	"max_prepared_transactions",
	"max_locks_per_transaction",
};

#define NUM_STANDBY_LIMITS	lengthof(standby_limit_names)

/*
 * conf_line_sets_limit
 *		Does this postgresql.auto.conf line assign one of standby_limit_names?
 */
static bool
conf_line_sets_limit(const char *line)
{
	for (int i = 0; i < NUM_STANDBY_LIMITS; i++)
	{
		if (conf_line_sets(line, standby_limit_names[i]))
			return true;
	}
	return false;
}

/*
 * standby_limit_values
 *		Fill values, in the order of standby_limit_names, with what the
 *		standby in dir must run with.
 *
 * That is the larger of our own live value, which is what we record in WAL
 * for it to replay, and the value its pg_control holds, which is ours as of
 * the WAL it has replayed so far.  Ours alone would do but after we have
 * lowered a setting: the standby may still have WAL from before to replay,
 * and must start with what we had then.  If its pg_control cannot be read,
 * ours are used, after a WARNING.
 */
static void
standby_limit_values(const char *dir, int *values)
{
	ControlFileData control;

	values[0] = MaxConnections;
	values[1] = max_worker_processes;
	values[2] = max_wal_senders;
	values[3] = max_prepared_xacts;
	values[4] = max_locks_per_xact;

	if (read_control_file(dir, &control))
	{
		values[0] = Max(values[0], control.MaxConnections);
		values[1] = Max(values[1], control.max_worker_processes);
		values[2] = Max(values[2], control.max_wal_senders);
		values[3] = Max(values[3], control.max_prepared_xacts);
		values[4] = Max(values[4], control.max_locks_per_xact);
	}
}

/*
 * standby_limit_setting
 *		The value the postgresql.auto.conf of the standby in dir gives the
 *		setting name, or -1 if it gives none, or none that is a number.
 */
static long
standby_limit_setting(const char *dir, const char *name)
{
	char	   *value = standby_conf_value(dir, name);
	long		result = -1;

	if (value != NULL)
	{
		char	   *end;
		long		v = strtol(value, &end, 10);

		if (end != value && *end == '\0' && v >= 0)
			result = v;
		pfree(value);
	}
	return result;
}

/*
 * standby_limits_behind
 *		Does the running standby in dir run with less than it needs of one of
 *		standby_limit_names?  If so, say so: run_standby_tick() then restarts
 *		it, and write_standby_settings() gives it what it needs.
 *
 * A standby is normally started after us, as stop_standby_at_shutdown()
 * stops it along with us, and so gets our values as they are now.  But one
 * that kept running -- through a crash or an immediate shutdown of ours, a
 * crash of this worker, or the upgrade that brought this check -- still has
 * those it was started with.  If we have since come back with higher ones,
 * it pauses replay at the first WAL we write, and serves ever staler reads
 * with no error; restarted later for any reason, it refuses to start at all.
 *
 * What it runs with is what write_standby_settings() put in its
 * postgresql.auto.conf before it started.  A standby started before this
 * worker set these there has none of them, and what it runs with cannot be
 * told; it is restarted once, to take them over.
 */
static bool
standby_limits_behind(const char *dir)
{
	int			needed[NUM_STANDBY_LIMITS];

	standby_limit_values(dir, needed);

	for (int i = 0; i < NUM_STANDBY_LIMITS; i++)
	{
		long		running = standby_limit_setting(dir, standby_limit_names[i]);

		if (running < 0)
		{
			ereport(LOG,
					(errmsg("dbblue create standby: restarting the standby in \"%s\" to set its %s, which must be at least %d",
							dir, standby_limit_names[i], needed[i]),
					 errdetail("A hot standby must have this setting at least as high as the primary whose WAL it replays.")));
			return true;
		}
		if (running < needed[i])
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: restarting the standby in \"%s\", which runs with %s = %ld but needs %d",
							dir, standby_limit_names[i], running, needed[i]),
					 errdetail("This server now runs with a higher value. Until the standby has it too, it cannot replay this server's WAL.")));
			return true;
		}
	}
	return false;
}

/*
 * write_standby_settings
 *		Rewrite the standby's postgresql.auto.conf -- our own copy, which
 *		pg_basebackup -R then appended primary_conninfo and primary_slot_name
 *		to -- so that it runs as our standby rather than as a second us.
 *
 * port and unix_socket_directories are set for the standby.  The latter is
 * copied from the primary's live value: the primary may have got it from the
 * command line (pg_ctl -o "-k /tmp"), which pg_basebackup cannot copy, and
 * the compiled-in default directory is often not writable by the user the
 * cluster runs as.
 *
 * hot_standby_feedback is turned on.  Odoo sends its read-only cursors
 * (db_replica_host/db_replica_port) here, and reports over large tables can
 * run long; without feedback, VACUUM on the primary removes rows they still
 * see and they are cancelled with a recovery conflict.  The xmin it holds
 * back is kept in our slot, which max_slot_wal_keep_size eventually
 * invalidates if the standby dies, so a dead standby does not hold back
 * VACUUM for good.
 *
 * dbblue_create_standby is turned off.  The copied value is ours, on, and
 * the standby only ignores it while in recovery: promoted, it would at once
 * build a standby of its own, and that one another after its own promotion.
 * Whether a promoted standby should get a replica is for the operator to
 * decide, with ALTER SYSTEM.
 *
 * dbblue_backup_enabled is turned off, for the same reason.  The copied value
 * is ours, and so is dbblue_backup_directory: promoted while we still run --
 * say, to have a writable copy -- its backup launcher would start at once,
 * dumping into our backup folders, and with its copy of our backup history
 * it would prune, as its own, the dumps we made and keep making.  Whether a
 * promoted standby should take backups, and where, is for the operator to
 * decide, with ALTER SYSTEM.
 *
 * dbblue_standby_directory is reset.  The copied value, when set, names the
 * directory the standby was built in: its own data directory.  A parallel
 * worker restores it inside a transaction, where
 * check_dbblue_standby_directory() refuses exactly that, so every parallel
 * query on the standby would fail.  Reset, it names "<its DataDir>_standby",
 * a sibling, which is also what a promoted standby should build into.
 *
 * log_filename is ours, but with "standby-" before its last component when
 * our log_directory is an absolute path.  With the logging collector on, the
 * standby, sharing our postgresql.conf, then writes into the same directory
 * as we do, and the two would append to the same files, their lines mixed,
 * and with log_truncate_on_rotation each might empty the file the other is
 * writing.  A relative log_directory is inside each one's data directory,
 * and needs no telling apart.  It is set either way, to the value we use now,
 * so as not to keep one set for an earlier log_directory.
 *
 * shared_buffers, work_mem and effective_cache_size are half of ours, but
 * not below PostgreSQL's defaults unless ours are lower still.  Ours were
 * sized, by auto-tune or by hand, for one server on the whole machine, and
 * the standby got them with our postgresql.conf: the pair would ask for
 * twice that, on an auto-tuned host half of RAM in shared buffers alone
 * before any query's memory, and risk the OOM killer once Odoo's reports
 * run on both.  Half still lets those reports sort and hash in memory, and
 * unlike max_connections and the rest below, no memory setting has to be as
 * high as ours for a standby to start.  They follow ours as they are when
 * the standby starts; set on the standby with ALTER SYSTEM, they are
 * overwritten at its next start, as port is.  maintenance_work_mem is left
 * alone, as VACUUM and index builds do not run on a standby, and so is
 * huge_pages: an operator who set it to on, with vm.nr_hugepages sized for
 * us alone, has to make room for the standby too.  Promoted, the standby
 * keeps these halves until they are changed with ALTER SYSTEM.
 *
 * max_connections, max_worker_processes, max_wal_senders,
 * max_prepared_transactions and max_locks_per_transaction are set to what
 * standby_limit_values() works out, at least ours.  A hot standby with less
 * pauses replay at the first WAL of ours that records more, and refuses to
 * start at all once restarted.  Sharing our postgresql.conf does not keep them
 * in step: the copy of our postgresql.auto.conf the standby was built with
 * holds them as they were then, and overrides it, and an ALTER SYSTEM of ours
 * since never reaches the standby.  A value raised here is reported.
 *
 * hot_standby is set off if fenced, and on otherwise; see
 * standby_fence_changes().  Kept here, the fence lasts across restarts of the
 * standby, of ours, and of this worker, until it is lifted.  On is set too,
 * not left to our postgresql.conf: hot_standby does nothing on a primary, so
 * an off there goes unnoticed -- left from when we were a standby ourselves,
 * say -- and would have the standby refuse every connection while it is
 * reported as running, and stay so once the fence is lifted.
 *
 * cluster_name is set to DBBLUE_STANDBY_NAME.  Its walreceiver streams under
 * that name, rather than as "walreceiver" or under our own cluster_name,
 * which the standby otherwise shares with us through our postgresql.conf:
 * pg_stat_replication then tells it apart from any other standby, and so
 * do its processes in ps.  See warn_synchronous_standby() for why the name
 * matters.  It takes effect at the standby's next start.
 *
 * Only the last primary_conninfo and primary_slot_name are kept, which are
 * the ones -R just appended.  Any earlier ones came with the copy -- we were
 * a standby once ourselves, and promoted -- and point at our old primary.
 * They are harmless, since the last assignment wins, but would otherwise
 * pile up one more pair with every link of a chain of promotions.
 *
 * Everything else is kept.  The standby needs settings such as
 * pg_tde.wal_encrypt and default_table_access_method to stay encrypted.
 *
 * This runs before every start, not just after the build, and again when
 * the standby reloads along with us (see reload_standby()), so it drops
 * earlier assignments of what it sets instead of adding to them.
 */
static bool
write_standby_settings(const char *dir, int port, bool fenced)
{
	char		path[MAXPGPATH];
	char		tmppath[MAXPGPATH];
	StringInfoData old;
	StringInfoData buf;
	FILE	   *fp;
	char		chunk[1024];
	size_t		nread;
	const char *line;
	const char *last_conninfo = NULL;
	const char *last_slot_name = NULL;
	char	   *logname;
	int			limits[NUM_STANDBY_LIMITS];
	long		previous[NUM_STANDBY_LIMITS];

	snprintf(path, sizeof(path), "%s/postgresql.auto.conf", dir);
	snprintf(tmppath, sizeof(tmppath), "%s.tmp", path);

	standby_limit_values(dir, limits);
	for (int i = 0; i < NUM_STANDBY_LIMITS; i++)
		previous[i] = standby_limit_setting(dir, standby_limit_names[i]);

	initStringInfo(&old);
	initStringInfo(&buf);

	fp = fopen(path, "r");
	if (fp == NULL && errno != ENOENT)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not open \"%s\": %m",
						path)));
		pfree(old.data);
		pfree(buf.data);
		return false;
	}
	if (fp != NULL)
	{
		while ((nread = fread(chunk, 1, sizeof(chunk), fp)) > 0)
			appendBinaryStringInfo(&old, chunk, nread);
		if (ferror(fp))
		{
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("dbblue create standby: could not read \"%s\": %m",
							path)));
			fclose(fp);
			pfree(old.data);
			pfree(buf.data);
			return false;
		}
		fclose(fp);
	}

	for (line = old.data; *line; line = next_conf_line(line))
	{
		if (conf_line_sets(line, "primary_conninfo"))
			last_conninfo = line;
		else if (conf_line_sets(line, "primary_slot_name"))
			last_slot_name = line;
	}

	for (line = old.data; *line; line = next_conf_line(line))
	{
		bool		keep;

		if (conf_line_sets(line, "port") ||
			conf_line_sets(line, "unix_socket_directories") ||
			conf_line_sets(line, "hot_standby_feedback") ||
			conf_line_sets(line, "hot_standby") ||
			conf_line_sets(line, "cluster_name") ||
			conf_line_sets(line, "dbblue_create_standby") ||
			conf_line_sets(line, "dbblue_backup_enabled") ||
			conf_line_sets(line, "dbblue_standby_directory") ||
			conf_line_sets(line, "log_filename") ||
			conf_line_sets(line, "shared_buffers") ||
			conf_line_sets(line, "work_mem") ||
			conf_line_sets(line, "effective_cache_size") ||
			conf_line_sets_limit(line))
			keep = false;
		else if (conf_line_sets(line, "primary_conninfo"))
			keep = (line == last_conninfo);
		else if (conf_line_sets(line, "primary_slot_name"))
			keep = (line == last_slot_name);
		else
			keep = true;

		if (keep)
			appendBinaryStringInfo(&buf, line, next_conf_line(line) - line);
	}
	pfree(old.data);

	if (buf.len > 0 && buf.data[buf.len - 1] != '\n')
		appendStringInfoChar(&buf, '\n');

	appendStringInfo(&buf, "port = %d\n", port);
	append_conf_string(&buf, "unix_socket_directories",
					   Unix_socket_directories ? Unix_socket_directories : "");
	appendStringInfoString(&buf, "hot_standby_feedback = on\n");
	appendStringInfo(&buf, "hot_standby = %s\n", fenced ? "off" : "on");
	appendStringInfoString(&buf, "cluster_name = '" DBBLUE_STANDBY_NAME "'\n");
	appendStringInfoString(&buf, "dbblue_create_standby = off\n");
	appendStringInfoString(&buf, "dbblue_backup_enabled = off\n");
	appendStringInfoString(&buf, "dbblue_standby_directory = ''\n");

	logname = standby_log_filename();
	append_conf_string(&buf, "log_filename", logname);
	pfree(logname);

	appendStringInfo(&buf, "shared_buffers = " INT64_FORMAT "kB\n",
					 standby_memory_kb((int64) NBuffers * (BLCKSZ / 1024),
									   128 * 1024));
	appendStringInfo(&buf, "work_mem = " INT64_FORMAT "kB\n",
					 standby_memory_kb(work_mem, 4 * 1024));
	appendStringInfo(&buf, "effective_cache_size = " INT64_FORMAT "kB\n",
					 standby_memory_kb((int64) effective_cache_size * (BLCKSZ / 1024),
									   4 * 1024 * 1024));
	for (int i = 0; i < NUM_STANDBY_LIMITS; i++)
		appendStringInfo(&buf, "%s = %d\n", standby_limit_names[i], limits[i]);

	fp = fopen(tmppath, "w");
	if (fp == NULL)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not create \"%s\": %m",
						tmppath)));
		pfree(buf.data);
		return false;
	}
	if (fwrite(buf.data, 1, buf.len, fp) != (size_t) buf.len ||
		fclose(fp) != 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not write \"%s\": %m",
						tmppath)));
		unlink(tmppath);
		pfree(buf.data);
		return false;
	}
	pfree(buf.data);

	/*
	 * Durably: a rename alone may not survive a power loss, and leave the
	 * file empty or as it was -- the standby's postgresql.auto.conf without
	 * its primary_conninfo or its fence, say.  durable_rename() reports why
	 * it failed.
	 */
	if (durable_rename(tmppath, path, WARNING) != 0)
	{
		unlink(tmppath);
		return false;
	}

	for (int i = 0; i < NUM_STANDBY_LIMITS; i++)
	{
		if (previous[i] >= 0 && previous[i] < limits[i])
			ereport(LOG,
					(errmsg("dbblue create standby: raising the standby's %s from %ld to %d, to match this server",
							standby_limit_names[i], previous[i], limits[i])));
	}
	return true;
}

/*
 * write_data_dir_file
 *		Make <DataDir>/name hold contents.  Reports a WARNING and returns
 *		false on failure.
 *
 * Write a temporary file and rename it into place, so that a reader sees the
 * old contents or the new, never an empty file.  fopen(path, "w") would empty
 * it at once, and leave it empty if the write then failed.  syslogger.c
 * writes current_logfiles the same way.
 */
static bool
write_data_dir_file(const char *name, const char *contents)
{
	char		path[MAXPGPATH];
	char		tmppath[MAXPGPATH];
	FILE	   *fp;
	bool		ok;

	snprintf(path, sizeof(path), "%s/%s", DataDir, name);
	snprintf(tmppath, sizeof(tmppath), "%s.tmp", path);

	fp = fopen(tmppath, "w");
	if (fp == NULL)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not create \"%s\": %m",
						tmppath)));
		return false;
	}
	ok = (fputs(contents, fp) >= 0);
	if (fclose(fp) != 0)
		ok = false;
	if (!ok)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not write \"%s\": %m",
						tmppath)));
		unlink(tmppath);
		return false;
	}

	/*
	 * Durably: a rename alone may not survive a power loss, and leave the
	 * file empty or as it was -- the standby's postgresql.auto.conf without
	 * its primary_conninfo or its fence, say.  durable_rename() reports why
	 * it failed.
	 */
	if (durable_rename(tmppath, path, WARNING) != 0)
	{
		unlink(tmppath);
		return false;
	}
	return true;
}

/*
 * report_standby_port
 *		Announce the standby's port in the log and persist it to
 *		<DataDir>/dbblue_standby.port for external tooling.
 */
static void
report_standby_port(const char *dir, int port)
{
	char		contents[16];
	bool		tcp = (ListenAddresses != NULL && ListenAddresses[0] != '\0');
	char	   *socketdir = first_socket_directory();

	/*
	 * The standby takes the same port number over TCP and for its Unix
	 * socket, and the listen_addresses and socket directories of ours.  Name
	 * whichever of the two it has: Odoo's replica should be reached the way
	 * its db_host reaches us, as the standby shares our pg_hba.conf, and on
	 * Debian a TCP connection there asks for the password a socket one does
	 * not.
	 */
	if (tcp && socketdir)
		ereport(LOG,
				(errmsg("dbblue create standby: standby is running on port %d (data directory \"%s\")",
						port, dir),
				 errhint("For Odoo, set db_replica_port = %d, and db_replica_host the way db_host is set: localhost to connect over TCP, or \"%s\" over the Unix socket.",
						 port, socketdir)));
	else if (tcp)
		ereport(LOG,
				(errmsg("dbblue create standby: standby is running on port %d (data directory \"%s\")",
						port, dir),
				 errhint("For Odoo, set db_replica_host = localhost and db_replica_port = %d.",
						 port)));
	else if (socketdir)
		ereport(LOG,
				(errmsg("dbblue create standby: standby is running on port %d (data directory \"%s\")",
						port, dir),
				 errhint("For Odoo, set db_replica_host = \"%s\" and db_replica_port = %d.",
						 socketdir, port)));
	else
		ereport(LOG,
				(errmsg("dbblue create standby: standby is running on port %d (data directory \"%s\")",
						port, dir)));

	if (socketdir)
		pfree(socketdir);

	snprintf(contents, sizeof(contents), "%d\n", port);
	(void) write_data_dir_file("dbblue_standby.port", contents);
}

/*
 * reported_standby_port
 *		The port <DataDir>/dbblue_standby.port names, or -1 if it is missing
 *		or holds no number.
 */
static int
reported_standby_port(void)
{
	char		path[MAXPGPATH];
	FILE	   *fp;
	int			port;

	snprintf(path, sizeof(path), "%s/dbblue_standby.port", DataDir);
	fp = fopen(path, "r");
	if (fp == NULL)
		return -1;
	if (fscanf(fp, "%d", &port) != 1)
		port = -1;
	fclose(fp);
	return port;
}

/*
 * standby_pidfile_port
 *		Read, from the postmaster.pid of the standby in dir, the port it
 *		listens on and whether it accepts connections yet.  Returns false if
 *		the file cannot be read or is not complete, as it is for a moment
 *		while the standby starts.
 */
static bool
standby_pidfile_port(const char *dir, int *port, bool *ready)
{
	char		path[MAXPGPATH];
	char		line[MAXPGPATH];
	FILE	   *fp;
	int			lineno = 0;
	bool		have_port = false;
	bool		have_status = false;

	snprintf(path, sizeof(path), "%s/postmaster.pid", dir);
	fp = fopen(path, "r");
	if (fp == NULL)
		return false;

	while (fgets(line, sizeof(line), fp) != NULL)
	{
		lineno++;
		if (lineno == LOCK_FILE_LINE_PORT)
		{
			*port = atoi(line);
			have_port = (*port > 0 && *port <= 65535);
		}
		else if (lineno == LOCK_FILE_LINE_PM_STATUS)
		{
			*ready = (strncmp(line, PM_STATUS_READY, strlen(PM_STATUS_READY)) == 0 ||
					  strncmp(line, PM_STATUS_STANDBY, strlen(PM_STATUS_STANDBY)) == 0);
			have_status = true;
		}
	}
	fclose(fp);

	return have_port && have_status;
}

/*
 * sync_standby_port
 *		Make <DataDir>/dbblue_standby.port name the port the running standby
 *		in dir listens on, once it accepts connections.
 *
 * report_standby_port() runs after a pg_ctl start that succeeds.  But pg_ctl
 * stops waiting after 60 seconds, while a standby with much WAL to replay
 * may take longer, and then comes up with nobody to report it.  The file may
 * also have been removed since, or restored without it.  So every tick that
 * finds the standby running compares the file with the port the standby's
 * own postmaster.pid records, and rewrites it if they differ.
 */
static void
sync_standby_port(const char *dir)
{
	int			port = 0;
	bool		ready = false;

	if (!standby_pidfile_port(dir, &port, &ready) || !ready)
		return;

	if (reported_standby_port() != port)
		report_standby_port(dir, port);
}

/*
 * reload_standby
 *		Have the running standby in dir reload its configuration, as we have
 *		just reloaded ours.  Returns false if that could not be done yet.
 *
 * It runs on our postgresql.conf and pg_hba.conf (see standby_server_opts()),
 * but only the postmaster it belongs to is signalled by pg_reload_conf().
 * Without this, what an operator changes there and reloads applies to the
 * standby only at its next restart: a pg_hba.conf rule shutting a role out
 * would still let it read everything from the standby.  What we set for it
 * from our own values, such as half our work_mem, is written again first.
 * Settings that need a restart keep their value until the next one, as they
 * do for us; shared_buffers, halved, is among them.
 *
 * Called with rewrite_settings only once the standby is known to need no
 * restart: rewriting its postgresql.auto.conf first would hide from
 * standby_limits_behind() that it runs with less than it needs.  Without
 * it, as watch_running_standby() calls it, the standby only rereads our
 * files, pg_hba.conf the one that matters.  ALTER SYSTEM on us is not passed
 * on, as the standby reads the postgresql.auto.conf in its own data
 * directory.
 */
static bool
reload_standby(const char *dir, bool fenced, bool rewrite_settings)
{
	char		path[MAXPGPATH];
	FILE	   *fp;
	long		pid = 0;
	int			port = 0;
	bool		ready = false;

	if (!standby_pidfile_port(dir, &port, &ready))
		return false;

	snprintf(path, sizeof(path), "%s/postmaster.pid", dir);
	fp = fopen(path, "r");
	if (fp == NULL)
		return false;
	if (fscanf(fp, "%ld", &pid) != 1)
		pid = 0;
	fclose(fp);
	if (pid <= 1)
		return false;

	if (rewrite_settings && !write_standby_settings(dir, port, fenced))
		return false;

	if (kill((pid_t) pid, SIGHUP) != 0)
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: could not signal the standby in \"%s\" to reload its configuration: %m",
						dir)));
		return false;
	}

	ereport(LOG,
			(errmsg("dbblue create standby: reloading the configuration of the standby in \"%s\" along with this server's",
					dir)));
	return true;
}

/*
 * file_size
 *		Size of the file at path, or 0 if it does not exist.
 */
static off_t
file_size(const char *path)
{
	struct stat st;

	return (stat(path, &st) == 0) ? st.st_size : 0;
}

/*
 * line_has_marker
 *		Does line contain any of the given markers?
 */
static bool
line_has_marker(const char *line, const char *const *markers, int nmarkers)
{
	for (int i = 0; i < nmarkers; i++)
	{
		if (strstr(line, markers[i]) != NULL)
			return true;
	}
	return false;
}

/*
 * remember_line
 *		Append line to ring, which holds the last DBBLUE_STANDBY_OUTPUT_LINES
 *		lines given to it.
 */
static void
remember_line(const char **ring, int *n, const char *line)
{
	if (*n == DBBLUE_STANDBY_OUTPUT_LINES)
	{
		memmove(ring, ring + 1, (DBBLUE_STANDBY_OUTPUT_LINES - 1) * sizeof(*ring));
		ring[DBBLUE_STANDBY_OUTPUT_LINES - 1] = line;
	}
	else
		ring[(*n)++] = line;
}

/*
 * ring_contains
 *		Is this very line already in ring?
 */
static bool
ring_contains(const char **ring, int n, const char *line)
{
	for (int i = 0; i < n; i++)
	{
		if (ring[i] == line)
			return true;
	}
	return false;
}

/*
 * line_pid
 *		The process ID a server log line names, as "[12345]" in the default
 *		log_line_prefix, or 0 if it names none.
 */
static long
line_pid(const char *line)
{
	const char *p = line;

	while ((p = strchr(p, '[')) != NULL)
	{
		char	   *end;
		long		pid;

		p++;
		if (!isdigit((unsigned char) *p))
			continue;
		pid = strtol(p, &end, 10);
		if (*end == ']')
			return pid;
	}
	return 0;
}

/*
 * command_output_excerpt
 *		Return the lines of logfile past offset start that say why a command
 *		failed, palloc'd and joined by newlines, or NULL if there are none.
 *
 * Those are its last error lines -- "pg_basebackup: error: ..." from a client
 * program, "FATAL:  ..." from the standby's own server log, which pg_ctl
 * start sends to the same file -- each with any detail and hint lines that
 * follow it.  Without any, they are its last lines.  The last lines alone
 * would not do: pg_ctl start ends with "Examine the log output." after the
 * standby's FATAL.  Only the end of a long output is read.
 *
 * A server that fails to start often logs the cause at a lower level first,
 * and a FATAL that only sums it up last: each bad setting as "invalid value
 * for parameter", then "configuration file ... contains errors"; "could not
 * bind", then "could not create any TCP/IP sockets".  So a FATAL or PANIC
 * comes with the lines just before it from the same process, as the "[pid]"
 * of the default log_line_prefix tells.  Under a prefix without one, it
 * comes alone.
 */
static char *
command_output_excerpt(const char *logfile, off_t start)
{
	static const char *const error_markers[] = {
		"error:", "ERROR:", "FATAL:", "PANIC:",
	};
	static const char *const followup_markers[] = {
		"detail:", "hint:", "DETAIL:", "HINT:",
	};
	static const char *const fatal_markers[] = {
		"FATAL:", "PANIC:",
	};
	const char *errors[DBBLUE_STANDBY_OUTPUT_LINES];
	const char *last[DBBLUE_STANDBY_OUTPUT_LINES];
	int			nerrors = 0;
	int			nlast = 0;
	bool		prev_error = false;
	const char **pick;
	int			npick;
	int			fd;
	struct stat st;
	off_t		from;
	ssize_t		nread;
	char	   *buf;
	char	   *line;
	StringInfoData out;

	fd = open(logfile, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		return NULL;
	if (fstat(fd, &st) != 0 || st.st_size <= start)
	{
		close(fd);
		return NULL;
	}
	from = Max(start, st.st_size - DBBLUE_STANDBY_OUTPUT_SCAN);
	buf = palloc(st.st_size - from + 1);
	nread = pg_pread(fd, buf, st.st_size - from, from);
	close(fd);
	if (nread <= 0)
	{
		pfree(buf);
		return NULL;
	}
	buf[nread] = '\0';

	line = buf;
	/* a scan that starts after the output does starts mid-line */
	if (from > start)
	{
		char	   *nl = strchr(line, '\n');

		line = nl ? nl + 1 : line + strlen(line);
	}

	while (*line)
	{
		char	   *nl = strchr(line, '\n');
		char	   *next = nl ? nl + 1 : line + strlen(line);

		if (nl)
			*nl = '\0';

		/* the cause this FATAL sums up, logged just before it */
		if (line_has_marker(line, fatal_markers, lengthof(fatal_markers)))
		{
			long		pid = line_pid(line);
			int			first = nlast;

			while (pid != 0 && first > 0 &&
				   line_pid(last[first - 1]) == pid &&
				   !ring_contains(errors, nerrors, last[first - 1]))
				first--;
			for (int i = first; i < nlast; i++)
				remember_line(errors, &nerrors, last[i]);
		}

		if (line_has_marker(line, error_markers, lengthof(error_markers)) ||
			(prev_error &&
			 line_has_marker(line, followup_markers, lengthof(followup_markers))))
		{
			remember_line(errors, &nerrors, line);
			prev_error = true;
		}
		else
			prev_error = false;

		if (strspn(line, " \t\r") < strlen(line))
			remember_line(last, &nlast, line);

		line = next;
	}

	pick = nerrors > 0 ? errors : last;
	npick = nerrors > 0 ? nerrors : nlast;
	if (npick == 0)
	{
		pfree(buf);
		return NULL;
	}

	initStringInfo(&out);
	for (int i = 0; i < npick; i++)
	{
		if (i > 0)
			appendStringInfoChar(&out, '\n');
		appendBinaryStringInfo(&out, pick[i],
							   Min(strlen(pick[i]), DBBLUE_STANDBY_OUTPUT_LINE_MAX));
	}
	pfree(buf);
	return out.data;
}

/*
 * apply_config_reload
 *		Reload our configuration, and start afresh what depends on it.
 *
 * Done in the main loop, and by run_command() during a build, which must
 * know at once whether the standby it copies is still wanted.
 */
static void
apply_config_reload(void)
{
	ConfigReloadPending = false;
	ProcessConfigFile(PGC_SIGHUP);
	/* give a hand-fixed setup a fresh set of attempts, starting now */
	consecutive_failures = 0;
	retry_at = 0;
	/* and repeat the warning if the limit is still missing */
	slot_wal_limit_warned = false;
	sync_standby_warned = false;
	/* and look for disk space for the standby again at once */
	space_recheck_at = 0;
	space_short_warned = false;
	/* and say again why a cluster with tablespaces gets none */
	tablespace_warned = false;
	old_standby_kept_noted = false;
	/* and have the standby, which shares our files, reload too */
	standby_reload_pending = true;
}

/*
 * standby_build_wanted
 *		Is a standby still to be built in dir, as the configuration now says?
 */
static bool
standby_build_wanted(const char *dir)
{
	char	   *now;
	bool		same;

	if (dbblue_create_standby != DBBLUE_STANDBY_ON || RecoveryInProgress())
		return false;

	/* one that cannot be used any more says why itself */
	now = resolve_standby_directory();
	if (now == NULL)
		return false;
	same = (strcmp(now, dir) == 0);
	pfree(now);
	return same;
}

/*
 * standby_command_quickdie
 *		SIGQUIT handler: take the command we wait for down with us.
 *
 * The postmaster sends SIGQUIT to our process group, which the command is not
 * in; see run_command().  Only async-signal-safe calls, as in
 * SignalHandlerForCrashExit(), whose _exit(2) this keeps.
 */
static void
standby_command_quickdie(SIGNAL_ARGS)
{
	if (command_pgid > 0)
		(void) kill(-command_pgid, SIGQUIT);
	_exit(2);
}

/*
 * standby_command_atexit
 *		before_shmem_exit callback: do not leave the command we wait for
 *		running when we exit some other way, an ERROR for one.
 */
static void
standby_command_atexit(int code, Datum arg)
{
	if (command_pgid > 0)
		(void) kill(-command_pgid, SIGTERM);
	command_pgid = 0;
}

/*
 * run_command
 *		Run a command through the shell, appending its output to logfile, and
 *		wait for it.  If build_dir is given, it builds the standby there, and
 *		is stopped once a reload no longer wants one built there.
 *
 * On failure, the warning quotes what the command said about it, so that
 * the reason -- a role that does not exist, a pg_hba.conf that refuses it,
 * a full disk -- shows in the server log, and not only in logfile.
 *
 * system() would block us until the command is done: a base backup of a
 * large Odoo database takes hours, through which a reload turning
 * dbblue_create_standby off or paused, or pointing dbblue_standby_directory
 * elsewhere, would only be seen once the copy was complete -- and the
 * standby then started anyway.  It also ignores SIGQUIT in us meanwhile, so
 * that a crash of the postmaster went unnoticed until we were killed.  So the
 * command is forked off, and we wait on our latch instead, waking to look
 * whether it has exited, and for reloads and shutdown.
 *
 * It runs in a process group of its own, so that whatever it starts can be
 * signalled with it: pg_basebackup stops the child that streams its WAL only
 * from an atexit handler, which a signal does not run.  The postmaster's
 * signals to our process group no longer reach it, so we pass them on: our
 * shutdown as SIGTERM, here; a crash as SIGQUIT, in
 * standby_command_quickdie(); our own exit, in standby_command_atexit().  A
 * command asked to stop that is still there after
 * DBBLUE_STANDBY_COMMAND_KILL_MS is killed.  pg_ctl start puts the standby
 * in a session of its own, so it is not stopped with pg_ctl.
 *
 * Once shutdown has been requested, nothing new is started.  The postmaster
 * cannot finish shutting down until we exit, and would wait for the command.
 */
static CommandResult
run_command(const char *cmd, const char *logfile, const char *what,
			const char *build_dir)
{
	char	   *full;
	char	   *qlog;
	int			rc = 0;
	struct stat st;
	off_t		logsize;
	pid_t		pid;
	CommandResult stopped = COMMAND_OK;
	TimestampTz kill_at = 0;
	bool		killed = false;

	if (ShutdownRequestPending)
		return COMMAND_INTERRUPTED;

	qlog = shell_quote(logfile);
	full = psprintf("%s >> %s 2>&1", cmd, qlog);

	/* the command's output is what it appends to logfile from here on */
	logsize = file_size(logfile);

	fflush(NULL);
	pid = fork();
	if (pid < 0)
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: could not fork to run %s: %m",
						what)));
		pfree(qlog);
		pfree(full);
		return COMMAND_FAILED;
	}
	if (pid == 0)
	{
		const int	sigs[] = {SIGHUP, SIGINT, SIGQUIT, SIGTERM, SIGPIPE,
		SIGALRM, SIGUSR1, SIGUSR2, SIGCHLD, SIGFPE};
		sigset_t	none;

		(void) setpgid(0, 0);

		/* what we ignore or block is not the command's to inherit */
		for (int i = 0; i < lengthof(sigs); i++)
			(void) signal(sigs[i], SIG_DFL);
		sigemptyset(&none);
		(void) sigprocmask(SIG_SETMASK, &none, NULL);

		execl("/bin/sh", "sh", "-c", full, (char *) NULL);
		_exit(127);
	}

	/* also here, so that it is in place before we may signal the group */
	(void) setpgid(pid, pid);
	command_pgid = pid;

	pgstat_report_wait_start(WAIT_EVENT_DBBLUE_CREATE_STANDBY_MAIN);
	for (;;)
	{
		pid_t		w = waitpid(pid, &rc, WNOHANG);
		int			wrc;

		if (w == pid)
			break;
		if (w < 0 && errno != EINTR)
		{
			rc = -1;
			break;
		}

		if (stopped == COMMAND_OK)
		{
			if (ShutdownRequestPending)
				stopped = COMMAND_INTERRUPTED;
			else if (build_dir != NULL && ConfigReloadPending)
			{
				apply_config_reload();
				if (!standby_build_wanted(build_dir))
				{
					stopped = COMMAND_CANCELLED;
					if (dbblue_create_standby != DBBLUE_STANDBY_ON)
						ereport(LOG,
								(errmsg("dbblue create standby: stopping %s, as dbblue_create_standby is now %s",
										what,
										GetConfigOption("dbblue_create_standby", false, false))));
					else
						ereport(LOG,
								(errmsg("dbblue create standby: stopping %s, as dbblue_standby_directory no longer names \"%s\"",
										what, build_dir)));
				}
			}

			if (stopped != COMMAND_OK)
			{
				(void) kill(-pid, SIGTERM);
				kill_at = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
													  DBBLUE_STANDBY_COMMAND_KILL_MS);
			}
		}
		else if (!killed && GetCurrentTimestamp() >= kill_at)
		{
			(void) kill(-pid, SIGKILL);
			killed = true;
		}

		wrc = WaitLatch(MyLatch,
						WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH,
						DBBLUE_STANDBY_COMMAND_POLL_MS,
						WAIT_EVENT_DBBLUE_CREATE_STANDBY_MAIN);
		ResetLatch(MyLatch);

		/* standby_command_atexit() stops the command */
		if (wrc & WL_POSTMASTER_DEATH)
			proc_exit(1);
	}
	pgstat_report_wait_end();

	/* whatever it started and left behind goes with it */
	if (stopped != COMMAND_OK)
		(void) kill(-pid, SIGKILL);
	command_pgid = 0;

	/*
	 * We may have reset the latch a shutdown or reload request set, which
	 * the main loop has yet to act on: without it, it would sleep a whole
	 * DBBLUE_STANDBY_NAPTIME_MS first, and the postmaster wait with it.
	 */
	if (ShutdownRequestPending || ConfigReloadPending)
		SetLatch(MyLatch);

	if (stopped == COMMAND_CANCELLED)
	{
		pfree(qlog);
		pfree(full);
		return COMMAND_CANCELLED;
	}

	/* stopped for the shutdown, which is no failure worth a warning */
	if (rc != 0 && (stopped == COMMAND_INTERRUPTED || ShutdownRequestPending))
	{
		ereport(LOG,
				(errmsg("dbblue create standby: %s interrupted by shutdown",
						what)));
		pfree(qlog);
		pfree(full);
		return COMMAND_INTERRUPTED;
	}

	if (rc != 0)
	{
		char	   *reason = wait_result_to_str(rc);
		char	   *output = command_output_excerpt(logfile, logsize);

		if (output != NULL)
			ereport(WARNING,
					(errmsg("dbblue create standby: %s failed: %s",
							what, reason),
					 errdetail("%s\nCommand: %s", output, full),
					 errhint("See \"%s\" for the full output.", logfile)));
		else if (stat(logfile, &st) != 0)
			ereport(WARNING,
					(errmsg("dbblue create standby: %s failed: %s",
							what, reason),
					 errdetail("Command: %s", full),
					 errhint("Its output could not be written to \"%s\". Check that the directory exists and that the server may write to it.",
							 logfile)));
		else
			ereport(WARNING,
					(errmsg("dbblue create standby: %s failed: %s",
							what, reason),
					 errdetail("Command: %s", full),
					 errhint("See \"%s\" for details.", logfile)));

		if (output)
			pfree(output);
		pfree(reason);
		pfree(qlog);
		pfree(full);
		return COMMAND_FAILED;
	}

	pfree(qlog);
	pfree(full);
	return COMMAND_OK;
}

/*
 * run_shell
 *		run_command() for a command no reload stops.  Returns true on exit
 *		status 0.
 */
static bool
run_shell(const char *cmd, const char *logfile, const char *what)
{
	return run_command(cmd, logfile, what, NULL) == COMMAND_OK;
}

/*
 * replication_host
 *		Host the client programs we run against ourselves connect to: our
 *		first Unix socket directory, or localhost if we have none.
 *
 * The socket gets the "local replication" entry of pg_hba.conf, which is
 * peer both with initdb's defaults and with Debian's pg_createcluster.  The
 * latter makes TCP replication connections ask for a password, which -w
 * cannot supply.  pg_basebackup -R copies this host into the standby's
 * primary_conninfo, so the standby streams over the same socket.  Result is
 * palloc'd.
 */
static char *
replication_host(void)
{
	char	   *host = first_socket_directory();

	return host ? host : pstrdup("localhost");
}

/*
 * replication_conn_opts
 *		Connection options for the client programs we run against ourselves
 *		(pg_basebackup).  An empty dbblue_standby_user means
 *		"connect as the OS user", which works out of the box with initdb's
 *		default replication pg_hba entries.  Result is palloc'd.
 */
static char *
replication_conn_opts(void)
{
	char	   *host = replication_host();
	char	   *qhost = shell_quote(host);
	char	   *quser;
	char	   *opts;

	if (dbblue_standby_user == NULL || dbblue_standby_user[0] == '\0')
		opts = psprintf("-h %s -p %d", qhost, PostPortNumber);
	else
	{
		quser = shell_quote(dbblue_standby_user);
		opts = psprintf("-h %s -p %d -U %s", qhost, PostPortNumber, quser);
		pfree(quser);
	}

	pfree(qhost);
	pfree(host);
	return opts;
}

/*
 * standby_server_opts
 *		Server options pg_ctl passes to the standby's postgres, already quoted
 *		for the shell pg_ctl starts it through.  Result is palloc'd.
 *
 * pg_basebackup copies only the data directory, so the standby gets our
 * configuration files only where initdb leaves them, inside it.  Debian's
 * pg_createcluster moves them to /etc/postgresql/<version>/<cluster>, and
 * a standby started on the bare copy fails for want of postgresql.conf.  So
 * the standby is pointed at our own files.  What it sets differently, port
 * and the like, is in its postgresql.auto.conf, which overrides
 * postgresql.conf; see write_standby_settings().  That includes the settings
 * it must have at least as high as ours, such as max_connections: our files
 * alone do not keep those in step, as an ALTER SYSTEM of ours lands in our
 * postgresql.auto.conf, not in its own.
 *
 * Such a postgresql.conf names our data directory in data_directory, and our
 * PID file in external_pid_file.  Both are overridden here, as options on the
 * command line take precedence over the file.  The standby's PID file goes
 * next to its log, "<dir>.pid"; it cannot be cleared instead, as postgres
 * tries to write even an empty external_pid_file.
 */
static char *
standby_server_opts(const char *dir)
{
	StringInfoData buf;
	char	   *pidfile = NULL;

	if (external_pid_file != NULL && external_pid_file[0] != '\0')
		pidfile = psprintf("%s.pid", dir);

	{
		const char *const settings[][2] = {
			{"config_file", ConfigFileName},
			{"hba_file", HbaFileName},
			{"ident_file", IdentFileName},
			{"data_directory", dir},
			{"external_pid_file", pidfile},
		};

		initStringInfo(&buf);
		for (int i = 0; i < lengthof(settings); i++)
		{
			char	   *qvalue;

			/* nothing to override */
			if (settings[i][1] == NULL)
				continue;

			qvalue = shell_quote(settings[i][1]);
			appendStringInfo(&buf, "%s-c %s=%s", buf.len > 0 ? " " : "",
							 settings[i][0], qvalue);
			pfree(qvalue);
		}
	}

	if (pidfile)
		pfree(pidfile);
	return buf.data;
}

/*
 * standby_slot_restart_lsn
 *		Our replication slot's restart_lsn, or InvalidXLogRecPtr if the slot is
 *		missing or reserves no WAL.
 *
 * For a physical slot, that is how far its standby last told us it had
 * received and flushed our WAL, and it stays there while the standby does
 * not stream: the most it can have replayed since, short of fetching WAL
 * from an archive.
 */
static XLogRecPtr
standby_slot_restart_lsn(void)
{
	ReplicationSlot *slot;
	XLogRecPtr	restart_lsn = InvalidXLogRecPtr;

	LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
	slot = SearchNamedReplicationSlot(DBBLUE_STANDBY_SLOT, false);
	if (slot != NULL)
	{
		SpinLockAcquire(&slot->mutex);
		restart_lsn = slot->data.restart_lsn;
		SpinLockRelease(&slot->mutex);
	}
	LWLockRelease(ReplicationSlotControlLock);

	return restart_lsn;
}

/*
 * standby_replayed_lsn
 *		How far the standby in dir, which is not running, had replayed our
 *		WAL, at least, as its pg_control tells; InvalidXLogRecPtr if that
 *		cannot be told.
 *
 * A standby moves minRecoveryPoint forward as it replays, and a clean
 * shutdown leaves it at the end of what was replayed; after a crash it may
 * be short of that, but never past it.  The last restartpoint, checkPoint,
 * is never past it either.  So the larger of the two is a point the standby
 * has surely replayed to, and from where it must replay on.
 *
 * Not for a fresh copy, which still holds the backup_label pg_basebackup
 * wrote: its pg_control is ours, as copied during the backup, and tells
 * nothing of the WAL the copy holds.  It is renamed once the standby has
 * started.
 */
static XLogRecPtr
standby_replayed_lsn(const char *dir)
{
	ControlFileData control;
	char		path[MAXPGPATH];
	struct stat st;

	snprintf(path, sizeof(path), "%s/%s", dir, BACKUP_LABEL_FILE);
	if (stat(path, &st) == 0 || errno != ENOENT)
		return InvalidXLogRecPtr;

	if (!read_control_file(dir, &control))
		return InvalidXLogRecPtr;

	return Max(control.minRecoveryPoint, control.checkPoint);
}

/*
 * standby_backlog
 *		Set *backlog to how many bytes of our WAL the standby in dir, which is
 *		not running, must replay before its data is as current as ours.
 *		Returns false if that cannot be told: its pg_control does not tell,
 *		and the slot is missing or reserves no WAL.
 *
 * Part of that it must still receive from us: what we have flushed past our
 * slot's restart_lsn, where its standby last reported having received and
 * flushed our WAL.  That stays there while the standby is down, so the WAL
 * written meanwhile counts.  The rest it has received already, and holds in
 * its own pg_wal, but has not replayed yet: when it was stopped while its
 * replay was held up, by a conflicting query or a pause, or could not keep up
 * with our writes, possibly gigabytes.  A starting standby replays all that
 * WAL from its pg_wal before it connects to us at all, while it already
 * accepts connections; and as it then has no walsender, standby_fence_changes()
 * cannot measure it, and the slot says it has nothing more to receive.  So
 * the backlog is counted from how far it had replayed, when its pg_control
 * tells, as standby_replayed_lsn() reads it, and from the slot otherwise.
 *
 * Not from whichever of the two is smaller: the slot can be the smaller only
 * when it is stale.  A standby replays no further than it has received, but
 * our slot's restart_lsn is saved to disk only at our checkpoints, and a
 * crash of ours -- a power loss, which takes the standby on this same host
 * down with us -- brings it back as of the last one, minutes behind.  The
 * standby saves its pg_control as it goes.  Counted from the stale slot, a
 * standby with next to nothing to replay would be started fenced, and Odoo
 * kept off it for as long as it waits before trying the replica again.
 */
static bool
standby_backlog(const char *dir, uint64 *backlog)
{
	XLogRecPtr	from = standby_replayed_lsn(dir);
	XLogRecPtr	flush;

	/* a fresh copy, or an unreadable pg_control: the slot is all there is */
	if (XLogRecPtrIsInvalid(from))
		from = standby_slot_restart_lsn();
	if (XLogRecPtrIsInvalid(from))
		return false;

	flush = GetFlushRecPtr(NULL);
	*backlog = (flush > from) ? flush - from : 0;
	return true;
}

/*
 * standby_slot_invalidation
 *		Why our replication slot was invalidated, or RS_INVAL_NONE if it is
 *		still valid or does not exist.
 */
static ReplicationSlotInvalidationCause
standby_slot_invalidation(void)
{
	ReplicationSlot *slot;
	ReplicationSlotInvalidationCause cause = RS_INVAL_NONE;

	LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
	slot = SearchNamedReplicationSlot(DBBLUE_STANDBY_SLOT, false);
	if (slot != NULL)
	{
		SpinLockAcquire(&slot->mutex);
		cause = slot->data.invalidated;
		SpinLockRelease(&slot->mutex);
	}
	LWLockRelease(ReplicationSlotControlLock);

	return cause;
}

/*
 * standby_slot_state
 *		Does our replication slot exist, is it still usable, and is a process
 *		streaming from it?
 */
static StandbySlotState
standby_slot_state(void)
{
	ReplicationSlot *slot;
	StandbySlotState state = STANDBY_SLOT_ABSENT;

	LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
	slot = SearchNamedReplicationSlot(DBBLUE_STANDBY_SLOT, false);
	if (slot != NULL)
	{
		SpinLockAcquire(&slot->mutex);
		if (slot->data.invalidated != RS_INVAL_NONE)
			state = STANDBY_SLOT_INVALIDATED;
		else if (slot->active_proc != INVALID_PROC_NUMBER)
			state = STANDBY_SLOT_ACTIVE;
		else
			state = STANDBY_SLOT_IDLE;
		SpinLockRelease(&slot->mutex);
	}
	LWLockRelease(ReplicationSlotControlLock);

	return state;
}

/*
 * clear_standby_slot_xmin
 *		Make our replication slot stop holding back VACUUM, keeping the WAL it
 *		holds.  If only_idle, only while no standby streams from it.  Returns
 *		true if it held something back until now.
 *
 * With hot_standby_feedback, the standby has the walsender put the oldest
 * xmin its queries need into the slot, and VACUUM leaves every row newer
 * than that.  Only feedback from the standby changes it again: a standby
 * that is stopped, cannot connect, or runs fenced, without hot standby,
 * sends none, and the slot keeps the last xmin it was given until it is
 * invalidated, after max_slot_wal_keep_size of WAL.  On a quiet Odoo
 * database that may be weeks, with no dead row removed meanwhile.  No SQL
 * function clears it, so it is cleared here as the walsender would on
 * feedback without an xmin.  restart_lsn is left alone, so the standby can
 * resume streaming where it stopped; its first feedback then sets the xmin
 * again.
 *
 * ReplicationSlotAcquire() would raise an ERROR, and cost us the worker, if
 * the standby took the slot at the same time.  Holding the control lock
 * exclusively keeps it from doing so instead.  The slot is marked dirty, so
 * the next checkpoint saves it; after a crash before that, it is cleared
 * again at the next tick.
 */
static bool
clear_standby_slot_xmin(bool only_idle)
{
	ReplicationSlot *slot;
	bool		cleared = false;

	LWLockAcquire(ReplicationSlotControlLock, LW_EXCLUSIVE);
	slot = SearchNamedReplicationSlot(DBBLUE_STANDBY_SLOT, false);
	if (slot != NULL)
	{
		SpinLockAcquire(&slot->mutex);
		if ((!only_idle || slot->active_proc == INVALID_PROC_NUMBER) &&
			(TransactionIdIsValid(slot->data.xmin) ||
			 TransactionIdIsValid(slot->data.catalog_xmin)))
		{
			slot->data.xmin = InvalidTransactionId;
			slot->effective_xmin = InvalidTransactionId;
			slot->data.catalog_xmin = InvalidTransactionId;
			slot->effective_catalog_xmin = InvalidTransactionId;
			slot->just_dirtied = true;
			slot->dirty = true;
			cleared = true;
		}
		SpinLockRelease(&slot->mutex);
	}
	LWLockRelease(ReplicationSlotControlLock);

	if (cleared)
		ReplicationSlotsComputeRequiredXmin(false);
	return cleared;
}

/*
 * release_idle_slot_xmin
 *		Once no standby has fed our slot an xmin for DBBLUE_STANDBY_STALL_MS,
 *		have it stop holding back VACUUM; see clear_standby_slot_xmin().
 *
 * That is when the slot has had no standby streaming from it for that long:
 * dbblue_create_standby paused, the standby stopped or failing to start, or
 * unable to connect.  Or at once when the standby is fenced, as it then
 * sends no feedback at all.  Either way no query on it can need those rows
 * any more: one not connected for that long has been fenced as well, see
 * standby_fence_changes(), and refuses queries.
 *
 * Called every tick while dbblue_create_standby is on or paused, whether or
 * not the standby itself is looked after, so also once paused, or while
 * waiting to retry a failure.
 */
static void
release_idle_slot_xmin(void)
{
	StandbySlotState state = standby_slot_state();
	TimestampTz now = GetCurrentTimestamp();

	if (state != STANDBY_SLOT_IDLE)
		slot_idle_since = 0;

	if (state == STANDBY_SLOT_ACTIVE && standby_running_fenced)
	{
		if (clear_standby_slot_xmin(false))
			ereport(LOG,
					(errmsg("dbblue create standby: replication slot \"%s\" no longer holds back VACUUM on this server, as its standby refuses connections",
							DBBLUE_STANDBY_SLOT)));
		return;
	}

	if (state != STANDBY_SLOT_IDLE)
		return;

	if (slot_idle_since == 0)
		slot_idle_since = now;
	if (TimestampDifferenceExceeds(slot_idle_since, now,
								   DBBLUE_STANDBY_STALL_MS) &&
		clear_standby_slot_xmin(true))
		ereport(LOG,
				(errmsg("dbblue create standby: replication slot \"%s\" no longer holds back VACUUM on this server, as no standby has streamed from it for %ld seconds",
						DBBLUE_STANDBY_SLOT, DBBLUE_STANDBY_STALL_MS / 1000),
				 errdetail("It still keeps the WAL the standby needs to resume streaming.")));
}

/*
 * standby_apply_lsn
 *		Set *apply to how far the standby streaming from our slot has
 *		replayed, as it last told the walsender serving it: invalid until its
 *		first reply.  Returns false if no walsender holds our slot.
 *
 * The walsender is found by the PID of the process holding the slot, so that
 * other standbys, or pg_receivewal, are not taken for ours.
 */
static bool
standby_apply_lsn(XLogRecPtr *apply)
{
	ReplicationSlot *slot;
	ProcNumber	holder = INVALID_PROC_NUMBER;
	pid_t		pid;

	LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
	slot = SearchNamedReplicationSlot(DBBLUE_STANDBY_SLOT, false);
	if (slot != NULL)
	{
		SpinLockAcquire(&slot->mutex);
		holder = slot->active_proc;
		SpinLockRelease(&slot->mutex);
	}
	LWLockRelease(ReplicationSlotControlLock);

	if (holder == INVALID_PROC_NUMBER)
		return false;
	pid = GetPGProcByNumber(holder)->pid;

	for (int i = 0; i < max_wal_senders; i++)
	{
		WalSnd	   *walsnd = &WalSndCtl->walsnds[i];
		bool		ours;

		SpinLockAcquire(&walsnd->mutex);
		ours = (pid != 0 && walsnd->pid == pid);
		if (ours)
			*apply = walsnd->apply;
		SpinLockRelease(&walsnd->mutex);
		if (ours)
			return true;
	}
	return false;
}

/*
 * standby_replication
 *		How the running standby has kept up with us since the last tick.
 *
 * It has caught up once it has replayed what we had flushed a tick ago:
 * comparing with what we have flushed now would rarely find it there while
 * we write.  It is stalled if it streams from our slot but has not replayed
 * any further, while it is still short of that.  A standby replays as it
 * receives and reports where it is at least every wal_receiver_status_interval,
 * so a stall lasting a few ticks is real: replay paused, by hand or for a
 * setting lower than ours, or held up by a query.  Disconnected, it cannot
 * stream at all: pg_hba.conf, authentication, or a socket directory changed.
 */
static StandbyReplication
standby_replication(void)
{
	XLogRecPtr	apply = InvalidXLogRecPtr;
	XLogRecPtr	last_apply = standby_last_apply;
	XLogRecPtr	last_flush = standby_last_flush;
	bool		streaming = standby_apply_lsn(&apply);

	standby_last_apply = apply;
	standby_last_flush = GetFlushRecPtr(NULL);

	if (!streaming)
		return STANDBY_REPL_DISCONNECTED;
	if (XLogRecPtrIsInvalid(last_flush))
		return STANDBY_REPL_BEHIND;
	if (XLogRecPtrIsValid(apply) && apply >= last_flush)
		return STANDBY_REPL_CAUGHT_UP;
	if (apply != last_apply)
		return STANDBY_REPL_BEHIND;
	return STANDBY_REPL_STALLED;
}

/*
 * standby_fenced
 *		Is the standby in dir set, in its postgresql.auto.conf, to refuse
 *		connections?  See standby_fence_changes().
 */
static bool
standby_fenced(const char *dir)
{
	char	   *value = standby_conf_value(dir, "hot_standby");
	bool		on = true;

	if (value != NULL)
	{
		(void) parse_bool(value, &on);
		pfree(value);
	}
	return !on;
}

/*
 * standby_fence_changes
 *		Must the running standby in dir, fenced or not, be restarted the other
 *		way?  If so, say why.
 *
 * Odoo sends its read-only cursors to the standby while it accepts them, and
 * a standby that no longer streams or replays our WAL still does: it answers
 * every query with data as it was when it fell behind, and nothing tells.
 * Once it has been so for DBBLUE_STANDBY_STALL_MS, it is fenced: restarted
 * with hot_standby off, which still streams and replays but refuses every
 * connection.  Odoo, failing to connect, falls back to us for its read-only
 * cursors, and tries the replica again later; tooling is no longer pointed at
 * it either, as its port is not reported while it is fenced.
 *
 * A standby that is far behind serves data just as stale for as long as it
 * takes to catch up: after a pause, a crash, while its replay cannot keep up
 * with our writes, or while its replay has stopped -- waiting on a query on
 * the standby that conflicts with our changes, for up to
 * max_standby_streaming_delay, paused with pg_wal_replay_pause(), or held by
 * recovery_min_apply_delay.  Once it has been more than
 * dbblue_standby_max_lag behind for DBBLUE_STANDBY_LAG_MS, at every check
 * meanwhile, whether its replay moved or not, it is fenced too.  A stopped
 * replay must be measured as well as a slow one: it falls behind fastest, at
 * the full rate of our writes, and a conflict that lasts less than
 * DBBLUE_STANDBY_STALL_MS, as one cut short by the default
 * max_standby_streaming_delay of 30 seconds does, would otherwise never be
 * fenced at all.  Only a standby that has not caught up is measured: one
 * that has replayed what we had a tick ago is at most a tick behind, however
 * much we have written since.
 *
 * A standby that does not stream from us at all -- shut out by pg_hba.conf,
 * or by a change to the role it connects as -- has no walsender to tell how
 * far it has replayed, but still serves its data, which falls behind at the
 * full rate of our writes.  Our slot keeps how far it had received, which is
 * the most it can have replayed since: so it is at least that far behind, and
 * once that has been more than dbblue_standby_max_lag for
 * DBBLUE_STANDBY_UNSTREAMED_LAG_MS, it is fenced as well, without waiting
 * out DBBLUE_STANDBY_STALL_MS.  One that connects again in the meantime is
 * measured as any other, and is not fenced for a moment's break -- nor for
 * the restart_lsn a restart of ours set back.
 *
 * The restart alone may be the cure, as a paused replay does not survive it,
 * nor does the query a replay waits on.  Once it has caught up, and has been
 * fenced for DBBLUE_STANDBY_MIN_FENCE_MS, it is restarted without the fence.
 * A standby that cannot connect stays fenced until whatever keeps it out is
 * fixed.
 */
static bool
standby_fence_changes(const char *dir, bool fenced)
{
	StandbyReplication repl = standby_replication();
	TimestampTz now = GetCurrentTimestamp();
	XLogRecPtr	received = InvalidXLogRecPtr;
	bool		lagging = false;

	if (!fenced)
		standby_fenced_since = 0;
	else if (standby_fenced_since == 0)
		standby_fenced_since = now;

	if (!fenced && dbblue_standby_max_lag > 0)
	{
		uint64		max_lag = (uint64) dbblue_standby_max_lag * 1024 * 1024;

		if (repl == STANDBY_REPL_BEHIND || repl == STANDBY_REPL_STALLED)
			lagging = (XLogRecPtrIsValid(standby_last_apply) &&
					   standby_last_flush > standby_last_apply &&
					   standby_last_flush - standby_last_apply > max_lag);
		else if (repl == STANDBY_REPL_DISCONNECTED)
		{
			/* how far it has replayed is not known; see above */
			received = standby_slot_restart_lsn();
			lagging = (XLogRecPtrIsValid(received) &&
					   standby_last_flush > received &&
					   standby_last_flush - received > max_lag);
		}
	}

	if (lagging)
	{
		long		lag_ms = (repl == STANDBY_REPL_DISCONNECTED) ?
			DBBLUE_STANDBY_UNSTREAMED_LAG_MS : DBBLUE_STANDBY_LAG_MS;

		if (standby_lagging_since == 0)
			standby_lagging_since = now;
		if (TimestampDifferenceExceeds(standby_lagging_since, now, lag_ms))
		{
			standby_lagging_since = 0;
			if (repl == STANDBY_REPL_DISCONNECTED)
				ereport(WARNING,
						(errmsg("dbblue create standby: the standby in \"%s\" does not stream from this server, and is at least %" PRIu64 " MB behind it, more than dbblue_standby_max_lag, restarting it to refuse connections until it has caught up",
								dir, (standby_last_flush - received) / (1024 * 1024)),
						 errdetail("It has received up to %X/%08X, this server has flushed up to %X/%08X. Until it has caught up, Odoo reads from this server instead.",
								   LSN_FORMAT_ARGS(received),
								   LSN_FORMAT_ARGS(standby_last_flush)),
						 errhint("See the standby's log for why it cannot connect; a change to pg_hba.conf or to the role it connects as is the usual cause.")));
			else
				ereport(WARNING,
						(errmsg("dbblue create standby: the standby in \"%s\" is %" PRIu64 " MB behind this server, more than dbblue_standby_max_lag, restarting it to refuse connections until it has caught up",
								dir,
								(standby_last_flush - standby_last_apply) / (1024 * 1024)),
						 errdetail("It has replayed up to %X/%08X, this server has flushed up to %X/%08X. Until it has caught up, Odoo reads from this server instead.",
								   LSN_FORMAT_ARGS(standby_last_apply),
								   LSN_FORMAT_ARGS(standby_last_flush)),
						 repl == STANDBY_REPL_STALLED ?
						 errhint("Its replay has stopped: it may wait on a query on the standby that conflicts with this server's changes (see max_standby_streaming_delay), or have been paused with pg_wal_replay_pause(); see the standby's log.") :
						 errhint("Its replay cannot keep up with this server's writes, which it shares the host's disk and CPU with.")));
			return true;
		}
	}
	else
		standby_lagging_since = 0;

	if (repl == STANDBY_REPL_CAUGHT_UP || repl == STANDBY_REPL_BEHIND)
	{
		standby_stalled_since = 0;

		if (!fenced || repl != STANDBY_REPL_CAUGHT_UP)
			return false;

		if (!TimestampDifferenceExceeds(standby_fenced_since, now,
										DBBLUE_STANDBY_MIN_FENCE_MS))
			return false;

		ereport(LOG,
				(errmsg("dbblue create standby: the standby in \"%s\" has caught up with this server, restarting it to accept connections again",
						dir)));
		return true;
	}

	if (standby_stalled_since == 0)
		standby_stalled_since = now;
	if (fenced ||
		!TimestampDifferenceExceeds(standby_stalled_since, now,
									DBBLUE_STANDBY_STALL_MS))
		return false;

	if (repl == STANDBY_REPL_DISCONNECTED)
		ereport(WARNING,
				(errmsg("dbblue create standby: the standby in \"%s\" has not streamed from this server for %ld seconds, restarting it to refuse connections until it has caught up",
						dir, DBBLUE_STANDBY_STALL_MS / 1000),
				 errdetail("Until then, its data is falling behind, and Odoo reads from this server instead."),
				 errhint("See the standby's log for why it cannot connect; a change to pg_hba.conf or to the role it connects as is the usual cause.")));
	else
		ereport(WARNING,
				(errmsg("dbblue create standby: the standby in \"%s\" has not replayed past %X/%08X for %ld seconds, restarting it to refuse connections until it has caught up",
						dir, LSN_FORMAT_ARGS(standby_last_apply),
						DBBLUE_STANDBY_STALL_MS / 1000),
				 errdetail("This server has flushed up to %X/%08X. Until the standby has caught up, its data is falling behind, and Odoo reads from this server instead.",
						   LSN_FORMAT_ARGS(standby_last_flush)),
				 errhint("Replay may have been paused with pg_wal_replay_pause(), or held up by a query on the standby; see the standby's log.")));
	return true;
}

/*
 * drop_standby_slot
 *		Drop our replication slot if it exists.  Returns true if, afterwards,
 *		there is no such slot.
 *
 * This is called when we are about to build a standby from scratch, or have
 * just failed to, so an existing slot belongs to a standby that is gone:
 * its folder was removed, or an earlier attempt failed after pg_basebackup -C
 * had created the slot.  Left in place it would hold back WAL for nobody,
 * and it would make the next pg_basebackup -C fail with "already exists".
 * It is also called once our standby has been stopped for
 * dbblue_create_standby = off; see set_standby_aside().
 *
 * A slot something is still streaming from is not ours to drop -- most
 * likely a standby still running although its folder was deleted under it,
 * or another standby configured with the same slot name.  Refuse, and let
 * the operator sort it out.  The walsender of a standby we have just stopped
 * may not have noticed yet, so it is given a few seconds to let go first.
 *
 * The slot is dropped here, in this process, as pg_drop_replication_slot()
 * drops it, not by pg_receivewal --drop-slot connecting back to us.  That
 * had to get past pg_hba.conf: where it asks for a password on our socket,
 * and none was at hand -- no .pgpass, no PGPASSFILE, or a password changed
 * since the standby was built -- the drop failed, and the slot held back WAL
 * up to max_slot_wal_keep_size for a standby that was gone.  Nothing here
 * needs a connection.
 *
 * ReplicationSlotDrop() raises an ERROR if the slot is taken, or dropped,
 * between our look at it and the drop: a standby reconnecting just then.
 * Here that would cost us the worker, so the error is caught and reported as
 * a WARNING, and the next tick tries again.
 */
static bool
drop_standby_slot(void)
{
	MemoryContext oldcxt = CurrentMemoryContext;
	bool		ok = true;
	long		waited = 0;

	/* the slot can wait: the next build drops it */
	if (ShutdownRequestPending)
		return false;

	while (standby_slot_state() == STANDBY_SLOT_ACTIVE &&
		   waited < DBBLUE_STANDBY_SLOT_RELEASE_MS && !ShutdownRequestPending)
	{
		pg_usleep(DBBLUE_STANDBY_SLOT_POLL_MS * 1000L);
		waited += DBBLUE_STANDBY_SLOT_POLL_MS;
	}

	switch (standby_slot_state())
	{
		case STANDBY_SLOT_ABSENT:
			return true;
		case STANDBY_SLOT_ACTIVE:
			ereport(WARNING,
					(errmsg("dbblue create standby: replication slot \"%s\" is in use by another process",
							DBBLUE_STANDBY_SLOT),
					 errhint("Stop whatever is streaming from it, or drop it with pg_drop_replication_slot('%s').",
							 DBBLUE_STANDBY_SLOT)));
			return false;
		case STANDBY_SLOT_IDLE:
		case STANDBY_SLOT_INVALIDATED:
		case STANDBY_SLOT_REPLACED:
			break;
	}

	ereport(LOG,
			(errmsg("dbblue create standby: dropping replication slot \"%s\"",
					DBBLUE_STANDBY_SLOT)));

	PG_TRY();
	{
		ReplicationSlotDrop(DBBLUE_STANDBY_SLOT, true);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		/* as AbortTransaction() would, had we a transaction */
		MemoryContextSwitchTo(oldcxt);
		edata = CopyErrorData();
		FlushErrorState();
		LWLockReleaseAll();
		if (MyReplicationSlot != NULL)
			ReplicationSlotRelease();

		/*
		 * Dropped meanwhile by someone else is what we wanted.  No return
		 * from here: PG_END_TRY() must restore the outer error handler.
		 */
		if (standby_slot_state() != STANDBY_SLOT_ABSENT)
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: could not drop replication slot \"%s\": %s",
							DBBLUE_STANDBY_SLOT, edata->message),
					 errhint("It is tried again at the next check. It can also be dropped with pg_drop_replication_slot('%s').",
							 DBBLUE_STANDBY_SLOT)));
			ok = false;
		}
		FreeErrorData(edata);
	}
	PG_END_TRY();

	return ok;
}

/*
 * standby_log_path
 *		The log of the standby in dir, which the commands we run for it write
 *		to as well, palloc'd.
 *
 * If our stderr goes to a file, as pg_ctl -l sends it, the standby's goes
 * next to it: "<our log>-standby.log", any ".log" of ours dropped first.  It
 * then gets whatever keeps ours in check -- on Debian, the logrotate rule for
 * the *.log files in /var/log/postgresql, where pg_ctlcluster starts us with
 * -l.  Nothing rotates "<dir>.log", beside the standby's data directory, and
 * there it grows until it fills the disk our data is on, the faster if the
 * standby is stuck retrying its connection, or our postgresql.conf, which it
 * shares, logs every statement.
 *
 * Otherwise it is "<dir>.log": when we log through the logging collector,
 * whose pipe our stderr then is, to a terminal or the journal, when that
 * file's directory is not ours to create files in, and off Linux, where
 * /proc does not name our stderr.  A file renamed or removed since we opened
 * it is not followed, as a new one in its place would be written next to.
 */
static char *
standby_log_path(const char *dir)
{
	char		target[MAXPGPATH];
	char		logdir[MAXPGPATH];
	ssize_t		len;
	struct stat ours;
	struct stat named;

	len = readlink("/proc/self/fd/2", target, sizeof(target) - 1);
	if (len > 0 && len < MAXPGPATH - 32)
	{
		target[len] = '\0';
		strlcpy(logdir, target, sizeof(logdir));
		get_parent_directory(logdir);

		if (is_absolute_path(target) &&
			fstat(STDERR_FILENO, &ours) == 0 && S_ISREG(ours.st_mode) &&
			stat(target, &named) == 0 &&
			named.st_dev == ours.st_dev && named.st_ino == ours.st_ino &&
			access(logdir, W_OK | X_OK) == 0)
		{
			size_t		baselen = strlen(target);

			if (baselen > 4 && strcmp(target + baselen - 4, ".log") == 0)
				baselen -= 4;
			return psprintf("%.*s-standby.log", (int) baselen, target);
		}
	}

	return psprintf("%s.log", dir);
}

/*
 * standby_parent_usable
 *		Check that the parent directory of the standby directory dir exists
 *		and that we may write to it, and say why not if not.
 *
 * The standby is built there, and its log, logfile, may be next to it; see
 * standby_log_path().  The shell opens that log before every command we run.
 * Without this check, a parent we cannot write to shows up as whichever of
 * pg_basebackup or pg_ctl happens to run first failing.
 *
 * A missing parent is refused, not created.  ALTER SYSTEM refuses a standby
 * directory that does not exist (see check_dbblue_standby_directory()), and
 * the same must hold for what that check never sees: a value read from the
 * configuration file, the default "<DataDir>_standby", or a directory
 * removed since.  A typo must not quietly grow a new directory tree and a
 * full copy of the database -- which pg_mkdir_p() in seed_standby_tde_dir()
 * would otherwise do, but only when WAL is encrypted.
 */
static bool
standby_parent_usable(const char *dir, const char *logfile)
{
	char		parent[MAXPGPATH];
	char		logdir[MAXPGPATH];
	struct stat st;

	strlcpy(parent, dir, sizeof(parent));
	get_parent_directory(parent);
	strlcpy(logdir, logfile, sizeof(logdir));
	get_parent_directory(logdir);

	if (stat(parent, &st) != 0)
	{
		if (errno == ENOENT)
			ereport(WARNING,
					(errmsg("dbblue create standby: cannot use standby directory \"%s\": parent directory \"%s\" does not exist",
							dir, parent),
					 errhint("Create it, or point dbblue_standby_directory elsewhere.")));
		else
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("dbblue create standby: could not access directory \"%s\": %m",
							parent)));
		return false;
	}

	if (!S_ISDIR(st.st_mode))
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: cannot use standby directory \"%s\": \"%s\" is not a directory",
						dir, parent)));
		return false;
	}

	if (access(parent, W_OK | X_OK) != 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: cannot use standby directory \"%s\": the server cannot write to its parent directory \"%s\": %m",
						dir, parent),
				 strcmp(logdir, parent) == 0 ?
				 errhint("The standby's log file, \"%s\", is written there as well.",
						 logfile) : 0));
		return false;
	}

	return true;
}

/*
 * stop_standby
 *		Stop the standby postmaster in dir, if it is running.  Returns true
 *		once no standby runs there.
 *
 * One whose postmaster.pid cannot be told about -- the file unreadable, or
 * the /proc entry of the process it names refused us -- may well be running
 * still, and is not reported stopped: vet_existing_standby() removes the
 * standby's files once this says it has stopped, and would remove them
 * under a live postmaster, whose processes would then write into the copy
 * built there next.  The start path treats it so too; see
 * run_standby_tick().
 */
static bool
stop_standby(const char *dir, const char *logfile)
{
	char		binpath[MAXPGPATH];
	char	   *qbin;
	char	   *qdir;
	char	   *cmd;
	bool		ok;

	switch (standby_pid_state(dir))
	{
		case STANDBY_PID_NONE:
		case STANDBY_PID_GONE:
		case STANDBY_PID_OTHER:
			/* surely not running */
			return true;
		case STANDBY_PID_UNKNOWN:
			ereport(WARNING,
					(errmsg("dbblue create standby: cannot tell whether the standby in \"%s\" is running, so it is left as it is",
							dir),
					 errhint("Check that the server can read \"%s/postmaster.pid\" and the /proc entry of the process it names.",
							 dir)));
			return false;
		case STANDBY_PID_RUNNING:
			break;
	}

	resolve_bin_path("pg_ctl", binpath, sizeof(binpath));
	qbin = shell_quote(binpath);
	qdir = shell_quote(dir);
	cmd = psprintf("%s -D %s -m fast -w -t 60 stop", qbin, qdir);

	ok = run_shell(cmd, logfile, "pg_ctl stop");

	pfree(cmd);
	pfree(qdir);
	pfree(qbin);
	return ok;
}

/*
 * data_dir_file_path
 *		The absolute path the file <DataDir>/name holds, palloc'd, or NULL if
 *		the file is missing or holds no absolute path.
 */
static char *
data_dir_file_path(const char *name)
{
	char		path[MAXPGPATH];
	char		line[MAXPGPATH];
	FILE	   *fp;

	snprintf(path, sizeof(path), "%s/%s", DataDir, name);
	fp = fopen(path, "r");
	if (fp == NULL)
		return NULL;
	if (fgets(line, sizeof(line), fp) == NULL)
		line[0] = '\0';
	fclose(fp);

	line[strcspn(line, "\n")] = '\0';
	return is_absolute_path(line) ? pstrdup(line) : NULL;
}

/*
 * previous_standby_directory
 *		The standby directory <DataDir>/dbblue_standby.dir names, palloc'd,
 *		or NULL if the file is missing or holds no absolute path.
 */
static char *
previous_standby_directory(void)
{
	return data_dir_file_path(DBBLUE_STANDBY_DIR_FILE);
}

/*
 * standby_slot_owner
 *		The standby directory our replication slot was made for, as
 *		<DataDir>/dbblue_standby.slot names it, palloc'd, or NULL if that is
 *		not known.
 */
static char *
standby_slot_owner(void)
{
	return data_dir_file_path(DBBLUE_STANDBY_SLOT_FILE);
}

/*
 * record_standby_slot_owner
 *		Remember that our replication slot is, from now on, the one made for
 *		the standby in dir.  Reports a WARNING and returns false on failure.
 *
 * Called just before the build in dir makes the slot: from the moment the
 * slot of the standby before has been dropped, any slot of that name is
 * dir's, whether the build then succeeds or not.
 */
static bool
record_standby_slot_owner(const char *dir)
{
	char	   *contents = psprintf("%s\n", dir);
	bool		ok = write_data_dir_file(DBBLUE_STANDBY_SLOT_FILE, contents);

	pfree(contents);
	return ok;
}

/*
 * adopt_legacy_slot_owner
 *		Record which directory our replication slot was made for, if it was
 *		made by a version of this worker that did not record it.
 *
 * Such a version made the slot in a build into the directory it then
 * managed, and wrote that directory to dbblue_standby.dir first, as
 * retire_previous_standby() still does.  So, read before this tick's
 * retire_previous_standby() rewrites it, dbblue_standby.dir names the
 * slot's directory -- or, if a change of dbblue_standby_directory was never
 * followed by a build, one the slot was not made for.  That error rebuilds a
 * standby that could have resumed, which costs a copy but serves no stale
 * data.  Without either file, nothing is known, and nothing recorded.
 */
static void
adopt_legacy_slot_owner(void)
{
	char	   *owner = standby_slot_owner();
	char	   *last;

	if (owner != NULL)
	{
		pfree(owner);
		return;
	}
	if (standby_slot_state() == STANDBY_SLOT_ABSENT)
		return;

	last = previous_standby_directory();
	if (last == NULL)
		return;
	(void) record_standby_slot_owner(last);
	pfree(last);
}

/*
 * retire_previous_standby
 *		If the standby directory last managed is not dir, stop the standby of
 *		ours still running there, and remember dir from now on.  Returns false
 *		if that standby could not be stopped, or dir not remembered.
 *
 * Nothing else would ever stop it: once dbblue_standby_directory changes,
 * every tick looks at the new directory only.  Yet the old standby goes on
 * streaming from our one replication slot, so drop_standby_slot() refuses to
 * make way for the new one, which is then never built.  Or, if the old one
 * was between connections when we looked -- as across a restart of ours --
 * the new one is built, and the two take turns at the slot, whichever is left
 * out serving ever staler reads.
 *
 * Its files are left in place: a setting changed by mistake must not cost a
 * copy of the database.  Nor is a promoted or foreign cluster stopped; it
 * does not stream from our slot, and is not ours to stop.
 */
static bool
retire_previous_standby(const char *dir)
{
	char	   *olddir = previous_standby_directory();
	char	   *contents;
	bool		ok;

	/*
	 * The same directory spelled another way -- through a symbolic link, say
	 * -- is no change: its standby is not stopped, nor named as one to
	 * remove, which would be the one running.
	 */
	if (olddir != NULL && same_directory(olddir, dir))
	{
		pfree(olddir);
		return true;
	}

	if (olddir != NULL)
	{
		uint64		their_sysid = 0;

		/* the port it names is the old standby's */
		forget_standby_port();

		if (standby_has_data(olddir) && standby_is_running(olddir) &&
			standby_identity(olddir, &their_sysid) == STANDBY_OURS)
		{
			char	   *oldlog = standby_log_path(olddir);

			ok = stop_standby(olddir, oldlog);
			pfree(oldlog);
			if (!ok)
			{
				pfree(olddir);
				return false;
			}

			ereport(LOG,
					(errmsg("dbblue create standby: stopped the standby in \"%s\", as dbblue_standby_directory now names \"%s\"",
							olddir, dir),
					 errhint("Its files have been left in place. Remove \"%s\" once it is no longer needed.",
							 olddir)));
		}
		pfree(olddir);
	}

	contents = psprintf("%s\n", dir);
	ok = write_data_dir_file(DBBLUE_STANDBY_DIR_FILE, contents);
	pfree(contents);
	return ok;
}

static bool standby_copyable(void);
static bool standby_has_room(const char *dir, bool counting_old);

/*
 * standby_lead
 *		Does the standby in dir hold WAL that we do not have?  Sets *their_lsn
 *		and *their_tli to how far, and on which timeline, it had replayed, and
 *		*our_lsn and *our_tli to how far we have flushed, and on which.
 *
 * It does after we were restored from a physical backup, with or without
 * the WAL archived since, to a point older than what it had replayed: its
 * data is then newer than ours, and may be the only copy of what was written
 * since that point.  Nothing else tells: such a backup holds no replication
 * slot, as pg_basebackup and the backup tools copy none, so ours is gone,
 * just as when it was dropped by hand or by dbblue_create_standby = off, and
 * the standby can no longer stream either way.  But then the standby holds
 * nothing we lack, and is rebuilt; this one must not be.
 *
 * It holds WAL we lack if the timeline it replayed on is not in our history,
 * or if it replayed past where that timeline ends for us: where we switched
 * from it, or for our own timeline how far we have flushed.  A restore to a
 * point in time switches timeline where its recovery ends, so the standby
 * replayed past our switch point; one that only replays the WAL the backup
 * holds stays on its timeline, and we have flushed less than the standby
 * replayed -- until we write more, so the answer must be kept; see
 * keep_standby_ahead().
 *
 * How far it replayed is read from its pg_control, which it rewrites as it
 * goes: its minimum recovery point, which a standby moves up to its replay
 * position whenever it writes out a changed page, as its shutdown does, or
 * else its latest restartpoint.  For a running standby that is how far it
 * had replayed at least; WAL received but not yet replayed is not counted.
 */
static StandbyLead
standby_lead(const char *dir, XLogRecPtr *their_lsn, TimeLineID *their_tli,
			 XLogRecPtr *our_lsn, TimeLineID *our_tli)
{
	ControlFileData control;
	List	   *history;
	ListCell   *lc;
	bool		found = false;
	XLogRecPtr	end = InvalidXLogRecPtr;

	if (!read_control_file(dir, &control))
		return STANDBY_LEAD_UNKNOWN;

	if (control.minRecoveryPoint > control.checkPoint &&
		control.minRecoveryPointTLI != 0)
	{
		*their_lsn = control.minRecoveryPoint;
		*their_tli = control.minRecoveryPointTLI;
	}
	else
	{
		*their_lsn = control.checkPoint;
		*their_tli = control.checkPointCopy.ThisTimeLineID;
	}

	*our_lsn = GetFlushRecPtr(our_tli);

	history = readTimeLineHistory(*our_tli);
	foreach(lc, history)
	{
		TimeLineHistoryEntry *tle = (TimeLineHistoryEntry *) lfirst(lc);

		if (tle->tli == *their_tli)
		{
			found = true;
			end = (tle->tli == *our_tli) ? *our_lsn : tle->end;
			break;
		}
	}
	list_free_deep(history);

	if (!found || *their_lsn > end)
		return STANDBY_LEAD_AHEAD;
	return STANDBY_LEAD_NONE;
}

/*
 * keep_standby_ahead
 *		Stop the standby in dir, which holds WAL we do not have, and keep it
 *		for the operator: neither started, reported, nor deleted, until
 *		whoever restored us has decided which copy to go on with.
 *
 * Kept for good, by "<dir>.kept", next to it: once we have written more WAL
 * than it replayed, on the same timeline, nothing would tell any more, and
 * the next check would take it for one that is merely behind.  The marker
 * goes once the operator has removed it, or the standby's files, which have
 * a new standby built; see run_standby_tick().
 *
 * Returns false if it could not be stopped or marked: then it is not deleted
 * either, and the next tick tries again.
 */
static bool
keep_standby_ahead(const char *dir, const char *logfile,
				   XLogRecPtr their_lsn, TimeLineID their_tli,
				   XLogRecPtr our_lsn, TimeLineID our_tli)
{
	char	   *marker = standby_kept_marker_path(dir);
	bool		ok;

	forget_standby_port();
	ok = stop_standby(dir, logfile) && write_marker_file(marker, dir);

	ereport(WARNING,
			(errmsg("dbblue create standby: the standby in \"%s\" holds changes this server does not have, so it is stopped and kept, not rebuilt",
					dir),
			 errdetail("It had replayed up to %X/%08X on timeline %u; this server has flushed up to %X/%08X on timeline %u, and its history does not reach that far. This server was most likely restored from a backup older than the standby's data.",
					   LSN_FORMAT_ARGS(their_lsn), their_tli,
					   LSN_FORMAT_ARGS(our_lsn), our_tli),
			 errhint("If this server was restored by mistake, stop it, then start the standby with \"pg_ctl -D %s start\" and promote it with \"pg_ctl -D %s promote\". If the restore was meant, remove the contents of \"%s\" and the file \"%s\" to have a new standby built.",
					 dir, dir, dir, marker)));
	pfree(marker);
	return ok;
}

/*
 * vet_existing_standby
 *		Check that the cluster in dir is a standby we can keep using.
 *
 * Returns true if it is, or if it was not but has been cleared away for
 * run_standby_tick() to rebuild; false if it is unusable and must be left
 * for the operator, after saying why, or kept until a new one can be built,
 * in which case *waiting is set: that is no failure, and the next tick looks
 * again, as run_standby_tick() does while it waits to build one.
 *
 * Only a standby of ours is ever stopped or deleted here, and only once our
 * replication slot has been invalidated or is gone.  Invalidated, it fell
 * more than max_slot_wal_keep_size behind, or its slot went unused for
 * longer than idle_replication_slot_timeout; the WAL it needs is gone, and it
 * would otherwise sit there forever -- alive, so never restarted, serving
 * ever staler reads.  Gone, it was dropped by dbblue_create_standby = off,
 * by hand, or with the rest of a data directory restored from a backup, and
 * the standby, whose primary_slot_name still names it, can never connect;
 * nor is there anything left to keep the WAL it would need to catch up.
 * Everything it holds is then also here, so nothing is lost by building it
 * again -- but not when we were restored from a backup older than its data,
 * which also leaves us without the slot: that standby is stopped and kept
 * instead, as is one whose slot is still there; see standby_lead().
 * Unless it cannot be built again, as max_slot_wal_keep_size is -1: it is
 * then only stopped, and kept until a limit is set.
 *
 * A slot of our slot's name may also be there, but made for a standby in
 * another directory, as dbblue_standby.slot tells: dbblue_standby_directory
 * pointed elsewhere, a standby was built there, and the setting has since
 * been pointed back here.  That build dropped the slot this standby streamed
 * through, and the WAL it still needs went unkept from then on, so it is
 * gone for good after a checkpoint or two.  Taken for ours, as the name
 * alone would have it, the standby would be started accepting connections --
 * the backlog that decides otherwise is measured from the slot, that is from
 * the other standby -- and serve Odoo its old data until it was fenced for
 * not streaming, and stay fenced from then on, never rebuilt, while the slot
 * held back WAL.  It is rebuilt as if its slot were gone, which it is.  Not
 * when the slot is in use, though: then a standby in the other directory
 * still runs, and is left to the operator.
 *
 * A directory that is not our standby is not ours to delete, whatever it
 * holds: a different cluster may be the last copy of a primary that is gone,
 * a promoted one is somebody's primary now, and one streaming from us but not
 * through our slot is a standby somebody set up by hand.  We neither start
 * nor report any of them, which would send read-only traffic to the wrong
 * server, or to one we do not look after.  Our slot
 * is dropped once our standby has been promoted, though: nothing will stream
 * from it again, and it would hold back WAL until max_slot_wal_keep_size.
 */
static bool
vet_existing_standby(const char *dir, const char *logfile, bool *waiting)
{
	uint64		their_sysid = 0;
	StandbySlotState slot_state;
	char	   *slot_owner = NULL;

	switch (standby_identity(dir, &their_sysid))
	{
		case STANDBY_OURS:
			break;
		case STANDBY_PROMOTED:
			forget_standby_port();
			ereport(WARNING,
					(errmsg("dbblue create standby: \"%s\" is no longer a standby of this server",
							dir),
					 errdetail("It has been promoted, and is now a primary in its own right; this server may be the old primary of that failover."),
					 errhint("If this server is to stay the primary, remove \"%s\" to have a new standby built. Otherwise turn dbblue_create_standby off here, and make this server a standby of the new primary.",
							 dir)));
			/* a primary never streams from us; the slot would only hold back */
			(void) drop_standby_slot();
			return false;
		case STANDBY_FOREIGN:
			forget_standby_port();
			ereport(WARNING,
					(errmsg("dbblue create standby: \"%s\" holds a different database cluster, not a standby of this server",
							dir),
					 errdetail("Its system identifier is %" PRIu64 ", this server's is %" PRIu64 ".",
							   their_sysid, GetSystemIdentifier()),
					 errhint("It is most likely the standby of a cluster that this data directory held before. Remove it, or point dbblue_standby_directory elsewhere, to have a standby of this server built.")));
			return false;
		case STANDBY_OTHER_PRIMARY:
			{
				char	   *their_host = NULL;
				char	   *their_port = NULL;
				char	   *our_host = replication_host();

				/*
				 * Our own standby after our port or socket directory changed
				 * looks just the same as a copy's, and is not taken for ours
				 * without proof: a copy of our data directory carries every
				 * mark of ours.  But it needs no rebuild, only to be pointed
				 * at us again, so say how, with the address a standby built
				 * now would get.  The slot still holds what it needs to
				 * catch up.  A reload makes us look again at once, rather
				 * than after the wait failure_retry_delay() may have reached.
				 */
				forget_standby_port();
				(void) standby_follows_us(dir, &their_host, &their_port);
				ereport(WARNING,
						(errmsg("dbblue create standby: \"%s\" is a standby of another server, not of this one",
								dir),
						 errdetail("Its primary_conninfo connects to port %s on \"%s\"; this server listens on port %d.",
								   their_port ? their_port : "?",
								   their_host ? their_host : "?",
								   PostPortNumber),
						 errhint("This server is most likely a copy of that one: point dbblue_standby_directory elsewhere, or turn dbblue_create_standby off here. If instead this server's port or socket directory has changed, keep the standby by setting port=%d and host=%s in primary_conninfo in \"%s/%s\", then reload the configuration (SELECT pg_reload_conf()); or remove \"%s\" to have a new standby built.",
								 PostPortNumber, our_host,
								 dir, PG_AUTOCONF_FILENAME, dir)));
				pfree(our_host);
				if (their_host)
					pfree(their_host);
				if (their_port)
					pfree(their_port);
			}
			return false;
		case STANDBY_NOT_BUILT:
			{
				char	   *their_slot = standby_conf_value(dir, "primary_slot_name");

				forget_standby_port();
				ereport(WARNING,
						(errmsg("dbblue create standby: \"%s\" holds a standby of this server that dbblue_create_standby did not build, and is left alone",
								dir),
						 (their_slot && their_slot[0]) ?
						 errdetail("It streams through replication slot \"%s\", while a standby built here streams through \"%s\".",
								   their_slot, DBBLUE_STANDBY_SLOT) :
						 errdetail("It streams without a replication slot, while a standby built here streams through \"%s\".",
								   DBBLUE_STANDBY_SLOT),
						 errhint("Point dbblue_standby_directory to an empty directory to have a standby built there, or turn dbblue_create_standby off.")));
				if (their_slot)
					pfree(their_slot);
			}
			return false;
		case STANDBY_UNREADABLE:
			/*
			 * read_system_identifier() has said why.  Not known to be ours,
			 * it is neither stopped nor watched; see
			 * watch_running_standby().  So it is not reported either, and
			 * whoever reads from it is told to look.
			 */
			forget_standby_port();
			ereport(WARNING,
					(errmsg("dbblue create standby: cannot tell whether \"%s\" holds a standby of this server, so it is no longer reported or watched",
							dir),
					 errhint("If a server runs there, Odoo may still read from it, with nothing to stop it falling behind: check it, and stop it if it is not needed.")));
			return false;
	}

	/* kept earlier as holding changes we lack; see keep_standby_ahead() */
	switch (standby_kept(dir))
	{
		case STANDBY_KEPT_NO:
			break;
		case STANDBY_KEPT_YES:
			{
				char	   *marker = standby_kept_marker_path(dir);

				forget_standby_port();
				ereport(WARNING,
						(errmsg("dbblue create standby: the standby in \"%s\" is kept, as it held changes this server did not have, and is neither started nor rebuilt",
								dir),
						 errhint("Remove the contents of \"%s\" and the file \"%s\" to have a new standby built.",
								 dir, marker)));
				pfree(marker);
			}
			return false;
		case STANDBY_KEPT_UNKNOWN:
			/* standby_kept() has said why; left alone as if kept */
			forget_standby_port();
			return false;
	}

	slot_state = standby_slot_state();
	if (slot_state == STANDBY_SLOT_IDLE || slot_state == STANDBY_SLOT_ACTIVE)
	{
		/* unknown, as from an earlier version, is taken for ours */
		slot_owner = standby_slot_owner();
		if (slot_owner == NULL || same_directory(slot_owner, dir))
		{
			if (slot_owner)
				pfree(slot_owner);

			/*
			 * A slot that came back with the rest of a copy of us -- a file
			 * system snapshot, say -- is there, but it cannot serve a standby
			 * that replayed past where we are, which would meanwhile serve
			 * Odoo data we do not have.  One that streams is not ahead.
			 */
			if (slot_state == STANDBY_SLOT_IDLE)
			{
				XLogRecPtr	their_lsn,
							our_lsn;
				TimeLineID	their_tli,
							our_tli;

				if (standby_lead(dir, &their_lsn, &their_tli,
								 &our_lsn, &our_tli) == STANDBY_LEAD_AHEAD)
				{
					(void) keep_standby_ahead(dir, logfile, their_lsn,
											  their_tli, our_lsn, our_tli);
					return false;
				}
			}
			return true;
		}

		if (slot_state == STANDBY_SLOT_ACTIVE)
		{
			forget_standby_port();
			ereport(WARNING,
					(errmsg("dbblue create standby: replication slot \"%s\" was made for the standby in \"%s\", which still streams through it, not for the standby in \"%s\"",
							DBBLUE_STANDBY_SLOT, slot_owner, dir),
					 errhint("Stop the standby in \"%s\". The standby in \"%s\" is then built anew, as it can no longer catch up.",
							 slot_owner, dir)));
			pfree(slot_owner);
			return false;
		}

		slot_state = STANDBY_SLOT_REPLACED;
	}

	/* it cannot stream from us any more, so none is to read from it */
	forget_standby_port();

	/*
	 * Nor is it deleted, nor kept merely until a limit is set, if it holds
	 * changes we do not: we were restored from a backup older than its data.
	 * Stopped first, so that its pg_control tells how far it replayed.
	 */
	{
		XLogRecPtr	their_lsn,
					our_lsn;
		TimeLineID	their_tli,
					our_tli;

		if (!stop_standby(dir, logfile))
		{
			if (slot_owner)
				pfree(slot_owner);
			return false;
		}

		switch (standby_lead(dir, &their_lsn, &their_tli, &our_lsn, &our_tli))
		{
			case STANDBY_LEAD_NONE:
				break;
			case STANDBY_LEAD_AHEAD:
				(void) keep_standby_ahead(dir, logfile, their_lsn, their_tli,
										  our_lsn, our_tli);
				if (slot_owner)
					pfree(slot_owner);
				return false;
			case STANDBY_LEAD_UNKNOWN:
				/* read_control_file() has said why; not deleted unseen */
				if (slot_owner)
					pfree(slot_owner);
				return false;
		}
	}

	/*
	 * Nor could a new one be built while slots may hold back WAL without
	 * limit; see run_standby_tick().  Deleted now, the standby would be gone
	 * with none to take its place.  Its files are kept until a limit is set,
	 * and it is stopped meanwhile: it no longer receives anything, and would
	 * serve ever staler reads.
	 */
	if (max_slot_wal_keep_size_mb < 0)
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: not rebuilding the standby in \"%s\", as max_slot_wal_keep_size is -1",
						dir),
				 slot_state == STANDBY_SLOT_INVALIDATED ?
				 errdetail("Replication slot \"%s\" has been invalidated, so the standby can no longer stream. It is stopped, and its files are kept until a limit is set.",
						   DBBLUE_STANDBY_SLOT) :
				 slot_state == STANDBY_SLOT_REPLACED ?
				 errdetail("Replication slot \"%s\" was made for the standby in \"%s\", so this standby can no longer stream. It is stopped, and its files are kept until a limit is set.",
						   DBBLUE_STANDBY_SLOT, slot_owner) :
				 errdetail("Replication slot \"%s\" does not exist, so the standby can no longer stream. It is stopped, and its files are kept until a limit is set.",
						   DBBLUE_STANDBY_SLOT),
				 errhint("Set a limit, such as twice max_wal_size: ALTER SYSTEM SET max_slot_wal_keep_size = '%" PRId64 "MB'; SELECT pg_reload_conf();",
						 (int64) max_wal_size_mb * 2)));
		if (slot_owner)
			pfree(slot_owner);
		(void) stop_standby(dir, logfile);
		return false;
	}

	/*
	 * Nor is it deleted while no new one could be built in its place: the
	 * build would refuse to copy a cluster with tablespaces, or one there is
	 * no room for, and there would be no standby at all, where there was at
	 * least an old copy to look at or promote.  The room it frees counts.
	 * Kept stopped, it waits as the build would; each check says why once.
	 */
	if (!standby_copyable() || !standby_has_room(dir, true))
	{
		if (!old_standby_kept_noted)
		{
			ereport(LOG,
					(errmsg("dbblue create standby: keeping the old standby in \"%s\", stopped, until a new one can be built there",
							dir),
					 errdetail("It can no longer stream from this server, and is deleted only once this server has no tablespaces and there is room for a new copy; the warning before says which is missing.")));
			old_standby_kept_noted = true;
		}
		if (slot_owner)
			pfree(slot_owner);
		*waiting = true;
		return false;
	}
	old_standby_kept_noted = false;

	switch (slot_state)
	{
		case STANDBY_SLOT_IDLE:
		case STANDBY_SLOT_ACTIVE:
			/* returned above */
			break;
		case STANDBY_SLOT_REPLACED:
			ereport(WARNING,
					(errmsg("dbblue create standby: replication slot \"%s\" was made for the standby in \"%s\", not for this one, rebuilding the standby in \"%s\"",
							DBBLUE_STANDBY_SLOT, slot_owner, dir),
					 errdetail("The slot this standby streamed through was dropped when the standby in \"%s\" was built, and the WAL it still needs has not been kept for it since. Started, it could never catch up, and would serve its old data meanwhile.",
							   slot_owner)));
			break;
		case STANDBY_SLOT_INVALIDATED:
			{
				/*
				 * Say why, as the cure differs: a standby that fell behind
				 * needs a larger max_slot_wal_keep_size, while one whose slot
				 * went unused -- paused, or stopped -- needs a longer
				 * idle_replication_slot_timeout, or none, and raising the
				 * former would only have the same happen again.
				 */
				ReplicationSlotInvalidationCause cause = standby_slot_invalidation();

				if (cause == RS_INVAL_IDLE_TIMEOUT)
					ereport(WARNING,
							(errmsg("dbblue create standby: replication slot \"%s\" has been invalidated, rebuilding the standby in \"%s\"",
									DBBLUE_STANDBY_SLOT, dir),
							 errdetail("The slot went unused for longer than idle_replication_slot_timeout, as it does while the standby is paused or stopped, and the WAL the standby still needed has been removed."),
							 errhint("To keep the standby across such pauses, raise idle_replication_slot_timeout, or set it to 0.")));
				else if (cause == RS_INVAL_WAL_REMOVED)
					ereport(WARNING,
							(errmsg("dbblue create standby: replication slot \"%s\" has been invalidated, rebuilding the standby in \"%s\"",
									DBBLUE_STANDBY_SLOT, dir),
							 errdetail("The standby fell more than max_slot_wal_keep_size behind, and the WAL it still needed has been removed.")));
				else
					ereport(WARNING,
							(errmsg("dbblue create standby: replication slot \"%s\" has been invalidated, rebuilding the standby in \"%s\"",
									DBBLUE_STANDBY_SLOT, dir),
							 errdetail("The slot was invalidated because of \"%s\".",
									   GetSlotInvalidationCauseName(cause))));
			}
			break;
		case STANDBY_SLOT_ABSENT:
			ereport(WARNING,
					(errmsg("dbblue create standby: replication slot \"%s\" does not exist, rebuilding the standby in \"%s\"",
							DBBLUE_STANDBY_SLOT, dir),
					 errdetail("The standby streams through that slot, and cannot connect without it.")));
			break;
	}
	if (slot_owner)
		pfree(slot_owner);

	if (!stop_standby(dir, logfile))
		return false;

	/*
	 * Removing a whole standby takes a while, and the rebuild cannot start
	 * before the next startup anyway; it finds the slot still invalidated,
	 * or still missing.
	 */
	if (ShutdownRequestPending)
		return false;

	/* the directory itself may be the operator's, with its permissions */
	if (!rmtree(dir, false))
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: could not remove the contents of \"%s\"",
						dir)));
		return false;
	}

	/* the build drops the invalidated slot before making a new one */
	return true;
}

/*
 * add_directory_size
 *		Add to *size the bytes in the files under path that pg_basebackup
 *		copies; top says whether path is our data directory itself.
 *
 * pg_wal is left out: -X stream sends only the WAL written from the start
 * of the copy on, which standby_has_room() allows for separately.  So are
 * temporary files and replication slots, which pg_basebackup skips too.
 * Symbolic links are not followed, so tablespaces are not counted.  A file
 * that vanishes while we look, as temporary ones do, is simply not counted.
 */
static void
add_directory_size(const char *path, bool top, uint64 *size)
{
	DIR		   *d;
	struct dirent *de;

	d = opendir(path);
	if (d == NULL)
		return;

	while ((de = readdir(d)) != NULL)
	{
		char		sub[MAXPGPATH];
		struct stat st;

		if (strcmp(de->d_name, ".") == 0 ||
			strcmp(de->d_name, "..") == 0 ||
			strncmp(de->d_name, PG_TEMP_FILE_PREFIX,
					strlen(PG_TEMP_FILE_PREFIX)) == 0)
			continue;
		if (top &&
			(strcmp(de->d_name, XLOGDIR) == 0 ||
			 strcmp(de->d_name, PG_REPLSLOT_DIR) == 0))
			continue;

		snprintf(sub, sizeof(sub), "%s/%s", path, de->d_name);
		if (lstat(sub, &st) != 0)
			continue;
		if (S_ISDIR(st.st_mode))
			add_directory_size(sub, false, size);
		else if (S_ISREG(st.st_mode))
			*size += st.st_size;
	}
	closedir(d);
}

/*
 * pretty_size
 *		bytes as "<n> MB", or "<n.n> GB" from a gigabyte up, palloc'd.
 */
static char *
pretty_size(uint64 bytes)
{
	if (bytes >= (uint64) 1024 * 1024 * 1024)
		return psprintf("%.1f GB", bytes / (1024.0 * 1024.0 * 1024.0));
	return psprintf("%" PRIu64 " MB", bytes / (1024 * 1024));
}

/*
 * standby_has_room
 *		Check that the filesystem the standby directory dir is to be built on
 *		has room for a copy of this cluster.  Returns false, having warned
 *		about it, if not.
 *
 * Without the check, pg_basebackup copies until the disk is full.  When that
 * disk holds our pg_wal too, as with the default "<DataDir>_standby" it
 * does, our next WAL write fails and we PANIC; the failed copy is removed,
 * we come back, and so does this worker, its count of failures back at zero,
 * to start the same copy again 10 seconds later.
 *
 * The copy needs our data directory, as add_directory_size() counts it, and
 * max_wal_size more for the WAL streamed during the copy and kept by the
 * standby after it.  If the standby shares a filesystem with our data or our
 * pg_wal, a tenth of that filesystem, or twice max_wal_size if more, must be
 * left free besides: a copy that only just fits would leave us no room to
 * grow, and the slot may hold back WAL up to max_slot_wal_keep_size, twice
 * max_wal_size as initdb's auto-tune sets it.
 *
 * With counting_old, dir still holds an old standby, to be deleted for the
 * new one: the room its files take counts as free.
 *
 * Counting our data directory means reading all of it, so while there is no
 * room this is done only once a minute, and the warning given only once,
 * until there is room or the configuration is reloaded.  If the free space
 * cannot be found out at all, the copy goes ahead, as it did before.
 */
static bool
standby_has_room(const char *dir, bool counting_old)
{
	char		target[MAXPGPATH];
	char		waldir[MAXPGPATH];
	struct stat st;
	struct stat ours;
	struct statvfs fs;
	TimestampTz now;
	uint64		copy_size = 0;
	uint64		wal_size;
	uint64		needed;
	uint64		reserve = 0;
	uint64		avail;
	uint64		old_size = 0;
	bool		shared;
	char	   *s_copy;
	char	   *s_avail;
	char	   *s_reserve;

	now = GetCurrentTimestamp();
	if (now < space_recheck_at)
		return false;

	/* the directory itself if it exists, empty; else the parent it goes in */
	strlcpy(target, dir, sizeof(target));
	if (stat(target, &st) != 0)
		get_parent_directory(target);

	if (stat(target, &st) != 0 || statvfs(target, &fs) != 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("dbblue create standby: could not determine the free disk space in \"%s\": %m",
						target),
				 errdetail("The standby is built without checking that it fits.")));
		return true;
	}

	snprintf(waldir, sizeof(waldir), "%s/%s", DataDir, XLOGDIR);
	shared = (stat(DataDir, &ours) == 0 && ours.st_dev == st.st_dev) ||
		(stat(waldir, &ours) == 0 && ours.st_dev == st.st_dev);

	add_directory_size(DataDir, true, &copy_size);
	wal_size = (uint64) max_wal_size_mb * 1024 * 1024;
	needed = copy_size + wal_size;
	if (shared)
	{
		reserve = Max((uint64) fs.f_blocks * fs.f_frsize / 10, 2 * wal_size);
		needed += reserve;
	}
	avail = (uint64) fs.f_bavail * fs.f_frsize;

	/* the whole of it, its pg_wal included, which goes with it */
	if (counting_old)
		add_directory_size(dir, false, &old_size);
	avail += old_size;

	if (avail >= needed)
	{
		space_short_warned = false;
		return true;
	}

	space_recheck_at = TimestampTzPlusMilliseconds(now,
												   DBBLUE_STANDBY_SPACE_RECHECK_MS);
	if (space_short_warned)
		return false;
	space_short_warned = true;

	s_copy = pretty_size(copy_size + wal_size);
	s_avail = pretty_size(avail);
	s_reserve = pretty_size(reserve);
	ereport(WARNING,
			(errmsg("dbblue create standby: not enough free disk space to build the standby in \"%s\"",
					dir),
			 shared ?
			 errdetail("The copy needs about %s, and %s is free there%s.  This server's data is on the same filesystem, so %s more is kept free for it.",
					   s_copy, s_avail,
					   old_size > 0 ? ", counting the old standby's files" : "",
					   s_reserve) :
			 errdetail("The copy needs about %s, and %s is free there%s.",
					   s_copy, s_avail,
					   old_size > 0 ? ", counting the old standby's files" : ""),
			 errhint("Free up disk space, or point dbblue_standby_directory to a directory on another filesystem.  The check is repeated every minute.")));
	pfree(s_copy);
	pfree(s_avail);
	pfree(s_reserve);
	return false;
}

/*
 * standby_copyable
 *		Check that pg_basebackup can copy this cluster to a standby on this
 *		host at all.  Returns false, having warned about it, if not.
 *
 * It cannot if we have a tablespace.  In plain format, pg_basebackup writes
 * each one to the directory it has here, unless told otherwise with -T, and
 * on the same host that is our own: it finds it not empty and gives up.  Not
 * before -c fast has forced a checkpoint on us, though, and the failure would
 * be retried for as long as we run, a checkpoint each time, with a hint to fix
 * what cannot be fixed.  So we say why once, until the tablespaces are gone or
 * the configuration is reloaded, and build the standby once they are gone.
 * If pg_tblspc cannot be read, the copy goes ahead, as it did before.
 */
static bool
standby_copyable(void)
{
	char		path[MAXPGPATH];
	DIR		   *d;
	struct dirent *de;
	bool		none = true;

	snprintf(path, sizeof(path), "%s/%s", DataDir, PG_TBLSPC_DIR);
	d = opendir(path);
	if (d == NULL)
		return true;

	while ((de = readdir(d)) != NULL)
	{
		if (strcmp(de->d_name, ".") != 0 && strcmp(de->d_name, "..") != 0)
		{
			none = false;
			break;
		}
	}
	closedir(d);

	if (none)
	{
		tablespace_warned = false;
		return true;
	}

	if (!tablespace_warned)
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: cannot build a standby of this server, as it has tablespaces"),
				 errdetail("pg_basebackup would write each tablespace to the directory it has on this server, which is in use by this server."),
				 errhint("Move what those tablespaces hold to pg_default and drop them, or set up the standby by hand.")));
		tablespace_warned = true;
	}
	return false;
}

/*
 * set_standby_aside
 *		Act on dbblue_create_standby = paused, or off if drop_slot: stop our
 *		standby, stop reporting its port, and if off, drop our replication
 *		slot.  Returns false if any of that failed.
 *
 * Paused, the slot is kept, holding WAL from where the standby stopped, so
 * that turned on again it resumes streaming from there -- unless it was paused
 * for longer than max_slot_wal_keep_size lasts, and the slot invalidated, in
 * which case vet_existing_standby() rebuilds it.  Off, the slot would hold
 * back WAL, and through hot_standby_feedback VACUUM, for a standby that is
 * not coming back, so it goes; turned on again, the standby is then rebuilt.
 *
 * Its files are left in place either way: a setting changed by mistake must
 * not cost a copy of the database, and whoever turns the standby off for good
 * may want to look at it, or promote it, first.
 *
 * Only the directory dbblue_standby.dir names, the one we last ran a standby
 * in, is looked at: off is the default, and a standby someone else set up in
 * "<DataDir>_standby" is not ours to stop.  Nor is a promoted or foreign
 * cluster stopped, as in retire_previous_standby().
 *
 * This is done once, when the setting changes to paused or off, or the
 * worker starts with it so; a standby the operator then starts by hand is
 * left alone.
 */
static bool
set_standby_aside(bool drop_slot)
{
	char	   *dir = previous_standby_directory();
	char	   *logdir;
	char	   *logfile;
	uint64		their_sysid = 0;
	bool		stopped = false;
	bool		ok = true;

	/* the commands we run log to the standby's log, wherever it is */
	logdir = dir ? pstrdup(dir) :
		standby_directory_path(dbblue_standby_directory);
	logfile = standby_log_path(logdir);

	/* tooling must stop sending it reads before it goes away */
	forget_standby_port();
	standby_running_fenced = false;
	standby_fence_pending = -1;

	if (dir != NULL && standby_has_data(dir) && standby_is_running(dir) &&
		standby_identity(dir, &their_sysid) == STANDBY_OURS)
	{
		ok = stop_standby(dir, logfile);
		stopped = ok;
	}

	if (stopped)
		ereport(LOG,
				(errmsg("dbblue create standby: stopped the standby in \"%s\", as dbblue_create_standby is %s",
						dir, drop_slot ? "off" : "paused"),
				 drop_slot ?
				 errhint("Its files have been left in place. Remove \"%s\" once it is no longer needed; turning dbblue_create_standby on again builds the standby anew.",
						 dir) :
				 errhint("Turning dbblue_create_standby on again starts it, and it resumes streaming where it left off.")));

	if (ok && drop_slot)
		ok = drop_standby_slot();

	if (dir)
		pfree(dir);
	pfree(logdir);
	pfree(logfile);
	return ok;
}

/*
 * watch_running_standby
 *		Look after the standby running in the directory last managed, when
 *		run_standby_tick() has not done so this tick: it failed before it got
 *		that far, or it waits to be retried after failures.
 *
 * The standby goes on serving Odoo's reads all the while, from the port set
 * by hand in odoo.conf, whatever dbblue_standby.port says.  Failures that
 * stop run_standby_tick() short -- a dbblue_standby_directory the
 * configuration file sets to a path it cannot use, an old standby it cannot
 * stop, a pg_control it cannot read -- may last as long as nobody fixes them,
 * and the retries come at most once an hour.  Unwatched meanwhile, a standby
 * whose replay stops or falls behind would serve ever staler data, with no
 * dbblue_standby_max_lag to stop it.  So the checks of standby_fence_changes()
 * go on every tick regardless, which read only shared memory and the
 * standby's own files.
 *
 * Should it have to refuse connections, it cannot be restarted so, as that
 * takes the start that may be what fails: it is stopped instead, which
 * refuses them as well, and the fence is kept for run_standby_tick() to
 * start it with once it gets that far again.  Nor is it let back in here:
 * one fenced stays so until then.  Our reloads reach it, so that a
 * pg_hba.conf rule shutting a role out applies to it too, and its port goes
 * on being reported while it serves reads.
 *
 * Only a standby of ours, by standby_identity(), that streams through a slot
 * made for its directory, is measured, and so stopped: another one's lag is
 * not ours to measure through our slot.  None at all, or one not ours, is no
 * longer reported.
 */
static void
watch_running_standby(void)
{
	char	   *dir = previous_standby_directory();
	char	   *owner;
	char	   *logfile;
	uint64		their_sysid = 0;
	bool		ours;
	bool		fenced;

	if (dir == NULL)
		return;

	if (!standby_has_data(dir) || !standby_is_running(dir))
	{
		/* nothing serves reads there */
		forget_standby_port();
		pfree(dir);
		return;
	}

	owner = standby_slot_owner();
	ours = (standby_identity(dir, &their_sysid) == STANDBY_OURS &&
			(owner == NULL || same_directory(owner, dir)));
	if (owner)
		pfree(owner);
	if (!ours)
	{
		forget_standby_port();
		pfree(dir);
		return;
	}

	fenced = standby_fenced(dir);
	standby_running_fenced = fenced;

	/* a fence to lift is left to run_standby_tick(); see above */
	if (!standby_fence_changes(dir, fenced) || fenced)
	{
		if (standby_reload_pending && reload_standby(dir, fenced, false))
			standby_reload_pending = false;
		if (!fenced)
			sync_standby_port(dir);
		pfree(dir);
		return;
	}

	/* it must refuse connections: stop it, and start it fenced later */
	forget_standby_port();
	standby_fence_pending = 1;

	logfile = standby_log_path(dir);
	if (path_shell_unsafe_char(logfile) == '\0')
	{
		ereport(LOG,
				(errmsg("dbblue create standby: stopping the standby in \"%s\" to refuse connections, as this worker cannot restart it refusing them while its checks fail",
						dir),
				 errdetail("It is started again, refusing connections until it has caught up, once the checks succeed; the warnings before say why they fail.")));
		(void) stop_standby(dir, logfile);
	}
	pfree(logfile);
	pfree(dir);
}

/*
 * run_standby_tick
 *		Create the standby if needed and make sure it is running.
 *		Returns false on failure, true if the standby is (now) up or waits
 *		for room on disk to be built, which is not one.
 *
 * Sets *watched once it has got as far as looking after the standby in the
 * directory it uses, running or not; until then, a failure leaves a standby
 * still running there to watch_running_standby().
 */
static bool
run_standby_tick(bool *watched)
{
	char	   *dir;
	char	   *logfile;
	char		binpath[MAXPGPATH];
	char	   *qbin;
	char	   *qdir;
	char	   *cmd;
	int			port;
	int			previous_port;
	bool		ok;
	CommandResult built;
	bool		encrypt_wal;
	bool		fenced;
	char	   *connopts;
	off_t		logsize;

	dir = resolve_standby_directory();
	if (dir == NULL)
	{
		/* Path validation error already reported */
		return false;
	}

	logfile = standby_log_path(dir);

	/* pg_ctl -l puts it in double quotes too; it may follow our own log */
	if (path_shell_unsafe_char(logfile) != '\0')
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: log file \"%s\" contains the character '%c', which pg_ctl's shell would interpret",
						logfile, path_shell_unsafe_char(logfile))));
		pfree(logfile);
		pfree(dir);
		return false;
	}

	/* before retire_previous_standby() rewrites what it goes by */
	adopt_legacy_slot_owner();

	/* the standby of a directory we no longer use must not hold our slot */
	if (!retire_previous_standby(dir))
	{
		pfree(logfile);
		pfree(dir);
		return false;
	}

	/*
	 * A build that a crash or kill cut short has left a partial copy, which
	 * would be refused below as not ours, or as unreadable once it holds
	 * PG_VERSION, for good.  Clear it away; the build then drops the slot
	 * that pg_basebackup -C made.  A slot still in use is that pg_basebackup
	 * still copying, which our crash did not take down: let it finish failing.
	 */
	/*
	 * Another server is building into dir, or left a build there: a copy of
	 * us sharing an absolute dbblue_standby_directory.  Its copy is not ours
	 * to clear, nor dir ours to build into.
	 */
	{
		char	   *owner = standby_build_marker_owner(dir);

		if (owner != NULL && owner[0] != '\0' && !same_directory(owner, DataDir))
		{
			forget_standby_port();
			ereport(WARNING,
					(errmsg("dbblue create standby: \"%s\" is being built, or was left half built, by the server with data directory \"%s\", and is left alone",
							dir, owner),
					 errhint("Point dbblue_standby_directory elsewhere. If that server builds there no more, remove the contents of \"%s\" and \"%s.building\".",
							 dir, dir)));
			pfree(owner);
			pfree(logfile);
			pfree(dir);
			return false;
		}
		if (owner != NULL)
			pfree(owner);
	}

	if (standby_build_interrupted(dir))
	{
		struct stat st;

		if (standby_slot_state() == STANDBY_SLOT_ACTIVE)
		{
			ereport(LOG,
					(errmsg("dbblue create standby: waiting for replication slot \"%s\" to be released before clearing the interrupted build in \"%s\"",
							DBBLUE_STANDBY_SLOT, dir)));
			pfree(logfile);
			pfree(dir);
			return true;
		}

		ereport(LOG,
				(errmsg("dbblue create standby: clearing \"%s\", left behind by a build that was interrupted",
						dir)));

		/* the directory itself may be the operator's, with its permissions */
		if (stat(dir, &st) == 0 && !rmtree(dir, false))
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: could not remove the contents of \"%s\"",
							dir)));
			pfree(logfile);
			pfree(dir);
			return false;
		}

		if (!unmark_standby_build(dir))
		{
			pfree(logfile);
			pfree(dir);
			return false;
		}
	}

	/*
	 * A standby that exists is only fine if it is ours and can still stream.
	 * Vetting it may also clear it out for a rebuild, below.
	 */
	if (standby_has_data(dir))
	{
		bool		waiting = false;

		if (!vet_existing_standby(dir, logfile, &waiting))
		{
			pfree(logfile);
			pfree(dir);
			return waiting;
		}
	}

	/* from here on, the standby in dir is looked after below */
	*watched = true;

	/* a fenced standby is started fenced again; see standby_fence_changes() */
	fenced = standby_fenced(dir);

	/*
	 * Nothing to do while the standby postmaster is alive, but to make sure
	 * its port is reported, unless it is fenced -- or to restart it, fenced
	 * or not as it now must be, or with what it needs of a setting it must
	 * have at least as high as ours; see standby_limits_behind().
	 */
	if (standby_is_running(dir))
	{
		bool		refence = standby_fence_changes(dir, fenced);

		if (!refence && !standby_limits_behind(dir))
		{
			standby_running_fenced = fenced;
			if (standby_reload_pending && reload_standby(dir, fenced, true))
				standby_reload_pending = false;
			if (!fenced)
				sync_standby_port(dir);
			pfree(logfile);
			pfree(dir);
			return true;
		}

		if (refence)
		{
			fenced = !fenced;
			/* tooling must not be sent to it while it restarts fenced */
			forget_standby_port();
		}

		/*
		 * The new fence is written only once the standby has stopped, as
		 * the one running still has the old one.  A stop that fails, as when
		 * pg_ctl gives up after 60 seconds while the standby goes on
		 * stopping, would lose it: the next start would read the old one
		 * back, and serve stale reads for another stall's worth before the
		 * fence came again.  So it is kept here until a start writes it.
		 */
		if (refence)
			standby_fence_pending = fenced ? 1 : 0;

		if (!stop_standby(dir, logfile))
		{
			pfree(logfile);
			pfree(dir);
			return false;
		}
	}

	/*
	 * Not running, or just stopped to be restarted: until a start succeeds,
	 * no standby serves reads here.  Said now, as each step from here to the
	 * start may fail, and leave the port named for as long as it does -- a
	 * port another server may take meanwhile.
	 */
	forget_standby_port();

	/* Building or starting it, from here on, needs its parent directory. */
	if (!standby_parent_usable(dir, logfile))
	{
		pfree(logfile);
		pfree(dir);
		return false;
	}

	if (!standby_has_data(dir))
	{
		struct stat st;

		/*
		 * Refuse to touch an existing directory that is not a cluster:
		 * pg_basebackup would fail on it anyway if non-empty, and we must
		 * never guess about deleting an operator's data.
		 */
		if (stat(dir, &st) == 0)
		{
			/* an empty directory is fine, pg_basebackup accepts it */
			bool		empty;

			if (!standby_dir_is_empty(dir, &empty))
			{
				ereport(WARNING,
						(errcode_for_file_access(),
						 errmsg("dbblue create standby: could not read directory \"%s\": %m",
								dir)));
				pfree(logfile);
				pfree(dir);
				return false;
			}

			if (!empty)
			{
				ereport(WARNING,
						(errmsg("dbblue create standby: directory \"%s\" exists but is not a PostgreSQL cluster; remove it or point dbblue_standby_directory elsewhere",
								dir)));
				pfree(logfile);
				pfree(dir);
				return false;
			}

			/*
			 * pg_basebackup keeps the permissions of a directory that already
			 * exists, and the standby then refuses to start in one that group
			 * members may write or others may access -- as one made by hand
			 * with mkdir usually is.
			 */
			if ((st.st_mode & (S_IWGRP | S_IRWXO)) != 0 &&
				chmod(dir, S_IRWXU) != 0)
			{
				ereport(WARNING,
						(errcode_for_file_access(),
						 errmsg("dbblue create standby: could not set permissions on \"%s\": %m",
								dir)));
				pfree(logfile);
				pfree(dir);
				return false;
			}
		}

		/*
		 * The slot the build makes keeps every WAL file the standby has not
		 * received.  Without a limit, a standby that stops streaming keeps
		 * them until our disk is full and we stop, and the slot is never
		 * invalidated, so vet_existing_standby() never rebuilds it either.
		 * initdb's auto-tune sets one; a cluster made without it, or before
		 * it did, gets none.  So none is built without a limit.  A standby
		 * built already is left running: it is what keeps the slot drained.
		 * One that can no longer stream, its slot gone or invalidated, is
		 * not deleted either; see vet_existing_standby().
		 */
		if (max_slot_wal_keep_size_mb < 0)
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: not building a standby in \"%s\", as max_slot_wal_keep_size is -1",
							dir),
					 errdetail("Replication slot \"%s\" would then retain WAL without limit whenever the standby stops streaming, until the disk is full and this server stops.",
							   DBBLUE_STANDBY_SLOT),
					 errhint("Set a limit, such as twice max_wal_size: ALTER SYSTEM SET max_slot_wal_keep_size = '%" PRId64 "MB'; SELECT pg_reload_conf();",
							 (int64) max_wal_size_mb * 2)));
			pfree(logfile);
			pfree(dir);
			return false;
		}

		/* a copy that cannot succeed would force checkpoints; see there */
		if (!standby_copyable())
		{
			pfree(logfile);
			pfree(dir);
			return true;
		}

		/* a copy that fills the disk would take us down; see there */
		if (!standby_has_room(dir, false))
		{
			pfree(logfile);
			pfree(dir);
			return true;
		}

		/*
		 * A fresh standby gets a fresh slot.  Any slot of that name left
		 * behind belongs to a standby that no longer exists; see
		 * drop_standby_slot().
		 */
		if (!drop_standby_slot())
		{
			pfree(logfile);
			pfree(dir);
			return false;
		}

		/*
		 * From here on, a slot of that name is the one made for dir, so a
		 * standby left in another directory is no longer taken for one it
		 * can stream through; see vet_existing_standby().
		 */
		if (!record_standby_slot_owner(dir))
		{
			pfree(logfile);
			pfree(dir);
			return false;
		}

		/* the standby that was kept there is gone; see keep_standby_ahead() */
		if (!unmark_standby_kept(dir))
		{
			pfree(logfile);
			pfree(dir);
			return false;
		}

		/* from here until it is complete, what dir holds is ours */
		if (!mark_standby_build(dir))
		{
			pfree(logfile);
			pfree(dir);
			return false;
		}

		/*
		 * With pg_tde WAL encryption on, the walsender hands pg_basebackup
		 * plaintext WAL while the copied pg_tde/wal_keys says that range is
		 * encrypted.  Without -E the standby's own WAL from the copy window
		 * would therefore be plaintext on disk and unreadable to it, and it
		 * could only start by re-fetching that WAL from us -- impossible
		 * once we have recycled it.  -E re-encrypts that WAL with a fresh
		 * key and writes a matching wal_keys, but needs pg_tde seeded first.
		 */
		encrypt_wal = primary_uses_wal_encryption();
		if (encrypt_wal && !seed_standby_tde_dir(dir))
		{
			if (rmtree(dir, false))
				(void) unmark_standby_build(dir);
			pfree(logfile);
			pfree(dir);
			return false;
		}

		resolve_bin_path("pg_basebackup", binpath, sizeof(binpath));
		qbin = shell_quote(binpath);
		qdir = shell_quote(dir);
		connopts = replication_conn_opts();

		/*
		 * -R writes standby.signal and primary_conninfo, and with -S also
		 * primary_slot_name; -X stream keeps up with WAL during the copy;
		 * -c fast avoids waiting for a checkpoint; -w forbids password
		 * prompts (there is no terminal to prompt on); -E encrypts the
		 * streamed WAL, see above.
		 *
		 * -C -S creates the replication slot before the copy starts and
		 * streams the copy-window WAL through it.  From then on we keep every
		 * WAL file the standby has not received, so one that was down across
		 * a checkpoint can still catch up instead of looping forever on
		 * "requested WAL segment has already been removed".
		 */
		cmd = psprintf("%s %s -D %s -X stream -c fast%s -C -S %s -R -w",
					   qbin, connopts, qdir,
					   encrypt_wal ? " -E" : "",
					   DBBLUE_STANDBY_SLOT);
		pfree(connopts);

		ereport(LOG,
				(errmsg("dbblue create standby: creating standby in \"%s\" from primary on port %d",
						dir, PostPortNumber)));

		/* turned off or paused, or pointed elsewhere, it is stopped; see there */
		built = run_command(cmd, logfile, "pg_basebackup", dir);
		pfree(cmd);
		pfree(qbin);
		pfree(qdir);

		if (built != COMMAND_OK)
		{
			/*
			 * pg_basebackup removes what it wrote, but a crash or kill can
			 * leave a partial copy, and the seeded pg_tde must not survive
			 * either way.  The directory was empty, or held only our seed,
			 * when we started, so clearing its contents loses nothing.  Any
			 * left over keep the marker, for the next tick to clear.
			 *
			 * Not while we shut down, though: a partial copy may be most of
			 * our size, and the postmaster waits for us to exit before it
			 * can finish -- past systemd's stop timeout, say, which then
			 * kills it.  The marker stays, and the next start clears the
			 * copy as an interrupted build, as vet_existing_standby() and
			 * drop_standby_slot() leave their own work to it.
			 */
			if (ShutdownRequestPending)
				ereport(LOG,
						(errmsg("dbblue create standby: leaving the partial copy in \"%s\" for the next start to clear, as this server is shutting down",
								dir)));
			else if (stat(dir, &st) != 0 || rmtree(dir, false))
				(void) unmark_standby_build(dir);

			/*
			 * -C creates the slot before the copy starts, so a failure after
			 * that point leaves it behind, holding WAL for a standby that
			 * does not exist.
			 */
			(void) drop_standby_slot();
			pfree(logfile);
			pfree(dir);

			/* a build no longer wanted is no failure to count */
			return built == COMMAND_CANCELLED;
		}

		if (!unmark_standby_build(dir))
		{
			pfree(logfile);
			pfree(dir);
			return false;
		}
	}

	/*
	 * Pick a free port now, just before starting: 5433 may have been free
	 * when the standby was first created but taken since.
	 *
	 * Something may still take it before the standby binds it.  No probe
	 * can rule that out, as the port is free until somebody binds it; the
	 * standby then fails to start, and the next tick picks another port.
	 *
	 * The port it was last started on comes first, so that it keeps it
	 * across restarts: Odoo's db_replica_port is usually set once, by hand.
	 * A fresh copy still carries our own postgresql.auto.conf, whose port,
	 * if it sets one, is ours and is passed over.
	 */
	previous_port = standby_previous_port(dir);
	port = find_free_port(previous_port);
	if (port < 0)
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: no free port found in range %d..%d",
						PostPortNumber + 1,
						PostPortNumber + DBBLUE_STANDBY_PORT_ATTEMPTS),
				 errdetail("Ports another cluster on this host is configured for are not used, even while that cluster is stopped.")));
		pfree(logfile);
		pfree(dir);
		return false;
	}

	/* a fresh copy's port is ours, never the standby's: see above */
	if (port != previous_port &&
		previous_port > PostPortNumber &&
		previous_port <= PostPortNumber + DBBLUE_STANDBY_PORT_ATTEMPTS)
		ereport(WARNING,
				(errmsg("dbblue create standby: standby moves from port %d to port %d, as port %d is taken or configured for another cluster",
						previous_port, port, previous_port),
				 errhint("Set Odoo's db_replica_port to %d.", port)));

	/* a fence change whose restart was cut short; see above */
	if (standby_fence_pending >= 0)
		fenced = (standby_fence_pending == 1);

	/*
	 * A standby has as much to catch up on as we have written while it was
	 * down: after a pause, a crash or a reboot, possibly gigabytes; and, if
	 * it was stopped while its replay lagged behind what it had received,
	 * that WAL in its own pg_wal as well.  All of it is replayed while it
	 * already accepts connections.  Started with more than
	 * dbblue_standby_max_lag to replay, it is started fenced, and let in once
	 * it has caught up; see standby_fence_changes().  A standby stopped
	 * along with us while it kept up, or just built, has next to nothing to
	 * replay, and starts as it was.  See standby_backlog().
	 */
	if (!fenced && dbblue_standby_max_lag > 0)
	{
		uint64		backlog;

		if (standby_backlog(dir, &backlog) &&
			backlog > (uint64) dbblue_standby_max_lag * 1024 * 1024)
		{
			fenced = true;
			ereport(LOG,
					(errmsg("dbblue create standby: the standby in \"%s\" has %" PRIu64 " MB of this server's WAL to replay, more than dbblue_standby_max_lag, starting it to refuse connections until it has caught up",
							dir, backlog / (1024 * 1024))));
		}
	}

	if (!write_standby_settings(dir, port, fenced))
	{
		pfree(logfile);
		pfree(dir);
		return false;
	}

	/*
	 * Whatever standby comes up from here on, it comes up fenced or not as
	 * just written, even if pg_ctl gives up waiting for it: a standby
	 * replaying a large backlog may take longer than that to open.  Set the
	 * flag release_idle_slot_xmin() goes by now, not only once pg_ctl has
	 * succeeded, lest it go on clearing the xmin of a standby that serves
	 * queries, or keep that of one that refuses them.  Should nothing come
	 * up, the slot is not active, and the flag is not looked at.
	 */
	standby_running_fenced = fenced;
	standby_fence_pending = -1;

	/* starting, it reads all its configuration anew */
	standby_reload_pending = false;

	/* what standby_replication() saw was of the standby before this start */
	standby_last_apply = InvalidXLogRecPtr;
	standby_last_flush = InvalidXLogRecPtr;
	standby_stalled_since = 0;
	standby_lagging_since = 0;
	standby_fenced_since = 0;

	/*
	 * The port may differ from the last start's, and until the standby is up
	 * there is none to report: tooling must not be sent to the old one.
	 */
	forget_standby_port();

	/*
	 * A standby that died hard has left its postmaster.pid, and if its PID
	 * now belongs to another process, the standby refuses to start: "lock
	 * file already exists".  Remove it, but only when its process is
	 * surely gone or someone else's: when that cannot be told, the standby
	 * may be running still, and a second postmaster on its directory, on
	 * another port, would get past its shared-memory interlock.
	 */
	{
		char		pidfile[MAXPGPATH];
		StandbyPidState pid_state = standby_pid_state(dir);

		snprintf(pidfile, sizeof(pidfile), "%s/postmaster.pid", dir);
		if (pid_state == STANDBY_PID_UNKNOWN)
		{
			ereport(WARNING,
					(errmsg("dbblue create standby: cannot tell whether the process \"%s\" names is the standby, so the standby is not started",
							pidfile),
					 errhint("If no standby runs in \"%s\", remove \"%s\".",
							 dir, pidfile)));
			pfree(logfile);
			pfree(dir);
			return false;
		}
		if (pid_state == STANDBY_PID_GONE || pid_state == STANDBY_PID_OTHER)
		{
			ereport(LOG,
					(errmsg("dbblue create standby: removing stale \"%s\", left by a standby that did not shut down cleanly",
							pidfile)));
			if (unlink(pidfile) != 0)
			{
				ereport(WARNING,
						(errcode_for_file_access(),
						 errmsg("dbblue create standby: could not remove \"%s\": %m",
								pidfile)));
				pfree(logfile);
				pfree(dir);
				return false;
			}
		}
	}

	resolve_bin_path("pg_ctl", binpath, sizeof(binpath));
	qbin = shell_quote(binpath);
	qdir = shell_quote(dir);
	{
		char	   *qlog = shell_quote(logfile);
		char	   *opts = standby_server_opts(dir);
		char	   *qopts = shell_quote(opts);

		cmd = psprintf("%s -D %s -l %s -o %s -w -t 60 start",
					   qbin, qdir, qlog, qopts);

		pfree(qopts);
		pfree(opts);
		pfree(qlog);
	}

	logsize = file_size(logfile);
	ok = run_shell(cmd, logfile, "pg_ctl start");
	pfree(cmd);
	pfree(qbin);
	pfree(qdir);

	/*
	 * pg_ctl start also succeeds when the server exits during startup while
	 * its control file says it was shut down in recovery, taking that for a
	 * stop at a recovery target.  But that is what a standby we stopped
	 * cleanly says, whatever then kept it from starting: a configuration
	 * error, or a port taken since we picked it.  So check it is up.
	 */
	if (ok && !standby_is_running(dir))
	{
		char	   *output = command_output_excerpt(logfile, logsize);

		ereport(WARNING,
				(errmsg("dbblue create standby: standby in \"%s\" exited during startup",
						dir),
				 output ? errdetail("%s", output) : 0,
				 errhint("See \"%s\" for the full output.", logfile)));
		if (output)
			pfree(output);
		ok = false;
	}

	/*
	 * pg_ctl also fails when it stops waiting after 60 seconds, but the
	 * standby goes on starting, and sync_standby_port() reports its port
	 * once it is up.  Say so, lest the warning read as a dead standby.
	 */
	if (!ok && !ShutdownRequestPending && standby_is_running(dir))
		ereport(LOG,
				(errmsg("dbblue create standby: standby in \"%s\" is still starting; its port will be reported once it accepts connections",
						dir)));

	if (ok && fenced)
		ereport(LOG,
				(errmsg("dbblue create standby: standby is running on port %d (data directory \"%s\"), refusing connections until it has caught up with this server",
						port, dir)));
	else if (ok)
		report_standby_port(dir, port);

	pfree(logfile);
	pfree(dir);
	return ok;
}

/*
 * check_dbblue_standby_directory
 *		GUC check hook for dbblue_standby_directory.
 *
 * The path is always canonicalized, so that a trailing slash does not put the
 * standby's "<dir>.log" and "<dir>.pid" inside the standby directory, where
 * pg_basebackup would find it not empty.
 *
 * When the value is set with ALTER SYSTEM, it must also not be our data
 * directory or lie inside it, and the directory must already exist, belong
 * to us, and be empty or hold a cluster that streams through our slot, as
 * every standby we build does: a standby somebody built by hand is not ours
 * to delete and build anew, as we would once we found our slot missing.
 * The directory that holds it must be writable to us as well: the build
 * marker "<dir>.building" goes there, and so may the standby's "<dir>.log"
 * and "<dir>.pid".  Accepted without that, as a directory made for us inside
 * a root-owned mount point would be, the worker could never build or start
 * the standby, and would only say so in the log, at every attempt; see
 * standby_parent_usable().
 * That is only checked inside a transaction.  The configuration file is read outside one, at startup and
 * on every reload, and no server must refuse to start over this setting:
 * the standby's directory may be missing because the operator removed it to
 * have the standby rebuilt, as the hints in vet_existing_standby() suggest,
 * and every copy of this cluster, the standby included, carries the value in
 * its postgresql.auto.conf, where it names that copy's own data directory.
 * run_standby_tick() repeats the checks that matter at the time it builds.
 * An empty value, "<DataDir>_standby", is created by pg_basebackup and need
 * not exist.
 *
 * Nor is it checked in a parallel worker, which restores the leader's value
 * inside a transaction.  The leader already holds that value, and the
 * directory may have changed since it was accepted -- removed to have the
 * standby rebuilt, or half-filled by a build under way -- and the worker,
 * and with it the leader's query, would then fail.
 *
 * A path holding a character pg_ctl's shell would interpret is refused from
 * every source, the configuration file included: no directory, missing or
 * not, makes such a value right, and it would run commands as the server.
 */
bool
check_dbblue_standby_directory(char **newval, void **extra, GucSource source)
{
	char	   *dir;
	char		parent[MAXPGPATH];
	struct stat st;
	bool		empty;
	bool		ok = false;
	char		unsafe;

	if (*newval == NULL || (*newval)[0] == '\0')
		return true;

	/* canonicalize_path never enlarges the string, so modify it in place */
	canonicalize_path(*newval);

	unsafe = path_shell_unsafe_char(*newval);
	if (unsafe != '\0')
	{
		GUC_check_errdetail("Path \"%s\" contains the character '%c', which pg_ctl's shell would interpret.",
							*newval, unsafe);
		GUC_check_errhint("Use a path without $, `, \" or \\.");
		return false;
	}

	if (!IsTransactionState() || InitializingParallelWorker)
		return true;

	dir = standby_directory_path(*newval);
	strlcpy(parent, dir, sizeof(parent));
	get_parent_directory(parent);

	if (strlen(dir) >= MAXPGPATH - 32)
		GUC_check_errdetail("Path \"%s\" is too long (maximum %d bytes).",
							dir, MAXPGPATH - 33);
	else if (path_inside_data_dir(dir))
	{
		GUC_check_errdetail("Path \"%s\" is the data directory of this server or lies inside it.",
							dir);
		GUC_check_errhint("Every base backup would then copy the standby into itself.");
	}
	else if (stat(dir, &st) != 0)
	{
		if (errno == ENOENT)
		{
			GUC_check_errdetail("Directory \"%s\" does not exist.", dir);
			GUC_check_errhint("Create it first, as the operating-system user the server runs as.");
		}
		else
			GUC_check_errdetail("Could not access directory \"%s\": %m.", dir);
	}
	else if (!S_ISDIR(st.st_mode))
		GUC_check_errdetail("\"%s\" is not a directory.", dir);
	else if (st.st_uid != geteuid())
	{
		GUC_check_errdetail("Directory \"%s\" is not owned by the operating-system user the server runs as.",
							dir);
		GUC_check_errhint("A data directory must be owned by that user, or the standby cannot start in it.");
	}
	else if (access(dir, R_OK | W_OK | X_OK) != 0)
		GUC_check_errdetail("The server cannot write to directory \"%s\": %m.", dir);
	else if (access(parent, W_OK | X_OK) != 0)
	{
		GUC_check_errdetail("The server cannot write to directory \"%s\", which holds \"%s\": %m.",
							parent, dir);
		GUC_check_errhint("The standby's build marker, \"%s.building\", and possibly its log are written there. Use a directory one level deeper, inside a directory owned by the operating-system user the server runs as.",
						  dir);
	}
	else if (standby_has_data(dir))
	{
		/* one that does not use our slot is not ours to take over; see standby_identity() */
		char	   *slot = standby_conf_value(dir, "primary_slot_name");

		if (slot != NULL && strcmp(slot, DBBLUE_STANDBY_SLOT) == 0)
			ok = true;
		else
		{
			GUC_check_errdetail("Directory \"%s\" holds a PostgreSQL cluster that does not stream through replication slot \"%s\", so dbblue_create_standby did not build it.",
								dir, DBBLUE_STANDBY_SLOT);
			GUC_check_errhint("Use an empty directory, or the data directory of a standby dbblue_create_standby built.");
		}
		if (slot)
			pfree(slot);
	}
	else if (!standby_dir_is_empty(dir, &empty))
		GUC_check_errdetail("Could not read directory \"%s\": %m.", dir);
	else if (!empty)
	{
		GUC_check_errdetail("Directory \"%s\" is not empty, and does not hold a PostgreSQL cluster.",
							dir);
		GUC_check_errhint("Use an empty directory, or the data directory of a standby dbblue_create_standby built.");
	}
	else
		ok = true;

	pfree(dir);
	return ok;
}

/*
 * check_dbblue_standby_user
 *		GUC check hook for dbblue_standby_user.
 *
 * pg_basebackup can only use a role that exists, may log in, and has
 * REPLICATION or is a superuser.  As for default_tablespace, that can only be
 * verified inside a transaction, which is to say for ALTER SYSTEM.  A value
 * read from the configuration file is taken on faith, and a bad one shows up
 * as a pg_basebackup failure.  So does a pg_hba.conf that lets the role in
 * only with a password, which no check short of connecting can tell.
 *
 * A parallel worker restoring the leader's value is not checked either: the
 * role may have been dropped or lost LOGIN since the value was accepted, and
 * every parallel query would then fail.
 */
bool
check_dbblue_standby_user(char **newval, void **extra, GucSource source)
{
	HeapTuple	roletup;
	Form_pg_authid roleform;
	bool		ok = false;

	/* empty means the operating-system user */
	if (*newval == NULL || (*newval)[0] == '\0')
		return true;

	if (strlen(*newval) >= NAMEDATALEN)
	{
		GUC_check_errdetail("Role names can be at most %d bytes long.",
							NAMEDATALEN - 1);
		return false;
	}

	if (!IsTransactionState() || !OidIsValid(MyDatabaseId) ||
		InitializingParallelWorker)
		return true;

	roletup = SearchSysCache1(AUTHNAME, CStringGetDatum(*newval));
	if (!HeapTupleIsValid(roletup))
	{
		GUC_check_errdetail("Role \"%s\" does not exist.", *newval);
		return false;
	}
	roleform = (Form_pg_authid) GETSTRUCT(roletup);

	if (!roleform->rolcanlogin)
	{
		GUC_check_errdetail("Role \"%s\" is not permitted to log in.", *newval);
		GUC_check_errhint("Grant it with ALTER ROLE %s LOGIN.",
						  quote_identifier(*newval));
	}
	else if (!roleform->rolreplication && !roleform->rolsuper)
	{
		GUC_check_errdetail("Role \"%s\" has neither the REPLICATION nor the SUPERUSER attribute.",
							*newval);
		GUC_check_errhint("Grant it with ALTER ROLE %s REPLICATION.",
						  quote_identifier(*newval));
	}
	else
		ok = true;

	ReleaseSysCache(roletup);
	return ok;
}

/*
 * warn_synchronous_standby
 *		Warn, once per configuration load, if synchronous_standby_names would
 *		make our standby a synchronous standby.
 *
 * It names standbys by the application_name they stream as, and "*" names
 * every one, ours included, which streams as DBBLUE_STANDBY_NAME -- or, if
 * started before that was set, under our cluster_name or as "walreceiver",
 * which "*" matches all the same.  With nothing else streaming, every commit
 * of ours then waits for it, and waits for good while it is down: paused,
 * being rebuilt, restarted with a fence, or crashed.  With other standbys
 * streaming, it may be picked over them, and our commits then wait only for
 * a copy on this same host, which protects against nothing a synchronous
 * standby is for.  Nothing can be done about it here, as no setting leaves
 * out one standby: "*" is the operator's to replace with the names meant.
 */
static void
warn_synchronous_standby(void)
{
	const char *name;
	bool		matches = false;

	if (sync_standby_warned || SyncRepConfig == NULL ||
		SyncRepStandbyNames == NULL || SyncRepStandbyNames[0] == '\0')
		return;

	name = SyncRepConfig->member_names;
	for (int i = 0; i < SyncRepConfig->nmembers; i++)
	{
		/* as SyncRepGetStandbyPriority() matches them */
		if (strcmp(name, "*") == 0 ||
			pg_strcasecmp(name, DBBLUE_STANDBY_NAME) == 0)
		{
			matches = true;
			break;
		}
		name += strlen(name) + 1;
	}
	sync_standby_warned = true;
	if (!matches)
		return;

	ereport(WARNING,
			(errmsg("dbblue create standby: synchronous_standby_names \"%s\" makes the standby of dbblue_create_standby a synchronous standby",
					SyncRepStandbyNames),
			 errdetail("Commits on this server then wait for it, for as long as it is paused, rebuilt or restarted; and as it runs on this same host, waiting for it protects nothing."),
			 errhint("List the synchronous standbys by name in synchronous_standby_names instead of \"*\", leaving out \"%s\".",
					 DBBLUE_STANDBY_NAME)));
}

/*
 * warn_unlimited_slot_wal
 *		Warn, once per configuration load, if max_slot_wal_keep_size leaves
 *		our replication slot free to retain WAL without limit.
 *
 * initdb's auto-tune sets a limit, but a cluster made without it, or before
 * it did so, has PostgreSQL's default of -1.  A standby that stops streaming
 * then holds back WAL until the disk fills and the primary stops, and as the
 * slot is never invalidated, vet_existing_standby() never rebuilds it.  No
 * standby is built without a limit (see run_standby_tick()); one built
 * before the limit was lifted gets only this warning, as stopping it would
 * not drain the slot.
 */
static void
warn_unlimited_slot_wal(void)
{
	if (max_slot_wal_keep_size_mb >= 0 || slot_wal_limit_warned)
		return;

	ereport(WARNING,
			(errmsg("dbblue create standby: max_slot_wal_keep_size is -1, so replication slot \"%s\" may retain WAL without limit",
					DBBLUE_STANDBY_SLOT),
			 errdetail("If the standby stops streaming, WAL accumulates in pg_wal until the disk is full and this server stops; the slot is never invalidated, so the standby is never rebuilt either."),
			 errhint("Set a limit, such as twice max_wal_size: ALTER SYSTEM SET max_slot_wal_keep_size = '%" PRId64 "MB'; SELECT pg_reload_conf();",
					 (int64) max_wal_size_mb * 2)));
	slot_wal_limit_warned = true;
}

/*
 * stop_standby_at_shutdown
 *		Shut our standby down, cleanly, as this server shuts down.
 *
 * We start the standby, so under systemd it runs in our unit's control group,
 * and whatever systemd does to what is left there when we stop, it does to
 * the standby: dbblue@.service (KillMode=mixed) SIGKILLs it once our
 * postmaster has exited, so that it goes through crash recovery at its next
 * start; Debian's postgresql@.service sends it SIGTERM, a smart shutdown that
 * waits for every read-only session of Odoo's to end, and holds up the stop
 * of our unit as long.  Without systemd, nothing stopped it at all.  So the
 * standby is stopped here, the same way every time, with a fast shutdown as
 * pg_ctl -m fast would request, before our postmaster can exit; and the next
 * startup's tick starts it again.
 *
 * pg_ctl itself cannot be run, as run_shell() starts nothing once shutdown
 * has been requested.  standby_is_running() has vouched for the PID in the
 * standby's postmaster.pid, so we signal that process ourselves, and wait for
 * the file to go, as pg_ctl does.  Only a standby we run with
 * dbblue_create_standby on is stopped: one we set aside, or that is not ours,
 * is left as it is.  An immediate shutdown or a crash of ours does not come
 * here, and leaves the standby to systemd.
 *
 * Nor can we tell our postmaster's SIGTERM from one sent to us alone, by an
 * operator with kill(1), say, as pg_terminate_backend() cannot reach a
 * worker without a database connection.  Either way the standby is stopped,
 * which is never wrong; see DbblueCreateStandbyMain() for how the worker
 * comes back after the latter.
 */
static void
stop_standby_at_shutdown(void)
{
	char	   *dir;
	char		path[MAXPGPATH];
	FILE	   *fp;
	long		pid = 0;
	uint64		their_sysid = 0;
	long		waited = 0;

	if (standby_mode_applied != DBBLUE_STANDBY_ON)
		return;

	/* the directory we last ran a standby in; see retire_previous_standby() */
	dir = previous_standby_directory();
	if (dir == NULL)
		return;

	if (!standby_has_data(dir) || !standby_is_running(dir) ||
		standby_identity(dir, &their_sysid) != STANDBY_OURS)
	{
		pfree(dir);
		return;
	}

	snprintf(path, sizeof(path), "%s/postmaster.pid", dir);
	fp = fopen(path, "r");
	if (fp != NULL)
	{
		if (fscanf(fp, "%ld", &pid) != 1)
			pid = 0;
		fclose(fp);
	}
	if (pid <= 1)
	{
		pfree(dir);
		return;
	}

	/* tooling must stop sending it reads before it goes away */
	forget_standby_port();

	ereport(LOG,
			(errmsg("dbblue create standby: shutting down the standby in \"%s\", as this worker is stopping",
					dir),
			 errdetail("Either this server is shutting down, or this worker alone was sent SIGTERM, in which case it is started again within a minute, and the standby with it.")));

	if (kill((pid_t) pid, SIGINT) != 0)
	{
		ereport(WARNING,
				(errmsg("dbblue create standby: could not send the shutdown signal to the standby (PID %ld): %m",
						pid)));
		pfree(dir);
		return;
	}

	while (standby_is_running(dir) && waited < DBBLUE_STANDBY_STOP_WAIT_MS)
	{
		pg_usleep(DBBLUE_STANDBY_STOP_POLL_MS * 1000L);
		waited += DBBLUE_STANDBY_STOP_POLL_MS;
	}

	if (standby_is_running(dir))
		ereport(WARNING,
				(errmsg("dbblue create standby: the standby in \"%s\" did not shut down within %ld seconds",
						dir, DBBLUE_STANDBY_STOP_WAIT_MS / 1000),
				 errhint("It goes on shutting down, but a service manager may kill it once this server has stopped.")));

	pfree(dir);
}

/*
 * failure_retry_delay
 *		How long to wait, in milliseconds, before trying again after failures
 *		failures in a row.
 *
 * A failure is first retried on the next tick: most clear up by then, as a
 * port taken for a moment.  One that keeps coming back is retried less and
 * less often, but never given up on: the standby of a primary left alone at
 * night, which died while, say, its disk was full, comes back once the disk
 * has room again, instead of staying down until somebody reloads.  At most
 * once an hour, a problem that lasts -- a bad directory, a pg_basebackup
 * that always fails -- costs one attempt and one warning.
 */
static long
failure_retry_delay(int failures)
{
	long		delay = DBBLUE_STANDBY_BACKOFF_MIN_MS;

	if (failures < DBBLUE_STANDBY_QUICK_RETRIES)
		return DBBLUE_STANDBY_NAPTIME_MS;

	for (int i = DBBLUE_STANDBY_QUICK_RETRIES;
		 i < failures && delay < DBBLUE_STANDBY_BACKOFF_MAX_MS;
		 i++)
		delay *= 2;
	return Min(delay, DBBLUE_STANDBY_BACKOFF_MAX_MS);
}

/*
 * DbblueCreateStandbyMain
 *		Entry point for the dbblue create standby background worker.
 */
void
DbblueCreateStandbyMain(Datum main_arg)
{
	pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	/* the commands we run are not in our process group; see run_command() */
	pqsignal(SIGQUIT, standby_command_quickdie);
	before_shmem_exit(standby_command_atexit, (Datum) 0);
	BackgroundWorkerUnblockSignals();

	ereport(LOG,
			(errmsg("dbblue create standby worker started (dbblue_create_standby=%s)",
					GetConfigOption("dbblue_create_standby", false, false))));

	while (!ShutdownRequestPending)
	{
		int			rc;

		if (ConfigReloadPending)
			apply_config_reload();

		/*
		 * Never act while in recovery: a standby must not spawn standbys of
		 * its own just because it inherited dbblue_create_standby=on from
		 * the primary's configuration.  Paused and off are acted on once
		 * each time they are set; see set_standby_aside().
		 */
		if (!RecoveryInProgress())
		{
			bool		on = (dbblue_create_standby == DBBLUE_STANDBY_ON);
			bool		watched = false;

			/* even while waiting to retry, as the slot then holds back WAL */
			if (dbblue_create_standby != DBBLUE_STANDBY_OFF)
			{
				warn_unlimited_slot_wal();
				warn_synchronous_standby();
			}

			/*
			 * After a failure, wait as long as failure_retry_delay() says,
			 * counted from when the attempt started, so that the next tick
			 * after the naptime finds it over.  Not merely until the next
			 * tick: our latch is set as we start, and the first wait ends at
			 * once, which would spend the second attempt within a second.
			 */
			if ((on || dbblue_create_standby != standby_mode_applied) &&
				GetCurrentTimestamp() >= retry_at)
			{
				bool		ok;
				TimestampTz started = GetCurrentTimestamp();

				if (on)
				{
					standby_mode_applied = DBBLUE_STANDBY_ON;
					ok = run_standby_tick(&watched);
				}
				else
				{
					ok = set_standby_aside(dbblue_create_standby == DBBLUE_STANDBY_OFF);
					if (ok)
						standby_mode_applied = dbblue_create_standby;
				}

				if (ok)
				{
					consecutive_failures = 0;
					retry_at = 0;
				}
				else
				{
					long		delay;

					if (consecutive_failures < INT_MAX)
						consecutive_failures++;
					delay = failure_retry_delay(consecutive_failures);
					retry_at = TimestampTzPlusMilliseconds(started, delay);
					if (consecutive_failures >= DBBLUE_STANDBY_QUICK_RETRIES)
						ereport(WARNING,
								(errmsg("dbblue create standby: %d consecutive failures; retrying in %ld min",
										consecutive_failures,
										delay / 60000L),
								 errhint("Fix the underlying problem; reloading the configuration (SELECT pg_reload_conf()) retries at once.")));
				}
			}

			/*
			 * The standby serves reads whether or not the tick above got as
			 * far as watching it, or ran at all; see watch_running_standby().
			 * Before release_idle_slot_xmin(), which goes by its fence.
			 */
			if (on && !watched && !ShutdownRequestPending)
				watch_running_standby();

			/* even once paused or waiting to retry, as the slot holds back VACUUM */
			if (dbblue_create_standby != DBBLUE_STANDBY_OFF)
				release_idle_slot_xmin();
		}

		rc = WaitLatch(MyLatch,
					   WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
					   DBBLUE_STANDBY_NAPTIME_MS,
					   WAIT_EVENT_DBBLUE_CREATE_STANDBY_MAIN);
		ResetLatch(MyLatch);

		if (rc & WL_POSTMASTER_DEATH)
			proc_exit(1);
	}

	stop_standby_at_shutdown();

	/*
	 * Exit with 1, not 0: the postmaster unregisters a worker that exits with
	 * 0 for good.  After a SIGTERM sent to us alone, that would leave the
	 * standby stopped and nothing releasing our slot's hold on VACUUM until
	 * the server restarts; with 1, we are started again after
	 * bgw_restart_time, and start the standby again.  When the server shuts
	 * down, it starts no worker anew, whatever the exit code; see
	 * bgworker_should_start_now().
	 */
	ereport(LOG, (errmsg("dbblue create standby worker shutting down")));
	proc_exit(1);
}

/*
 * DbblueCreateStandbyRegister
 *		Register the dbblue create standby worker as a static background
 *		worker.  Called from PostmasterMain.
 *
 * The worker does not request a database connection slot: it only shells
 * out to pg_basebackup and pg_ctl, which are their own libpq clients, so
 * it stays available even when max_connections is exhausted.
 */
void
DbblueCreateStandbyRegister(void)
{
	BackgroundWorker bgw;

	/*
	 * Don't run during pg_upgrade, which starts the server in binary upgrade
	 * mode, on a temporary port, while it restores the schema; the data
	 * files are moved in only after.  A standby built then would be a copy
	 * of a cluster still missing every table's data, streaming from a port
	 * the upgraded server never listens on again: once it is started for
	 * real, it is taken for another server's standby and left alone, and
	 * the slot made for it holds back WAL.  The first normal start builds
	 * the standby instead.
	 */
	if (IsBinaryUpgrade)
		return;

	memset(&bgw, 0, sizeof(bgw));
	bgw.bgw_flags = BGWORKER_SHMEM_ACCESS;
	bgw.bgw_start_time = BgWorkerStart_RecoveryFinished;
	bgw.bgw_restart_time = 60;
	snprintf(bgw.bgw_library_name, MAXPGPATH, "postgres");
	snprintf(bgw.bgw_function_name, BGW_MAXLEN, "DbblueCreateStandbyMain");
	snprintf(bgw.bgw_name, BGW_MAXLEN, "dbblue create standby");
	snprintf(bgw.bgw_type, BGW_MAXLEN, "dbblue create standby");
	bgw.bgw_main_arg = (Datum) 0;
	bgw.bgw_notify_pid = 0;

	RegisterBackgroundWorker(&bgw);
}
