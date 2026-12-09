/*-------------------------------------------------------------------------
 *
 * dbblue_hugepages.c
 *	  Reserve Linux huge pages for the shared memory of dbblue clusters.
 *
 * The kernel's huge page pool (vm.nr_hugepages) can only be changed by root,
 * and the server never runs as root, so this tool, run with sudo, does it for
 * the server.  It keeps one record per cluster in HP_RECORD_DIR, adds them up,
 * and writes the total both to HP_SYSCTL_FILE, so that the pages are reserved
 * again at every boot while RAM is not yet fragmented, and to /proc/sys/vm,
 * so that they are reserved now.  It also sets vm.nr_overcommit_hugepages to
 * the room left under the RAM limit: a cluster whose shared memory grows
 * later, or the built-in standby, then gets its extra pages from the kernel
 * on demand, without this tool being run again.
 *
 * Reserved pages are locked away from Odoo and the page cache, so the total
 * is capped at --max-percent of RAM.  Pages reserved before the first apply,
 * by an administrator or other software, are kept and counted against that
 * cap; they are remembered in HP_BASELINE_FILE and given back to the kernel
 * settings when the last cluster is removed.  apply remembers --max-percent
 * in HP_MAX_PERCENT_FILE, and a lock on HP_RECORD_DIR lets only one apply or
 * remove run at a time.
 *
 * A cluster's need comes from "postgres -C shared_memory_size_in_huge_pages",
 * run as the owner of the data directory, never as root.  That does not work
 * while the server is running, so --pages takes the number instead (from
 * "SHOW shared_memory_size_in_huge_pages").  Either way, a cluster whose
 * settings would leave the pages unused (huge_pages = off, or
 * shared_memory_type = sysv) is refused; changing its settings is left to its
 * owner.
 *
 * Portions Copyright (c) 2026, dbblue / Cybrosys Technologies.
 *
 * IDENTIFICATION
 *	  src/bin/dbblue_hugepages/dbblue_hugepages.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres_fe.h"

#include <dirent.h>
#include <fcntl.h>
#include <grp.h>
#include <limits.h>
#include <pwd.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "common/logging.h"
#include "getopt_long.h"
#include "lib/stringinfo.h"

#define HP_RECORD_DIR		"/etc/dbblue/hugepages.d"
#define HP_BASELINE_FILE	HP_RECORD_DIR "/baseline"
#define HP_MAX_PERCENT_FILE	HP_RECORD_DIR "/max_percent"
#define HP_SYSCTL_FILE		"/etc/sysctl.d/60-dbblue-hugepages.conf"
#define PROC_NR_HUGEPAGES	"/proc/sys/vm/nr_hugepages"
#define PROC_NR_OVERCOMMIT	"/proc/sys/vm/nr_overcommit_hugepages"
#define PROC_COMPACT_MEMORY	"/proc/sys/vm/compact_memory"
#define MAX_RECORDS			256

typedef struct HpRecord
{
	char		datadir[MAXPGPATH];
	long		pages;
} HpRecord;

static const char *progname;
static char *self_cmd;			/* this program's full path, quoted for the
								 * shell: hints are run with sudo, which
								 * resets PATH */
static bool dry_run = false;
static int	max_percent = 40;
static bool max_percent_given = false;

static void
usage(void)
{
	printf(_("%s reserves Linux huge pages for the shared memory of dbblue clusters.\n\n"),
		   progname);
	printf(_("Usage:\n"));
	printf(_("  %s apply -D DATADIR [OPTION]...   reserve huge pages for a cluster\n"), progname);
	printf(_("  %s remove -D DATADIR [OPTION]...  give a cluster's huge pages back\n"), progname);
	printf(_("  %s status [-D DATADIR]            show what is reserved\n"), progname);
	printf(_("\nOptions:\n"));
	printf(_("  -D, --pgdata=DATADIR     data directory of the cluster\n"));
	printf(_("  -n, --dry-run            show what would be done, change nothing\n"));
	printf(_("      --pages=N            huge pages the cluster needs, when its server is\n"
			 "                           running (SHOW shared_memory_size_in_huge_pages)\n"));
	printf(_("      --max-percent=N      most of RAM all huge pages may take (default 40);\n"
			 "                           apply remembers it\n"));
	printf(_("  -V, --version            output version information, then exit\n"));
	printf(_("  -?, --help               show this help, then exit\n"));
	printf(_("\napply and remove change kernel settings, so they must be run as root.\n"
			 "status -D exits with status 1 when nothing is recorded for that cluster.\n"));
}

/*
 * str quoted for a POSIX shell, so that a command shown in a hint works when
 * it is copied into a terminal, whatever the path holds.  Plain paths are
 * left as they are, to stay readable.
 */
static char *
shell_quote(const char *str)
{
	StringInfoData buf;

	if (str[0] != '\0' &&
		strspn(str, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
			   "0123456789/._+-") == strlen(str))
		return pg_strdup(str);

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '\'');
	for (const char *p = str; *p; p++)
	{
		if (*p == '\'')
			appendStringInfoString(&buf, "'\"'\"'");
		else
			appendStringInfoChar(&buf, *p);
	}
	appendStringInfoChar(&buf, '\'');
	return buf.data;
}

#ifdef __linux__

/* First integer in a file, or -1. */
static long
read_long_file(const char *path)
{
	FILE	   *fp = fopen(path, "r");
	long		val = -1;

	if (fp)
	{
		if (fscanf(fp, "%ld", &val) != 1)
			val = -1;
		fclose(fp);
	}
	return val;
}

static bool
write_long_file(const char *path, long val)
{
	FILE	   *fp = fopen(path, "w");

	if (fp == NULL)
	{
		pg_log_error("could not open \"%s\" for writing: %m", path);
		return false;
	}
	fprintf(fp, "%ld\n", val);
	if (fclose(fp) != 0)
	{
		pg_log_error("could not write \"%s\": %m", path);
		return false;
	}
	return true;
}

/* A /proc/meminfo field (kB, or a count for HugePages_*), or -1. */
static long
meminfo(const char *key)
{
	FILE	   *fp = fopen("/proc/meminfo", "r");
	char		line[256];
	char		name[64];
	long		val;

	if (fp == NULL)
		return -1;
	while (fgets(line, sizeof(line), fp))
	{
		if (sscanf(line, "%63[^:]: %ld", name, &val) == 2 && strcmp(name, key) == 0)
		{
			fclose(fp);
			return val;
		}
	}
	fclose(fp);
	return -1;
}

/*
 * Write a file whole: to a temporary name first, then rename it into place,
 * so that a crash never leaves half a file behind.
 */
static void
write_file_atomically(const char *path, const char *contents)
{
	char		tmp[MAXPGPATH];
	FILE	   *fp;

	snprintf(tmp, sizeof(tmp), "%s.tmp", path);
	if ((fp = fopen(tmp, "w")) == NULL)
		pg_fatal("could not create \"%s\": %m", tmp);
	if (fputs(contents, fp) == EOF || fflush(fp) != 0 || fsync(fileno(fp)) != 0)
		pg_fatal("could not write \"%s\": %m", tmp);
	if (fclose(fp) != 0)
		pg_fatal("could not write \"%s\": %m", tmp);
	if (rename(tmp, path) != 0)
		pg_fatal("could not rename \"%s\" to \"%s\": %m", tmp, path);
}

/*
 * Canonical absolute path of a data directory into datadir (MAXPGPATH).
 * realpath() wants a PATH_MAX buffer, so let it allocate one.  A directory
 * that is already gone keeps its absolute path when missing_ok.
 */
static bool
canonical_datadir(const char *arg, char *datadir, bool missing_ok)
{
	char	   *real = realpath(arg, NULL);

	if (real == NULL)
	{
		if (!missing_ok)
			return false;
		if ((real = make_absolute_path(arg)) == NULL)
			pg_fatal("could not resolve path \"%s\"", arg);
	}
	if (strlen(real) >= MAXPGPATH)
		pg_fatal("data directory path is too long: \"%s\"", real);
	/* records are one setting per line */
	if (strpbrk(real, "\n\r") != NULL)
		pg_fatal("data directory path must not contain a newline: \"%s\"", real);
	strlcpy(datadir, real, MAXPGPATH);
	free(real);
	return true;
}

/* The record file of a data directory: named after a hash of its path. */
static void
record_file(const char *datadir, char *path)
{
	uint64		h = UINT64CONST(14695981039346656037);	/* FNV-1a */

	for (const char *p = datadir; *p; p++)
		h = (h ^ (unsigned char) *p) * UINT64CONST(1099511628211);
	snprintf(path, MAXPGPATH, "%s/%016llx.conf", HP_RECORD_DIR,
			 (unsigned long long) h);
}

static int
load_records(HpRecord *recs)
{
	DIR		   *dir = opendir(HP_RECORD_DIR);
	struct dirent *de;
	int			n = 0;

	if (dir == NULL)
		return 0;
	while ((de = readdir(dir)) != NULL && n < MAX_RECORDS)
	{
		char		path[MAXPGPATH];
		char		line[MAXPGPATH + 32];
		size_t		len = strlen(de->d_name);
		FILE	   *fp;

		if (len < 6 || strcmp(de->d_name + len - 5, ".conf") != 0)
			continue;
		snprintf(path, sizeof(path), "%s/%s", HP_RECORD_DIR, de->d_name);
		if ((fp = fopen(path, "r")) == NULL)
			continue;
		recs[n].datadir[0] = '\0';
		recs[n].pages = -1;
		while (fgets(line, sizeof(line), fp))
		{
			line[strcspn(line, "\n")] = '\0';
			if (strncmp(line, "datadir = ", 10) == 0)
				strlcpy(recs[n].datadir, line + 10, MAXPGPATH);
			else if (strncmp(line, "pages = ", 8) == 0)
				recs[n].pages = strtol(line + 8, NULL, 10);
		}
		fclose(fp);
		if (recs[n].datadir[0] != '\0' && recs[n].pages > 0)
			n++;
	}
	closedir(dir);
	return n;
}

/*
 * What the kernel settings were before dbblue first changed them.  Without a
 * baseline file yet, that is whatever is set now, less what existing records
 * account for.
 */
static bool
load_baseline(long *nr, long *overcommit, long recorded)
{
	FILE	   *fp = fopen(HP_BASELINE_FILE, "r");

	if (fp)
	{
		bool		ok = fscanf(fp, "nr_hugepages = %ld\nnr_overcommit_hugepages = %ld",
								nr, overcommit) == 2;

		fclose(fp);
		if (ok)
			return true;
	}
	*nr = Max(read_long_file(PROC_NR_HUGEPAGES) - recorded, 0);
	*overcommit = recorded > 0 ? 0 : Max(read_long_file(PROC_NR_OVERCOMMIT), 0);
	return false;
}

/*
 * Run "postgres -D datadir -C guc" as the data directory's owner and return
 * its trimmed output (stdout and stderr), with its exit status in *status.
 * As root we drop to the owner before exec, so that nothing from the
 * installation directory ever runs as root.
 */
static char *
postgres_C(const char *postgres, const char *datadir, const struct stat *st,
		   const char *guc, int *status)
{
	static char out[4096];
	int			fd[2];
	pid_t		pid;
	size_t		len = 0;
	ssize_t		r;
	int			wstatus;

	if (pipe(fd) != 0)
		pg_fatal("could not create pipe: %m");
	fflush(NULL);
	if ((pid = fork()) < 0)
		pg_fatal("could not fork: %m");
	if (pid == 0)
	{
		if (geteuid() == 0)
		{
			struct passwd *pw = getpwuid(st->st_uid);
			gid_t		gid = st->st_gid;

			/* an owner with no passwd entry gets just the directory's group */
			if ((pw ? initgroups(pw->pw_name, gid) : setgroups(1, &gid)) != 0 ||
				setgid(gid) != 0 || setuid(st->st_uid) != 0 ||
				setuid(0) == 0)
				_exit(126);
		}
		dup2(fd[1], STDOUT_FILENO);
		dup2(fd[1], STDERR_FILENO);
		close(fd[0]);
		close(fd[1]);
		/*
		 * The full path as argv[0]: postgres finds its installation from it,
		 * and under sudo PATH no longer leads there.
		 */
		execl(postgres, postgres, "-D", datadir, "-C", guc, (char *) NULL);
		_exit(127);
	}
	close(fd[1]);
	while (len < sizeof(out) - 1 &&
		   (r = read(fd[0], out + len, sizeof(out) - 1 - len)) > 0)
		len += r;
	close(fd[0]);
	out[len] = '\0';
	while (len > 0 && (out[len - 1] == '\n' || out[len - 1] == ' '))
		out[--len] = '\0';
	if (waitpid(pid, &wstatus, 0) < 0)
		pg_fatal("could not wait for \"%s\": %m", postgres);
	*status = WIFEXITED(wstatus) ? WEXITSTATUS(wstatus) : 1;
	if (*status == 126)
		strlcpy(out, _("could not switch to the owner of the data directory"), sizeof(out));
	else if (*status == 127 && len == 0)
		snprintf(out, sizeof(out), _("could not run \"%s\""), postgres);
	return out;
}

/*
 * Refuse a cluster whose settings would leave the pages unused: reserving
 * them would lock the RAM away for nothing.  "postgres -C" gives each
 * setting's final value, after postgresql.conf, include files and
 * postgresql.auto.conf, and for these settings it works while the server
 * runs, so the checks are made with --pages too.
 *
 * Only the cluster's owner may change its settings, so this never does: it
 * says what to change.  When the settings cannot be read at all, a count
 * from --pages is still accepted with a warning; without --pages,
 * cluster_pages() fails on the same problem.
 */
static void
check_cluster_settings(const char *postgres, const char *datadir,
					   const struct stat *st, bool pages_given)
{
	char		conf[MAXPGPATH];
	char		value[64];
	char	   *out;
	int			status;

	out = postgres_C(postgres, datadir, st, "huge_pages", &status);
	if (status != 0)
	{
		if (pages_given)
		{
			pg_log_warning("could not check the cluster's settings: %s", out);
			pg_log_warning_hint("Unless \"huge_pages\" is \"try\" or \"on\" and \"shared_memory_type\" is \"mmap\", the reserved pages go unused.");
		}
		return;
	}
	strlcpy(value, out, sizeof(value));

	/* where to change it; postgres -C prints this one as an absolute path */
	out = postgres_C(postgres, datadir, st, "config_file", &status);
	if (status == 0 && out[0] != '\0')
		strlcpy(conf, out, sizeof(conf));
	else
		join_path_components(conf, datadir, "postgresql.conf");

	if (strcmp(value, "off") == 0)
	{
		pg_log_error("the cluster has \"huge_pages\" = off, so it would not use huge pages");
		pg_log_error_hint("Set \"huge_pages = try\" in \"%s\" (or with ALTER SYSTEM, if it was set there), then run this again and restart the server.",
						  conf);
		exit(1);
	}

	out = postgres_C(postgres, datadir, st, "shared_memory_type", &status);
	if (status == 0 && strcmp(out, "mmap") != 0)
	{
		pg_log_error("the cluster has \"shared_memory_type\" = %s, which cannot use huge pages", out);
		pg_log_error_hint("Set \"shared_memory_type = mmap\" in \"%s\" (or with ALTER SYSTEM, if it was set there), then run this again and restart the server.",
						  conf);
		exit(1);
	}

	out = postgres_C(postgres, datadir, st, "huge_page_size", &status);
	if (status == 0 && strtol(out, NULL, 10) != 0)
		pg_fatal("the cluster sets \"huge_page_size\" = %s; only the kernel's default huge page size is supported", out);
}

/* Huge pages a cluster needs, asked of the cluster itself. */
static long
cluster_pages(const char *postgres, const char *datadir, const struct stat *st)
{
	char		pidfile[MAXPGPATH];
	char	   *out;
	int			status;
	long		pages;

	out = postgres_C(postgres, datadir, st, "shared_memory_size_in_huge_pages", &status);
	if (status != 0)
	{
		snprintf(pidfile, sizeof(pidfile), "%s/postmaster.pid", datadir);
		if (access(pidfile, F_OK) == 0)
		{
			pg_log_error("cannot work out the huge pages of a running server");
			pg_log_error_hint("Run \"SHOW shared_memory_size_in_huge_pages;\" in psql and pass the number with --pages, or stop the server first.");
			exit(1);
		}
		pg_fatal("could not get the huge pages the cluster needs: %s", out);
	}
	pages = strtol(out, NULL, 10);
	if (pages <= 0)
		pg_fatal("the cluster cannot use huge pages here (shared_memory_size_in_huge_pages = %s)", out);
	return pages;
}

/*
 * Write the sysctl file and set the kernel now.  Returns the pages the kernel
 * actually reserved, which RAM fragmentation can hold below target.
 */
static long
apply_kernel(long nr, long overcommit)
{
	long		got;

	if (!write_long_file(PROC_NR_OVERCOMMIT, overcommit) ||
		!write_long_file(PROC_NR_HUGEPAGES, nr))
		exit(1);
	got = read_long_file(PROC_NR_HUGEPAGES);
	if (got >= 0 && got < nr)
	{
		/* free 2 MB runs are scarce; defragment RAM once and try again */
		if (write_long_file(PROC_COMPACT_MEMORY, 1))
			(void) write_long_file(PROC_NR_HUGEPAGES, nr);
		got = read_long_file(PROC_NR_HUGEPAGES);
	}
	return got;
}

static void
write_sysctl_file(long nr, long overcommit)
{
	char		buf[512];

	snprintf(buf, sizeof(buf),
			 "# Written by dbblue_hugepages; do not edit by hand.\n"
			 "# Huge pages for dbblue clusters: see \"dbblue_hugepages status\".\n"
			 "vm.nr_hugepages = %ld\n"
			 "vm.nr_overcommit_hugepages = %ld\n",
			 nr, overcommit);
	write_file_atomically(HP_SYSCTL_FILE, buf);
}

static void
require_root(const char *cmd, const char *datadir)
{
	if (geteuid() != 0)
	{
		pg_log_error("%s changes kernel settings and must be run as root", cmd);
		pg_log_error_hint("Run \"sudo %s %s -D %s\", or add --dry-run to see what it would do.",
						  self_cmd, cmd, shell_quote(datadir));
		exit(1);
	}
	/* /proc/sys is read-only in most containers: find out before writing */
	if (access(PROC_NR_HUGEPAGES, W_OK) != 0 ||
		access(PROC_NR_OVERCOMMIT, W_OK) != 0)
	{
		pg_log_error("cannot change the kernel's huge page settings: %m");
		pg_log_error_hint("In a container, reserve huge pages on the host instead.");
		exit(1);
	}
}

/*
 * Let only one apply or remove run at a time: each rewrites the totals from
 * all the records, so two at once could each leave out the other's cluster.
 * The lock is held until exit.  Without create, a missing record directory
 * means there is nothing to lock.
 */
static void
lock_records(bool create)
{
	int			fd;

	if (create)
	{
		if (mkdir("/etc/dbblue", 0755) != 0 && errno != EEXIST)
			pg_fatal("could not create directory \"%s\": %m", "/etc/dbblue");
		if (mkdir(HP_RECORD_DIR, 0755) != 0 && errno != EEXIST)
			pg_fatal("could not create directory \"%s\": %m", HP_RECORD_DIR);
	}
	if ((fd = open(HP_RECORD_DIR, O_RDONLY)) < 0)
	{
		if (!create && errno == ENOENT)
			return;
		pg_fatal("could not open directory \"%s\": %m", HP_RECORD_DIR);
	}
	if (flock(fd, LOCK_EX) != 0)
		pg_fatal("could not lock directory \"%s\": %m", HP_RECORD_DIR);
}

/* Without --max-percent, use the limit apply last remembered. */
static void
load_max_percent(void)
{
	long		saved = read_long_file(HP_MAX_PERCENT_FILE);

	if (!max_percent_given && saved >= 1 && saved <= 90)
		max_percent = saved;
}

/* Warn if a sysctl file sets the keys this tool manages. */
static void
check_sysctl_file(const char *path)
{
	FILE	   *fp = fopen(path, "r");
	char		line[256];

	if (fp == NULL)
		return;
	while (fgets(line, sizeof(line), fp))
	{
		char		key[64];
		char	   *p = line + strspn(line, " \t-");

		strlcpy(key, p, Min(sizeof(key), strcspn(p, " \t=\n") + 1));
		for (char *c = key; *c; c++)
			if (*c == '/')
				*c = '.';
		if (strcmp(key, "vm.nr_hugepages") == 0 ||
			strcmp(key, "vm.nr_overcommit_hugepages") == 0)
		{
			pg_log_warning("\"%s\" also sets %s, and can override %s at boot",
						   path, key, HP_SYSCTL_FILE);
			pg_log_warning_hint("Remove the huge page settings from \"%s\".", path);
			break;
		}
	}
	fclose(fp);
}

/*
 * At boot, sysctl files are read in name order and /etc/sysctl.conf after
 * them all; whichever sets a key last wins.
 */
static void
warn_other_sysctl_files(void)
{
	static const char *const dirs[] = {
		"/etc/sysctl.d", "/run/sysctl.d", "/usr/lib/sysctl.d",
	};
	char	   *conf = realpath("/etc/sysctl.conf", NULL);

	check_sysctl_file("/etc/sysctl.conf");
	for (int i = 0; i < lengthof(dirs); i++)
	{
		DIR		   *dir = opendir(dirs[i]);
		struct dirent *de;

		if (dir == NULL)
			continue;
		while ((de = readdir(dir)) != NULL)
		{
			char		path[MAXPGPATH];
			char	   *real;
			size_t		len = strlen(de->d_name);

			if (len < 6 || strcmp(de->d_name + len - 5, ".conf") != 0)
				continue;
			snprintf(path, sizeof(path), "%s/%s", dirs[i], de->d_name);
			/* skip our own file, and links to /etc/sysctl.conf */
			real = realpath(path, NULL);
			if (real && strcmp(real, HP_SYSCTL_FILE) != 0 &&
				(conf == NULL || strcmp(real, conf) != 0))
				check_sysctl_file(path);
			free(real);
		}
		closedir(dir);
	}
	free(conf);
}

static int
do_apply(const char *argv0, const char *datadir_arg, long pages_arg)
{
	char		datadir[MAXPGPATH];
	char		path[MAXPGPATH];
	char		postgres[MAXPGPATH];
	char		buf[MAXPGPATH + 64];
	struct stat st;
	HpRecord	recs[MAX_RECORDS];
	int			nrecs;
	long		hp_kb = meminfo("Hugepagesize");
	long		mem_kb = meminfo("MemTotal");
	long		pages,
				others = 0,
				recorded = 0,
				base_nr,
				base_oc,
				cap,
				nr,
				overcommit,
				got;
	bool		have_baseline;

	if (!canonical_datadir(datadir_arg, datadir, false))
		pg_fatal("could not access directory \"%s\": %m", datadir_arg);
	snprintf(path, sizeof(path), "%s/PG_VERSION", datadir);
	if (stat(datadir, &st) != 0)
		pg_fatal("could not access directory \"%s\": %m", datadir);
	if (!S_ISDIR(st.st_mode) || (access(path, F_OK) != 0 && errno == ENOENT))
		pg_fatal("\"%s\" is not a database cluster directory", datadir);
	if (access(path, R_OK) != 0)
		pg_fatal("could not access file \"%s\": %m", path);
	if (st.st_uid == 0)
		pg_fatal("\"%s\" is owned by root, which no server can run as", datadir);
	if (hp_kb <= 0 || mem_kb <= 0)
		pg_fatal("this kernel has no huge pages (no \"Hugepagesize\" in /proc/meminfo)");
	if (!dry_run)
		require_root("apply", datadir);

	/* the postgres installed next to this program, never one from PATH */
	if (find_my_exec(argv0, postgres) < 0)
		pg_fatal("could not locate my own executable");
	*last_dir_separator(postgres) = '\0';
	join_path_components(postgres, postgres, "postgres");

	check_cluster_settings(postgres, datadir, &st, pages_arg > 0);
	pages = pages_arg > 0 ? pages_arg : cluster_pages(postgres, datadir, &st);

	if (!dry_run)
		lock_records(true);
	load_max_percent();
	nrecs = load_records(recs);
	for (int i = 0; i < nrecs; i++)
	{
		recorded += recs[i].pages;
		if (strcmp(recs[i].datadir, datadir) != 0)
			others += recs[i].pages;
	}
	have_baseline = load_baseline(&base_nr, &base_oc, recorded);

	nr = base_nr + others + pages;
	cap = mem_kb / 100 * max_percent / hp_kb;
	if (nr > cap)
	{
		pg_log_error("refusing to reserve %ld huge pages (%.1f GB): that is %ld%% of RAM, more than the %d%% limit that keeps memory free for Odoo and the operating system",
					 nr, nr * hp_kb / 1048576.0, nr * hp_kb * 100 / mem_kb, max_percent);
		pg_log_error_detail("This cluster needs %ld, other dbblue clusters %ld, and %ld were already reserved before dbblue.",
							pages, others, base_nr);
		pg_log_error_hint("Lower shared_buffers, release the other huge pages, or raise the limit with --max-percent.");
		exit(1);
	}
	overcommit = Max(base_oc, cap - nr);

	printf(_("huge pages: %s needs %ld pages of %ld kB (%.1f GB)\n"),
		   datadir, pages, hp_kb, pages * hp_kb / 1048576.0);
	if (others > 0)
		printf(_("            other dbblue clusters: %ld pages\n"), others);
	if (base_nr > 0)
		printf(_("            reserved before dbblue: %ld pages\n"), base_nr);
	printf(_("            vm.nr_hugepages = %ld, vm.nr_overcommit_hugepages = %ld (limit %d%% of RAM)\n"),
		   nr, overcommit, max_percent);
	warn_other_sysctl_files();
	if (dry_run)
	{
		printf(_("dry run: nothing changed\n"));
		return 0;
	}

	if (max_percent_given)
	{
		snprintf(buf, sizeof(buf), "%d\n", max_percent);
		write_file_atomically(HP_MAX_PERCENT_FILE, buf);
	}
	if (!have_baseline)
	{
		snprintf(buf, sizeof(buf),
				 "nr_hugepages = %ld\nnr_overcommit_hugepages = %ld\n", base_nr, base_oc);
		write_file_atomically(HP_BASELINE_FILE, buf);
	}
	record_file(datadir, path);
	snprintf(buf, sizeof(buf), "datadir = %s\npages = %ld\n", datadir, pages);
	write_file_atomically(path, buf);
	write_sysctl_file(nr, overcommit);

	got = apply_kernel(nr, overcommit);
	if (got >= nr)
		printf(_("huge pages: reserved %ld of %ld and saved them in %s\n"),
			   got, nr, HP_SYSCTL_FILE);
	else
		printf(_("huge pages: reserved %ld of %ld now; RAM is too fragmented for the rest,\n"
				 "            which will be reserved at the next boot from %s\n"),
			   Max(got, 0), nr, HP_SYSCTL_FILE);
	snprintf(path, sizeof(path), "%s/postmaster.pid", datadir);
	if (access(path, F_OK) == 0)
		printf(_("huge pages: the server is running; it moves to huge pages when it is restarted\n"));
	return 0;
}

static int
do_remove(const char *datadir_arg)
{
	char		datadir[MAXPGPATH];
	char		path[MAXPGPATH];
	HpRecord	recs[MAX_RECORDS];
	int			nrecs;
	long		hp_kb = meminfo("Hugepagesize");
	long		mem_kb = meminfo("MemTotal");
	long		mine = 0,
				recorded = 0,
				base_nr,
				base_oc,
				nr,
				overcommit;

	/* the data directory may already be gone */
	(void) canonical_datadir(datadir_arg, datadir, true);
	if (!dry_run)
	{
		require_root("remove", datadir);
		lock_records(false);
	}
	load_max_percent();
	nrecs = load_records(recs);
	for (int i = 0; i < nrecs; i++)
	{
		recorded += recs[i].pages;
		if (strcmp(recs[i].datadir, datadir) == 0)
			mine = recs[i].pages;
	}
	if (mine == 0)
	{
		printf(_("huge pages: no huge pages are recorded for %s (see \"%s status\")\n"),
			   datadir, self_cmd);
		return 0;
	}
	(void) load_baseline(&base_nr, &base_oc, recorded);

	nr = base_nr + recorded - mine;
	if (recorded - mine == 0)
		overcommit = base_oc;
	else
		overcommit = Max(base_oc, mem_kb / 100 * max_percent / hp_kb - nr);

	printf(_("huge pages: giving back %ld pages of %s\n"
			 "            vm.nr_hugepages = %ld, vm.nr_overcommit_hugepages = %ld\n"),
		   mine, datadir, nr, overcommit);
	if (dry_run)
	{
		printf(_("dry run: nothing changed\n"));
		return 0;
	}

	record_file(datadir, path);
	if (unlink(path) != 0)
		pg_fatal("could not remove \"%s\": %m", path);
	if (recorded - mine == 0)
	{
		/* the last cluster: put the kernel back as dbblue found it */
		if (unlink(HP_SYSCTL_FILE) != 0 && errno != ENOENT)
			pg_fatal("could not remove \"%s\": %m", HP_SYSCTL_FILE);
		if (unlink(HP_BASELINE_FILE) != 0 && errno != ENOENT)
			pg_fatal("could not remove \"%s\": %m", HP_BASELINE_FILE);
		if (unlink(HP_MAX_PERCENT_FILE) != 0 && errno != ENOENT)
			pg_fatal("could not remove \"%s\": %m", HP_MAX_PERCENT_FILE);
	}
	else
		write_sysctl_file(nr, overcommit);

	if (!write_long_file(PROC_NR_HUGEPAGES, nr) ||
		!write_long_file(PROC_NR_OVERCOMMIT, overcommit))
		exit(1);
	printf(_("huge pages: now %ld reserved in total\n"), read_long_file(PROC_NR_HUGEPAGES));
	return 0;
}

static int
do_status(const char *datadir_arg)
{
	char		datadir[MAXPGPATH];
	char		pgversion[MAXPGPATH];
	HpRecord	recs[MAX_RECORDS];
	int			nrecs = load_records(recs);
	long		recorded = 0,
				mine = -1,
				base_nr,
				base_oc,
				now = read_long_file(PROC_NR_HUGEPAGES);
	bool		have_baseline;
	int			result = 0;

	load_max_percent();

	/*
	 * With -D, report on that cluster only; the lines about the kernel below
	 * still apply, as every cluster shares the pool.  The directory may be
	 * gone while its record is not.
	 */
	if (datadir_arg != NULL)
		(void) canonical_datadir(datadir_arg, datadir, true);
	else
	{
		printf(_("dbblue clusters with huge pages:\n"));
		if (nrecs == 0)
			printf(_("  (none)\n"));
	}
	for (int i = 0; i < nrecs; i++)
	{
		bool		gone;

		snprintf(pgversion, sizeof(pgversion), "%s/PG_VERSION", recs[i].datadir);
		gone = access(pgversion, F_OK) != 0 && errno == ENOENT;
		recorded += recs[i].pages;
		if (datadir_arg == NULL)
			printf("  %-60s %8ld pages%s\n", recs[i].datadir, recs[i].pages,
				   gone ? _("  (directory gone: run remove for it)") : "");
		else if (strcmp(recs[i].datadir, datadir) == 0)
		{
			mine = recs[i].pages;
			printf(_("huge pages: %s has %ld pages recorded%s\n"),
				   datadir, mine,
				   gone ? _("  (directory gone: run remove for it)") : "");
		}
	}
	if (datadir_arg != NULL)
	{
		if (mine < 0)
		{
			/* another user's cluster gives EACCES: that is still a cluster */
			snprintf(pgversion, sizeof(pgversion), "%s/PG_VERSION", datadir);
			if (access(pgversion, F_OK) != 0 && errno == ENOENT)
			{
				pg_log_error("\"%s\" is not a database cluster directory, and no huge pages are recorded for it",
							 datadir);
				exit(1);
			}
			printf(_("huge pages: no huge pages are recorded for %s\n"
					 "            To reserve them: sudo %s apply -D %s\n"),
				   datadir, self_cmd, shell_quote(datadir));
			result = 1;
			mine = 0;
		}
		if (recorded > mine)
			printf(_("            other dbblue clusters: %ld pages\n"), recorded - mine);
	}
	have_baseline = load_baseline(&base_nr, &base_oc, recorded);
	if (have_baseline && base_nr > 0)
		printf(_("reserved before dbblue: %ld pages\n"), base_nr);
	printf(_("limit: %d%% of RAM\n"), max_percent);
	printf(_("boot settings: %s\n"),
		   access(HP_SYSCTL_FILE, F_OK) == 0 ? HP_SYSCTL_FILE : _("(none)"));
	printf(_("kernel now: vm.nr_hugepages = %ld, vm.nr_overcommit_hugepages = %ld\n"),
		   now, read_long_file(PROC_NR_OVERCOMMIT));
	printf(_("            HugePages_Total = %ld, Free = %ld, Rsvd = %ld, Surp = %ld, size = %ld kB\n"),
		   meminfo("HugePages_Total"), meminfo("HugePages_Free"),
		   meminfo("HugePages_Rsvd"), meminfo("HugePages_Surp"),
		   meminfo("Hugepagesize"));
	if (nrecs > 0 && now >= 0 && now < base_nr + recorded)
		printf(_("            only %ld of %ld pages are reserved now, as RAM was too fragmented;\n"
				 "            the rest are reserved at the next boot\n"),
			   now, base_nr + recorded);
	warn_other_sysctl_files();
	return result;
}

#endif							/* __linux__ */

int
main(int argc, char *argv[])
{
	static struct option long_options[] = {
		{"pgdata", required_argument, NULL, 'D'},
		{"dry-run", no_argument, NULL, 'n'},
		{"pages", required_argument, NULL, 1},
		{"max-percent", required_argument, NULL, 2},
		{NULL, 0, NULL, 0}
	};
	const char *cmd;
	char	   *datadir = NULL;
	char	   *endptr;
	char		self[MAXPGPATH];
	long		pages = 0;
	long		val;
	int			c;

	pg_logging_init(argv[0]);
	set_pglocale_pgservice(argv[0], PG_TEXTDOMAIN("dbblue_hugepages"));
	progname = get_progname(argv[0]);
	self_cmd = shell_quote(find_my_exec(argv[0], self) == 0 ? self : argv[0]);

	if (argc > 1)
	{
		if (strcmp(argv[1], "--help") == 0 || strcmp(argv[1], "-?") == 0)
		{
			usage();
			exit(0);
		}
		if (strcmp(argv[1], "--version") == 0 || strcmp(argv[1], "-V") == 0)
		{
			puts("dbblue_hugepages (PostgreSQL) " PG_VERSION);
			exit(0);
		}
	}
	if (argc < 2 || argv[1][0] == '-')
	{
		pg_log_error("no command given");
		pg_log_error_hint("Try \"%s --help\" for more information.", progname);
		exit(1);
	}
	cmd = argv[1];

	/* options follow the command */
	optind = 2;
	while ((c = getopt_long(argc, argv, "D:n", long_options, NULL)) != -1)
	{
		switch (c)
		{
			case 'D':
				datadir = pg_strdup(optarg);
				break;
			case 'n':
				dry_run = true;
				break;
			case 1:
				/* bounded, so that adding up the pages cannot overflow */
				errno = 0;
				pages = strtol(optarg, &endptr, 10);
				if (errno != 0 || *endptr != '\0' || pages <= 0 || pages > INT_MAX)
					pg_fatal("invalid value \"%s\" for option %s", optarg, "--pages");
				break;
			case 2:
				errno = 0;
				val = strtol(optarg, &endptr, 10);
				if (errno != 0 || *endptr != '\0' || val < 1 || val > 90)
					pg_fatal("%s must be in range %d..%d", "--max-percent", 1, 90);
				max_percent = val;
				max_percent_given = true;
				break;
			default:
				pg_log_error_hint("Try \"%s --help\" for more information.", progname);
				exit(1);
		}
	}
	if (optind < argc)
	{
		pg_log_error("too many command-line arguments (first is \"%s\")", argv[optind]);
		pg_log_error_hint("Try \"%s --help\" for more information.", progname);
		exit(1);
	}

#ifdef __linux__
	umask(022);
	if (strcmp(cmd, "status") == 0)
	{
		/* status changes nothing, so -n is harmless; these would mislead */
		if (pages > 0 || max_percent_given)
		{
			pg_log_error("option %s cannot be used with \"status\"",
						 pages > 0 ? "--pages" : "--max-percent");
			pg_log_error_hint("Try \"%s --help\" for more information.", progname);
			exit(1);
		}
		return do_status(datadir);
	}
	if (strcmp(cmd, "apply") != 0 && strcmp(cmd, "remove") != 0)
	{
		pg_log_error("unrecognized command \"%s\"", cmd);
		pg_log_error_hint("Try \"%s --help\" for more information.", progname);
		exit(1);
	}
	if (datadir == NULL)
	{
		pg_log_error("no data directory specified");
		pg_log_error_hint("Use -D to name the cluster's data directory.");
		exit(1);
	}
	if (strcmp(cmd, "apply") == 0)
		return do_apply(argv[0], datadir, pages);
	return do_remove(datadir);
#else
	(void) datadir;
	(void) pages;
	pg_fatal("huge page reservation is only supported on Linux");
#endif
}
