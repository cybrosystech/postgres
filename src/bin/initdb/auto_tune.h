/*-------------------------------------------------------------------------
 *
 * auto_tune.h
 *	  Auto-tune postgresql.conf based on detected hardware specs.
 *
 * The dbblue distribution of PostgreSQL ships with auto-tuned configuration
 * defaults instead of the upstream conservative ones.  Formulas are tuned
 * for Odoo's workload shape (many short OLTP-ish transactions from the ORM,
 * occasional larger reports) so we expose no workload knob — the single
 * profile is the right answer for the product.
 *
 * src/bin/initdb/auto_tune.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef AUTO_TUNE_H
#define AUTO_TUNE_H

#include "c.h"

typedef struct AutoTuneSettings
{
	/* True if detection succeeded and the values below are usable. */
	bool		valid;

	/* Detected system specs */
	uint64		total_ram_bytes;
	/* True if total_ram_bytes came from a cgroup limit, not physical RAM. */
	bool		ram_from_cgroup;
	int			cpu_count;
	/* True if cpu_count came from a cgroup CPU quota, not the online count. */
	bool		cpu_from_cgroup;
	bool		ssd_storage;
	/* Block device holding the data directory, or "" if not found. */
	char		storage_device[32];

	/* Memory settings, in kilobytes */
	int			shared_buffers_kb;
	int			effective_cache_size_kb;
	int			work_mem_kb;
	int			maintenance_work_mem_kb;

	/*
	 * Size of /dev/shm in bytes (0 if unknown), and the min_dynamic_shared_memory
	 * reserved because it is too small for parallel queries (0 = not needed).
	 */
	uint64		dev_shm_bytes;
	int			min_dynamic_shared_memory_mb;

	/* Parallelism */
	int			max_worker_processes;
	int			max_parallel_workers;
	int			max_parallel_workers_per_gather;
	int			max_parallel_maintenance_workers;

	/*
	 * Storage / planner.  Decimal settings are kept as text, written to
	 * postgresql.conf as is: formatting a double with %f follows initdb's
	 * LC_NUMERIC, and in a decimal-comma locale would write "1,10", which the
	 * server rejects.
	 */
	const char *random_page_cost;
	int			effective_io_concurrency;

	/* Checkpoints / WAL */
	const char *checkpoint_completion_target;
	int			min_wal_size_mb;
	int			max_wal_size_mb;
	int			max_slot_wal_keep_size_mb;

	/* Statistics */
	int			default_statistics_target;
} AutoTuneSettings;

/*
 * Detect host specs and compute tuned settings, given the max_connections
 * value already chosen by initdb, and the max_wal_size given with -c in
 * megabytes, or 0 if none was.  On detection failure, returns a struct
 * with valid = false and the caller should fall back to upstream defaults.
 */
extern AutoTuneSettings auto_tune_compute(int max_connections,
										   const char *data_dir,
										   int wal_segment_size_mb,
										   int max_wal_size_mb);

#endif							/* AUTO_TUNE_H */
