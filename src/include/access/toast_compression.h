/*-------------------------------------------------------------------------
 *
 * toast_compression.h
 *	  Functions for toast compression.
 *
 * Copyright (c) 2021-2026, PostgreSQL Global Development Group
 *
 * src/include/access/toast_compression.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef TOAST_COMPRESSION_H
#define TOAST_COMPRESSION_H

/*
 * GUC support.
 *
 * default_toast_compression is an integer for purposes of the GUC machinery,
 * but the value is one of the char values defined below, as they appear in
 * pg_attribute.attcompression, e.g. TOAST_PGLZ_COMPRESSION.
 */
extern PGDLLIMPORT int default_toast_compression;

/*
 * When off, zstd cannot be selected at all: not as default_toast_compression,
 * not per column, and any column still marked 'z' falls back to pglz on write.
 * Set this on a cluster that must stay readable by a server without zstd --
 * notably one feeding a vanilla PostgreSQL physical standby, where a single
 * zstd value would replicate fine but be unreadable on the standby.
 */
extern PGDLLIMPORT bool dbblue_allow_zstd;

/*
 * Built-in compression method ID.  The toast compression header will store
 * this in the first 2 bits of the raw length.  These built-in compression
 * method IDs are directly mapped to the built-in compression methods.
 *
 * Don't use these values for anything other than understanding the meaning
 * of the raw bits from a varlena; in particular, if the goal is to identify
 * a compression method, use the constants TOAST_PGLZ_COMPRESSION, etc.
 * below. We might someday support more than 4 compression methods, but
 * we can never have more than 4 values in this enum, because there are
 * only 2 bits available in the places where this is stored.
 */
typedef enum ToastCompressionId
{
	TOAST_PGLZ_COMPRESSION_ID = 0,
	TOAST_LZ4_COMPRESSION_ID = 1,
	TOAST_ZSTD_COMPRESSION_ID = 2,
	TOAST_INVALID_COMPRESSION_ID = 3,
} ToastCompressionId;

/*
 * Built-in compression methods.  pg_attribute will store these in the
 * attcompression column.  In attcompression, InvalidCompressionMethod
 * denotes the default behavior.
 */
#define TOAST_PGLZ_COMPRESSION			'p'
#define TOAST_LZ4_COMPRESSION			'l'
#define TOAST_ZSTD_COMPRESSION			'z'
#define InvalidCompressionMethod		'\0'

#define CompressionMethodIsValid(cm)  ((cm) != InvalidCompressionMethod)

/*
 * Choose the default toast compression method: lz4 if compiled-in, else
 * pglz.  zstd is never the default, even when compiled-in: data it
 * compresses cannot be read by a server without zstd support -- stock
 * PostgreSQL, its pg_restore of a dump naming zstd columns, or amcheck --
 * so it is only used where asked for, per column or by setting
 * default_toast_compression.
 */
#if defined(USE_LZ4)
#define DEFAULT_TOAST_COMPRESSION	TOAST_LZ4_COMPRESSION
#else
#define DEFAULT_TOAST_COMPRESSION	TOAST_PGLZ_COMPRESSION
#endif

/* pglz compression/decompression routines */
extern varlena *pglz_compress_datum(const varlena *value);
extern varlena *pglz_decompress_datum(const varlena *value);
extern varlena *pglz_decompress_datum_slice(const varlena *value,
											int32 slicelength);

/* lz4 compression/decompression routines */
extern varlena *lz4_compress_datum(const varlena *value);
extern varlena *lz4_decompress_datum(const varlena *value);
extern varlena *lz4_decompress_datum_slice(const varlena *value,
										   int32 slicelength);

/* zstd compression/decompression routines */
extern varlena *zstd_compress_datum(const varlena *value);
extern varlena *zstd_decompress_datum(const varlena *value);
extern varlena *zstd_decompress_datum_slice(const varlena *value,
											int32 slicelength);

/*
 * Hooks allowing a loadable module (see contrib/zstd_toast_compat) to supply
 * zstd compression and/or decompression on a build that wasn't compiled
 * --with-zstd -- e.g. reading a physical backup or replica that contains
 * zstd-compressed TOAST data written elsewhere (decompress hook only), or
 * opting a non-zstd build into writing new zstd-compressed values without a
 * full rebuild (both hooks).  Each is independent: a module may register
 * only the decompress hook for read-only compatibility, or both for full
 * read/write support.
 */
typedef varlena *(*zstd_compress_datum_hook_type) (const varlena *value);
extern PGDLLIMPORT zstd_compress_datum_hook_type zstd_compress_datum_hook;

typedef varlena *(*zstd_decompress_datum_hook_type) (const varlena *value);
extern PGDLLIMPORT zstd_decompress_datum_hook_type zstd_decompress_datum_hook;

/* other stuff */
struct RelationData;
extern char toast_resolve_compression(struct RelationData *rel, char cmethod);
extern ToastCompressionId toast_get_compression_id(varlena *attr);
extern char CompressionNameToMethod(const char *compression);
extern const char *GetCompressionMethodName(char method);

#endif							/* TOAST_COMPRESSION_H */
