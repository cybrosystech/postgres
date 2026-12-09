# contrib/pg_partman/Makefile
#
# DBblue: this Makefile is the only file changed from the pristine
# pg_partman 5.4.3 release, so that the extension builds as part of the
# PostgreSQL contrib tree (same pattern as other vendored extensions),
# including in a separate build directory (../configure).
# Pass USE_PGXS=1 to build against an installed server with the stock
# upstream behaviour.  When updating the vendored copy, carry this file
# over and drop everything else in wholesale.

EXTENSION = pg_partman

ifdef USE_PGXS
PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
# As upstream: make runs in the source directory.
partman_srcdir = .
else
subdir = contrib/pg_partman
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
# "." in the source tree, the source directory in a separate build directory
partman_srcdir = $(srcdir)
endif

# The files below live in partman_srcdir, which in a separate build directory
# is not the current directory.  make's VPATH does not apply to $(wildcard) or
# $(shell), so they are looked up there, and listed relative to it, because
# pgxs.mk adds $(srcdir)/ itself when it installs DATA, DOCS and SCRIPTS.
partman_files = $(patsubst $(partman_srcdir)/%,%,$(wildcard $(addprefix $(partman_srcdir)/,$(1))))

EXTVERSION := $(shell grep default_version $(partman_srcdir)/$(EXTENSION).control | \
                sed -e "s/default_version[[:space:]]*=[[:space:]]*'\([^']*\)'/\1/")
ifeq ($(EXTVERSION),)
$(error could not read default_version from $(partman_srcdir)/$(EXTENSION).control)
endif

MODULES = src/pg_partman_bgw
# If you do not want the background worker: make NO_BGW=1
ifneq ($(NO_BGW),)
MODULES =
endif

DOCS    = $(call partman_files,doc/*.md)
SCRIPTS = $(call partman_files,bin/common/*.py)

# Update scripts ship as-is from the source dir
DATA = $(call partman_files,updates/*--*.sql)
# The base script is concatenated at build time, so it is DATA_built
DATA_built = sql/$(EXTENSION)--$(EXTVERSION).sql

ifdef USE_PGXS
include $(PGXS)
else
include $(top_srcdir)/contrib/contrib-global.mk
endif

# Version gate works for both build modes, since MAJORVERSION comes
# from Makefile.global in either case.
PG_VER_MIN = 14
ifeq ($(shell expr "$(PG_VER_MIN)" \<= "$(MAJORVERSION)"), 0)
$(error Minimum version of PostgreSQL required is $(PG_VER_MIN) (but have $(MAJORVERSION)))
endif

sql/$(EXTENSION)--$(EXTVERSION).sql: $(wildcard $(addprefix $(partman_srcdir)/,sql/types/*.sql \
                                        sql/tables/*.sql sql/functions/*.sql sql/procedures/*.sql))
	cat $^ > $@
