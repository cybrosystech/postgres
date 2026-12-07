# src/bin/dbblue_hugepages/Makefile

PGFILEDESC = "dbblue_hugepages - reserve huge pages for dbblue clusters"
PGAPPICON = win32

subdir = src/bin/dbblue_hugepages
top_builddir = ../../..
include $(top_builddir)/src/Makefile.global

OBJS = \
	$(WIN32RES) \
	dbblue_hugepages.o

all: dbblue_hugepages

dbblue_hugepages: $(OBJS) | submake-libpgport
	$(CC) $(CFLAGS) $^ $(LDFLAGS) $(LDFLAGS_EX) $(LIBS) -o $@$(X)

install: all installdirs
	$(INSTALL_PROGRAM) dbblue_hugepages$(X) '$(DESTDIR)$(bindir)/dbblue_hugepages$(X)'

installdirs:
	$(MKDIR_P) '$(DESTDIR)$(bindir)'

uninstall:
	rm -f '$(DESTDIR)$(bindir)/dbblue_hugepages$(X)'

clean distclean:
	rm -f dbblue_hugepages$(X) $(OBJS)
