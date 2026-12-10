# DBblue Docker image, installed from the published DBblue APT repository.
# Nothing is compiled here: the image holds the same dbblue-postgres .deb that
# the release-deb workflow builds and that "apt install dbblue-postgres" gives.
#
#   docker build --build-arg DBBLUE_VERSION=19.0-3 \
#     -t cybropostgres/dbblue:19.0-3 -t cybropostgres/dbblue:19 packaging/docker
#
# UBUNTU picks the base release (22.04 = jammy, 24.04 = noble, 26.04 = resolute);
# the matching pocket of the APT repo is chosen from it automatically.
# DBBLUE_VERSION pins the package version; leave it empty for the newest one
# (then build with --no-cache, or Docker reuses the cached older install).

ARG UBUNTU=24.04
FROM ubuntu:${UBUNTU}

ARG DBBLUE_VERSION=
ARG DBBLUE_APT_URL=https://cybrosystech.github.io/dbblue-apt
ARG DEBIAN_FRONTEND=noninteractive

# The server runs as "postgres", uid/gid 999, as in the old image and the
# official postgres image: volumes keep the same owner, "docker exec -u
# postgres" works, and psql in the container connects as role "postgres"
# without -U (psql's default role is the OS user's name).
# The package wants a "dbblue" user for its systemd service.  It is made
# here, so the package's postinst finds it and does not run adduser.  A
# container never uses it.
RUN groupadd -r -g 999 postgres \
 && useradd -r -u 999 -g postgres -d /var/lib/dbblue -s /bin/bash postgres \
 && useradd -r -U -M -d /nonexistent -s /usr/sbin/nologin dbblue

# Where the package comes from:
#  - a dbblue-postgres_*.deb placed next to this Dockerfile is installed as it
#    is.  The release-deb workflow does this with the .deb it has just built
#    and published, because GitHub Pages can serve the APT repo's old index
#    for up to 10 minutes after a publish.
#  - otherwise it is installed from the DBblue APT repository.
# The package's postinst creates and starts a "main" cluster on first install.
# A container makes its cluster at first start instead (docker-entrypoint.sh),
# so a placeholder PG_VERSION makes postinst skip it; it is removed afterwards.
RUN --mount=type=bind,target=/ctx \
    set -e; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl tzdata; \
    mkdir -p /var/lib/dbblue/clusters/main; \
    touch /var/lib/dbblue/clusters/main/PG_VERSION; \
    if ls /ctx/dbblue-postgres_*.deb >/dev/null 2>&1; then \
        set -- /ctx/dbblue-postgres_*.deb; \
        [ "$#" -eq 1 ] || { echo "more than one dbblue-postgres .deb in the build folder: $*"; exit 1; }; \
        have="$(dpkg-deb -f "$1" Version)"; \
        [ -z "$DBBLUE_VERSION" ] || [ "$have" = "$DBBLUE_VERSION" ] \
            || { echo "$1 is version $have, but DBBLUE_VERSION is $DBBLUE_VERSION"; exit 1; }; \
        apt-get install -y --no-install-recommends "$1"; \
    else \
        curl -fsSL "$DBBLUE_APT_URL/dbblue-archive-keyring.asc" -o /usr/share/keyrings/dbblue.asc; \
        echo "deb [signed-by=/usr/share/keyrings/dbblue.asc] $DBBLUE_APT_URL $(. /etc/os-release; echo "$VERSION_CODENAME") main" \
            > /etc/apt/sources.list.d/dbblue.list; \
        apt-get update; \
        apt-get install -y --no-install-recommends "dbblue-postgres${DBBLUE_VERSION:+=$DBBLUE_VERSION}"; \
    fi; \
    rm -rf /var/lib/dbblue/clusters /var/lib/apt/lists/*; \
    chown postgres:postgres /var/lib/dbblue

ENV PATH=/opt/dbblue/19/bin:$PATH \
    PGDATA=/var/lib/dbblue/data \
    LANG=C.UTF-8

RUN install -d -o postgres -g postgres -m 700 "$PGDATA" \
 && install -d /docker-entrypoint-initdb.d

COPY docker-entrypoint.sh /usr/local/bin/
RUN chmod 755 /usr/local/bin/docker-entrypoint.sh

VOLUME /var/lib/dbblue/data
EXPOSE 5432
STOPSIGNAL SIGINT
USER postgres
ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["postgres"]
