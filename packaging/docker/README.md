# DBblue Docker image

The image installs the published `dbblue-postgres` package from the DBblue APT
repository (`https://cybrosystech.github.io/dbblue-apt`). Nothing is compiled.
So the image is always the same build that `release-deb.yml` publishes.

## Build

```sh
cd packaging/docker
sudo docker build --build-arg DBBLUE_VERSION=19.0-3 \
  -t cybropostgres/dbblue:19.0-3 -t cybropostgres/dbblue:19 .
```

- `DBBLUE_VERSION`: the package version, as in `packaging/deb/VERSION` or the
  release tag. Leave it out to get the newest one, and add `--no-cache`, or
  Docker reuses the older install it has cached.
- `UBUNTU`: the base release, `24.04` by default. `22.04` and `26.04` also
  work; the matching APT pocket is picked automatically.

## Run

```sh
sudo docker run -d --name dbblue --restart unless-stopped \
  -p 5431:5432 \
  -e POSTGRES_PASSWORD='change-me' \
  -v dbblue19_data:/var/lib/dbblue/data \
  cybropostgres/dbblue:19
```

- Takes the same `POSTGRES_*` variables as the official postgres image, so
  Odoo compose files work unchanged.
- initdb auto-tunes `postgresql.conf` for the container's `--memory` and
  `--cpus` limits. Add `-e POSTGRES_INITDB_ARGS=--no-auto-tune` to turn this off.
- Connect from inside the container with `sudo docker exec -it dbblue psql`.

## Publish to Docker Hub

Test the image on a spare port before you push it:

```sh
sudo docker run -d --name dbblue_test -p 5440:5432 -e POSTGRES_PASSWORD=test cybropostgres/dbblue:19
sudo docker exec dbblue_test psql -U postgres -c "select version()"
sudo docker rm -f -v dbblue_test
```

Then log in as the `cybropostgres` account and push both tags:

```sh
sudo docker login -u cybropostgres
sudo docker push cybropostgres/dbblue:19.0-3
sudo docker push cybropostgres/dbblue:19
```

`:19` always points to the newest release. `:19.0-3` stays fixed, so users
can pin a release.

## Releasing (automatic)

The `release-deb` workflow builds this image on every release and pushes it
to Docker Hub. The manual steps above are only needed if CI is unavailable.

1. Put the new version in `packaging/deb/VERSION` (for example `19.0-4`) and
   commit it. A tag run takes the version from this file, not from the tag.
2. `git tag v19.0-4 && git push origin v19.0-4`

CI builds the `.deb` packages, publishes them to the APT repo, then builds the
image from the noble `.deb`, tests it, and pushes `cybropostgres/dbblue:19.0-4`
and `:19`. A pre-release version with `~` (like `19~beta3-1`) is pushed only
under its own tag (`19-beta3-1`), so `:19` keeps pointing to the last release.

The Docker step needs the `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` secrets
in the GitHub repo. The token must have Read & Write access.

If a `dbblue-postgres_*.deb` is in this folder, the Dockerfile installs that
file instead of using the APT repo. CI uses this, so don't leave a `.deb` here
when building by hand.

## Update a running container

Remove the old container and start a new one on the **same volume**:
`sudo docker rm -f dbblue`, then `sudo docker pull cybropostgres/dbblue:19`, then
repeat the `docker run` above.

If the new release changed the catalog (`catversion.h`), the server will not
start on the old data. The log shows `database files are incompatible with
server`. In that case, move the data with a dump and restore:

```sh
sudo docker exec old_container pg_dumpall -U postgres > dump.sql
sudo docker exec -i dbblue psql -U postgres -d postgres < dump.sql
```
