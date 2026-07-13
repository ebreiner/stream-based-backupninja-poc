# streamborg — stream-based, S3-backed Borg backups for MariaDB

A thin Go orchestrator that lets you keep using `mariadb-backup` (physical,
consistent) and Borg (dedup, retention, restore tooling) exactly as before,
without needing ~2x the database size in free local disk. It streams
`mariadb-backup` straight into a Borg archive (no local xtrabackup target
directory) and stores the Borg repository on S3 via an ephemeral JuiceFS
mount that leaves no state on the host once a run finishes cleanly.

This repo is a proof of concept. Everything described as "validated" below
was actually run, end to end, against a real MinIO + JuiceFS + Borg +
MariaDB stack (see [What was actually tested](#what-was-actually-tested)).
The docker-compose packaging mirrors that exact setup for you to run
yourself.

## Architecture

```
                         ┌─────────────────────────────────────────┐
                         │   host running streamborg (= the DB     │
                         │   host -- mariadb-backup needs local    │
                         │   filesystem access to the datadir)     │
                         │                                          │
  ┌──────────┐  stream   │  ┌────────────┐        ┌──────────────┐ │
  │ mariadb- │──────────▶│  │ streamborg │───────▶│  borg create │ │
  │ backup   │ xbstream  │  │  (Go tool) │        │ (x2, paired) │ │
  └──────────┘           │  └─────┬──────┘        └──────┬───────┘ │
                         │        │ mount/umount          │ writes  │
                         │        ▼                       ▼         │
                         │  ┌──────────────────────────────────┐   │
                         │  │   JuiceFS FUSE mount (ephemeral)  │   │
                         │  │   metadata: local SQLite file     │   │
                         │  └────────────────┬─────────────────┘   │
                         └───────────────────┼─────────────────────┘
                                              │ data blocks
                                              ▼
                                     ┌──────────────────┐
                                     │   S3 / MinIO      │
                                     │  - juicefs data    │
                                     │  - meta snapshot   │◀── plain
                                     │    (a few files)   │    object,
                                     └──────────────────┘    fetched
                                                              before
                                                              any mount
```

Key design decisions (see the extended discussion this POC came out of,
below, for the reasoning):

- **Two archives per generation, not one.** Each run creates
  `<gen>_mariadb` (the streamed `mariadb-backup`, via
  `borg create --content-from-command`, so borg itself guarantees no
  archive exists if the stream fails) and `<gen>_files` (a normal
  `borg create` over real paths, keeping Borg's files cache and native
  per-path restore). `<gen>` is a shared timestamp ID, e.g.:
  ```
  20260713151239_files
  20260713151239_mariadb
  20260713151350_files
  20260713151350_mariadb
  ```
  A single unified stream (having your own tool be the thing
  `--content-from-command` execs, multiplexing the DB stream and the
  filesystem into one tar-like blob) was considered and rejected: it loses
  Borg's files cache (every run re-reads and re-chunks the *entire* tree,
  not just the delta) and native per-path restore (restoring one file
  means pulling and decompressing the *entire* combined blob first).

- **JuiceFS with the SQLite metadata engine puts Borg on S3 unchanged.**
  Borg doesn't speak S3; JuiceFS mounts a real POSIX filesystem backed by
  S3 data blocks plus a small local metadata store. SQLite (rather than
  Redis/TiKV) fits because this is single-node, sequential access. Borg
  itself needs zero changes — it just sees a normal directory.

- **The mount is a bracketed resource the Go tool owns**, not standing
  host infrastructure: fetch the metadata snapshot from S3 into an
  ephemeral scratch dir → mount → do the backup → unmount → push the
  (possibly changed) metadata snapshot back to S3 → wipe the scratch dir.
  A clean run leaves nothing backup-related on the host. A crashed run
  leaves a stale mount behind; the next invocation detects and cleans it
  up before proceeding (see [Crash recovery](#crash-recovery-what-a-hard-kill-leaves-behind)).

## What was actually tested

This was built and verified natively (MinIO + JuiceFS + Borg + MariaDB all
running directly, not simulated) in the development sandbox:

- Full stack: MinIO → JuiceFS (SQLite metadata) → mount → `borg init`.
  Confirmed data written through the mount lands as real objects in the
  bucket, and a full unmount/remount cycle recovers everything from just
  the SQLite metadata file.
- `mariadb-backup --stream=xbstream` piped straight into
  `borg create --content-from-command`: confirmed **zero local disk
  footprint** (the `--target-dir` flag is required but nothing is ever
  written there in stream mode).
- Two full backup generations, confirmed via `borg info`: 34.58 MB of
  original data across both generations, only 1.19 MB deduplicated on
  disk.
- Full restore: `borg extract --stdout ...::<gen>_mariadb | mbstream -x`
  → `mariadb-backup --prepare` → started a real `mysqld` against the
  restored datadir and confirmed row-level data matched, including a row
  inserted between generation 1 and 2. Files archive restore verified the
  same way (`diff` against the originals).
- Failure injection: a failing `mariadb-backup` (bad credentials) leaves
  **no archive at all**. A files-archive call that exits 1 (borg's
  "warning, but archive still created" code, e.g. one path went missing)
  is **not** treated as a hard failure -- both archives are kept, since
  deleting a perfectly good DB stream over an unrelated warning would be
  actively wrong.
- Crash recovery: `kill -9` mid-run, then the next invocation detects the
  stale mount, force-unmounts, resets the local borg cache (see
  [below](#crash-recovery-what-a-hard-kill-leaves-behind)), and completes
  a clean generation with no orphaned archives.
- `streamborg bootstrap` against a bucket that didn't exist yet (no
  pre-creation), confirmed it refuses to run again once a snapshot
  exists.
- The full `MYSQL_PWD` passthrough for the docker-compose topology
  (backup tool in a separate container from MariaDB, coordinating over
  TCP with a password) -- confirmed the password reaches `mariadb-backup`
  through borg's `--content-from-command` child process without ever
  appearing in `ps`.

The docker-compose packaging translates this same, validated setup into
containers. Docker Hub image pulls aren't reachable from the sandbox this
was built in, so the compose file itself wasn't build-tested there --
only plain `docker build`/`docker compose` mechanics stand between the
validated native setup and the containerized one, which is why the
Dockerfile mirrors the native commands almost line for line. Run it once
yourself (see below) and let me know if anything doesn't come up clean.

## Prerequisites

- Docker + Docker Compose v2 (`docker compose`, not `docker-compose`)
- A Linux host with FUSE available (`/dev/fuse`); the `streamborg`
  container needs `SYS_ADMIN` + `/dev/fuse` to mount JuiceFS. If your
  Docker host enforces AppArmor, the compose file already sets
  `apparmor:unconfined` for this service.

## Quick start

```sh
# 1. Bring up MinIO + MariaDB (with demo data seeded)
docker compose up -d minio mariadb

# 2. Build the streamborg image
docker compose build streamborg

# 3. One-time setup: format the JuiceFS volume, borg init, push the
#    initial metadata snapshot. Run exactly once per repo.
docker compose run --rm streamborg bootstrap

# 4. Run a backup generation
docker compose run --rm streamborg run
```

You should see something like:

```
streamborg fetching juicefs metadata snapshot s3://borgpoc/juicefs-meta/meta
streamborg mounting juicefs volume at /var/lib/streamborg/work/mnt
streamborg streaming mariadb-backup into archive 20260713151239_mariadb
streamborg archiving filesystem paths into archive 20260713151239_files
streamborg generation 20260713151239 complete: 20260713151239_mariadb + 20260713151239_files
streamborg unmounting juicefs volume
streamborg pushing updated metadata snapshot back to s3://borgpoc/juicefs-meta/meta (...)
```

Run it again a few times (optionally changing `demo/app-config/notes.txt`
or inserting rows into MariaDB between runs) to build up generations.

## Experimenting

### Inspect the repo / see dedup in action

```sh
docker compose run --rm streamborg mount
```

This prints the mount point and a ready-to-paste block of `export`s. Since
that mount only lives inside the container, open a shell in it instead:

```sh
docker compose run --rm streamborg /bin/bash
# inside the container:
streamborg mount
export BORG_PASSPHRASE=poc-borg-passphrase
export BORG_RELOCATED_REPO_ACCESS_IS_OK=yes
export BORG_CACHE_DIR=/var/lib/streamborg/borg-cache
export BORG_CONFIG_DIR=/var/lib/streamborg/borg-config
REPO=/var/lib/streamborg/work/mnt/borgrepo

borg list $REPO
borg info $REPO          # compare "Original size" vs "Deduplicated size"
                          # across all archives -- this is the number that
                          # matters: it should barely grow between runs
                          # where little changed.
```

### Restore a generation

Still inside that shell (`REPO`/env vars from above):

```sh
GEN=20260713151239   # pick one from `borg list`

# MariaDB side
mkdir -p /tmp/restore/mysql
borg extract --stdout $REPO::${GEN}_mariadb | mbstream -x -C /tmp/restore/mysql
mariadb-backup --prepare --target-dir=/tmp/restore/mysql
# /tmp/restore/mysql is now a standalone, preparable datadir --
# point a throwaway mysqld at it to verify, or copy it into place for a
# real restore.

# Files side
mkdir -p /tmp/restore/files && cd /tmp/restore/files
borg extract --strip-components 1 $REPO::${GEN}_files
```

When done:

```sh
streamborg umount   # (from inside the container shell)
# or, from the host:
docker compose run --rm streamborg umount
```

### Simulate a failure

```sh
# mariadb-backup fails -> confirm no archive was created at all
docker compose run --rm -e STREAMBORG_MARIADB_USER=nonexistent_user streamborg run
docker compose run --rm streamborg /bin/bash -c \
  'streamborg mount >/dev/null && borg list --info /var/lib/streamborg/work/mnt/borgrepo; streamborg umount'
```

### Simulate a crash

```sh
docker compose run --rm streamborg run &
sleep 2 && kill -9 %1   # kill mid-run

# next invocation should log "found a live juicefs mount ... force-unmounting"
# and complete a clean generation
docker compose run --rm streamborg run
```

## Configuration reference

All via environment variables (see `docker-compose.yml` for the demo
values):

| Variable | Purpose |
|---|---|
| `STREAMBORG_S3_ENDPOINT` | `host:port` of the S3-compatible endpoint |
| `STREAMBORG_S3_USE_SSL` | `true`/`false` |
| `STREAMBORG_S3_ACCESS_KEY` / `STREAMBORG_S3_SECRET_KEY` | S3 credentials |
| `STREAMBORG_META_BUCKET` | Bucket holding the JuiceFS metadata snapshot |
| `STREAMBORG_META_KEY` | Key *prefix* for the snapshot (objects: `<prefix>`, `<prefix>-wal`, `<prefix>-journal`, ...) |
| `STREAMBORG_JUICEFS_VOLUME_NAME` | Only used by `bootstrap` |
| `STREAMBORG_JUICEFS_DATA_BUCKET` | Only used by `bootstrap`; defaults to `STREAMBORG_META_BUCKET` |
| `STREAMBORG_WORKDIR` | Fixed local scratch dir (default `/var/lib/streamborg/work`) |
| `STREAMBORG_BORG_REPO_SUBPATH` | Path to the repo inside the mount (default `borgrepo`) |
| `STREAMBORG_BORG_PASSPHRASE` | Borg repo passphrase |
| `STREAMBORG_BORG_CACHE_DIR` / `STREAMBORG_BORG_CONFIG_DIR` | Dedicated borg cache/config dirs (see [below](#crash-recovery-what-a-hard-kill-leaves-behind)) |
| `STREAMBORG_MARIADB_USER` / `..._PASSWORD` | mariadb-backup credentials (password goes via `MYSQL_PWD`, never argv) |
| `STREAMBORG_MARIADB_HOST` / `..._PORT` | Only needed if coordinating over TCP (e.g. tool and server in separate containers); leave unset to use the local socket |
| `STREAMBORG_FILES_PATHS` | Colon-separated paths for the `_files` archive |

## Known operational subtleties

These are real properties of the pieces involved, discovered by testing
against the actual stack rather than assumed -- worth understanding before
relying on this in production:

- **mariadb-backup needs local filesystem access to the datadir, always.**
  It's a physical backup tool: it reads InnoDB pages directly off disk, it
  isn't a wire-protocol-only backup like `mysqldump`. This means
  streamborg has to run co-located with the MariaDB server (same host, or
  sharing the datadir volume as in the compose file) -- it only removes
  the need for *local disk space for the backup's own output*, not for
  running next to the data. On your actual servers, this means streamborg
  runs on the DB host itself, same as `mariadb-backup` does today.

- **JuiceFS's SQLite metadata isn't always exactly one file.** Depending
  on journal mode, SQLite can also have `-wal`/`-shm` (WAL mode) or a
  transient `-journal` (DELETE mode, around an in-flight transaction).
  Treating only the main `.db` file as "the" snapshot is a correctness
  bug -- a sidecar can hold data the main file doesn't have yet. This tool
  always formats with `?_journal_mode=DELETE` (one file, not three) *and*
  snapshots whatever sidecar happens to exist at push time, cleaning up
  any sidecar that's no longer present locally so a stale one never gets
  fetched alongside a newer main file.

- **Borg's relocation check is expected to fire, and is deliberately
  allowed.** The repo is mounted at a different local path essentially
  every time (a fresh ephemeral mountpoint each run). Borg's "this repo
  was previously at a different path" warning exists to catch a repo
  being silently swapped underneath you; here it's just how the
  architecture works, so `BORG_RELOCATED_REPO_ACCESS_IS_OK=yes` is always
  set.

- **Crash recovery: what a hard kill leaves behind.** If streamborg is
  killed mid-`borg create`, two things can be left inconsistent:
  1. The JuiceFS mount itself (a live FUSE mount with no owning process)
     -- detected via `/proc/mounts` on the next run, force-unmounted
     before anything else happens.
  2. Borg's local cache can end up believing it saw a repository state
     that never actually committed, which trips borg's anti-rollback
     check (*"Cache, or information obtained from the security directory
     is newer than repository"*) on the very next access, even though
     nothing adversarial happened. Because streamborg gives borg its own
     dedicated cache/config directories (`STREAMBORG_BORG_CACHE_DIR`/
     `..._CONFIG_DIR`, isolated from any other borg usage on the host),
     it can safely wipe *just those* after detecting a crash -- the cache
     is purely a local performance optimization, so resetting it just
     costs one slower resync from the repo's own authoritative state.
  3. An orphaned `_mariadb` archive with no `_files` pair (if the crash
     landed between the two `borg create` calls) is cleaned up at the
     start of the next `run`, matched by generation ID.

- **Borg exit code 1 vs 2 matters.** `borg create` returns 1 for a
  *warning* (the archive was still committed, e.g. one path vanished
  mid-backup) and 2 for a hard *error* (no archive at all). streamborg
  only rolls back the paired `_mariadb` archive on the latter -- treating
  every nonzero exit the same way would have deleted a perfectly good
  multi-second `mariadb-backup` stream over an unrelated, unrelated-path
  warning.

## What this POC doesn't cover

- Scheduling: wire `streamborg run` into cron/systemd-timer on the real
  DB host yourself; this repo doesn't ship a scheduler.
- Alerting/observability beyond stdout logs and a non-zero exit code.
- Sizing guidance for the JuiceFS local read/write cache under real
  production traffic (POC used tiny demo data).
- Multi-database-server topologies (this targets "one backup tool per DB
  host, one repo per host or shared", not fleet-wide orchestration).
- A security review of the generated Dockerfile/compose file for anything
  beyond this POC's scope (e.g. secrets are plain env vars in
  `docker-compose.yml` for demo convenience -- use a real secrets
  mechanism in production).
