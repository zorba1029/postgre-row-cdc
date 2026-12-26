# Precheck Q3: making "disk full" for throw-away containers

Result: a size-limited tmpfs works for both servers, but only with a wrapper as PID 1, because
both servers exit on a full disk and a tmpfs is emptied when its container stops.

Script: `experiments/v09-precheck/q3-disk/run.sh` (POSIX sh, parts `methods data wal one slot
kafka`, `ONLY=`, `LOOP=1`, about 5 minutes). Everything below was verified by running it on this
machine unless marked otherwise. The runtime is OrbStack (Docker 29.8.2, overlay2 on btrfs), not
Docker Desktop. Images: `postgres:17-alpine`, `apache/kafka:4.4.0`. Run on 2026-12-25.

## Methods

```
RESULT part=methods method=tmpfs works=yes enospc=yes content_after_stop_start=no privileged=no
RESULT part=methods method=volume-tmpfs works=yes enospc=yes content_after_stop_start=no privileged=no
RESULT part=methods method=storage-opt works=no
RESULT part=methods method=loop works=yes enospc=yes content_after_stop_start=yes privileged=yes needs=mke2fs,a-loop-device-of-the-vm
```

- **`--tmpfs`**: the size is enforced (ENOSPC), but the content is gone after `docker stop` and
  `docker start`.
- **Named volume of type tmpfs**: the same, so it gains nothing over `--tmpfs`.
- **`--storage-opt size=`**: refused with `--storage-opt is supported only for overlay over xfs
  with 'pquota' mount option`.
- **Loop-mounted ext4 file**: works and survives a stop. It needs a `--privileged` helper,
  `mke2fs` (in none of the local images, so `apk add e2fsprogs` over the network), and a
  `/dev/loopN` shared by the whole VM. The local driver's `o=loop` was refused (`invalid
  argument`); `device=/dev/loop0` after `losetup` works.

## 1. PostgreSQL 17, data directory full

pg_wal on another tmpfs; `pg_recvlogical` with pgoutput reads a slot.

```
RESULT part=data step=full client_sqlstate=53100 server=up postmaster_restarted=no walsender=ended-with-error
RESULT part=data step=checkpoint panics=1 server_after=up postmaster_restarted=no
RESULT part=data step=freed insert_after=ok rows=99991 rows_committed=99991 postmaster_restarted=no walsender_streaming=1
```

- **Client**: `ERROR:  53100: could not extend file "base/16384/16386": No space left on device`,
  with `HINT:  Check free disk space.` The server stays up.
- **Walsender**: it ends within about 15 s with `ERROR:  could not write to file
  "pg_logical/snapshots/0-29F4DD0.snap.109.tmp": No space left on device`. It did so on every
  reconnect while the disk was full. This is the error text the pipeline's source will see.
- **Checkpoint while full**: `PANIC:  could not write to file
  "pg_logical/replorigin_checkpoint.tmp": No space left on device`, then `checkpointer process
  (PID 68) was terminated by signal 6: Aborted`, `all server processes terminated;
  reinitializing`. Crash recovery succeeded by itself both times. Other sessions get `WARNING:
  57P02: terminating connection because of crash of another server process`.
- **After space is made**: inserts work without a restart, the committed rows are all there, and
  the reader streams again.
- The checkpoint was triggered by hand. That the timed checkpoint does the same is an inference.

## 2. PostgreSQL 17, pg_wal full

```
RESULT part=wal step=plain client_sqlstate=53100 severity=PANIC server=container-exited exit_code=1 data=lost-with-the-tmpfs
RESULT part=wal step=full severity=PANIC server=server-exited rows_committed=200000
RESULT part=wal step=start-while-full server=server-exited
RESULT part=wal step=freed server=up rows=250000 rows_committed=250000 insert_after=ok slot=reserved
```

- **Client**: `PANIC:  53100: could not write to file "pg_wal/xlogtemp.142": No space left on
  device`.
- **Server**: recovery starts by itself and fails with `FATAL:  could not write to file
  "pg_wal/xlogtemp.143": No space left on device`, then `startup process (PID 143) exited with
  exit code 1`, `shutting down due to startup process failure`. The postmaster exits with code 1.
- **Without the wrapper** the container exits and the tmpfs, with all data, is gone.
- **With the wrapper**: a start while still full fails the same way. After space is made it
  recovers and all committed rows are there.

### One filesystem for data and WAL, no slot (what a sink is)

It fails the same way. The WAL failed first in both runs, also with `max_wal_size=32MB`:

```
RESULT part=one run=default step=full first_error=PANIC sqlstate=53100 what=pg_wal server=server-exited rows_committed=440000
RESULT part=one run=default step=freed server=up rows=460000 rows_committed=460000 insert_after=ok
RESULT part=one run=small step=full first_error=PANIC sqlstate=53100 what=pg_wal server=server-exited rows_committed=880000
RESULT part=one run=small step=freed server=up rows=900000 rows_committed=900000 insert_after=ok
```

This contradicts the expectation of `notes/v0.9-spec.md` 3.6 for the PostgreSQL sink ("the commit
fails, retried as transient"). On one filesystem the sink server goes down, and the pipeline will
see a lost connection and refused connections, not 53100. To get the 53100 path deterministically,
the script must put pg_wal on a second tmpfs (`POSTGRES_INITDB_WALDIR`), as in part `data`. Even
then a checkpoint PANICs and every connection is cut with 57P02.

## 3. A slot nobody reads

```
RESULT part=slot run=keep wal_status=lost statuses=reserved,lost wal_written_mb=160 disk_used_max_mb=94 disk_mb=300 server=up writes_failed=no
RESULT part=slot run=nokeep step=full severity=PANIC sqlstate=53100 server=server-exited wal_written_mb=130 used=292/300MB
RESULT part=slot run=nokeep step=freed server=up rows=14 rows_committed=14 slot=extended kept_wal_mb=128.0943908691406250
```

- **With `max_slot_wal_keep_size=48MB`**: confirmed. The log says `invalidating obsolete
  replication slot "s"`, the disk never went above 94 of 300 MB, and writes never failed. A reader
  then gets `ERROR:  can no longer get changes from replication slot "s"`.
- **Without it**: the disk fills, then the same PANIC on `pg_wal/xlogtemp` and server exit as in
  2. After space is made and a start, the rows are intact and the slot still holds its 128 MB of
  WAL.

## 4. Kafka 4.4.0, log directory full

A transactional `kafka-producer-perf-test` with `acks=all` writes; one broker (KRaft), settings as
`scripts/broker.sh` without the second listener.

```
RESULT part=kafka step=plain transactions_before_failure=7 server=container-exited exit_code=1 data=lost-with-the-tmpfs
RESULT part=kafka step=full transactions_committed_while_filling=7 server=server-exited used=300/300MB producer_error=Error,org.apache.kafka.common.errors.KafkaStorageException,org.apache.kafka.common.errors.TimeoutException,org.apache.kafka.common.errors.NetworkException,Exception
RESULT part=kafka step=start-while-full server=server-exited
RESULT part=kafka step=freed server=up produce_after=ok committed=36000 expected=36000 end_offset=t:0:37320
```

- **Broker log**: `ERROR Error while appending records to t-0 in dir /disk/kafka
  (org.apache.kafka.storage.internals.log.LogDirFailureChannel)` with `java.io.IOException: No
  space left on device`, then `Stopping serving replicas in dir /disk/kafka ... because the log
  directory has failed`, then `ERROR Shutdown broker because all log dirs in /disk/kafka have
  failed`. The process exits with code 1; without the wrapper the container exits too.
- **Producer (Java client)**: `KAFKA_STORAGE_ERROR` / `KafkaStorageException: Disk error when
  trying to access log file on the disk` (retried), then `NetworkException: Disconnected from node
  1`, connection refused, and finally `TimeoutException: Timeout expired after 10000ms while
  awaiting EndTxn(true). CommitTransaction timed out`. What librdkafka reports was not run.
- **Start while full**: fails with `ERROR [SharedServer id=1] Got exception while starting
  SharedServer` and `Encountered fatal fault: caught exception`.
- **After space is made**: `Recovering 101 logs from /disk/kafka since no clean shutdown file was
  found`, the broker is up, and a new transaction with the same transactional id commits. A
  `read_committed` consumer gets exactly the acknowledged records (20000 + 7 × 2000 + 2000 =
  36000).

## 5. Recommendation for `scripts/disk-full.sh`

Use tmpfs, a wrapper as PID 1, and a filler file. No privileges are needed, the limit is exact, and
it uses only the VM's memory.

```sh
WRAP='mkfifo /tmp/again
while :; do
  "$@"
  echo "the server exited with code $?"
  read -r _ </tmp/again
done'

# PostgreSQL: PGDATA below the mount (the image's VOLUME would otherwise cover it, and the
# filler stays outside it)
docker run -d --name C -p 127.0.0.1:PORT:5432 --tmpfs /disk:size=300m \
  [--tmpfs /wal:size=400m -e POSTGRES_INITDB_WALDIR=/wal/pg_wal] \
  -e PGDATA=/disk/pgdata -e POSTGRES_PASSWORD=... -e POSTGRES_DB=... \
  --entrypoint sh postgres:17-alpine -c "$WRAP" sh docker-entrypoint.sh postgres -c wal_level=logical ...

# Kafka: the settings of broker.sh, plus
  --tmpfs /disk:size=300m,uid=1000,gid=1000 -e KAFKA_LOG_DIRS=/disk/kafka \
  --entrypoint sh apache/kafka:4.4.0 -c "$WRAP" sh /__cacert_entrypoint.sh /etc/kafka/docker/run

# fill, leaving N MB:
docker exec -u 0 C sh -c 'free=$(df -m /disk | awk "NR==2{print \$4}"); dd if=/dev/zero of=/disk/filler bs=1M count=$((free - N))'
# free:
docker exec -u 0 C sh -c ': >/disk/filler'
# start the server again:
docker exec -u 0 C sh -c 'echo go >/tmp/again'
```

- **End the container with `docker rm -f`.** `docker stop` or `restart` empties the tmpfs, and the
  wrapper ignores SIGTERM. `broker.sh` and `pair.sh` would need a variant for this.
- **Always place the filler before the load.** Once PostgreSQL is down for WAL, nothing else can be
  removed safely to make space; a slot cannot be dropped on a server that is down.
- **Loop-mounted ext4 is the fallback** if the data must survive a real container stop. It is not
  recommended for scripts, for the reasons under Methods.

## Not run

- The project's `cdc` pipeline against any of this, so the error forms of rdkafka and
  tokio-postgres are not observed.
- PostgreSQL 15, 16, 18 and 19.
- A cluster of three brokers.
- A timed (not manual) checkpoint on a full data directory.
- Whether a CI runner allows `--tmpfs` sizes; it needs no privileges, so it should, but that is an
  inference.
- The parts `one`, `slot` and `kafka` ran once each with the final script, `data` twice. In the
  first `data` run the walsender's error did not appear within 7 s; the script now waits up to 30 s
  for it.
