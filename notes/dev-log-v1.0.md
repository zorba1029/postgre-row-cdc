# v1.0 (Phase 10) development log

English | [한국어](dev-log-v1.0-kr.md)

The spec is `v1.0-spec.md`. For each finished step this records what was done, what differs from the spec, what was verified, what was not run, and mistakes. The result lines are in `results-v1.0.md`.

## Step 1: the spec settled, prechecks (2026-12-27)

### What was done

- `notes/v1.0-spec.md`. The name is `pg-row-cdc`; the owner decided not to grant a licence yet. The other decisions are as proposed.
- The working machine was moved from the MacBook to the Mac mini. The containers of the lab were created anew.
- Secret scanning and push protection were switched on for the repository.
- Five prechecks (`v1.0-spec.md` 8.1). The original text of the records is in `experiments/v10-precheck/`.

### Design changed by the prechecks

- The LSN of the row is added to the event. With the LSN of the commit only, a consumer that decides the order by `lsn` can discard the later changes within one transaction.
- The markers of a snapshot are left in `<prefix>.snapshots` with a different key for each attempt.
- `schema_version` is added to the headers.

### What was not run

- `make faults`, `make kafka-faults`, `make kafka-cluster`, `make snapshot`, `make ops` and `make verify` have not been run on this machine yet. The code is the same as `cfa3bab`, which passed CI.
- Debezium's records were seen on PostgreSQL 17 only. UPDATE and DELETE of a `NOTHING` table were not made (the server refuses them).

## Step 2: name and README (2026-12-27)

- The title of the README was changed to `pg-row-cdc`, and a section saying that no permission to use is granted was added. The first paragraph and the table, in which the number of phases had stopped at Phase 7, were corrected.
- The names of the repository, the local directory, the containers and the Compose project stay as they are. The version in `Cargo.toml` is raised in Step 9.

## Step 3: tombstones, configured keys (2026-12-27)

### What was done

- `cdc_core::Encoder::encode` returns a list of records. A record without a value (a tombstone) is allowed, and `sink-kafka` writes the records of one event in the same Kafka transaction. From the second record on there is the header `part`.
- Two settings: `sink.kafka.tombstones` (`CDC_KAFKA_TOMBSTONES`, default 0) and `sink.kafka.keys` (`CDC_KAFKA_KEYS=schema.table=column+column,…`). A configured key determines only the key of the record. `"key"` in the value means the replica identity, so it stays `null`.
- **A configured key cannot be changed.** `keys` is written into the position record, and the start is refused when the key of a table that the sink already has events of differs (also when one is added where there was none). This rule was not in the spec. If it were allowed, the changes of one row would be split over two partitions (I3). Without configured keys the bytes of the position record are the same as in v0.9.
- `verifier kafka`: the result field `tombstones`, the kinds of damage `tombstone_missing` and `tombstone_stray`. A tombstone must be the record directly after its DELETE in the same partition. Missing tombstones are counted only with `VERIFIER_KAFKA_TOMBSTONES=1` (in a sink with the setting off this is normal). The configured keys are read from the position record, and the value of the key is computed separately from the row of the event.
- The part `tombstones` of `make kafka-sink`, one contract test. CI also runs on `v1.*` branches.

### What was verified

Condition 2 (the bytes of the native format): the unit tests with fixed expected values pass unchanged. Condition 1 on this machine covers `make check`, `make sim` with 20,000 seeds and all parts of `make kafka-sink`. The rest is seen in CI.

### What remains

- It is not checked whether the configured columns are unique for each row.
- When the replica identity of a `FULL` table changes to `DEFAULT`, the key follows the replica identity from then on. If it differs from the configured columns, the key of a row changes.

## Step 4: the Debezium format (2026-12-27)

### What was done

- The crate `cdc-debezium`: an encoder that depends on `cdc-core` only. Schema versions and snapshot markers are written by the existing encoder it is handed.
- The LSN of the row was added to the event (`RowEvent.lsn`). It does not appear in the records of the native format.
- The setting `sink.kafka.format`. `format` is written into the position record, but not for the native format (the bytes of the position record are the same as in v0.9). `format=` in `cdc status`.
- The snapshot markers are written to `<prefix>.snapshots` with `<OID>/<LSN>/<index>` as the key. Whoever reads the progress reads only keys that consist of digits.
- `experiments/debezium-compare/records.sh`, `records.py`: Debezium and `cdc` read one source together and the records are compared one by one. About 50 seconds. Not put into CI (the image is large).
- The part `format` of `make kafka-sink` (condition 5 and the markers).
- `operations.md` section 10: the settings, the table of types, the list of differences.

### What the comparison corrected

Types and cases that were not in the records of the precheck were added to the comparison, and the following rules of the encoder turned out to be wrong.

- `bit(n)`, `varbit`: trailing 0 bytes are not written. `varbit(1)` is bytes, not a boolean.
- `24:00:00+00` of `timetz` is `24:00:00Z`.
- An array of an enum is a JSON array.
- The representation of a TOAST value that did not arrive differs by the type of the element. For a `FULL` table the value of the old row is used.

The allowed differences have become more than the list in 8.1 of the spec: more types were found that Debezium leaves out as a column or writes as null. The side that loses values is not imitated; the server's value is carried. `box` is the only type that Debezium carries correctly and that is written differently.

### What was verified

- Condition 3: 9 tables, 59 records, 0 differences that are not in the list.
- Condition 5: three attempts to open a sink of the native format with `debezium` (the pipeline, `setup sink`, `snapshot`) are refused, and the position record and the topics stay as they were. The opposite direction was verified for the pipeline only.

### What was not run

- The comparison was made on PostgreSQL 17 only. `line`, `lseg`, `path`, `polygon` and `circle` were not compared.
- Load and fault injection are Step 5. Until then, loss and duplicates in this format are unverified.

### Mistakes

- The first run of the comparison script did not finish and was stopped. The time limit of 3 seconds of the consumer that checks the arrival was too short, and it did not read a single record. It was replaced by the offsets and `cdc inspect`.
- An active slot was taken to mean that Debezium's snapshot was finished. Changes and a `TRUNCATE` went in before the snapshot read, and the records did not match. Now the script waits for `Starting streaming` in the log.
- `kafka-sink` failed in the CI of Step 3. The example `kafka_put` that `tombstones` uses was built only in a later part, and on this machine one left by an earlier run existed, so it did not show. The script builds it when it starts. That something passed on this machine does not mean that it passes in a clean environment.

## Step 5: `verifier` reads the Debezium format, load and fault injection (2026-12-27)

### What was done

- `apps/verifier/src/debezium.rs`: turns Debezium records back into events of the native format. It was written separately from the table in `operations.md` section 10 and does not use code of the pipeline. The comparisons after that (`state`, `events`, `snapshot`, `journal`, `schemas`) are unchanged.
- The format is read from the position record. The types of the columns are not in the records, so they are taken from the schema version that the headers `oid` and `schema_version` point to.
- The two records of an `UPDATE` with a changed key are joined to one event. They can be in different partitions. When there is no counterpart, or the two point to different keys, it is counted in the new field `halves` of the result.
- Checks made in this format only: whether the names and the position in `source` agree with the headers and the schema version, whether `source.lsn` does not decrease within one transaction, whether the key equals the values of the row. If not, it is `malformed`.
- The parts `debezium` (types, damage made on purpose, load) and `dsnapshot` (the snapshot) of `make kafka-sink`. `FORMAT=debezium make kafka-faults`. `kafka-faults` in CI runs once in each of the two formats.

### What cannot be compared

- Types whose text in the source is not kept (`timetz`, `varbit`, `money`, arrays of floats) and types for which no rule to turn them back was made (`bit`, `point`). With such a column the comparison is refused. If it were reported as a difference it could not be told from a defect, and if it were passed over, something that was not verified would look verified.
- The options of a `TRUNCATE`. The format has no place for them.

### What the checks found

- **The key of the snapshot markers differed from the header.** The key had the position of the snapshot, the header `lsn` the position of the event, which is smaller by 1. `<LSN>` in the document did not say which of the two. The key was changed to the same value as the header, and this was written into the document. The unit test of Step 4 had the earlier value as its expected value and was corrected too. This format has not been released yet.
- `verifier` turned `-0` of a float back into `0`. The reason is that `jsonb` removes the sign; the native format carries it as text. `verifier` was corrected. The records were right.

## Step 6: security review (2026-12-27)

The results and what was left are in `security-review.md`. Only the changes and the decisions are recorded here.

### What was done

- `deny.toml`, `make deny`, the CI job `deny`. The actions of CI were pinned to commits.
- `scripts/security.sh`, `make security`: the parts `secrets`, `admin`, `names`, `roles`. In CI it is a step of the job `ops`.
- The setting `admin.allow_remote`. Limits for the number of connections, the time and the size of a request of the admin address.
- Five paths on which a password was shown were fixed.
- `openssl-src` was lowered from `400.1.0+4.1.0` to `400.0.3+4.0.4`.
- `unsafe_code = "forbid"` in the whole workspace.
- `SECURITY.md`.

### Decisions

- **The lower release of OpenSSL was chosen.** No crate contains 4.1.1, and 4.0.4 contains the fixes of the same day. Even if the defect does not reach this program, this is better than carrying a release with a known vulnerability and explaining why.
- **`cargo-deny` is used not as an action but as the released executable, checked by its checksum.** The number of trusted actions is not increased.
- Refusing a remote admin address is a change that is not compatible with the settings of v0.9. It is made before 1.0, following decision 7 of the spec.

## Step 7: the compatibility range (2026-12-27)

### What was done

- The scripts take the PostgreSQL versions of the source and the sink separately (`PG_SOURCE_VERSION`, `PG_SINK_VERSION`). The options of the console tools whose names changed in Kafka 4.2 are chosen by the version of the broker.
- `scripts/takeover.sh`, `make takeover`: a sink is created with the `cdc` of v0.9, the pipeline is killed under load, and this version takes over. One table is read again, the sink is given back to v0.9 once, and this version finishes.
- The table of results and what does not change during v1.x are in `operations.md` section 8.

### What was verified

- Source 15 with sink 19, and source 19 with sink 15: the comparison of the load, kills, the snapshot. Nothing in the engine had to be fixed.
- Eight parts of `make kafka-sink` (`contract setup events crash multi tombstones debezium snapshot`) on Kafka 3.9.2 and 4.0.2.
- The build and the unit tests with Rust 1.88.
- The comparison after both sinks of v0.9 were taken over. 0 differences.

### What was not run

- With mixed versions: network faults, the functions for operation, the Kafka sink. With 3.9.2 and 4.0.2: fault injection and three brokers.
- Sinks of versions before v0.9. `make takeover` is not in CI (it needs the executables of the earlier version).

### Mistakes

- The first run on an earlier broker ended in `events` without any message. The reason was not the engine but the names of the options of the console tools.
- The first version of `takeover` compared the journal after the table had been read again, and failed. Rows that were read again are in both `INSERT` and `READ`, so the journal is compared before that.

## Step 8: the operator's documents (2026-12-27)

- `notes/quickstart.md`: from the build to the first comparison, stopping, and delivering to Kafka.
- `scripts/quickstart.sh`, `make quickstart`: takes the 11 code blocks out of the document and runs them in order. Only the addresses and the kind of build are replaced. The commands were not copied into the script, so changing the document changes the check. It was put into the job `ops` of CI.
- The README and `operations.md` were brought to the present state. The README still had sentences from the time of Phase 8 (the spec of the current phase, the number of CI jobs, the sentence that no tombstones are written, the sentence that Kafka was verified on one broker only).

## Step 9: `1.0.0-rc.1` (begun 2026-12-27)

- The version was raised from `0.4.0` to `1.0.0-rc.1`. `0.4.0` was a number that had not changed since Phase 4. `cdc --version` and `cdc --help` were added (they did not exist before).
- All checks: `make check`, `deny`, `sim` (20,000 seeds), `versions` (five checks on PostgreSQL 15–19, 25 in all), `kafka-sink`, `kafka-faults` (native format, 1 million rows), `kafka-cluster`, `snapshot-faults`, `disk-full`, the comparison of records with Debezium. All passed. They were run in three groups at the same time. `kafka-faults` in the Debezium format was run for this version in CI only (100,000 rows). The run with 1 million rows was made with the code of Step 5.
- Private vulnerability reporting was switched on in GitHub. It is the way that `SECURITY.md` names.
- The long run uses executables kept separately in `target/rc1-bin`. Building again meanwhile does not change what is running. The 6 hours and the 72 hours use the same executables and the same record, so the cycles that passed in the 6 hours are part of the 72 hours.
- 6-hour run: all 13 cycles passed (22,792 seconds, 0 failures and repeated runs). All 52 comparisons while the source was written to matched, and duplicates and positions that went back are 0. In the stretches where the same process lived for more than two hours (`steady`), RSS was 15–20 MB and the file descriptors were 17 and 38–40, without growth. An ordinary cycle takes 22–45 minutes.
- The 72-hour run was started as a continuation (2026-12-28, 06:00).
- 72-hour run: all 145 cycles passed (259,364 seconds, including the 13 cycles of the 6-hour run). Failures, repeated runs and interruptions are 0.
  - Comparison: all 580 comparisons while the source was written to matched, and 0 could not be made. Duplicates and positions that went back are 0. 4,859,506 committed transactions of the journal were verified in both sinks. For 8 transactions the load generator did not learn the result of the commit (connections cut at the moment of a fault).
  - Faults: in each cycle a restart of the source and of the PostgreSQL sink, a kill of one broker, a slow network, and a disconnection on both sides. In 49 cycles there were also kills of both pipelines and a request to read a table again.
  - Resources: RSS was 16–30 MB in the cycles in which a new process read the snapshot (`hard`), and 14–18 MB (PostgreSQL) and 16–29 MB (Kafka) in the cycles in which the process was left as it was (`steady`). 29 MB occurred once, and the same process had 20 MB in the next cycle. File descriptors were 17 and 38–40, and the WAL held by the slots at the end of a cycle was 5 MB or less.
  - The total of kills under load on three brokers became 189 (44 in Phase 9 and 145). The transaction completed without its markers (`operations.md` section 9) did not appear.
- **What the 72-hour run does not say.** The servers and the pipelines are made anew every six cycles. The longest time one process lived is 2 hours 17 minutes (8,198 seconds), and one sink has at most about 2.4 million events. What accumulates in one process over several days could not be verified with this run. The load is that of the generator, and the Kafka sink used the native format (no long run was made with the Debezium format). PostgreSQL is one version, 17.
- The version was changed to `1.0.0`. After `1.0.0-rc.1` only documents and the number changed.
