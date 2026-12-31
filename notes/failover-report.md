# Investigation report: failover of the source, and a standby instance of the engine (Phase 8, `v0.8-spec.md` 3.7)

English | [한국어](failover-report-kr.md)

| Item | Basis |
|---|---|
| Reader | The owner of the project; the developer who will implement resuming after a failover and a standby instance |
| Purpose | To judge whether the pipeline can go on after the source has moved to a standby, what the procedure is when it cannot, and what a takeover by a second `cdc` process needs |
| Level | Design. The commands and settings of the experiments are in `experiments/failover/` |
| Parent documents | `v0.8-spec.md` 3.7, `pg-row-dev-plan-spec.md` chapter 9 (Phase 8 Step 5), `v0.4-spec.md` 3.3 (start check) |
| Environment | Containers on one machine. PostgreSQL 15.20, 16.16, 17.12, 18.7, 19.0 (`postgres:N-alpine`), Toxiproxy 2.12.0. Source and sink of the same version. The sink is PostgreSQL |
| Running | `PG_VERSION=17 sh experiments/failover/run.sh [part]`. The `target/failover-bin/{cdc,producer,verifier}` built beforehand were used as they were, and no code was changed |
| Status | Done (2026-12-25). The `RESULT` lines in the text are the verbatim output of the last run (`target/failover-logs/run-pg<version>.txt`). Only 3.1 was run separately after that |
| Changes after the report | The defect of 3.4 (the timeline is read from the last checkpoint) was fixed in the same Phase after this report was written (3.7, `dev-log-v0.8.md` Step 7). The text gives the results obtained with the binaries from before the fix and was left as it was. Number 2 of chapter 7 (the error message of `cdc snapshot`, the order in which a superseded process checks the owner) was fixed in Step 1 of Phase 9 (`dev-log-v0.9.md`): the output concerned in 4.1 and 6.3 is from before the fix |

## 1. Conclusion

**With PostgreSQL 17 or later the pipeline can go on from the promoted server by means of slot synchronisation. The present `cdc`, however, does not go on in that case either but refuses (it refuses when the timeline differs), and the value on which that refusal is based has a defect, so that for about 66 seconds after the promotion it did not refuse. This defect was fixed after the report (3.7).**

- `cdc` did not have to be changed to make the slot a failover slot. If a slot with `failover => true` is created by SQL before `cdc setup`, `cdc setup` accepts that slot as it is. A slot made by `cdc` is changed with the replication command `ALTER_REPLICATION_SLOT ... (FAILOVER true)` while the pipeline is stopped.
- In every case that was run, the slot position on the promoted server was equal to the sink's position or before it (a smaller LSN). The case of a slot position after the sink's position (a greater LSN) did not occur. The danger is elsewhere. When the sink's position is after the end of the WAL that the promoted server received, the sink holds transactions that the new source does not have.
- With `synchronized_standby_slots` on, WAL that the standby had not received was not delivered to the pipeline either, and the result of going on after correcting only the timeline record by hand passed `verifier state`. With it off, it was possible to produce 20,000 rows that exist only in the sink.
- **Defect**: the start check reads the timeline from `pg_control_checkpoint()`. This value is the timeline of the last checkpoint, so a promoted server names the old timeline until the checkpoint that ends the recovery is finished (measured: 66–68 seconds). When the server's WAL passed the sink's position in that time, `cdc` started without refusing, skipped one committed row, and rows that the source does not have stayed in the sink.
- When going on is not possible, `cdc snapshot --all` alone is not enough. It is refused because the sink is of another timeline, and the snapshot ran only after the timeline record, a new slot and the sink's position had been corrected by hand. After that `verifier state` passes, but a consumer that does not treat `SNAPSHOT_BEGIN` as "the table from the beginning again" keeps the rows that were deleted in between. The procedure supported now is a first start on a new sink.
- PostgreSQL 15 and 16 have no slot synchronisation, so the promoted server has no logical slot. With 16 a logical slot can be created on the standby in advance, and it was verified that the pipeline can go on with that slot after the promotion. There is no means that advances that slot, so it is not recommended as a way of operating. With 15 a logical slot cannot be created on a standby.
- A second `cdc`: when the first process dies by `kill -9`, the slot is released within 0.02 seconds (median) and the second process stored its first event within 0.19 seconds. When only the network of the first process is cut, the slot stays held until the server's `wal_sender_timeout` (60 seconds: 59 seconds, 10 seconds: 9 seconds). A second process started while the first one is alive ends after 30 seconds with exit code 1. That there is no mode that waits is the part missing for a standby instance.

The summary of the implementation proposals is in chapter 7.

## 2. Setup of the experiments

| Component | Content |
|---|---|
| A | The primary server of the source. `wal_level=logical`, the physical slot `failover_b` for the standby, the role `failover_rep` for the standby only |
| B | The physical standby of A (`pg_basebackup`, streaming replication, asynchronous). `hot_standby_feedback=on`, `primary_slot_name=failover_b`, `dbname=row_lab` in `primary_conninfo`, and for 17 or later `sync_replication_slots=on` |
| Sink | A separate PostgreSQL server (`row_sink`) |
| Pipeline | `cdc` (connections given by environment variables), load `producer load --seed 1 --sessions 4 --transactions 150 --big-rows 3000 --ddl-one-in 0`, comparison `verifier state` |
| Failure | `docker stop` (clean shutdown) or `docker kill` (kill) of A, then `pg_promote()` on B |
| Cutting off the standby | The login of `failover_rep` is forbidden and its connection is ended. B does not receive the WAL after that |
| Judgement | Each part prints `RESULT` lines and ends with `PASS`/`FAIL` |

Which parts belong to which question: `slot clean crash async diverge held` (question 1), `resnap` (question 2), `resnap spare` (question 3), `two takeover cut` (question 4).

What the experiments did by hand is marked `manual step` in the output. It is not something `cdc` does, but SQL that an operator ran directly on the sink or the source.

| Version | Parts run | Last line |
|---|---|---|
| 17.12 | all | `ALL PASS: PostgreSQL 17.12: slot clean crash async diverge held resnap spare two takeover cut` |
| 18.7 | questions 1–3 | `ALL PASS: PostgreSQL 18.7: slot clean crash async diverge held resnap spare` |
| 19.0 | questions 1–3 | `ALL PASS: PostgreSQL 19.0: slot clean crash async diverge held resnap spare` |
| 16.16 | `resnap spare` | `ALL PASS: PostgreSQL 16.16: resnap spare` |
| 15.20 | `resnap spare` | `ALL PASS: PostgreSQL 15.20: resnap spare` |

## 3. Question 1: can the pipeline go on after the source has moved to the standby

### 3.1 How to make the slot a failover slot

Run: `sh experiments/failover/run.sh slot`. The output in this section is from running only this part again (`target/failover-logs/run-pg17-slot.txt`; 18.7 and 19.0 are `ALL PASS` too).

```
RESULT pg=17.12 part=slot how=sql_before_setup command="cdc setup" exit=0 said=" WARN cdc: the slot exists; left unchanged slot=row_lab_slot"
RESULT pg=17.12 part=slot how=sql_before_setup primary: confirmed_flush_lsn=0/1945BD0 restart_lsn=0/1945B98 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=first_start_of_cdc primary: confirmed_flush_lsn=0/1999C48 restart_lsn=0/1999C48 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=alter_while_pipeline_runs exit=143 after_s=8.11 (given up after 8 s) said="" primary: confirmed_flush_lsn=0/1999C80 restart_lsn=0/1999C48 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=alter_while_pipeline_stopped said="" primary: confirmed_flush_lsn=0/1999C80 restart_lsn=0/1999C48 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot SQL functions with replication_slot in their name: pg_copy_logical_replication_slot pg_copy_physical_replication_slot pg_create_logical_replication_slot pg_create_physical_replication_slot pg_drop_replication_slot pg_get_replication_slots pg_replication_slot_advance pg_stat_get_replication_slot pg_stat_reset_replication_slot pg_sync_replication_slots
RESULT pg=17.12 part=slot how=plain_setup primary: confirmed_flush_lsn=0/1999C10 restart_lsn=0/1999BD8 synced=false failover=false temporary=false invalidation_reason=- active=false
```

| How the slot was made | `failover` | How to change it |
|---|---|---|
| `pg_create_logical_replication_slot('row_lab_slot', 'pgoutput', false, false, true)` before `cdc setup` | true | Not needed. `cdc setup` leaves an existing slot as it is |
| `cdc setup` (makes it with the SQL function) | false | `ALTER_REPLICATION_SLOT row_lab_slot (FAILOVER true)` on a replication connection |
| The first start of `cdc` after `cdc setup source --no-slot` (makes it with the replication command) | false | The same |

- `ALTER_REPLICATION_SLOT` waits when a connection is using the slot. While the pipeline was running it was left waiting for 8 seconds and then given up, and the slot was not changed. After the pipeline had been stopped it finished at once.
- There is no SQL function that changes the properties of a slot. The list of functions with `replication_slot` in their name was the same on 17.12, 18.7 and 19.0: the ten above. A replication connection (`replication=database`) is needed.

The copy on the standby cannot be used straight away.

```
RESULT pg=17.12 part=slot how=sql_before_setup standby, base backup taken after the slot was made: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=17.12 part=slot standby log: [59] LOG:  could not synchronize replication slot "row_lab_slot" [59] DETAIL:  Synchronization could lead to data loss, because the remote slot needs WAL at LSN 0/1945B98 and catalog xmin 741, but the standby has LSN 0/2000028 and catalog xmin 745. 
RESULT pg=17.12 part=slot how=sql_before_setup standby, after the pipeline moved the slot (8.25 s after its start): confirmed_flush_lsn=0/35CE4C8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=plain_setup_then_alter standby before promotion: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=plain_setup_then_alter promoted: absent
RESULT pg=17.12 part=slot step=no_slot command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
```

- If the slot was made before the base backup of the standby, the copy stays `temporary=true` until the slot on the primary has advanced past the start of the WAL that the standby has. When the pipeline delivered a load and so advanced the slot, it became `temporary=false` 8.25 seconds later.
- If the primary is lost before that, the promoted server has no slot. `cdc` refuses because there is no slot (go on to the procedure of chapter 4).
- What has to be checked in operation is `synced=true AND temporary=false` in `pg_replication_slots` of the standby. `cdc status` looks only at the primary, so it does not tell this.

### 3.2 The slot position on the promoted server and the sink's position

Run: `sh experiments/failover/run.sh clean crash async held diverge`

| Part | `synchronized_standby_slots` | Failure | Slot (promoted server) against the sink's position | Sink's position against the start of the new timeline | `verifier state` after going on |
|---|---|---|---|---|---|
| `clean` | on | `docker stop` after the load has ended and been caught up with | before | before | equal |
| `crash` | on | `docker kill` during the load | before | equal | equal |
| `async`, 3 times | off | `docker kill` during the load | equal, equal, before | equal, equal, equal | equal (all 3 times) |
| `held` | on | `docker kill` after cutting off the standby and committing 20,000 rows | before | before | equal |
| `diverge` | off | the same | before | **after** | different (3.4) |

"Before" means a smaller LSN and "after" a greater one. These are the values of 17.12. On 18.7 and 19.0 too, only `diverge` was "after" and the others were "before" or "equal", and the results of `verifier state` were the same. As an example, the output of `clean`.

```
RESULT pg=17.12 part=clean before: primary confirmed_flush_lsn=0/36839D8 restart_lsn=0/36839D8 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=clean before: standby confirmed_flush_lsn=0/36839D8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=clean promoted: system=7723127059143012385 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=clean promoted: slot confirmed_flush_lsn=0/36839D8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=clean promoted: timeline_2_begins_at=0/3683A88 sink_position=0/3683A10 slot_is=before_the_sink_position sink_position_is=before_the_switch
```

- The system identifier is the same after the promotion. The timeline becomes 2.
- The slot's `confirmed_flush_lsn` is the position the pipeline reported to the server, and the pipeline reports only positions the sink has stored (I5). The copy on the standby takes over that value periodically, so it is equal to the sink's position or before it. A slot after the sink did not occur in any run. It seems that it could arise only when the sink is restored from a backup; this was not tried.
- A slot that is before is not a problem. `cdc` starts from the sink's position, not from the slot, and the start check refuses only when the slot's position is after the sink's position.
- In `async` the sink was after the start of the new timeline in 0 of the 9 runs on the three versions (`sink_beyond_the_switch=0`). On one machine the standby seems to lag hardly at all. That case was made in `diverge` by cutting off the standby.

### 3.3 What `cdc` says about the promoted server

This is the output after the checkpoint that ends the recovery has finished (the experiment ran `CHECKPOINT`). It was the same in five parts.

```
RESULT pg=17.12 part=clean after CHECKPOINT: system=7723127059143012385 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=clean step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3683A10 does not name a position of the new timeline"
RESULT pg=17.12 part=clean step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=clean step=refused status: attention the sink belongs to another source or timeline (7723127059143012385/row_lab, timeline 1) than the one that was asked (7723127059143012385/row_lab, timeline 2)
RESULT pg=17.12 part=clean step=refused command="cdc status" exit=1
RESULT pg=17.12 part=clean step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723127059143012385/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723127059143012385/row_lab"), timeline 2)"
```

| Command | Result | Exit code |
|---|---|---|
| `cdc` (`--once`) | Fatal error: the timeline differs. It does not retry | 1 |
| `cdc status` | Two lines `attention` (no pipeline reads the slot; the sink is of another timeline) | 1 |
| `cdc snapshot --all` | Error: the sink of another source. The sink is not changed | 1 |

Before the checkpoint it was different. Directly after the promotion `cdc status` printed 1 as the source's timeline, and there was no `attention` about the timeline.

```
RESULT pg=17.12 part=clean step=at_once status: source id=7723127059143012385/row_lab timeline=1 wal_end=0/3683AC0 version=17.12
RESULT pg=17.12 part=clean step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=clean step=at_once command="cdc status" exit=1
```

### 3.4 What the timeline check prevents, and the defect of that check

Run: `sh experiments/failover/run.sh diverge`. Without `synchronized_standby_slots`, 20,000 rows were committed on the primary while the standby was cut off. The pipeline stored them and the standby did not receive them.

```
RESULT pg=17.12 part=diverge 10 s later at most: sink_rows=20000 sink_position=0/3A0F028 primary_wal_end=0/3A100A8 primary: confirmed_flush_lsn=0/3A0F028 restart_lsn=0/3674F80 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=diverge promoted: timeline_2_begins_at=0/3675DA8 sink_position=0/3A0F028 slot_is=before_the_sink_position sink_position_is=after_the_switch
RESULT pg=17.12 part=diverge rows 'only on the old primary': sink=20000 promoted_server=0
```

The sink holds transactions that the new source does not have, and the sink's position `0/3A0F028` is after the place `0/3675DA8` where the new timeline branched off. In the new timeline, other content is written at the LSNs in between. If the stream is started again from the sink's position, the changes committed in that range are not delivered. This is what the timeline check prevents: (1) keeping changes that exist only in the sink as if they were the source's, (2) skipping changes that were committed in the new timeline before the sink's position.

Directly after the promotion another check applied first.

```
RESULT pg=17.12 part=diverge step=at_once command="cdc --once" exit=1 said="ERROR cdc: the sink checkpoint 0/3A0F028 is beyond the end of the source's WAL 0/36B6000: the source was taken back to an earlier state, and changes it makes before reaching 0/3A0F028 again would be skipped"
```

This check (the sink's position is after the end of the source's WAL) passes as soon as the WAL of the new source goes past the sink's position. After that only the timeline check is left to prevent it, and that check did not work at this moment.

```
RESULT pg=17.12 part=diverge committed on the promoted server: 1 row 'after the promotion' at 0/36B7898, the sink's position is 0/3A0F028
RESULT pg=17.12 part=diverge committed on the promoted server: 40000 rows of order_items 'later on the new timeline', its WAL ends at 0/3E1B258 now: after_the_sink_position
RESULT pg=17.12 part=diverge promoted, 0.82 s after the promotion: system=7723127693673111585 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=diverge step=wal_passed command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A0F028 until=0/3E1B258"
RESULT pg=17.12 part=diverge rows in the sink: 'after the promotion'=0 of 1, 'later on the new timeline'=40000 of 40000, 'only on the old primary'=20000 of 0
RESULT pg=17.12 part=diverge verifier after going on: state tables=12 source_rows=65436 events=86257 rebuilt_rows=85435 missing=0 extra=19999 different=1
RESULT pg=17.12 part=diverge the promoted server's control file names timeline 2 from 66.28 s after the promotion (checkpoint_timeout=5min, checkpoint_completion_target=0.9)
```

- **Defect.** `cdc` reads the timeline with `SELECT timeline_id FROM pg_control_checkpoint()` (`source_postgres::identity`, `apps/cdc/src/status.rs`, `setup_sink` in `apps/cdc/src/main.rs`). This value is the timeline of the last checkpoint recorded in the control file. The time measured until the promoted server wrote the new timeline into the control file was 66.28 seconds (17.12), 67.08 seconds (18.7) and 69.05 seconds (19.0). In an exploratory run before the script was written, the standby's log had `checkpoint starting: force` directly after the promotion. As far as is known this checkpoint is spread over `checkpoint_timeout × checkpoint_completion_target` (270 seconds by default), but the experiment verified only the measured time. When `CHECKPOINT` was run it became 2 at once.
- In that time `cdc` started with exit code 0 and read the stream from the sink's position. The row committed before the sink's position (`after the promotion`) was not delivered, and the 20,000 rows that existed only on the old primary stayed in the sink. `verifier state` gives `extra=19999 different=1`. One of the 20,000 rows came out as `different` because the new source used the same id again (the sequence's value too is only as far as the standby had received it).
- `cdc status`, `cdc snapshot` and `cdc setup sink`, which use the same value, also see the old timeline during that time. `cdc status` is as shown in 3.3. Running `cdc setup sink` in that time was not tried.
- The timeline actually in use can be read from the first 8 digits of `pg_walfile_name(pg_current_wal_lsn())` or with the replication command `IDENTIFY_SYSTEM`. The experiment printed the former as `wal_timeline`, and it was 2 from directly after the promotion.

After the checkpoint has finished, it refuses as in 3.3.

The result after this defect was fixed is in 3.7.

### 3.5 With `synchronized_standby_slots`

Run: `sh experiments/failover/run.sh held`. The same order as `diverge`; only `synchronized_standby_slots=failover_b` on the primary differs.

```
RESULT pg=17.12 part=held 10 s later at most: sink_rows=0 sink_position=0/369CB58 primary_wal_end=0/3A36AD0 primary: confirmed_flush_lsn=0/369CB58 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=held promoted: timeline_2_begins_at=0/369D8B0 sink_position=0/369CB58 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=17.12 part=held rows 'only on the old primary': sink=0 promoted_server=0
RESULT pg=17.12 part=held after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30003 events=31011 rebuilt_rows=30003 missing=0 extra=0 different=0
```

- The commit on the primary finished without waiting (asynchronous replication). But the logical walsender sent only up to the place the standby had confirmed as received. In 10 seconds not one of the 20,000 rows came to the sink, and the sink's position did not move either.
- After the promotion the sink's position is before the start of the new timeline. The 20,000 rows are neither in the sink nor in the new source (they are what the failover itself lost).
- After the timeline record had been corrected by hand (`manual step: UPDATE row_checkpoint SET timeline = 2`), the pipeline went on from the sink's position, delivered the load after that too, and then `verifier state` passed. `clean` and `crash` are the same.
- The price: while the standby is cut off the pipeline receives nothing. The latency and the amount of WAL kept on the primary during that time were not measured.

Without this setting (`async`) the result depends on how far the standby lagged at the moment of the failure. In all 3 runs it did not lag and the result of going on was equal, but nothing guarantees that.

### 3.6 Conclusion

- The condition for being allowed to go on comes down to one: **the sink's position ≤ the position at which the new timeline begins**. When this condition holds, everything the sink has is also in the new source, and the changes after the sink's position are kept by the slot. `synchronized_standby_slots` is the server's means of making this condition always hold.
- The conditions on the slot are the same as in the present start check: the slot exists, it is not invalidated, and its position is not after the sink's position.
- The present `cdc` does not examine the condition and refuses when the timeline differs. Refusing is the right default. But because of the defect of 3.4 the refusal does not work directly after a promotion.

If it is implemented, in which Phase, and what:

| What | Phase | Content |
|---|---|---|
| How the timeline is read | **Fixed (3.7)** | Read the timeline that is being written now, not that of the last checkpoint (`IDENTIFY_SYSTEM`, or `pg_walfile_name(pg_current_wal_lsn())`). Three places: `source_postgres::identity`, `cdc status`, `cdc setup sink`. As a regression check, the step `wal_passed` of `experiments/failover/run.sh diverge` must end with a refusal. Since it is the fix of a defect, it is done separately from the failover feature, and first |
| Going on from a promoted source | Phase 10 (the phase that settles the compatibility range and the operator's document) | When the start check finds another timeline and the same system identifier, it reads the position of the branch from the history of the new timeline (replication command `TIMELINE_HISTORY`). If the sink's position is before it or equal, it corrects the sink's timeline record in a sink transaction and goes on. If it is after, it refuses as now and points to the procedure of chapter 4. The default remains refusing, and a setting turns it on. The position record of the Kafka sink needs the same record |
| The failover property of the slot | Phase 10 | With a setting (`[source] failover = true`), `cdc setup source` and the first start make a failover slot (17 or later). `cdc status` prints `failover`. The state of the standby's copy (`synced`, `temporary`) can be known only by connecting to the standby, so the operator's document describes how to check it |
| Check | The same Phase as above | Move this experiment to `scripts/failover.sh` and run it with `make failover`. The simulation gets "a source whose timeline changes and whose sink is before/after the position of the branch" |

### 3.7 After the report: the result of fixing the defect of 3.4

`source_postgres::identity`, `cdc status` and `cdc setup sink` were made to use `source_postgres::TIMELINE` (the first 8 digits of `pg_walfile_name(pg_current_wal_lsn())`). `diverge` of `experiments/failover/run.sh` was changed so that it fails if `cdc` starts in the step `wal_passed`. Run: `PG_VERSION=17 sh experiments/failover/run.sh diverge clean` (fixed binaries).

```
RESULT pg=17.12 part=diverge step=at_once command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3A35108 does not name a position of the new timeline"
RESULT pg=17.12 part=diverge step=wal_passed command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3A35108 does not name a position of the new timeline"
RESULT pg=17.12 part=diverge step=wal_passed_timeline_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A35108 until=0/3E3E890"
RESULT pg=17.12 part=diverge the promoted server's control file names timeline 2 from 68.32 s after the promotion (checkpoint_timeout=5min, checkpoint_completion_target=0.9)
ALL PASS: PostgreSQL 17.12: diverge clean
```

- Directly after the promotion, and after the WAL of the new source had passed the sink's position, `cdc` refused because the timeline differs, also while the control file still named timeline 1. The check that applies first directly after the promotion also changed, from "after the end of the WAL" to the timeline (the timeline is looked at first).
- When the timeline record is corrected by hand and the pipeline goes on (`wal_passed_timeline_set`), the result is the same as in 3.4: one committed row is skipped and the table differs. Examining this condition (the sink's position is after the position of the branch) belongs to "going on" in 3.6 and was not implemented.
- After the fix only `diverge` and `clean` on 17.12 were run. The failover experiments on 18.7 and 19.0 and the other parts were not run again with the fixed binaries.

## 4. Question 2: the procedure when going on is not possible

Run: `sh experiments/failover/run.sh resnap`. A load was delivered without slot synchronisation (`cdc setup` as it is), then the pipeline was ended, and on the primary 5 rows of `orders` that the sink has were deleted, 1 was updated and 1 was inserted. After the standby had received this, the primary was killed and the standby promoted.

### 4.1 Is `cdc snapshot --all` enough

It is not. The snapshot ran only after three things had been corrected by hand.

```
RESULT pg=17.12 part=resnap promoted: logical_slots=0
RESULT pg=17.12 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=17.12 part=resnap step=refused status: attention the sink belongs to another source or timeline (7723128240364630049/row_lab, timeline 1) than the one that was asked (7723128240364630049/row_lab, timeline 2)
RESULT pg=17.12 part=resnap step=refused status: attention the sink has a position and the slot row_lab_slot does not exist: changes after that position cannot be delivered
RESULT pg=17.12 part=resnap step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723128240364630049/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723128240364630049/row_lab"), timeline 2)"
RESULT pg=17.12 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: no pipeline has started on this sink yet: its first start takes the snapshot (CDC_SNAPSHOT), and tables can be asked for again afterwards"
RESULT pg=17.12 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=17.12 part=resnap manual step: pg_create_logical_replication_slot('row_lab_slot', 'pgoutput') on the promoted server: confirmed_flush_lsn=0/36AC1F0 restart_lsn=0/36AC1B8 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=resnap step=slot_made command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=17.12 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/36AC1F0, ahead of the sink checkpoint 0/369D950: changes between the two were confirmed without being stored and may be missing"
RESULT pg=17.12 part=resnap manual step: UPDATE row_checkpoint SET end_lsn = '0/36AC1F0' (the new slot's position; in the sink, by hand)
RESULT pg=17.12 part=resnap step=position_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/36AC1F0 until=0/36EA000"
```

| Step | `cdc snapshot --all` | `cdc` |
|---|---|---|
| Directly after the promotion (no slot, timeline differs) | Refused: the sink of another source | Refused: there is no slot |
| After correcting the sink's timeline record by hand | Refused: no pipeline has started on this sink | Refused: there is no slot |
| After making a slot on the new source by hand | Accepted | Refused: the slot's position is after the sink's position |
| After setting the sink's position to that of the new slot by hand | | Reads the snapshot and goes over to the stream |

- The error message of `cdc snapshot` in the second row does not fit the situation. The sink is in use, and what is gone is the slot (`may_ask` refuses "the position is 0 or there is no slot" with one sentence).
- The refusal in the third row is the same also when a snapshot has been requested. A new slot has the position of the moment it was made, and that position is after the sink's position. The changes in between are covered by the snapshot, so nothing is lost, but the start check does not know that.
- When the sink's position is after the end of the new source's WAL (`diverge`), the check "after the end of the WAL" of 3.4 applies instead of the third check. In `diverge` the snapshot was requested after the WAL of the new source had passed the sink's position.

### 4.2 Deletions in between

The sink after the snapshot was read in two ways: with `verifier state`, and with two consumers that apply the events of `orders` one by one in the order of the key (`commit_lsn`, `event_index`) (`experiments/failover/tools.py consumer`). `plain` does nothing at `SNAPSHOT_BEGIN`, and `reset` removes all rows of that table.

```
RESULT pg=17.12 part=resnap after the pipeline ended, on the old primary: deleted orders 1000000000000011,1000000000000003,1000000000000016,1000000000000001,1000000000000008, 1 row updated, 1 inserted
RESULT pg=17.12 part=resnap verifier state: state tables=12 source_rows=25433 events=51726 rebuilt_rows=25433 missing=0 extra=0 different=0
RESULT pg=17.12 part=resnap verifier snapshot: snapshot tables=12 done=12 reads=25433 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
RESULT pg=17.12 part=resnap consumer=plain table=orders source_rows=25142 rows=25147 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=17.12 part=resnap consumer=reset table=orders source_rows=25142 rows=25142 extra=0 missing=0 different=0
```

- The sink has no `DELETE` events for the 5 deleted rows. A snapshot delivers only the rows that exist now, as `READ`.
- `verifier state` passes, because it starts a table from the `READ` events after the last `SNAPSHOT_BEGIN`.
- A consumer that applies the events in order becomes equal to the source only when it treats `SNAPSHOT_BEGIN` as "this table starts again here". If it does not, the 5 deleted rows remain. The updated row and the inserted row are right either way, because `READ` overwrites them.
- It is the same in `diverge`. Of the rows that existed only on the old primary, 19,999 remain for the `plain` consumer and none for the `reset` consumer.

```
RESULT pg=17.12 part=diverge verifier after the snapshot of every table: state tables=12 source_rows=65436 events=151717 rebuilt_rows=65436 missing=0 extra=0 different=0
RESULT pg=17.12 part=diverge after the snapshot: consumer=plain table=orders source_rows=25146 rows=45145 extra=19999 missing=0 different=0 extra_ids=2,3,4,5,6,7,8,9
RESULT pg=17.12 part=diverge after the snapshot: consumer=reset table=orders source_rows=25146 rows=25146 extra=0 missing=0 different=0
RESULT pg=17.12 part=diverge keys in the sink: greatest commit_lsn of the old timeline=0/3A0EFF8 commit_lsn of the snapshot=0/3E3008F
```

- The key of an event has no timeline. The LSNs of the new timeline begin again at the position of the branch, so when the sink holds events beyond that position, the `commit_lsn` of a new event can be smaller than that of an old one. In the experiment the check "after the end of the WAL" blocked that range, so the `commit_lsn` of the snapshot (`0/3E3008F`) was greater than the maximum of the old events (`0/3A0EFF8`). Without that check the order would be mixed, and if the same LSN came up, `ON CONFLICT DO NOTHING` would discard the new event. This case was not made.

### 4.3 A new sink

The slot on the new source was dropped, `cdc setup sink` was run on an empty database, and then `cdc` was started. Nothing was corrected by hand.

```
RESULT pg=17.12 part=resnap new sink: command="cdc setup sink" exit=0 said=" INFO cdc: sink initialised source=7723128240364630049/row_lab position=0/0"
RESULT pg=17.12 part=resnap step=new_sink command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/385F2A0 until=0/385F2D8"
RESULT pg=17.12 part=resnap new sink: verifier state: state tables=20 source_rows=30001 events=30041 rebuilt_rows=30001 missing=0 extra=0 different=0
```

This is the only procedure that works now without manual changes. The events and the numbers of the schema versions of the old sink are not continued. Consumers have to read the new sink from the beginning.

### 4.4 Conclusion

- `cdc snapshot --all` is a command that reads the tables again from a source of the same timeline. There is no command that brings a sink whose source has changed back into line.
- The three things corrected by hand (timeline, slot, position) have to fit together, and if one of them is wrong, changes are lost. This is not something to leave to an operator as SQL.
- To keep using the same sink, consumers have to know what `SNAPSHOT_BEGIN` means. The documents do not have that rule now.

If it is implemented, in which Phase, and what:

| What | Phase | Content |
|---|---|---|
| Document | Phase 10 (operator's document) | Describe "a first start on a new sink" as the procedure after a failover. Describe the consumer rule "on `SNAPSHOT_BEGIN`, discard the rows of that table" as part of the contract of the events |
| A command that brings a sink whose source has changed back into line | Phase 10, together with "going on" of 3.6 | `cdc snapshot --all --new-timeline` (the name is not decided): checks that the system identifier is the same, makes the slot if there is none, and in one sink transaction corrects the timeline and the position and makes all tables `pending`. If the sink's position is after the end of the new source's WAL, it records the difference and lowers the position to that of the new slot |
| Error message | Follow-up fix of Phase 8 | Make `cdc snapshot` not say "has never started" about a sink in use whose slot is missing |
| The key of the events and the timeline | To be judged in Phase 10 | If the same sink is to be used on across timelines, it has to be decided whether to put the timeline (or a number that the sink raises) into the ordering key. This changes the format, so it is considered together with the Debezium-compatible encoder |

## 5. Question 3: PostgreSQL 15 and 16

Run: `PG_VERSION=16 sh experiments/failover/run.sh resnap spare`, and the same with `PG_VERSION=15`.

### 5.1 What is there after the promotion

```
RESULT pg=16.16 part=resnap promoted: logical_slots=0
RESULT pg=16.16 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=16.16 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/367F5E8, ahead of the sink checkpoint 0/36711B0: changes between the two were confirmed without being stored and may be missing"
RESULT pg=16.16 part=resnap consumer=plain table=orders source_rows=25138 rows=25143 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=16.16 part=resnap consumer=reset table=orders source_rows=25138 rows=25138 extra=0 missing=0 different=0
RESULT pg=16.16 part=resnap new sink: verifier state: state tables=20 source_rows=29995 events=30035 rebuilt_rows=29995 missing=0 extra=0 different=0
RESULT pg=15.20 part=resnap promoted: logical_slots=0
RESULT pg=15.20 part=resnap new sink: verifier state: state tables=20 source_rows=29999 events=30039 rebuilt_rows=29999 missing=0 extra=0 different=0
```

The promoted server has no logical slot. What follows was the same as in chapter 4: the refusals of `cdc` and `cdc snapshot`, the snapshot after three things corrected by hand, the difference between the two consumers, the new sink. On 15.20 and 16.16 every step of `resnap` had the same result as on 17.12.

### 5.2 16: a logical slot made on the standby in advance

From 16 on, logical decoding is possible on a standby. Two things were looked at: whether the pipeline can read directly from the standby, and whether a slot made in advance on the standby with the pipeline's name can be used after the promotion.

```
RESULT pg=16.16 part=spare step=on_standby command="cdc --once" exit=1 said="ERROR cdc: db error: ERROR: recovery is in progress"
RESULT pg=16.16 part=spare step=on_standby command="cdc status" exit=2
RESULT pg=16.16 part=spare on the standby: pg_create_logical_replication_slot said="(row_lab_slot,0/3000060)"
RESULT pg=16.16 part=spare after a load through the primary: standby confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 temporary=false active=false wal_kept_for_it_bytes=6766904 sink_position=0/3674138
RESULT pg=16.16 part=spare promoted: slot confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 temporary=false active=false
RESULT pg=16.16 part=spare promoted: timeline_2_begins_at=0/3674138 sink_position=0/3674138 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=16.16 part=spare step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3674138 does not name a position of the new timeline"
RESULT pg=16.16 part=spare manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=16.16 part=spare after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29997 events=30984 rebuilt_rows=29997 missing=0 extra=0 different=0
RESULT pg=15.20 part=spare on the standby: pg_create_logical_replication_slot said="ERROR:  logical decoding cannot be used while in recovery"
```

- `cdc` cannot read from a standby. The query that reads the start state (`pg_current_wal_lsn()`) fails on a server in recovery. `cdc status` ends with exit code 2.
- A slot made on the standby is still there after the promotion, and since it stays at the position at which it was made, it is before the sink's position. After the timeline record had been corrected by hand, the pipeline went on from the sink's position with that slot, and `verifier state` passed. It was the same on 17.12, 18.7 and 19.0.
- This experiment killed the primary after the pipeline had caught up. 16 has no `synchronized_standby_slots`, so there is no means of preventing the case of 3.4 (a failure in which the sink holds what the standby had not received). The condition for being allowed to go on (3.6) is the same, and whether it holds has to be checked at every failure.
- Cost: it is a slot that nobody advances. For one load the standby held about 6.8 MB of WAL for that slot, and this grows as long as it is not advanced. Advancing it periodically (`pg_replication_slot_advance` up to the sink's position) was not run.
- With 15 a logical slot cannot be created on a standby.

Conclusion: with 15 and 16, what remains after a promotion is a new sink (or a new snapshot after the manual work of 4.1). The spare slot of 16 works, but a separate means of managing the slot is needed.

If it is implemented, in which Phase, and what:

| What | Phase | Content |
|---|---|---|
| Document | Phase 10 (compatibility range) | State that with 15 and 16 a new sink (or the command of 4.4) is needed after a failover of the source |
| A spare slot on the standby | Proposed not to implement | It works only with 16, and `cdc` would have to connect to the standby to advance the slot. The slot synchronisation of 17 does the same inside the server |
| Reading from a standby | Later | For `cdc` to use a standby as its source, the places that use `pg_current_wal_lsn()` have to be changed so that they also work on a server in recovery. This is a subject of its own, apart from failover |

## 6. Question 4: a standby instance of the engine

Run: `sh experiments/failover/run.sh two takeover cut` (17.12, one server and one sink, no standby server). The writer is `producer demo 20`.

### 6.1 Starting a second process while the first one runs

```
RESULT pg=17.12 part=two second pipeline: exit=1 after_s=30.49 said="ERROR cdc: replication slot row_lab_slot is in use by another connection (server process 121) after 30 s: another pipeline is running on this slot"
RESULT pg=17.12 part=two first pipeline: running=yes restarts=0 superseded=0 generation_before=1 generation_after=1
```

The second process ended after 30.49 seconds with exit code 1. It did not open the sink, so the generation number stayed the same and the first process was not affected.

### 6.2 Killing the first process with `kill -9` and starting the second one at once

```
RESULT pg=17.12 part=takeover run=1 slot_free_s=0.00 second_streams_s=0.07 second_stored_first_event_s=0.16 second_restarts=0
RESULT pg=17.12 part=takeover run=2 slot_free_s=0.02 second_streams_s=0.08 second_stored_first_event_s=0.19 second_restarts=0
RESULT pg=17.12 part=takeover run=3 slot_free_s=0.02 second_streams_s=0.10 second_stored_first_event_s=0.21 second_restarts=0
RESULT pg=17.12 part=takeover run=4 slot_free_s=0.03 second_streams_s=0.09 second_stored_first_event_s=0.20 second_restarts=0
RESULT pg=17.12 part=takeover run=5 slot_free_s=0.04 second_streams_s=0.09 second_stored_first_event_s=0.19 second_restarts=0
RESULT pg=17.12 part=takeover runs=5 median_slot_free_s=0.02 median_second_streams_s=0.09 median_second_stored_first_event_s=0.19
```

| Measurement (from the kill, 5 times) | Median | Range |
|---|---|---|
| The slot is released on the server (`active_pid` changes, checked every 20 ms) | 0.02 s | 0.00–0.04 s |
| The second process starts the stream | 0.09 s | 0.07–0.10 s |
| The second process stores its first event | 0.19 s | 0.16–0.21 s |

When a process dies, the operating system closes its connections and the server releases the slot at once. The second process took over without a restart. These are values from the same machine.

### 6.3 When only the network of the first process is cut

The first process was connected to the source through Toxiproxy, which was made to discard the data in both directions (with the connection left open). The second process was connected directly, and each time it ended it was started again 1 second later.

```
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=1 slot_free_s=60.01 second_stored_first_event_s=61.09 second_ended_before="attempt=1 exit=1 at_s=30.46;"
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=1 first pipeline: lost_the_stream_s=60.01 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 7.5s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=60s runs=3 median_slot_free_s=59.07 median_second_stored_first_event_s=59.97
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 slot_free_s=9.04 second_stored_first_event_s=9.33 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 first pipeline: lost_the_stream_s=9.02 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 6.5s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=10s runs=3 median_slot_free_s=9.04 median_second_stored_first_event_s=9.33
```

| `wal_sender_timeout` | The slot is released (median of 3 times) | The second stores its first event | Attempts of the second that ended before |
|---|---|---|---|
| 60 s (default) | 59.07 s | 59.97 s | 1 (exit code 1 after 30 seconds) |
| 10 s | 9.04 s | 9.33 s | none |

- The server ends the walsender only when there has been no answer for `wal_sender_timeout`. Until then the slot belongs to the dead connection. The time is 1 second shorter than the setting because the last answer came shortly before the cut.
- With 60 seconds the first attempt of the second process ended after 30 seconds. Something has to start it again for the takeover to happen.
- The first process did not end by itself. While it cannot reach the source, it gives up reading the start state every 10 seconds and tries again. The owner of the sink is checked after the source has been read, so it does not learn that it was superseded (`superseded`). It cannot write to the sink, because the generation number is checked. This does no harm, but the process remains.
- When the server closed the connection, Toxiproxy passed this on to the first process (`lost_the_stream_s` is equal to the moment the slot was released). A cut in which the server's closing is not passed on either was not run. For that case the receiving side has a limit on silence (the server's `wal_sender_timeout`) (`receiver_actor.rs` of `cdc-engine`).

### 6.4 What a standby instance lacks now

| What is needed | Now | What is missing |
|---|---|---|
| Only one of the two writes (fencing) | There. The generation number of the sink (`Claim`) and the slot's single connection | Nothing |
| Waiting instead of ending | Not there. If the slot is in use, exit code 1 after 30 seconds | A waiting mode: try again periodically until the slot is released, and do not open the sink in the meantime (it does not open it now either) |
| A way of knowing that the first process is dead | `active` of the slot (it changes only when the server has learned of the end of the connection) | A record that tells apart the case of a process that is alive and cannot work. If the time of the last check is put into the sink's owner record (a lease), this can be known independently of the source |
| The time of a takeover when the network is cut | `wal_sender_timeout` (60 seconds by default) | Apart from lowering the server's setting, the only way is to end the walsender (`pg_terminate_backend`), and `cdc_replicator` does not have the right to do so. Not run |
| The end of a superseded process | It learns of it at a commit or an idle check | It does not learn of it while it cannot reach the source (6.3). Checking the owner of the sink first when reading the start state is enough |

If it is implemented, in which Phase, and what:

| What | Phase | Content |
|---|---|---|
| Document | Phase 10 (operator's document) | Describe as the basic setup one process that a service manager starts again. Measured values: 0.2 seconds when the process died, `wal_sender_timeout` when the network was cut. A process on a second machine gets the same result with "start again when it ends" (the setup of 6.3) |
| A superseded process ends also without the source | Follow-up fix of Phase 8, or Phase 9 | In `inspect`, check the owner of the sink before the queries to the source. The simulation gets "a pipeline that is superseded while it cannot reach the source" |
| Waiting mode (`cdc --standby`) | After v1.0 | If the slot is in use, wait instead of ending. The exit code and the log tell that it is waiting. High availability is not in the scope of v1.0 (`pg-row-dev-plan-spec.md` chapter 9), and the setup that starts the process again gives the same takeover time, so it is put off |
| A lease on the sink | After v1.0, together with the waiting mode | The time of the last check in the owner record. When the waiting process sees "the slot is held and the lease has expired", it tells the operator. Taking the slot away by force needs rights on the server, so it is not done automatically |

## 7. Summary of the implementation proposals

| Order | What | Phase | Grounds |
|---:|---|---|---|
| 1 | Read the timeline from the WAL that is being written now | **Fixed (3.7)** | 3.4. For 66 seconds after the promotion the start check did not refuse |
| 2 | The error message of `cdc snapshot`; the order in which a superseded process checks the owner | **Fixed (Phase 9 Step 1)** | 4.1, 6.3 |
| 3 | Operator's document: the procedure after a failover (a new sink), the consumer rule for `SNAPSHOT_BEGIN`, how to make a failover slot, the setup that starts the process again | Phase 10 | 3.1, 4.2, 4.3, 6.2 |
| 4 | Going on from a promoted source (condition: the sink's position ≤ the position of the branch), the setting for a failover slot, `make failover` | Phase 10 | 3.5, 3.6 |
| 5 | A command that brings a sink whose source has changed back into line; the timeline in the key | To be judged in Phase 10 | 4.4 |
| 6 | The waiting mode and a lease on the sink | After v1.0 | 6.4 |

1 is the fix of a defect and independent of the rest. Even if 4 is not done, the document of 3 is needed.

## 8. What was not run

- The Kafka sink. In all experiments the sink is PostgreSQL. With a Kafka sink the steps that correct the timeline record and the position by hand become writing a new position record, and this was not tried.
- A promotion with a slot after the sink's position. It did not occur in any run, and it was not made by taking the sink back to the past either.
- The case in which the checkpoint takes longest (the value computed as an upper bound of 270 seconds), and `cdc setup sink` during that time.
- A collision of keys when LSNs of the new timeline overlap with the LSNs of old events in the sink (4.2). It can be made only by getting past the check "after the end of the WAL" by hand.
- The cost of `synchronized_standby_slots`: the latency and the amount of WAL kept while the standby is cut off, setups with several standbys, the combination with synchronous replication (`synchronous_standby_names`).
- Turning the old primary into a standby again with `pg_rewind`, a second failover (timeline 3), a planned switchover, a source whose timeline changed by a point-in-time recovery.
- A load with two-phase commit (`--two-phase`) and DDL. The load was run with `--ddl-one-in 0`.
- The experiments of chapter 6 were made only on 17.12 and on one machine. A cut in which the end of the connection cannot be passed on by the server, releasing the slot with `pg_terminate_backend`, shortening the time with `tcp_keepalives_*`.
- Operating the spare slot of 16 by advancing it with `pg_replication_slot_advance`.
- Failover managers such as Patroni, and managed services.
- Combinations of different versions for source and sink.
