# Development log — v0.5 (Phase 5: generalisation)

English | [한국어](dev-log-v0.5-kr.md)

The spec is `v0.5-spec.md`. At the end of each step it records what was done, what was verified, what was not run, and mistakes.

---

## Step 1: Spec and precheck (done 2026-12-19)

### What was done

| Subject | Content |
|---|---|
| `notes/v0.5-spec.md` | Replaces `v0.5-spec-draft.md`. The 13 decisions were settled as proposed |
| Precheck | 8 behaviours of the server were run in a temporary container of `postgres:17-alpine` and written into chapter 8 of the spec |
| Review | 15 points of an independent review (a review that read the code) and 10 points of a cloud review were taken in (chapter 10 of the spec) |
| `notes/pg-row-dev-plan-spec.md` | The steps of Phase 5, the proposal to put off streaming, the decision to move the work on the round trip time forward to Step 6 |

### What the precheck showed differently from the draft

- For a domain column the server sends the name of the base type. The draft kept domains as text.
- When a transaction in progress is received by streaming and the connection is cut, the server sends it again from the beginning, even if the received position was reported as the confirmed position (of 60,000 rows, 49,839 had been received when it was cut; after connecting again, 60,000 rows). Streaming does not solve "a large transaction does not get through on a connection that is often cut".

### A defect of the present code found in the review

- When `pg_logical_emit_message` is called once in the source, the engine stops. The replication client always requests logical messages, and `source-postgres` ends them as an error. It is corrected in Step 2.

### One CI failure on `main` (right after the merge of v0.4)

`one` of `verify` failed with "a pipeline superseded while idle kept running". The commit with the same content passed in the CI of the branch and in the local runs.

- The check supersedes an idle engine and cuts its sink connection, and then waits 40 seconds for the engine to end when it writes to the sink at its next idle advance.
- The engine log of the failed run has only the one start line, and nothing happened for 42 seconds.
- An idle advance takes place only when the WAL of the source has moved. This check writes nothing to the source while it waits. In the runs that passed, records of the server left over from the step before (a checkpoint and so on) are assumed to have moved the WAL in the meantime. That the WAL did not move in the failed run could not be verified directly (the log has no positions).
- The check was corrected to write to a table that is not published. After the correction `ONLY="one"` passed 3 times. It had passed locally before the correction too, so these 3 times do not prove the cause.
- It is not considered a defect of the engine. That a superseded engine does not end while it has no reason to write to the sink is the design of S6 (the generation is checked at a commit).

---

## Step 2: Internal model and decoder (done 2026-12-19)

The values are still all carried as text, and the format of the stored events (format 1) and the scope of the one table `orders` are unchanged. What changed is the shape of the model and the range of messages the decoder reads.

### What was done

| Subject | Content |
|---|---|
| `cdc-core` | The model of 3.1 of the spec. `Cell` → `Value` (`Bool`, `Int`, `Float` added), `Old::{None, Key, Full}`, `RowOp` and `Op` (`Truncate` only in `Op`), `TxInfo`, `commit_time` of `Change::Begin`, `Change::Truncate`, `Column.type_name`. `RowEvent` has `position`, `index`, `tx: Option<TxInfo>`, `old`, `new` |
| The decoder of `source-postgres` | It remembers Type (`Y`) and uses it for the type name of a column. Truncate (`T`) → `Change::Truncate`. Origin (`O`) and logical messages (`M`) are read with their format checked and dropped. The kind of the old tuple (`K`/`O`) is distinguished by `Old`. The commit time of Begin is converted to microseconds since 1970 |
| `source-postgres/src/types.rs` | A table OID → name of 43 built-in types and their array types. A type that is not in the table and whose name the server did not send either is `oid:<number>` |
| The Source of `source-postgres` | Logical messages, which the replication client passes up separately, are dropped instead of being ended as an error (debug log). The session settings of the replication connection are fixed by start-up options: `datestyle=ISO`, `intervalstyle=postgres`, `extra_float_digits=3`, `timezone=UTC`, `bytea_output=hex` |
| `cdc-engine` | The Sink Actor makes `Change::Truncate` into one event per table (the indexes follow the order the server wrote). The place where rows and TRUNCATE receive their key was gathered in one function |
| `sink-postgres` | It takes the new model and makes the same JSON of format 1. A table other than `orders` and TRUNCATE are a fatal error as now. A value that is not text gives the error "cannot be stored yet" (removed in Step 3) |
| `cdc tap` | It shows any published table. TRUNCATE and logical messages are shown as one line too |
| `cdc-testkit`, `experiments/kafka-contract` | The smallest changes that fit the new model. The commit time of the simulation is a value made from the position |
| `scripts/verify.sh` | `msg`: it emits logical messages, 1 outside a transaction, 1 in a transaction with nothing but the message, 2 before and after a row, and then checks that the engine stores only that one row without a restart |

### What was done differently from the spec

- `Value` was given equality (`Float` is compared by its bits). 3.1 of the spec said that `Value` is not `Eq` and that only a type for the tests compares by bits. The places that compare `Change` and `RowEvent` with `==` are spread over the tests of the engine, the checker of the simulation and the property tests of the decoder, so the rule was put in one place. 3.1 of the spec was corrected.
- "Checking at the start" of the session settings was not put in. Whether the settings take effect was verified once, as described below. Putting it in as a start check is done in Step 3, where the values are really converted to types.

### What was verified

- `make check` passed. Put into the unit tests of the decoder: no old tuple/`K`/`O` (UPDATE and DELETE), names from Type and names from the table, domains (names with an empty schema), types without a name, the options of Truncate and 4 cases that are refused, that Origin and logical messages do not change the state of the decoder, the conversion of the epoch of the commit time.
- Truncate, Type, Origin and logical messages were put into the model of the property tests. 4 properties passed with `PROPTEST_CASES=200000`.
- `make sim` (5,000 seeds) passed.
- Session settings: in a temporary container the defaults of `cdc_replicator` were changed to `datestyle=German, DMY`, `intervalstyle=sql_standard`, `timezone=Asia/Seoul`, `bytea_output=escape`, `extra_float_digits=-3`, and a table with columns `timestamptz`, `date`, `float8`, `float4`, `bytea`, `interval` was put into the publication. `psql` with the same settings showed `19.12.2026 15:04:05.123456 KST`, `0.3`, `a\000b`, `+1-2 +3 +4:05:06`, and `cdc tap` received `2026-12-19 06:04:05.123456+00`, `0.30000000000000004`, `\x610062`, `1 year 2 mons 3 days 04:05:06`. The start-up options take precedence over the defaults of the role.
- The whole `make verify` (defaults: 1 million rows, 12 crashes, 600 idle seconds) ALL PASS: `4 msg 6 5 stop 3 9 match one 8 7 hang quiet load i7`. In `msg` only one row was stored after 4 logical messages, without a restart. In `load` the three comparisons had 0 differences over 518,073 events.
- `experiments/kafka-contract`: `cargo clippy -D warnings` passed. The 5 cases of `ONLY=errors` passed. `ONLY=s1` passed 8 times (1 and 3 partitions, 16 cases) after the correction below.

### `s1` of the Kafka experiment, which failed now and then

`s1` (kill the broker after confirmed commits and read again) failed in 2 of 5 runs after this change. The commit before this change (`dea0c83`), taken out separately and run, also failed in 3 of 13 runs, so it was not made by this change.

- Two kinds of failure were seen. On the commit before the change the check ended with `NotLeaderForPartition`. With the code after the change the check could read but answered "the checkpoint is behind the confirmed commit, events at or before the checkpoint are missing" (checkpoint `1/48C000`, confirmed position `1/48F000`).
- The check reads once, right after the broker begins to answer again. For some seconds after it begins to answer, the broker is still choosing the leaders of the partitions and recovering the last transaction.
- The check right after the restart was corrected to repeat for up to 30 seconds (`check_settled`). A lost commit does not appear by reading again, so the repetition does not hide a violation of S1. The answers that were not good are left in the log and written before the line that says passed.
- In 8 runs after the correction there were 2 whose first answer was `NotLeaderForPartition` and which then passed. The second form ("behind the confirmed commit") did not come up again after the correction. That it is an answer that disappears by waiting was not seen directly. If it comes up again and is still the same after 30 seconds, it has to be taken for a violation of S1.
- The judgement of S1 in `notes/kafka-contract-report.md` ("holds") was not changed.

### What was not run

- `make faults`, `make verifier-check`, `make bench`. The flow of the engine was not changed (only the place that makes the events was gathered in one function), and `make sim` and `make verify` were considered to cover it. CI runs `verifier-check` and `faults` after the push.
- The remaining scenarios of the Kafka experiment (`s2 s3 s4 i6 cost discard`).
- The path that receives TRUNCATE and Type messages from a real server and stores them. The decoder reads them, but the sink still takes `orders` only, so it is verified in Steps 3 and 4. With `cdc tap` only the receiving of rows of another table was seen.

### Mistakes

- In the earlier steps 4 state files of a tool under `.omc/` were committed (`crates/cdc-testkit`, `experiments/kafka-contract`. They are in `main` too). They are no longer tracked and were put into `.gitignore` (`015e0b6`).
- That `cdc tap` stops at a logical message was missed when only the Source was corrected. It showed while the session settings were being verified, and was corrected.
- The decoder was first written to drop Origin and logical messages as a whole without looking at their content. Messages of a wrong length would have been accepted, which does not agree with the property "a truncated message is an error", so it was corrected to read them according to their format.
- When the Kafka experiment was run on the commit before the change, an environment variable that changes the build location was set, so the script did not find the executable and spent 6 rounds (90 seconds each) with "broker not ready".

---

## Step 3: Type conversion, events of format 2, record of schemas (done 2026-12-19)

The subject is still the one table `orders`. The values have types, the stored events become format 2, and an event points to a schema version.

### What was done

| Subject | Content |
|---|---|
| `source-postgres` | The decoder converts a value according to the type of its column (3.3 of the spec). The basis is the OID of the built-in types; a name received in a Type message is used only when its schema is `pg_catalog`. Text that does not fit is an error and does not change the state of the decoder |
| The start of `source-postgres` | After the replication session is opened and before the stream is started, the five settings are read in the same session and checked. If they differ it is a fatal error. `cdc tap` uses the same path |
| The events of `sink-postgres` | Format 2: `v`, `op`, `key`, `before`, `after`, and `unchanged` if needed. The table name is not in the event. The forms of all four replica identities and of TRUNCATE are made, but the sink still takes `orders` only |
| The schema versions of `sink-postgres` | `row_schemas`. When the sink opens it reads the newest schema version of each table and after that determines the numbers in memory (`versions.rs`). A new schema version is stored in the same sink transaction as the event that uses it first, and the number is taken back if it is not committed |
| Redelivery in `sink-postgres` | Events of transactions committed before the checkpoint read at the opening are not written, and no schema version is made for them |
| `row_events` | The columns `relation_oid`, `schema_version`, `commit_time`. `xid` can be NULL |
| `cdc setup sink` | On a sink that holds events of format 1 it stops and says to delete them and start again (decision 8) |
| `cdc inspect` | It adds the table name and the schema version number to each line |
| `verifier` | Its own table of types (based on the type names the plugin writes). The session that reads the reference is given the five settings. The table of an event is found in the record of schemas. The comparison of the final state turns the values back with a cast per column |
| Scripts | In `verify.sh` the check of the stored format (`schema`). In `verifier-check.sh` two kinds of damage (a value changed from a number to a string, an event that points to a schema version that is not in the record). The key pattern of `live-test.sh` |

### What the precheck settled (PostgreSQL 17)

- `-0` becomes `0` when it passes through `jsonb` (`numeric` has no negative zero). `1e308`, `1.7976931348623157e308`, `5e-324` and `0.1` of `float4` come back. So only `-0` is carried as text. 3.3 of the spec was corrected.
- `jsonb_populate_record` puts a `json`/`jsonb` value carried as text in as a JSON string. A per-column `(row->>'column')::type` turns it back into the document, and it also distinguishes the `null` document of `jsonb` from SQL NULL. The comparison of the final state in `verifier` was changed to this way.
- The replication client has a feature for sending queries in the session before the stream is started, so the session settings are read directly, without sample values.

### What was done differently from the spec

- The comparison that filters redelivery is "position < checkpoint". The spec said "at or below that position". The position of an event is the start of the commit record and the checkpoint is the end of the commit record, so an equal value means "a transaction that begins exactly at the end of the one before it and is not stored yet". 3.4 of the spec was corrected.
- The check of the record of schemas (the new item of 3.10 of the spec) was not put in. Two or more schema versions arise only from Steps 4 and 5 on. This time `verify.sh` looks with SQL at "there is one schema version and it is equal to the catalog".

### What was verified

- `make check` passed. The boundary values of condition 3 of the spec were put into the unit tests of the type conversion: the minimum and maximum of `int8`, the maximum of `oid`, `NaN`, the two infinities, `-0`, `1e308`, the maximum of `f64`, `5e-324`, `0.1` of `float4`, the empty string, the text `null`, `null` of `jsonb`, NULL. 10 kinds of text that do not fit are errors.
- The model of the property tests implements the conversion per type separately and compares it with the decoder. Passed with `PROPTEST_CASES=200000`.
- Unit tests of the schema version numbers: from 1 per table, A→B→A is version 3, the number of a transaction that was rolled back is used again, a sink that is opened again goes on from the stored number.
- Values of a real server (temporary container, `cdc tap`): a domain over `bigint` is a number, a domain over `boolean` is a boolean, a user enum that has `'t'` as a value is text, `-0`, `NaN` and `-Infinity` are text, the `null` document of `jsonb` is the text `"null"` and SQL NULL is `null`, `timestamptz` is the ISO form in UTC (including `infinity` and BC).
- `make verifier-check` ALL PASS (24 kinds of damage, including the two new ones).
- The whole `make verify` ALL PASS. The new check `schema`: after 12 crashes and restarts all 1,032,739 events are format 2, numbers are numbers, they point to the only schema version, and the columns of that schema version are equal to the catalog of the source. In `load` the three comparisons had 0 differences over 518,135 events.
- `make faults` ALL PASS: 16 restarts, 0 differences in the three comparisons over 154,926 events.
- `make sim` (5,000 seeds) passed. The engine was not changed in this step.
- `experiments/kafka-contract`: `cargo clippy -D warnings` passed (only the shape of the events changes).

### What was not run

- The real path of "a commit that was given up finishes late". The checkpoint has to move between the reading of the start position and the opening of the sink, and the scripts have no means of making that moment. The comparison and the taking back of the schema version numbers were verified by unit tests only. A way is decided in Step 5 (a load that makes several schema versions).
- The refusal when the session settings did not take effect. Only the case where the settings are right was run (every run passes this check). The lab has no device in between that removes the start-up options.
- `make bench` (Step 8), `make smoke` and `make live` (they use the default lab. Its sink has events of format 1, so `cdc setup` stops until it is emptied), the scenarios of the Kafka experiment.
- Versions other than PostgreSQL 17 (Step 7).

### Mistakes

- While the conversion was being put in, an editing script for the decoder was not applied at all because of a formatting difference in one line, but the build right after it passed with only warnings, and this was overlooked once. It was noticed by the warning (an unused function).
- 55456 was given to the user as the port of an environment for his own tests. It was a port the proxy of `make faults` uses. The ports the scripts use were first collected, and it was changed to 55472/55476.

## Step 4: Several tables, replica identities, TRUNCATE (done 2026-12-19)

What is captured is now every table of the publication. The load generator, `verifier` and the simulation handle the four replica identities and TRUNCATE. The engine (`cdc-engine`) was not changed.

### What was done

| Subject | Content |
|---|---|
| `sql/source.sql` | The tables (`type_lab`, `order_items`, `accounts`) and types (`mood`, `cents`) of appendix B. It creates the publication if there is none and adds those lab tables that are missing (it does not remove other tables). It puts `truncate` into `publish` |
| `cdc setup source` | It gives `cdc_verifier` `SELECT` on the four lab tables |
| Start check | If the publication does not exist in the source it is a fatal error (`run cdc setup source`). If it exists, the kinds it publishes and the number of tables are logged |
| `sink-postgres` | It does not distinguish tables (`ensure_supported` removed). For a table whose replica identity is `DEFAULT` and that has no primary key, `key` is `null` |
| `producer load` | One transaction mixes writes to `orders`, `order_items`, `accounts`, `type_lab` and tables of the session's own. 19 new kinds of statement: UPDATEs that change the key, UPDATEs that leave a large value as it is, DELETEs of several rows, UPSERTs, INSERTs and UPDATEs of 24 columns with boundary values, TRUNCATE of the session's own tables (one or two, including `RESTART IDENTITY` and `CASCADE`). The session's own tables are created at the start in one transaction, put into the publication, and `cdc_verifier` is given `SELECT`. If the connection is cut, this preparation is done again from the beginning |
| `verifier events` | The parser of the reference was rewritten: names with a schema and quotes, the table list of a TRUNCATE line, filtering out tables that are not published, the base types of domains. For each replica identity it makes "the shape the event must have" (`key`, `before`, `after`, `unchanged`, the options of TRUNCATE) and compares |
| `verifier state` | Rewritten. It covers all published tables; keys whose last event is a whole row are handled with set operations, the others are filled by going back through the earlier events of that row. An UPDATE that changed the key follows the old key. Events before the last TRUNCATE of a table are dropped. Tables without a key are compared as multisets. `tables=` was added to the result line |
| `verifier schemas` (new) | The check of the record of schemas. `repeated` (a schema version equal to the schema version before it), `gaps` (numbers that do not continue), `unrecorded` (an event that points to a schema version that is not in the record), `stray` (an event that does not fit the columns of its schema version), `stale` (the last schema version differs from the catalog) |
| `verifier journal` | TRUNCATE is counted as a statement that leaves no marker |
| Simulation | In the script: five tables (four replica identities), four kinds of replacing a Relation, TRUNCATE, three kinds of old tuple, five kinds of values and "not delivered". The in-memory sink implements the rule of the schema versions and the comparison with the checkpoint. In the checker: `WrongVersion`, `VersionTwice`, `Versions` |
| Scripts | In `verify.sh` `multi` (conditions 4–7) and the check of the shapes in `load`, in `verifier-check.sh` 15 more kinds of damage, `faults.sh` and `verify.sh` call `verifier schemas` |

### What was done differently from the spec (carried into the spec)

- The comparison with the journal does not judge DELETE. The spec said "a DELETE on a table whose replica identity is not `FULL` is matched by the key written in the journal". The load does not read the database while it runs, so it does not know which rows were deleted. DELETE and TRUNCATE are judged by the event-by-event comparison and the comparison of the final state.
- The event-by-event comparison reads the replica identity setting and the key columns from the catalog of the source at the time of the comparison. In Step 5, when DDL that changes the replica identity comes in, they have to be read from the versions in the record of schemas.
- The session's own tables are created after the reference slot (the order in `verify.sh`). They are put into the publication in the transaction that creates them, so there are no changes before that, and `verifier` filters by the publication at the time of the comparison. The sentence in 3.10 of the spec was corrected with this condition.
- "One schema version per DDL" was not put into the check of the record of schemas. DDL is Step 5.
- "A restart does not increase the schema versions" of the simulation is checked only with the kind that stores events and position in one transaction. The log kind can have one transaction twice, so the schema versions increase even when the rule is followed. The rule on Kafka is the work of Phase 6.

### What the simulation revealed

- The simulation had not been running "a commit that was given up finishes late" of 3.4 of the spec. A commit that was given up finished with a probability of 1/4 at each later call, so by the time the engine gave up after 30 seconds and started again, it had nearly always finished already. This was noticed because there were 0 violations over 5,000 seeds even when the comparison with the checkpoint was removed from the in-memory sink. It was changed so that half of the commits that were given up finish only when the next sink is opened. Since then 2 seeds fail with `Versions` when the comparison is removed, and with it there are 0. The path written down in Step 3 as "what was not run" is therefore run in the simulation (on a real server it was still not run).
- After the store had been replaced, the front part of the events the earlier sink was writing was taken to remain in the new store (the log kind). Events without a record of their schema version remained, and the new check caught them. It was changed so that nothing remains in a replaced store.
- The unit of I6 (bounded resources) was changed from events to changes. The channel of the engine holds 1,024 changes, and a TRUNCATE of several tables is one change with several events.

### What was verified

- `make check` passed.
- `make sim SEEDS=50000`: 0 violations (condition 11). The detection of the three new violations was put into the unit tests of the checker.
- `make verifier-check` ALL PASS (40 checks). New kinds of damage: a missing `key`, a value filled in at the place of a value that was not delivered (event by event and final state, each), a missing TRUNCATE (event by event: missing; final state: 2 rows left), a TRUNCATE with changed options, a row whose INSERT, the origin of its values, is missing, a missing schema version, a duplicated schema version, a skipped schema version number, a column that is not in the schema version, an event that lacks a column of the schema version, a last schema version that differs from the catalog (condition 10).
- `multi` of `make verify` (conditions 4–7): 4 rows with the boundary values of 26 columns (the minimum and maximum of `int8`, `NaN`, the two infinities, `-0`, `1e308`, `5e-324`, the `null` document of `jsonb`, the empty string, NULL, a BC date, `24:00:00`, a multidimensional array). The 7 events of one transaction that mixes three kinds of replica identity are in the order of the statements, and there is no INSERT of the table that is not published. An UPDATE that keeps the key has no `before`, its `key` is the key of the new row, and `memo` is in `unchanged`. An UPDATE that changed the key carries the old key. A DELETE carries the key only. A TRUNCATE of three tables, including one that is not published, is 2 events (indexes 0, 1, both options true). 0 differences in the event-by-event comparison, the comparison of the final state and the check of the record of schemas.
- `load` of `make verify` (seed 1, 6 sessions): 13 deadlocks, 360,693 events, 16 tables, 0 differences in the three comparisons and the check of the record of schemas. 23 values that were not delivered, 82 UPDATEs that changed the key, 48 TRUNCATEs, 310 transactions that wrote to three or more tables.
- The remaining conditions of `make verify` passed (`4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi` in the first run, `load` and `i7` after the load was corrected). The check `schema`: 1,032,773 events after 12 crashes.
- `make faults` ALL PASS: 16 restarts, 26 runs of the load, 212 tables, 0 differences in the four checks over 114,449 events.

### What was not run

- There is no run of the whole `make verify` to its end in one go. The first run stopped at `load` (see "Mistakes" below), and after the correction only `load` and `i7` were run again. CI runs the whole.
- The path of "a commit that was given up finishes late" on a real server (it is run in the simulation only).
- A run on a real server of a table whose replica identity is `NOTHING`. It is only in the unit tests of the decoder and in the script of the simulation.
- `make bench`, `make smoke`, `make live`, the Kafka experiment, versions other than PostgreSQL 17.
- The complete revision of `README.md` and `CLAUDE.md` (Step 8). In `CLAUDE.md` only four places about commands and result lines were corrected. The description "one table" is still there.

### Mistakes

- When statements for the new tables were put into the load, the share of the statements that make deadlocks fell from 3% to 1.65%, and this was not looked at. In two trials run by hand deadlocks arose, so it was passed over, and the whole `make verify` stopped after 20 minutes at `load` with "there was not a single deadlock". The share was corrected to about 3.6% (6–25 with seeds 1–4).
- In the SQL that makes the example text of the event-by-event comparison `jsonb` was concatenated with text, so the first run ended with an error before it could show a difference.
- The pattern of `verifier-check.sh` for the result line assumed that "there is another field before the field", so it could not read `tables=`, which had become the first field of the line.

## Step 5: Schema changes (done 2026-12-19)

The load changes the schema of the session's own tables while it runs, and the three comparisons of `verifier` and the check of the record of schemas hold on it (conditions 8, 9). The pipeline (`cdc-engine`, `source-postgres`, `sink-postgres`, `apps/cdc`) was not changed. The rule that records schema versions was made in Steps 3 and 4, and this step made the means to verify that the rule is right with real DDL.

### What was done

| Subject | Content |
|---|---|
| The plan of `producer load` | One transaction in 30 (`--ddl-one-in N`, none if 0) is a transaction of its own with one DDL statement. The kinds are adding a column (`ADD COLUMN IF NOT EXISTS c<N> int4`, a name is used only once), dropping an added column (`DROP COLUMN IF EXISTS`), `v` to `int8` (once), and changing the replica identity between `FULL` and `DEFAULT`. The subject is the session's own table with a primary key. The transaction after the DDL writes the marker row and one row of that table. Later statements are made to fit the columns of that time (values of added columns, values beyond `int4` after it became `int8`). DDL does not come as the last transaction of a session |
| The execution of `producer load` | The DDL and the write after it are sent again until they are committed (limit 180 seconds). If the result of the DDL is not known, it is simply sent again; for the write it is read whether the marker row exists, to judge whether it was committed. Before the first attempt of the DDL and after its success the schema is read from the catalog and written into `ddl` of the journal (`table`, `changed`, `schema`). `ddl=` was added to the line `load …` |
| `verifier events` | For a table with two or more schema versions in the record of schemas, each line of the reference is read with the names, the replica identity and the key columns of the schema version the stored event points to (found by the transaction ID and the index within the transaction). The former name of a renamed table is also taken for a published table |
| `verifier state` | The key of the old row is read for each event from `key` or, if there is none, from `before`. From `after` of an event "columns that some later schema version does not have" are left out. The name of a table is the name in its newest schema version |
| `verifier schemas [journal...]` | It checks that the schema versions of a table are equal, in order, to "the schemas right after the DDL that changed the schema" written in the journal. `ddl=` was added to the result line |
| `verify.sh` | `ddl` (new): after ending with `--crash-at` at the four points of the transaction that uses a schema first, whether only one schema version each was made; 13 schema versions through dropping and adding a column again, a type change, a change of the replica identity, renaming the table and DDL inside a transaction, with the three comparisons; and that after the two kinds that are "not possible" (adding a column with a default, renaming a column) the event-by-event comparison is right and the comparison of the final state differs. `load`: it hands the journal to `verifier schemas` and checks that the number of schema versions is equal to the number of tables plus the number of "DDL that changed the schema" |
| `verifier-check.sh` | Damage that changed the replica identity of a schema version that is not the last: `ddl=1` if the journal is given, not visible if it is not |
| `faults.sh` | It hands the journal to `verifier schemas` |

### What was done differently from the spec (carried into the spec)

- The write after the DDL is not `INSERT ... ON CONFLICT DO NOTHING`. This transaction is also a subject of the comparison with the journal, so it begins with the marker row, and when the result is not known it is read whether the marker row exists (3.11).
- "Number of schema versions = number of DDL + 1" of the check of the record of schemas was corrected to "the schemas made by DDL are, in order, the schema versions, and the schema at creation may or may not be there as the first schema version". If nothing was written to the table before the first DDL, the schema at creation is not delivered. It does not only count but compares the content (3.10).
- The event-by-event comparison reads the replica identity from the record of schemas only for tables with two or more schema versions. This part relies on the record of the pipeline, so whether the record itself is right is judged by `verifier schemas` with the journal (a source that has nothing to do with the pipeline) (3.10).
- The subject of the DDL is only the table with a primary key. In the `_log` table without a key, sending an INSERT again can make two rows, so "a write that is sent again until it is committed" cannot be placed there.

### What was verified

- `make check` passed. New tests of the plan: a DDL stands alone and is followed by a write to the same table, the columns an INSERT names are equal to the columns of that time, column names are not used again, the last transaction is not a DDL (200 seeds).
- The whole `make verify` ALL PASS (to its end in one go): `4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7`.
  - `ddl`: one schema version each after the crashes at the four points. 13 schema versions of one table. 0 differences over 17 events one by one and 8 rows of the final state. After `b`, which had values, was dropped and added again, the rows that were not touched are equal to the source (`b` is NULL). After the two kinds that are "not possible" there are 0 differences over 19 events one by one, and the comparison of the final state reports that the 7 rows that were not written again differ.
  - `load` (seed 1, 6 sessions): 55 DDL statements, 186,863 events, 71 schema versions (16 tables + 55 DDL), 0 differences in the three comparisons and the check of the record of schemas.
- `make faults` ALL PASS: 15 restarts, 24 runs of the load, 196 tables, 674 schema versions, 0 differences in the four checks over 98,433 events (condition 9).
- `make verifier-check` ALL PASS.
- Tests by hand (throw-away containers): 0 differences with seed 3, 6 sessions, 111 DDL statements, 72,307 events. 0 differences in a run with DDL raised to one transaction in 3 (395 statements) and the source restarted three times during the load (the sessions connected again 12 times).

### What was not run

- "DDL that was already applied is sent again" (`changed` in the journal is `false`) did not arise in any run. In the test that restarted the source all 395 DDL statements were `changed: true`. This path is only in the unit tests of `verifier schemas` (lines with `changed: false` are not counted).
- `make sim`: the engine and `cdc-testkit` were not changed. Only the 200 seeds of `make check` were run.
- It was not verified whether the check `ddl` fails with "columns that a later schema version does not have are left out" turned off in the comparison of the final state (only rows with a value in `b` were left, so that the check needs that rule).
- `make bench`, `make smoke`, `make live`, the Kafka experiment, versions other than PostgreSQL 17.
- The complete revision of `README.md` and `CLAUDE.md` (Step 8). In `CLAUDE.md` only the places about commands and result lines were corrected.

### Mistakes

- Values in the range of `int8` were put unchanged into the `_log` table of the load, which has no key, and in the first test 138 transactions failed with `22003` (out of range). `v` of `_log` stays `int4`.
- The expected values written for the check `ddl` of `verify.sh` (the list of schema versions and the number of rows) were wrong in two places. It was not taken into the expected values that the schema after dropping the four columns is a new schema version even if it is equal to version 1 (A→B→A).
- `row_schemas.replica_identity` (`"char"`) was concatenated with text, and the first run of the check `ddl` ended with an SQL error. It is the same kind of mistake as `jsonb` in Step 4.
- In the first run of the restart test the sink container was restarted instead of the source (the variable `S` is the sink). It was noticed while reading the results, because the sessions had connected again 0 times.

### One failure of `faults` in CI (the cause was not found)

On the commit of Step 5 (`a829200`) `check`, `sim` and `verify` passed in CI, and `faults` failed with "walsender: its end was not noticed". It is the same check as the failure left with an unknown cause in Phase 4 Step 10.

- What was seen: for 20 seconds after `pg_terminate_backend` was called the pipeline did not restart. Unlike that time, the log did not stop. In the same `run=1` it was still storing new changes of the source 12–17 seconds later, so the replication connection was alive. Either no signal to end went to the walsender (the query found no row), or it received the signal and did not end. The script threw away the result of the query, so it cannot be known which of the two it was.
- Locally the same range (`make faults ONLY="crash servers"`) was run 9 times and it was not reproduced. The whole `make faults` also passed locally.
- What was done: the check puts "the number of walsenders told to end" and the list of the walsenders at the time of the failure (PID, state, wait event, start time) into the failure message. CI keeps the log directory of a failed `faults` (`target/faults-logs`) for 7 days. If it appears again, it is judged with these two.
- The relation to the changes of this step cannot be known. The code of the pipeline was not changed, and what differs is that DDL went into the load.

## Step 6: Number of round trips of a sink transaction (done 2026-12-20)

A sink transaction that ends with one batch now takes 2 round trips (condition 12). What changed is `sink-postgres`, and the engine is unchanged.

### What was done

| Subject | Content |
|---|---|
| Finding the origin | Of the "about 7 round trips" of Phase 4, the about 2.5 that could not be counted in the code were not additional round trips but waiting. The measurement writes at intervals of 50 ms, but with a round trip of 20 ms one sink transaction took about 80 ms, so a change waited for the transaction before it. When the interval of the writes is raised to 150 ms and 400 ms, the increase is the same, about 92 ms (4.6 round trips). The interval (`LAT_GAP_MS`) and an option that ends after measuring the latency only (`ONLY_LATENCY`) were put into `bench.sh` |
| `sink-postgres` | The begin (`BEGIN READ WRITE`), the record of schema versions, the INSERTs and the update of the checkpoint are sent without waiting for the answers (`tokio::join!`, `biased`). After it has seen that the checkpoint moved (the check of the generation), it sends the commit. Every 500 rows the next are sent only after the answers have been received. The record of schema versions became one statement that takes arrays. The first error in the order of sending is used for the classification |
| A device against writes outside the transaction | After the sink is opened the connection is given `default_transaction_read_only = on`. When the begin statement failed but the connection is alive, the server refuses to execute the later statements as auto-commit |
| `cdc-core` | "A sink that returned an error is not used again" was written into the `Sink` trait. The engine already does so |
| `make round-trips` | It compares the p50 of a run without and a run with an added round trip (`scripts/round-trips.sh`). It depends on time, so it was not put into CI |

### Measurement (round trip 20 ms, 100 single-row transactions, p50)

| | Interval 50 ms | Interval 150 ms | Interval 400 ms |
|---|---:|---:|---:|
| Before the change | 148.7 ms | 97.9 ms | 98.7 ms |
| After the change | 49.6 ms | 50.8 ms | - |

Without an added round trip it is 4–6 ms. `make round-trips`: 6.2 ms and 51.6 ms, an increase of 45.4 ms (2.3 round trips, limit 3). Half a round trip for the source, 1 for the batch that is sent at once, and half until the commit reaches the server make 2, and the rest is the delay of the proxy section.

### Independent review

The change was given to another agent for review (it was not told the conclusion, but was given the changes and the six conditions that have to be kept. It only read and did not run anything). Nothing was classified as a defect, and there are three points of low severity.

- The buffer and the schema versions were taken out before it was checked whether there is nothing to send. With the present order of calls nothing is lost, but the order was changed.
- When sending fails, the buffer is gone, so if that sink were used again, only the checkpoint could be committed without the events. The engine discards the sink after an error. That rule was written into the trait.
- Even if one statement fails in encoding, the later statements go out. They are executed inside the transaction and not committed, so this was not changed.

About the order of sending it reported that it had verified in the source that `join!` of tokio 1.54.2 polls in the written order with `biased`, and that tokio-postgres 0.7.19 puts a request into the queue at the first poll of its future.

### What was verified

- `make check` passed.
- The whole `make verify` ALL PASS (with the code in which the points of the review were corrected, to its end in one go). `load`: 55 DDL statements, 186,870 events, 0 differences. The transaction of 1 million rows of condition 9 took 32 seconds (34 before), maximum RSS 12 MB.
- `make round-trips` passed.
- `make verifier-check` ALL PASS, `make faults` ALL PASS (16 restarts, 723 schema versions, 108,727 events, 0 differences). These two were run with the code before two points of the review (the change of order and the comment) were corrected. CI runs them with the corrected code.

### What was not run

- The case that the read-only device really blocks (the begin statement fails and the connection is alive) could not be made. No way was looked for to reproduce a situation in which the server fails `BEGIN` and keeps the connection.
- The throughput of a large transaction and of batches of small transactions was not measured again with a round trip time (the measurement of Step 8).
- `make sim`: the engine and `cdc-testkit` were not changed.
- `make smoke`, `make live`, the Kafka experiment, versions other than PostgreSQL 17.

### Mistakes and environment

- The first version of `round-trips.sh` read the 95 of "p95" instead of the p50 in the result line `p50 / p95 / max`. Both runs were read as 95, so it passed with "increase 0 ms". It was noticed because the figure in the message that said passed differed from the value measured directly before. If only the fact that the check passed had been looked at, a check that cannot judge condition 12 would have remained.
- The first run of the whole `make verify` failed at `quiet` with "consumer exited". After 73 idle seconds the source connection was cut, and on connecting again the authentication of `cdc_replicator` failed. The user had restarted Docker and OrbStack around that time. It was run again and passed (the IDs of the containers for the verification were recorded every 5 seconds and did not change). The container runtime must not be restarted during a long run.

## Step 7: Runs per PostgreSQL version (done 2026-12-20)

The verification passes on PostgreSQL 15, 16, 17, 18 and 19 (condition 13). No code was changed because of a version.

### What was done

- `scripts/pair.sh` determines the image of the throw-away servers by `PG_VERSION` (default 17). `verify.sh`, `verifier-check.sh`, `faults.sh` and `bench.sh`, which use this script, all follow it.
- `scripts/versions.sh` and `make versions`: for each version they run `make verifier-check`, `make verify` with the shortened settings and `make faults`, and print the result in one line each. The logs are in `target/versions-logs`.
- "A source without the publication is refused" was put into `match` of `verify.sh`. It is an item that 3.14 of the spec said to verify in advance. The start check was put in at Step 4, but there was no check of it.

### What was verified

| Version (image) | `verifier-check` | `verify` (shortened) | `faults` |
|---|---|---|---|
| 15 (15.20) | Passed, 24 s | Passed, 618 s | Passed, 516 s. 98,438 events, 674 schema versions |
| 16 (16.16) | Passed, 23 s | Passed, 626 s | Passed, 518 s. 98,466 events, 674 schema versions |
| 18 (18.7) | Passed, 21 s | Passed, 625 s | Passed, 547 s. 104,206 events, 698 schema versions |
| 19 (19.0) | Passed, 21 s | Passed, 622 s | Passed, 544 s. 104,209 events, 698 schema versions |

- 17 (17.12) passed `make verify` with the full settings, `make faults` and `make verifier-check` in Step 6.
- In `faults` of the four versions the differences of the four comparisons are all 0.
- The new check of `match` (no publication) passed on five versions.
- 19 prints WAL positions padded with zeros, as in `0/01C1EB08` (up to 18 it is `0/1C34D50`). The scripts and `verifier` compare positions in the server or read them as `pg_lsn`, so this had no effect.

### What was not run

- `make verify` with the full settings (1 million rows, 12 crashes, 600 idle seconds) on 15, 16, 18 and 19.
- Setups in which the versions of the source and the sink differ.
- `make bench`, `make round-trips`, `make smoke`, `make live` per version.
- CI runs 17 only. Whether the runs per version are put into CI is decided in Step 8 (about 19 minutes per version).

### Mistakes

- None. But all the runs per version took about 80 minutes, and most of that was waiting. The ports and the container names are fixed, so versions cannot be run at the same time.

## Step 8: Measurement, CI, README, CLAUDE.md (done 2026-12-20)

The measurement was made again (condition 14), and the documents were brought in line with the state of Phase 5. The code was not changed.

### What was done

- The section "Type conversion, record of schema versions, 2 round trips (v0.5)" in `notes/measurement.md`: latency, throughput, memory and idle cost with a direct connection (twice), through the proxy (delay 0), and with a round trip of +2 ms and +20 ms, and the comparison with v0.4.
- README: the subject (all published tables), `key` of the event and the types of the values, schema versions, TRUNCATE, supported versions, the commands of the verification (`make round-trips`, `make versions`) and the limits were corrected to the state of Phase 5. The descriptions "one table" and "TRUNCATE and DDL are not supported" were removed.
- `CLAUDE.md`: the spec of the current phase, the scope and the limits were corrected.
- The result lines of the measurement were put into `notes/results-v0.5.md`.
- "A large transaction takes 1 round trip every 500 rows" was put into chapter 6 of the spec (below).

### What was verified

- Direct connection: latency p50 4.9, 5.0 ms. Single-row transactions 57,143 rows per second (both times), a transaction of 200,000 rows 78,740 and 74,627 rows per second. The throughput is about 4% lower than in v0.4, which is around the resolution of the loading time (0.01 seconds, about 3%).
- Round trip +20 ms: latency p50 51.3 ms (150.0 in v0.4), single-row transactions 5,525 rows per second (3,484 in v0.4). With an interval of 150 ms between the writes it is 5.6 ms and 52.2 ms, a difference of 46.6 ms, 2.3 round trips.
- The transaction of 200,000 rows with a round trip of +20 ms is 13,661 rows per second, the same as v0.4 (13,396). The reason is that the structure that receives the answers every 500 rows is unchanged. Step 6 did not reduce this case.
- `make check` passed.
- The lab (55432, 55436): the sink held 10 events of format 1, so `cdc setup` had been refusing. With the approval of the user, `row_events` and `row_checkpoint` of the sink and the slot of the source were deleted and `cdc setup` was run again (`orders` of the source is unchanged). After that `make smoke` and `make live` passed.

### What was done differently from the spec, what was decided

- **The runs per version were not put into CI.** One version takes about 19 minutes, and with four versions the runner time grows by about 80 minutes per push. CI runs 17 only, and the runs per version are made by hand with `make versions` at the end of a phase and after changing code that faces the server (the replication connection, the start check, the SQL of the sink). Putting them in as scheduled runs (for example once a week) was not decided.
- **The round trips of a large transaction** were put off to Phase 9 (performance). Sending batches one after another without answers changes the memory limit (I6) and the time at which an error is known, which goes beyond the scope of Step 6.

### What was not run

- The measurement was made on PostgreSQL 17 only. Everything but the direct connection was run once each.
- The throughput with tables whose replica identity is not `FULL`, with large values, and with a load mixed with schema changes.
- `make kafka-contract` (it is the experiment with the sink contract and does not use the code changed in this phase).
- `pg-row-cdc-plan.docx` was not corrected.

### Mistakes

- The dev-log of Step 6 said about the throughput with a round trip time only that it "is measured in Step 8". That a large transaction does not get shorter could have been known in advance from the structure, but it was written down only after the measurement.

## The cause of the failure of `faults` in CI (2026-12-20)

The failure whose cause was not found in Step 5 ("walsender: its end was not noticed") appeared again in a run of PR #7, and the diagnostic line put in at that time showed the cause. It is a defect of the check script and not a defect of the pipeline.

- **What was seen**: `0 told to end`. There was no walsender that was ended. The walsender that was there afterwards had started 1 second after the command to end it.
- **Cause**: the stage before kills the pipeline, starts it again and then waits for `recovered`. `recovered` only looks at whether the sink has come to the end of the source's WAL. If the killed pipeline had already stored up to there, it becomes true before the new pipeline starts streaming. Then there is no walsender yet that could be ended, and the script waits 20 seconds for a restart that will not happen and fails.
- **What was corrected** (`scripts/faults.sh`): before ending it, the script waits until the walsender of the pipeline is in the state `streaming` (30 seconds), and if the number that was ended is not 1, it fails at that point.
- **What was verified**: `make faults ONLY="crash servers"` passed 3 times. The CI result is in `notes/results-v0.5.md`.
- **What could not be verified**: this failure was never reproduced locally (9 times in Step 5 and 3 times now, all passed). The cause was inferred from the diagnostic line, and whether the failure is gone after the correction can be known only when runs have accumulated. Whether the failure with the same message in Phase 4 Step 10 has the same cause cannot be verified.
- **Mistake**: in Step 5 the observation "it went on storing for 17 seconds" was read as the pipeline not noticing the end, and the possibility that the command to end had not ended anything was not checked.
