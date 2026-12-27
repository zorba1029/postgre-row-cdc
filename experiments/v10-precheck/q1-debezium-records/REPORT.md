# Q1, Q2: what Debezium 3.8.0.Final writes

`sh run.sh` (about 40 s). PostgreSQL 17, Kafka 4.4.0, JSON converter without schemas,
`connector.json`. `records.txt` is every record of one run: partition, offset, headers, key, value.

- Every column is in `before` and `after`. With identity DEFAULT or USING INDEX the columns of
  `before` that are not of the key are `null`, not absent. An UPDATE that left the key as it was
  has `before: null`.
- `transaction` is there and `null`. `source` also has `origin` and `origin_lsn` (`null`).
- `source.lsn` is the position of the row's own WAL record, not of the commit. `source.sequence` is
  a string: `["<last committed>","<lsn>"]`, `[null,"<lsn>"]` in a snapshot.
- `source.snapshot` is a string: `"false"`; in this snapshot of one row a table `"first"`,
  `"last_in_data_collection"`, `"last"`.
- A changed key is three records: `d` with the old key, its tombstone, `c` with the new key.
  `__debezium.newkey` is on the first two, `__debezium.oldkey` on the third; both are JSON.
- A table with identity FULL or NOTHING and a primary key has the primary key as key. Without
  a primary key the key is null, and a DELETE is followed by a record without key and value.
- TRUNCATE is one record for each table, key null. An unchanged TOAST value is
  `"__debezium_unavailable_value"`; with FULL it is the value.
- UPDATE and DELETE of a table without a replica identity were not tried: the server refuses them.
- Three more headers, `__debezium.context.*`, are on every record.

Values: see the table in `notes/v1.0-spec.md` 8.1. Two are lossy: an array of two dimensions
(`{{1,2},{3,4}}` became `[null,null]`) and a composite value (the column is left out, with a warning).
