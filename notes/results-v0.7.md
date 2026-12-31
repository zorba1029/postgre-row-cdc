# Results of the runs of v0.7 (Phase 7)

English | [한국어](results-v0.7-kr.md)

The result lines (`PASS`, `FAIL`, `ALL PASS`, `RESULT`) of the runs that the development log's entry of each step relies on, verbatim, with the command. Runs that failed are kept too. The CI runs of each commit are at the end.

## Step 1: prechecks (2026-12-21)

**`make snapshot-precheck`** (PostgreSQL 15–19. `FAIL types` is a run with session settings made different on purpose, and has to fail)

```text
server: 15.20
RESULT basic slot=0/154A840 first_change=0/154A840 temporary_slot=0/154A980 holder_kept_it=yes; importing after the exporter ended: ERROR:  invalid snapshot identifier: "00000003-00000018-1"
number of transactions actually processed: 144482;number of failed transactions: 0 (0.000%);tps = 5779.597415 (without initial connection time);
RESULT boundary snapshot=1 S=0/1893818 before=11891 at_S=0 after=129246 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=2 S=0/1B8D580 before=21769 at_S=0 after=119368 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=3 S=0/1EB4648 before=32123 at_S=0 after=109014 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=4 S=0/21AC090 before=41953 at_S=0 after=99184 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=5 S=0/24A9680 before=51908 at_S=0 after=89229 ordered=True at_or_after_S=ok one_fewer=ok one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=6 S=0/2792CE8 before=61633 at_S=0 after=79504 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=7 S=0/2A8B748 before=71522 at_S=0 after=69615 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=8 S=0/2DB6EE8 before=81114 at_S=0 after=60023 ordered=True at_or_after_S=ok one_fewer=wrong(2) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=9 S=0/2ECFC50 before=85041 at_S=0 after=56096 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=10 S=0/31BBAA8 before=95238 at_S=0 after=45899 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
PASS boundary: 141137 transactions with changes, 10 snapshots; 'at or after S' wrong in 0; one transaction fewer seen as wrong in 9, one more in 10; a commit exactly at S in 0 snapshots, leaving it out seen as wrong in 0
RESULT relation public.orders identity=f columns=6 keys=6 same_as_catalog=True
RESULT relation public.type_lab identity=d columns=26 keys=1 same_as_catalog=True
RESULT relation public.order_items identity=d columns=5 keys=2 same_as_catalog=True
RESULT relation public.accounts identity=i columns=3 keys=1 same_as_catalog=True
RESULT relation public.odd identity=d columns=4 keys=1 same_as_catalog=True
RESULT relation public.nokey identity=n columns=2 keys=0 same_as_catalog=True
RESULT relation other.thing identity=d columns=3 keys=1 same_as_catalog=True
RESULT type oid=16418 sent=public.mood same_as_catalog=True
RESULT type oid=16426 sent=pg_catalog.int8 same_as_catalog=True
PASS relation: 7 relations, 2 types, 0 different
RESULT ddl without a lock: after a rewrite, a TRUNCATE, an added column with a default the snapshot reads [rows rows has_column values] = [  0 0 0 7 ]
RESULT ddl with ACCESS SHARE held from before the snapshot: ALTER TABLE refused by lock_timeout=1, the snapshot reads rows=100
PASS types: 5 rows by pgoutput, 5 by COPY, 130 values, 0 different
with other session settings for COPY (the check must fail):
FAIL types: 5 rows by pgoutput, 5 by COPY, 130 values, 17 different
RESULT chunks plan: Tid Range Scan on big   TID Cond: ((ctid >= '(0,0)'::tid) AND (ctid < '(1000,0)'::tid)) 
RESULT chunks plan with parameters: Aggregate   ->  Tid Range Scan on big         TID Cond: ((ctid >= $1) AND (ctid < $2)) 
NOTICE:  RESULT chunks pages=34483 chunks=18 of 2000 blocks, rows=1666667 (table has 1666667), rows per chunk 28000 to 116000, COPY of the table 193 ms, of a query for all rows 195 ms, of the chunks 225 ms
RESULT wal slot creation on an idle server wrote 56 bytes of WAL and took 100 ms; it waited 2600 ms for a transaction that was open for 3 more s, 2700 ms for a prepared one committed after 3 s
ALL PASS: PostgreSQL 15: basic boundary relation ddl types chunks wal
server: 16.16
RESULT basic slot=0/1534920 first_change=0/1534920 temporary_slot=0/1534A60 holder_kept_it=yes; importing after the exporter ended: ERROR:  invalid snapshot identifier: "00000003-00000018-1"
number of transactions actually processed: 144279;number of failed transactions: 0 (0.000%);tps = 5771.572090 (without initial connection time);
RESULT boundary snapshot=1 S=0/187E2A8 before=11909 at_S=0 after=128937 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=2 S=0/1B6EFF8 before=21686 at_S=1 after=119159 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=wrong(1)
RESULT boundary snapshot=3 S=0/1E5D870 before=31294 at_S=0 after=109552 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=4 S=0/21630D8 before=41348 at_S=0 after=99498 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=5 S=0/2466FD8 before=51311 at_S=0 after=89535 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=6 S=0/2775460 before=61414 at_S=1 after=79431 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=wrong(1)
RESULT boundary snapshot=7 S=0/2A65E88 before=71238 at_S=1 after=69607 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=wrong(1)
RESULT boundary snapshot=8 S=0/2D8B4E8 before=80879 at_S=0 after=59967 ordered=True at_or_after_S=ok one_fewer=wrong(2) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=9 S=0/2F98598 before=87664 at_S=0 after=53182 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=10 S=0/313C480 before=93359 at_S=0 after=47487 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
PASS boundary: 140846 transactions with changes, 10 snapshots; 'at or after S' wrong in 0; one transaction fewer seen as wrong in 10, one more in 10; a commit exactly at S in 3 snapshots, leaving it out seen as wrong in 3
RESULT relation public.orders identity=f columns=6 keys=6 same_as_catalog=True
RESULT relation public.type_lab identity=d columns=26 keys=1 same_as_catalog=True
RESULT relation public.order_items identity=d columns=5 keys=2 same_as_catalog=True
RESULT relation public.accounts identity=i columns=3 keys=1 same_as_catalog=True
RESULT relation public.odd identity=d columns=4 keys=1 same_as_catalog=True
RESULT relation public.nokey identity=n columns=2 keys=0 same_as_catalog=True
RESULT relation other.thing identity=d columns=3 keys=1 same_as_catalog=True
RESULT type oid=16418 sent=public.mood same_as_catalog=True
RESULT type oid=16426 sent=pg_catalog.int8 same_as_catalog=True
PASS relation: 7 relations, 2 types, 0 different
RESULT ddl without a lock: after a rewrite, a TRUNCATE, an added column with a default the snapshot reads [rows rows has_column values] = [  0 0 0 7 ]
RESULT ddl with ACCESS SHARE held from before the snapshot: ALTER TABLE refused by lock_timeout=1, the snapshot reads rows=100
PASS types: 5 rows by pgoutput, 5 by COPY, 130 values, 0 different
with other session settings for COPY (the check must fail):
FAIL types: 5 rows by pgoutput, 5 by COPY, 130 values, 17 different
RESULT chunks plan: Tid Range Scan on big   TID Cond: ((ctid >= '(0,0)'::tid) AND (ctid < '(1000,0)'::tid)) 
RESULT chunks plan with parameters: Aggregate   ->  Tid Range Scan on big         TID Cond: ((ctid >= $1) AND (ctid < $2)) 
NOTICE:  RESULT chunks pages=34496 chunks=18 of 2000 blocks, rows=1666667 (table has 1666667), rows per chunk 28000 to 116000, COPY of the table 182 ms, of a query for all rows 184 ms, of the chunks 248 ms
RESULT wal slot creation on an idle server wrote 56 bytes of WAL and took 100 ms; it waited 2800 ms for a transaction that was open for 3 more s, 2700 ms for a prepared one committed after 3 s
ALL PASS: PostgreSQL 16: basic boundary relation ddl types chunks wal
server: 17.12
RESULT basic slot=0/153C2E8 first_change=0/153C2E8 temporary_slot=0/153C428 holder_kept_it=yes; importing after the exporter ended: ERROR:  snapshot "00000071-00000002-1" does not exist
number of transactions actually processed: 119477;number of failed transactions: 0 (0.000%);tps = 4778.585321 (without initial connection time);
RESULT boundary snapshot=1 S=0/187E7A8 before=11665 at_S=0 after=104883 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=2 S=0/1B810B0 before=21659 at_S=0 after=94889 ordered=True at_or_after_S=ok one_fewer=wrong(2) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=3 S=0/1E8B968 before=31638 at_S=0 after=84910 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=4 S=0/217C7D8 before=41419 at_S=0 after=75129 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=5 S=0/247F780 before=51429 at_S=0 after=65119 ordered=True at_or_after_S=ok one_fewer=wrong(2) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=6 S=0/2775028 before=61242 at_S=0 after=55306 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=7 S=0/2A572E8 before=70731 at_S=0 after=45817 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=8 S=0/2D6BE30 before=80061 at_S=0 after=36487 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=9 S=0/2F5F710 before=86581 at_S=0 after=29967 ordered=True at_or_after_S=ok one_fewer=ok one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=10 S=0/300D530 before=88987 at_S=0 after=27561 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
PASS boundary: 116548 transactions with changes, 10 snapshots; 'at or after S' wrong in 0; one transaction fewer seen as wrong in 9, one more in 10; a commit exactly at S in 0 snapshots, leaving it out seen as wrong in 0
RESULT relation public.orders identity=f columns=6 keys=6 same_as_catalog=True
RESULT relation public.type_lab identity=d columns=26 keys=1 same_as_catalog=True
RESULT relation public.order_items identity=d columns=5 keys=2 same_as_catalog=True
RESULT relation public.accounts identity=i columns=3 keys=1 same_as_catalog=True
RESULT relation public.odd identity=d columns=4 keys=1 same_as_catalog=True
RESULT relation public.nokey identity=n columns=2 keys=0 same_as_catalog=True
RESULT relation other.thing identity=d columns=3 keys=1 same_as_catalog=True
RESULT type oid=16418 sent=public.mood same_as_catalog=True
RESULT type oid=16426 sent=pg_catalog.int8 same_as_catalog=True
PASS relation: 7 relations, 2 types, 0 different
RESULT ddl without a lock: after a rewrite, a TRUNCATE, an added column with a default the snapshot reads [rows rows has_column values] = [  0 0 0 7 ]
RESULT ddl with ACCESS SHARE held from before the snapshot: ALTER TABLE refused by lock_timeout=1, the snapshot reads rows=100
PASS types: 5 rows by pgoutput, 5 by COPY, 130 values, 0 different
with other session settings for COPY (the check must fail):
FAIL types: 5 rows by pgoutput, 5 by COPY, 130 values, 17 different
RESULT chunks plan: Tid Range Scan on big   TID Cond: ((ctid >= '(0,0)'::tid) AND (ctid < '(1000,0)'::tid)) 
RESULT chunks plan with parameters: Aggregate   ->  Tid Range Scan on big         TID Cond: ((ctid >= $1) AND (ctid < $2)) 
NOTICE:  RESULT chunks pages=34496 chunks=18 of 2000 blocks, rows=1666667 (table has 1666667), rows per chunk 28000 to 116000, COPY of the table 158 ms, of a query for all rows 169 ms, of the chunks 228 ms
RESULT wal slot creation on an idle server wrote 56 bytes of WAL and took 100 ms; it waited 2600 ms for a transaction that was open for 3 more s, 2700 ms for a prepared one committed after 3 s
ALL PASS: PostgreSQL 17: basic boundary relation ddl types chunks wal
server: 18.7
RESULT basic slot=0/17B5290 first_change=0/17B5290 temporary_slot=0/17B53D0 holder_kept_it=yes; importing after the exporter ended: ERROR:  snapshot "0000007E-00000002-1" does not exist
number of transactions actually processed: 111101;number of failed transactions: 0 (0.000%);tps = 4444.592018 (without initial connection time);
RESULT boundary snapshot=1 S=0/1AECF88 before=11512 at_S=0 after=96881 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=2 S=0/1DE0BD8 before=21251 at_S=0 after=87142 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=3 S=0/20D0318 before=30903 at_S=0 after=77490 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=4 S=0/23CE5C0 before=40869 at_S=0 after=67524 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=5 S=0/26D2138 before=50792 at_S=0 after=57601 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=6 S=0/29B7F08 before=60347 at_S=1 after=48045 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=wrong(1)
RESULT boundary snapshot=7 S=0/2C20768 before=68354 at_S=0 after=40039 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=8 S=0/2D62338 before=71477 at_S=0 after=36916 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=9 S=0/2E186F8 before=74102 at_S=0 after=34291 ordered=True at_or_after_S=ok one_fewer=ok one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=10 S=0/2EC4230 before=76663 at_S=0 after=31730 ordered=True at_or_after_S=ok one_fewer=wrong(2) one_more=wrong(1) only_after_S=same
PASS boundary: 108393 transactions with changes, 10 snapshots; 'at or after S' wrong in 0; one transaction fewer seen as wrong in 9, one more in 10; a commit exactly at S in 1 snapshots, leaving it out seen as wrong in 1
RESULT relation public.orders identity=f columns=6 keys=6 same_as_catalog=True
RESULT relation public.type_lab identity=d columns=26 keys=1 same_as_catalog=True
RESULT relation public.order_items identity=d columns=5 keys=2 same_as_catalog=True
RESULT relation public.accounts identity=i columns=3 keys=1 same_as_catalog=True
RESULT relation public.odd identity=d columns=4 keys=1 same_as_catalog=True
RESULT relation public.nokey identity=n columns=2 keys=0 same_as_catalog=True
RESULT relation other.thing identity=d columns=3 keys=1 same_as_catalog=True
RESULT type oid=16425 sent=public.mood same_as_catalog=True
RESULT type oid=16432 sent=pg_catalog.int8 same_as_catalog=True
PASS relation: 7 relations, 2 types, 0 different
RESULT ddl without a lock: after a rewrite, a TRUNCATE, an added column with a default the snapshot reads [rows rows has_column values] = [  0 0 0 7 ]
RESULT ddl with ACCESS SHARE held from before the snapshot: ALTER TABLE refused by lock_timeout=1, the snapshot reads rows=100
PASS types: 5 rows by pgoutput, 5 by COPY, 130 values, 0 different
with other session settings for COPY (the check must fail):
FAIL types: 5 rows by pgoutput, 5 by COPY, 130 values, 17 different
RESULT chunks plan: Tid Range Scan on big   TID Cond: ((ctid >= '(0,0)'::tid) AND (ctid < '(1000,0)'::tid)) 
RESULT chunks plan with parameters: Aggregate   ->  Tid Range Scan on big         TID Cond: ((ctid >= $1) AND (ctid < $2)) 
NOTICE:  RESULT chunks pages=34496 chunks=18 of 2000 blocks, rows=1666667 (table has 1666667), rows per chunk 28000 to 116000, COPY of the table 158 ms, of a query for all rows 161 ms, of the chunks 220 ms
RESULT wal slot creation on an idle server wrote 56 bytes of WAL and took 100 ms; it waited 2700 ms for a transaction that was open for 3 more s, 2800 ms for a prepared one committed after 3 s
ALL PASS: PostgreSQL 18: basic boundary relation ddl types chunks wal
server: 19.0
RESULT basic slot=0/0179B6D8 first_change=0/0179B6D8 temporary_slot=0/0179B818 holder_kept_it=yes; importing after the exporter ended: ERROR:  snapshot "0000007E-00000002-1" does not exist
number of transactions actually processed: 132273;number of failed transactions: 0 (0.000%);tps = 5291.597536 (without initial connection time);
RESULT boundary snapshot=1 S=0/01ADA638 before=11581 at_S=0 after=117422 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=2 S=0/01DE6510 before=21707 at_S=0 after=107296 ordered=True at_or_after_S=ok one_fewer=ok one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=3 S=0/020CD460 before=31194 at_S=0 after=97809 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=4 S=0/023BDA40 before=40906 at_S=0 after=88097 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=5 S=0/026A54D8 before=50570 at_S=0 after=78433 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=6 S=0/0297D8F0 before=60009 at_S=0 after=68994 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=7 S=0/02C5CEF0 before=69532 at_S=1 after=59470 ordered=True at_or_after_S=ok one_fewer=ok one_more=wrong(1) only_after_S=ok
RESULT boundary snapshot=8 S=0/02EDDA50 before=76704 at_S=0 after=52299 ordered=True at_or_after_S=ok one_fewer=wrong(2) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=9 S=0/02F95EE0 before=79220 at_S=0 after=49783 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=10 S=0/030C4D78 before=83768 at_S=0 after=45235 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
PASS boundary: 129003 transactions with changes, 10 snapshots; 'at or after S' wrong in 0; one transaction fewer seen as wrong in 8, one more in 10; a commit exactly at S in 1 snapshots, leaving it out seen as wrong in 0
RESULT relation public.orders identity=f columns=6 keys=6 same_as_catalog=True
RESULT relation public.type_lab identity=d columns=26 keys=1 same_as_catalog=True
RESULT relation public.order_items identity=d columns=5 keys=2 same_as_catalog=True
RESULT relation public.accounts identity=i columns=3 keys=1 same_as_catalog=True
RESULT relation public.odd identity=d columns=4 keys=1 same_as_catalog=True
RESULT relation public.nokey identity=n columns=2 keys=0 same_as_catalog=True
RESULT relation other.thing identity=d columns=3 keys=1 same_as_catalog=True
RESULT type oid=16426 sent=public.mood same_as_catalog=True
RESULT type oid=16434 sent=pg_catalog.int8 same_as_catalog=True
PASS relation: 7 relations, 2 types, 0 different
RESULT ddl without a lock: after a rewrite, a TRUNCATE, an added column with a default the snapshot reads [rows rows has_column values] = [  0 0 0 7 ]
RESULT ddl with ACCESS SHARE held from before the snapshot: ALTER TABLE refused by lock_timeout=1, the snapshot reads rows=100
PASS types: 5 rows by pgoutput, 5 by COPY, 130 values, 0 different
with other session settings for COPY (the check must fail):
FAIL types: 5 rows by pgoutput, 5 by COPY, 130 values, 17 different
RESULT chunks plan: Tid Range Scan on big   TID Cond: ((ctid >= '(0,0)'::tid) AND (ctid < '(1000,0)'::tid)) 
RESULT chunks plan with parameters: Aggregate   ->  Tid Range Scan on big         TID Cond: ((ctid >= $1) AND (ctid < $2)) 
NOTICE:  RESULT chunks pages=34496 chunks=18 of 2000 blocks, rows=1666667 (table has 1666667), rows per chunk 28000 to 116000, COPY of the table 158 ms, of a query for all rows 159 ms, of the chunks 212 ms
RESULT wal slot creation on an idle server wrote 56 bytes of WAL and took 100 ms; it waited 2700 ms for a transaction that was open for 3 more s, 2800 ms for a prepared one committed after 3 s
ALL PASS: PostgreSQL 19: basic boundary relation ddl types chunks wal
```

**`SNAPSHOTS=30 LOAD_SECS=75 sh experiments/snapshot-precheck/run.sh boundary`** (PostgreSQL 17. 30 snapshots were made to see more cases in which a commit's position equals `S`)

```text
server: 17.12
number of transactions actually processed: 418200;number of failed transactions: 0 (0.000%);tps = 5576.086169 (without initial connection time);
RESULT boundary snapshot=1 S=0/1876450 before=11708 at_S=0 after=396725 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=2 S=0/1B71A10 before=21627 at_S=0 after=386806 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=3 S=0/1E7C620 before=31572 at_S=0 after=376861 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=4 S=0/21B55D8 before=42204 at_S=0 after=366229 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=5 S=0/24BCEF0 before=52237 at_S=0 after=356196 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=6 S=0/27A5818 before=61897 at_S=0 after=346536 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=7 S=0/2A8D530 before=71561 at_S=0 after=336872 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=8 S=0/2D7FB28 before=81323 at_S=1 after=327109 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=wrong(1)
RESULT boundary snapshot=9 S=0/3058960 before=90774 at_S=0 after=317659 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=10 S=0/332FD18 before=100217 at_S=0 after=308216 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=11 S=0/3605868 before=109796 at_S=0 after=298637 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=12 S=0/38EAA88 before=119476 at_S=0 after=288957 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=13 S=0/3B0CC60 before=126613 at_S=0 after=281820 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=14 S=0/3D97F58 before=135326 at_S=1 after=273106 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=wrong(1)
RESULT boundary snapshot=15 S=0/40C92B8 before=146232 at_S=1 after=262200 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=wrong(1)
RESULT boundary snapshot=16 S=0/4356A58 before=153892 at_S=0 after=254541 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=17 S=0/43DDEB0 before=155793 at_S=0 after=252640 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=18 S=0/4667D70 before=164930 at_S=0 after=243503 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=19 S=0/495F500 before=175064 at_S=0 after=233369 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=20 S=0/4C4AC40 before=184905 at_S=0 after=223528 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=21 S=0/4F39828 before=194744 at_S=0 after=213689 ordered=True at_or_after_S=ok one_fewer=ok one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=22 S=0/524C690 before=205067 at_S=1 after=203365 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=wrong(1)
RESULT boundary snapshot=23 S=0/55485D8 before=215059 at_S=0 after=193374 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=24 S=0/58483D8 before=225166 at_S=0 after=183267 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=25 S=0/5B35950 before=234985 at_S=0 after=173448 ordered=True at_or_after_S=ok one_fewer=ok one_more=wrong(2) only_after_S=same
RESULT boundary snapshot=26 S=0/5E2F590 before=245013 at_S=0 after=163420 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=27 S=0/612EF90 before=255037 at_S=0 after=153396 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=28 S=0/643B828 before=265243 at_S=0 after=143190 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=29 S=0/673A3D8 before=275324 at_S=0 after=133109 ordered=True at_or_after_S=ok one_fewer=wrong(1) one_more=wrong(1) only_after_S=same
RESULT boundary snapshot=30 S=0/6A359B8 before=285355 at_S=0 after=123078 ordered=True at_or_after_S=ok one_fewer=wrong(2) one_more=wrong(2) only_after_S=same
PASS boundary: 408433 transactions with changes, 30 snapshots; 'at or after S' wrong in 0; one transaction fewer seen as wrong in 28, one more in 30; a commit exactly at S in 4 snapshots, leaving it out seen as wrong in 4
ALL PASS: PostgreSQL 17: boundary
```

**Runs that failed** (mistakes of the script; "Mistakes" of Step 1 in `dev-log-v0.7.md`)

- First run: several statements given to one `psql -c` became one transaction, and the creation of the slot and the VACUUM were refused. The checks of the boundary and of the Relation gave `PASS` with 0 cases.
- Second run: the check of the boundary said `match=True` even with one change removed or added (it was not sensitive enough). The check of the types failed with `5 rows by pgoutput, 6 by COPY` because of a row inserted by another part.
- First run on PostgreSQL 15: `FAIL  the snapshot cannot be imported after the connection that made it ended: got '0', expected '1'`. The error text is different on 15 and 16.

## Step 2: the model, the snapshot phase of the engine, the simulation (2026-12-21)

**`make check`** (format, clippy, unit tests, dependency rules; includes 200 seeds of the simulation): passed. Number of tests: `cdc-core` 14, `cdc-engine` 9, `cdc-json` 13, `cdc-testkit` 19 (lib), 9 (`pipeline`), 6 (`simulation`).

**`make sim`** (release build, seeds 1–5,000)

```text
simulation: seeds 1..5001 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 3.70s
```

**`cargo test -p cdc-testkit --test simulation -- --nocapture`** (how often the simulation passes through each case)

```text
simulation: seeds 1..201 run, 0 failed
snapshots: 99 of 400 seeds; taken again in 74, read on in 62, lost in 30, process died in 67; a commit at the snapshot's position in 14, changes left out in 84, a table without a snapshot in 22; slot created in 184, without the answer in 22
```

**Mutations** (`SIM_SEEDS=1500 cargo test --release -p cdc-testkit --test simulation seeds`, the fourth with `SIM_SEEDS=3000`. All have to fail, and did. Run on the code of before the change to `Opened`)

| Mutation | Seeds that failed | Violation |
|---|---:|---|
| The Sink Actor does not leave anything out | 337 / 1,500 | `Unknown` |
| Leaves out with `<=` instead of `<` | 64 / 1,500 | `Missing` |
| Numbers from 2³² again in every run | 298 / 1,500 | `Conflict`, `Snapshot` |
| Works with the progress read before the sink was opened | 60 / 3,000 | `Conflict`, `Snapshot` |

**`make verifier-check`**: 43 lines `PASS`, last line `ALL PASS`.

**`make kafka-sink`**

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19EEF30 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1398 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199BE70 upto=0/19A1398 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=22 unknown=0 reconnects=0 ddl=55 seconds=9.4
PASS  load (1 partition(s)): kafka topics=18 partitions=18 records=186875 events=186875 schemas=71 position=0/452CAF8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184324 events=186875 rebuilt_rows=184324 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/1999530 upto=0/452CAF8 reference_transactions=1429 reference_events=186875 sink_transactions=1429 sink_events=186875 missing=0 extra=0 different=0 misordered=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load (1 partition(s)): 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186875 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=16 unknown=0 reconnects=0 ddl=55 seconds=8.9
PASS  load (3 partition(s)): kafka topics=18 partitions=50 records=186896 events=186806 schemas=71 position=0/450A8A8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184279 events=186806 rebuilt_rows=184279 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/1999530 upto=0/450A8A8 reference_transactions=1429 reference_events=186806 sink_transactions=1429 sink_events=186806 missing=0 extra=0 different=0 misordered=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load (3 partition(s)): 14 not delivered, 70 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186806 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=5 partitions=11 records=94 events=92 schemas=3 position=0/199CFD0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  an event that is in its partition twice is reported: duplicated=1
PASS  an event that is also in another partition is reported: misplaced=1 split=1, as read twice, and as out of order behind the later events of that partition
PASS  an event of an earlier transaction after a later one is reported: misordered=2
PASS  a record whose key is not the key of its event is reported: malformed=1
PASS  a TRUNCATE that is not in every partition is reported: truncate_copies=1
PASS  a copy with another content that was never committed is reported: changed=1 (and not as read twice)
PASS  a transaction that is open is not read past: exit code 2 until the broker ended it
PASS  a schema version that is recorded twice is reported: schema_twice=1
PASS  an event beyond the position the sink recorded is reported: ahead=1
PASS  a position that moved back is reported: position_back=1
ALL PASS: contract setup events crash batch one multi load damage
```

**`make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 5978704 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 23 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=188 source_rows=76043 events=94090 rebuilt_rows=76043 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/556A700 reference_transactions=10896 reference_events=94090 sink_transactions=10896 sink_events=94090 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=12682 committed=10896 rolled_back=1786 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=188 versions=642 events=94090 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

**A run that failed: CI of `a87cf54`, job `kafka-faults`** (run 50757684259; `make kafka-faults BIG_ROWS=100000`; the cause is not known; Step 2 in `dev-log-v0.7.md`)

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 2 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (4 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 10 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 14 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 100000 rows in one transaction while the broker was frozen for 40 s; stored 53 s after the transaction, 2 restarts; peak RSS 88 MB while frozen, 90 MB in all
FAIL  the events differ from the reference
kafka topics=254 partitions=758 records=230825 events=229709 schemas=862 position=0/7AA8FA8 uncommitted=689 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
events from=0/1999588 upto=0/7AA8FA8 reference_transactions=14602 reference_events=229710 sink_transactions=14602 sink_events=229709 missing=1 extra=0 different=2 misordered=0
different xid=7827 seq=4 reference=public.load_r7_s1_log INSERT after={"v": 76, "pad": "qw31OqznzKpP", "origin": "r7.s1.t7.n4"} sink=public.accounts INSERT key={"code": "r7s1k4"} after={"code": "r7s1k4", "origin": "r7.s1.t7.n5", "balance": 125423}
different xid=7827 seq=5 reference=public.accounts INSERT key={"code": "r7s1k4"} after={"code": "r7s1k4", "origin": "r7.s1.t7.n5", "balance": 125423} sink=public.accounts UPDATE key={"code": "r7s1k2"} after={"code": "r7s1k5", "origin": "r7.s1.t7.n6", "balance": 953695}
missing xid=7827 seq=6 reference=public.accounts UPDATE key={"code": "r7s1k2"} after={"code": "r7s1k5", "origin": "r7.s1.t7.n6", "balance": 953695} sink=-
```

## After Step 2: the failure of `sim` and its reproduction (2026-12-22)

**A run that failed: CI of `b404170`, job `sim`** (run 50771112619; `make sim SEEDS=20000 START=1040000`; only the beginning of each seed's line is kept)

```text
simulation: seeds 1040000..1060000 run, 8 failed
  seed 1043589 (TransactionalLog, Snapshot { unlisted: Some(16384), chunk_rows: 8 }, batch of 4000 rows, Faults { source_lost: 0, report_delayed: 2, w …: life 1 made no progress
  seed 1050106 (Transactional, Snapshot { unlisted: None, chunk_rows: 3 }, batch of 1000 rows, Faults { source_lost: 60000, report_delayed: 2, write_f …: life 0 made no progress
  seed 1053119 (Transactional, Snapshot { unlisted: Some(16390), chunk_rows: 3 }, batch of 3 rows, Faults { source_lost: 60000, report_delayed: 5, wri …: life 1 made no progress
  seed 1053439 (TransactionalLog, Snapshot { unlisted: None, chunk_rows: 8 }, batch of 1000 rows, Faults { source_lost: 20000, report_delayed: 2, writ …: life 0 made no progress
  seed 1056382 (TransactionalLog, Snapshot { unlisted: Some(16402), chunk_rows: 3 }, batch of 1 rows, Faults { source_lost: 0, report_delayed: 0, writ …: life 3 made no progress
  seed 1058353 (Transactional, Snapshot { unlisted: None, chunk_rows: 1 }, batch of 50 rows, Faults { source_lost: 0, report_delayed: 0, write_fails:  …: life 0 made no progress
  seed 1058632 (TransactionalLog, Snapshot { unlisted: None, chunk_rows: 8 }, batch of 1 rows, Faults { source_lost: 20000, report_delayed: 5, write_f …: life 3 made no progress
  seed 1059191 (Transactional, Snapshot { unlisted: None, chunk_rows: 1 }, batch of 1 rows, Faults { source_lost: 20000, report_delayed: 0, write_fail …: life 0 made no progress
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 5 filtered out; finished in 106.82s
```

**The same 8 seeds with different time limits** (`SIM_PATIENCE_HOURS=<h> SIM_SEED=<seed> cargo test --release -p cdc-testkit --test simulation seeds -- --nocapture`)

| Seed | 4 hours | 40 hours | 400 hours | Record at 40 and 400 hours |
|---|---|---|---|---|
| 1043589 | failed | passed | passed | failed commits 11, snapshots 20 |
| 1050106 | failed | passed | passed | 27, 43 |
| 1053119 | failed | passed | passed | 29, 52 |
| 1053439 | failed | passed | passed | 29, 59 |
| 1056382 | failed | passed | passed | 17, 31 |
| 1058353 | failed | passed | passed | 32, 40 |
| 1058632 | failed | passed | passed | 16, 42 |
| 1059191 | failed | passed | passed | 21, 30 |

**After the limit was set to 96 hours**

```text
make sim SEEDS=20000 START=1040000
simulation: seeds 1040000..1060000 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 14.44s
make sim SEEDS=100000 START=2000000
simulation: seeds 2000000..2100000 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 66.40s
```

`make check`: passed.

**`make kafka-faults ONLY=down`, 7 times** (an attempt to reproduce the missing event; all 7 times 7 lines `PASS` and `ALL PASS: down`, nothing missing)

## Step 3: the first start on PostgreSQL (2026-12-22)

**`make check`**: passed. Number of tests: `cdc-core` 14, `cdc-engine` 9, `cdc-json` 13, `cdc-testkit` 19 (lib), 10 (`pipeline`), 6 (`simulation`), `source-postgres` 30, `verifier` 29.

**`make sim`** (release build, seeds 1–5,000; after the engine was changed to read the list again)

```text
make sim
simulation: seeds 1..5001 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 3.68s
```

**`make snapshot`** (PostgreSQL 17, five parts)

```text
make snapshot
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created); 18600 rows read; no session left
PASS  load: run 1 before the slot (636 transactions), run 2 during the snapshot (446 of 636 in the stream), run 3 after it (642); 29405 READ events of 20 tables
PASS  load: state tables=28 source_rows=66388 events=68279 rebuilt_rows=66388 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29405 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1272 rolled_back=212 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=826
PASS  load: journal transactions=740 committed=642 rolled_back=98 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27EAC78 upto=0/2DF7CA0 reference_transactions=642 reference_events=19735 sink_transactions=642 sink_events=19735 missing=0 extra=0 different=0 misordered=0
PASS  load: schemas tables=28 versions=68 events=68279 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl load i7
```

**`make snapshot ONLY=load`, 8 times, and once after the last change of `snapshot.sh`** (`ALL PASS: load` all 9 times, no `NOTE` line; the result lines of the first and of the last)

```text
make snapshot ONLY=load
PASS  load: run 1 before the slot (639 transactions), run 2 during the snapshot (445 of 636 in the stream), run 3 after it (642); 29409 READ events of 20 tables
PASS  load: state tables=28 source_rows=66391 events=68279 rebuilt_rows=66391 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29409 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1275 rolled_back=209 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=830
PASS  load: journal transactions=740 committed=642 rolled_back=98 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27E21F8 upto=0/2DF8560 reference_transactions=642 reference_events=19735 sink_transactions=642 sink_events=19735 missing=0 extra=0 different=0 misordered=0
PASS  load: schemas tables=28 versions=68 events=68279 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: load
```

```text
make snapshot ONLY=load
PASS  load: run 1 before the slot (636 transactions), run 2 during the snapshot (446 of 635 in the stream), run 3 after it (640); 29404 READ events of 20 tables
PASS  load: state tables=28 source_rows=66378 events=68261 rebuilt_rows=66378 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29404 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1271 rolled_back=213 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=825
PASS  load: journal transactions=740 committed=640 rolled_back=100 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27B6328 upto=0/2DC41C8 reference_transactions=640 reference_events=19724 sink_transactions=640 sink_events=19724 missing=0 extra=0 different=0 misordered=0
PASS  load: schemas tables=28 versions=68 events=68261 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: load
```

**PostgreSQL 18 and 15**

```text
PG_VERSION=18 make snapshot ONLY="rows never ddl i7"
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 3632 bytes of WAL (two slots created); 18600 rows read; no session left
ALL PASS: rows never ddl i7
```

```text
PG_VERSION=15 make snapshot ONLY="rows never ddl i7"
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 336 bytes of WAL (two slots created); 18600 rows read; no session left
ALL PASS: rows never ddl i7
```

**Runs that failed**

The code that took the locks before the snapshot (a deadlock; the pipeline's log: `starting the snapshot took longer than 300 s`):

```text
make snapshot ONLY="load i7"
FAIL  load: the snapshot was not finished
```

Before `repeated` of `verifier snapshot` and `check` of `snapshot.sh` were fixed (defects of the check):

```text
make snapshot ONLY="load i7"
FAIL  load: run 3 committed 0 transactions, the stream has 643
```

Runs in which the source server ended while decoding the WAL of the slot (`terminated by signal 7: Bus error`, twice):

```text
make snapshot ONLY="load i7"
FAIL  load: the pipeline did not catch up after run 2
```

```text
make snapshot
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
FAIL  load: the pipeline did not catch up after run 2
```

**Mutation** (code in which `PgSnapshot` does not compare the definitions; it has to fail, and did)

```text
make snapshot ONLY=ddl
FAIL  ddl: the snapshot was taken again 0 times, expected once
```

**The source server failing to decode: an experiment** (the script is not in the repository. After run 1 of the load `producer load --seed 1 --sessions 4 --transactions 200 --big-rows 5000 --two-phase`, while run 2 (`--pause-ms 20`) is going on, `cdc` is started without a slot and with `CDC_SNAPSHOT=never`. Server settings `logical_decoding_work_mem=64kB`, `max_prepared_transactions=20`, `deadlock_timeout=100ms`. One line is one run)

| Image | How | Runs | Caught up | Server failed to decode |
|---|---|---:|---:|---:|
| `postgres:17-alpine` (17.12, musl) | one after the other | 53 | 51 | 2 (`Bus error`) |
| `postgres:17-alpine` | four sets at the same time (three variants of the load's arguments) | 30 | 30 | 0 |
| `postgres:17` (17.12, Debian) | one after the other | 16 | 16 | 0 |
| `postgres:17` | four sets at the same time | 10 | 9 | 1 (`could not map filenumber`) |
| `postgres:16-alpine` | one after the other | 4 | 4 | 0 |
| `postgres:18-alpine` | one after the other | 4 | 4 | 0 |

The lines of the runs that failed, and the server's log:

```text
17-alpine never [--two-phase]: restarting; server processes ended by a signal: 4; terminated by signal 7: Bus error
LOG:  server process (PID 91) was terminated by signal 7: Bus error
DETAIL:  Failed process was running: START_REPLICATION SLOT row_lab_slot LOGICAL 0/21BCE08 (proto_version '1', publication_names 'row_lab_pub', messages 'true')
DETAIL:  Failed process was running: SELECT count(*), min(lsn), max(lsn) FROM pg_logical_slot_peek_changes('copy_td', NULL, NULL)
17 never [--two-phase]: timeout; server processes ended by a signal: 0;
ERROR:  could not map filenumber "base/16384/16943" to relation OID
STATEMENT:  START_REPLICATION SLOT row_lab_slot LOGICAL 0/22EB8B8 (proto_version '1', publication_names 'row_lab_pub', messages 'true')
```

**Regression**

```text
make verifier-check
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB810 upto=0/1AC8F60 reference_transactions=201 reference_events=2381 sink_transactions=201 sink_events=2381 missing=0 extra=0 different=0 misordered=0
PASS  a removed event is reported as missing
PASS  a changed value is reported as different
PASS  a number stored as a text of the same digits is reported as different
PASS  an event that points to a schema version that is not recorded is reported
PASS  an event without the key of its row is reported as different
PASS  a value in the place of one that was not delivered is reported as different
PASS  a removed TRUNCATE is reported as missing
PASS  a TRUNCATE with another option is reported as different
PASS  a changed value in the old row is reported as different
PASS  two events that exchanged places are reported as different
PASS  an event the server did not decode is reported as extra
PASS  a transaction the server did not decode is reported as extra
PASS  a transaction at another place in the order of commits is reported as misordered
PASS  the reference slot is dropped after the comparison; without it there is no verdict
PASS  undamaged state of the load: state tables=10 source_rows=2077 events=2460 rebuilt_rows=2077 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2460 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  events whose schema version is not recorded are reported
PASS  a schema version equal to the one before it is reported as repeated
PASS  version numbers with a gap are reported
PASS  an event with a column its schema version does not have is reported as stray
PASS  an event without a column of its schema version is reported as stray
PASS  a newest schema version that is not what the catalog says is reported as stale
PASS  a schema version that is not what the DDL of the journal made is reported
PASS  without the journal that damage is not seen: the journal is what the check adds
PASS  undamaged journal: journal transactions=224 committed=200 rolled_back=24 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  a committed transaction that is not in the sink is reported as missing
PASS  a committed transaction that is in the sink twice is reported as duplicated
PASS  an event of a transaction that was rolled back is reported
PASS  an event of a statement whose savepoint was rolled back is reported
PASS  a statement with fewer rows in the sink than it wrote is reported
PASS  a transaction of the load that the journal does not know is reported as unrecorded
PASS  cdc setup names a reference slot that was left; verifier reference stop drops it
ALL PASS
```

```text
make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120
PASS  4 idle advance: slot moved from 0/199C328 to 0/19EA900 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31406 events, state identical
PASS  9 large transaction: 100000 rows in 5 s, peak RSS 13 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131406 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; it may read the published tables; the server refuses it another table, writing and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199C328 upto=0/19A1800 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2D30 upto=0/19B1740 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1552 rolled_back=248 failed=24 unknown=0 reconnects=0 ddl=55 seconds=9.4; 186860 events, state identical; 436 transactions spilled to disk, 338 long values
PASS  load: events from=0/199C328 upto=0/4501A20 reference_transactions=1426 reference_events=186860 sink_transactions=1426 sink_events=186860 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1426 rolled_back=248 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: 14 not delivered, 68 changed keys, 47 TRUNCATE, 16 tables, 272 transactions of three tables or more; schemas tables=16 versions=71 events=186860 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

```text
make faults
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 3 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 7951792 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 16 restarts so far
PASS  load: 24 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 16 times
PASS  state tables=196 source_rows=79587 events=98468 rebuilt_rows=79587 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/57FF400 reference_transactions=11360 reference_events=98468 sink_transactions=11360 sink_events=98468 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13227 committed=11360 rolled_back=1867 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=196 versions=674 events=98468 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

```text
make kafka-sink
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19EF3E0 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1556 rolled_back=244 failed=17 unknown=0 reconnects=0 ddl=55 seconds=8.7
PASS  load (1 partition(s)): kafka topics=18 partitions=18 records=186837 events=186837 schemas=71 position=0/4537D68 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184320 events=186837 rebuilt_rows=184320 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/4537D68 reference_transactions=1430 reference_events=186837 sink_transactions=1430 sink_events=186837 missing=0 extra=0 different=0 misordered=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1430 rolled_back=244 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186837 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1554 rolled_back=246 failed=21 unknown=0 reconnects=0 ddl=55 seconds=7.8
PASS  load (3 partition(s)): kafka topics=18 partitions=50 records=186890 events=186796 schemas=71 position=0/450F458 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184285 events=186796 rebuilt_rows=184285 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/450F458 reference_transactions=1428 reference_events=186796 sink_transactions=1428 sink_events=186796 missing=0 extra=0 different=0 misordered=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1428 rolled_back=246 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186796 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=5 partitions=11 records=94 events=92 schemas=3 position=0/199D470 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  an event that is in its partition twice is reported: duplicated=1
PASS  an event that is also in another partition is reported: misplaced=1 split=1, as read twice, and as out of order behind the later events of that partition
PASS  an event of an earlier transaction after a later one is reported: misordered=2
PASS  a record whose key is not the key of its event is reported: malformed=1
PASS  a TRUNCATE that is not in every partition is reported: truncate_copies=1
PASS  a copy with another content that was never committed is reported: changed=1 (and not as read twice)
PASS  a transaction that is open is not read past: exit code 2 until the broker ended it
PASS  a schema version that is recorded twice is reported: schema_twice=1
PASS  an event beyond the position the sink recorded is reported: ahead=1
PASS  a position that moved back is reported: position_back=1
ALL PASS: contract setup events crash batch one multi load damage
```

**`kafka-sink`, which failed in CI of `554a53f`** (run 50936436462; the lines that failed and the lines of `verifier`)

```text
FAIL  load (3): the events differ from the reference
events from=0/1999588 upto=0/45976C8 reference_transactions=1430 reference_events=186860 sink_transactions=1430 sink_events=186859 missing=1 extra=0 different=13 misordered=0
kafka topics=18 partitions=50 records=186953 events=186859 schemas=71 position=0/45976C8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
```

The pipeline's log (the time at which the topic was created, and its transaction):

```text
2026-12-22 00:44:56.229  INFO stream{run=1}: sink_kafka::sink: schema version table=public.load_r1_s1 relation=16450 version=1 first=0/1DC5D10
2026-12-22 00:44:56.256  INFO stream{run=1}: sink_kafka::sink: topic created topic=load3.public.load_r1_s1 partitions=3
2026-12-22 00:44:56.269  INFO stream{run=1}: sink_kafka::sink: stored commit=0/1DC5D10 xid=928 events=19 written=19
```

## After Step 3: events missing in Kafka, the cause and the fix (2026-12-22)

**`kafka-faults`, which failed in CI of `4ce99b6`** (run 50974722487; the lines of `verifier`, and from the broker dump that was kept the first batch of each partition of that topic. The lines of the dump have the partition put in front and are cut after `producerEpoch`)

```text
FAIL  the events differ from the reference
events from=0/1999A28 upto=0/78E5740 reference_transactions=14132 reference_events=225655 sink_transactions=14132 sink_events=225654 missing=1 extra=0 different=2 misordered=0
different xid=25982 seq=2 reference=public.load_r24_s0_log INSERT after={"v": 264, "pad": "yWbiwmAJMhZ8", "origin": "r24.s0.t16.n2"} sink=public.orders INSERT after={"id": 24000000000000048, "note": null, "origin": "r24.s0.t16.n3", "status": "created", "customer": "c0", "total_cents": 77705}
different xid=25982 seq=3 reference=public.orders INSERT after={"id": 24000000000000048, "note": null, "origin": "r24.s0.t16.n3", "status": "created", "customer": "c0", "total_cents": 77705} sink=public.orders INSERT after={"id": 24000000000000049, "note": null, "origin": "r24.s0.t16.n3", "status": "paid", "customer": "c0", "total_cents": 76357}
missing xid=25982 seq=4 reference=public.orders INSERT after={"id": 24000000000000049, "note": null, "origin": "r24.s0.t16.n3", "status": "paid", "customer": "c0", "total_cents": 76357} sink=-
kafka topics=246 partitions=734 records=226734 events=225654 schemas=837 position=0/78E5740 uncommitted=939 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
faults.public.load_r24_s0_log-0: baseOffset: 0 lastOffset: 0 count: 1 baseSequence: 1 lastSequence: 1 producerId: 0 producerEpoch: 21
faults.public.load_r24_s0_log-1: baseOffset: 0 lastOffset: 1 count: 2 baseSequence: 0 lastSequence: 1 producerId: 0 producerEpoch: 21
faults.public.load_r24_s0_log-2: baseOffset: 0 lastOffset: 0 count: 1 baseSequence: 0 lastSequence: 0 producerId: 0 producerEpoch: 21
```

**Reproduction** (`cargo test -p sink-kafka --test new_topics -- --nocapture`, with `KAFKA_REPRO_PARTITIONS=64 KAFKA_REPRO_NEW=256` unless noted. A local throw-away broker, in the order in which they were run. "Limited" is `docker update --cpus 0.25`. Lines with `#` are explanations, with the output below them. The lines of the earlier runs have no `refused` because that item had not been added yet)

```text
# Not limited. 3 partitions, 8 events of a new table, 5 requests at a time (the default)
RESULT prefix=n66928 rounds=300 written=3900 read=3900 missing=0 missing_first_of_topic=0
# Not limited, 5 requests at a time
RESULT prefix=n69757 rounds=20 written=5220 read=5220 missing=0 missing_first_of_topic=0
# Limited from here on. 5 requests at a time
RESULT prefix=n70169 rounds=30 written=7830 read=7822 missing=8 missing_first_of_topic=0
# 5 requests at a time, debug=eos,msg,protocol: 8 IMPLICITACK lines (10 messages in total)
RESULT prefix=n74025 rounds=30 written=7830 read=7820 missing=10 missing_first_of_topic=1
# 1 request at a time (through a client setting), debug=eos,msg: 0 IMPLICITACK lines, 9912 lines "Not leader for partition"
RESULT prefix=n75900 rounds=60 written=15660 read=15660 missing=0 missing_first_of_topic=0
# The fixed sink (1 request at a time), debug=msg: 8260 lines "Not leader for partition"
RESULT prefix=n77405 rounds=40 written=10440 read=10440 missing=0 missing_first_of_topic=0
# The fixed sink with 5 requests at a time by a setting, debug=msg (no IMPLICITACK lines appear at this log level)
RESULT prefix=n78204 rounds=30 written=7830 read=7830 missing=0 missing_first_of_topic=0
# A newly started broker, limited at once. 5 requests at a time: stuck creating the topics
called `Result::unwrap()` on an `Err` value: Error { transient: true, cause: "the topic n78903.public.t0 is not known to the broker yet" }
# The same broker, 5 requests at a time: the same
called `Result::unwrap()` on an `Err` value: Error { transient: true, cause: "the topic n79009.public.t0 is not known to the broker yet" }
# The same broker, 1 request at a time: the same
called `Result::unwrap()` on an `Err` value: Error { transient: true, cause: "the topic n79063.public.t0 is not known to the broker yet" }
# Limit removed, run 20 times, then limited again. Those 20 runs
RESULT prefix=n79490 rounds=20 written=5220 read=5220 missing=0 missing_first_of_topic=0
# 5 requests at a time, debug=eos,msg: 1 IMPLICITACK line
RESULT prefix=n79601 rounds=30 written=7830 read=7829 missing=1 missing_first_of_topic=0
# 1 request at a time: 0 IMPLICITACK lines
RESULT prefix=n80480 rounds=30 written=7830 read=7830 missing=0 missing_first_of_topic=0
# 5 requests at a time: stuck creating the topics (before the test was changed to try again after a transient error)
called `Result::unwrap()` on an `Err` value: Error { transient: true, cause: "the topic n80948.public.t0 is not known to the broker yet" }
# 1 request at a time: 0 IMPLICITACK lines
RESULT prefix=n80988 rounds=30 written=7830 read=7830 missing=0 missing_first_of_topic=0
# After the check of the offsets was added. Limited after 20 runs without a limit. Those 20 runs
RESULT prefix=n82254 rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0
# 5 requests at a time: 1 IMPLICITACK line
RESULT prefix=n82368 rounds=30 refused=1 written=7830 read=7830 missing=0 missing_first_of_topic=0
REFUSED round 10: 1 record(s) were reported as delivered without an offset from the broker; the transaction is not committed
# 1 request at a time: 0 IMPLICITACK lines
RESULT prefix=n82638 rounds=30 refused=0 written=7830 read=7830 missing=0 missing_first_of_topic=0
# 5 requests at a time: 0 IMPLICITACK lines
RESULT prefix=n82809 rounds=30 refused=0 written=7830 read=7830 missing=0 missing_first_of_topic=0
```

The client's log of one partition that lost its records (`debug=eos,msg,protocol`, 5 requests at a time):

```text
2026-12-22 17:02:57.786 PRODUCE [thrd:127.0.0.1:55464/1]: 127.0.0.1:55464/1: n74025.public.t26 [42]: Produce MessageSet with 1 message(s) (333 bytes, ApiVersion 10, MsgVersion 2, MsgId 1, BaseSeq 0, PID{Id:3,Epoch:1}, uncompressed)
2026-12-22 17:02:57.786 MSGSET [thrd:127.0.0.1:55464/1]: 127.0.0.1:55464/1: n74025.public.t26 [42]: MessageSet with 1 message(s) (MsgId 1, BaseSeq 0) encountered error: Broker: Not leader for partition (actions Refresh,MsgNotPersisted)
2026-12-22 17:02:57.873 PRODUCE [thrd:127.0.0.1:55464/1]: 127.0.0.1:55464/1: n74025.public.t26 [42]: Reconstructed MessageSet (1 message(s), 415 bytes, MsgIds 1..1)
2026-12-22 17:02:57.873 PRODUCE [thrd:127.0.0.1:55464/1]: 127.0.0.1:55464/1: n74025.public.t26 [42]: Produce MessageSet with 1 message(s) (333 bytes, ApiVersion 10, MsgVersion 2, MsgId 1, BaseSeq 0, PID{Id:3,Epoch:1}, uncompressed)
2026-12-22 17:02:57.873 PRODUCE [thrd:127.0.0.1:55464/1]: 127.0.0.1:55464/1: n74025.public.t26 [42]: Produce MessageSet with 5 message(s) (1446 bytes, ApiVersion 10, MsgVersion 2, MsgId 2, BaseSeq 1, PID{Id:3,Epoch:1}, uncompressed)
2026-12-22 17:02:57.874 MSGSET [thrd:127.0.0.1:55464/1]: 127.0.0.1:55464/1: n74025.public.t26 [42]: MessageSet with 1 message(s) (MsgId 1, BaseSeq 0) encountered error: Broker: Not leader for partition (actions Refresh,MsgNotPersisted)
2026-12-22 17:02:57.875 MSGSET [thrd:127.0.0.1:55464/1]: 127.0.0.1:55464/1: n74025.public.t26 [42]: MessageSet with 5 message(s) (MsgId 2, BaseSeq 1) delivered
2026-12-22 17:02:57.875 IMPLICITACK [thrd:127.0.0.1:55464/1]: 127.0.0.1:55464/1: n74025.public.t26 [42] 1 message(s) implicitly acked by subsequent batch success (msgids 1..1, last acked 6)
```

**`make kafka-sink ONLY="contract new"`** (the fixed sink)

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 4485 requests for a partition it had not opened yet, and the client assumed nothing
ALL PASS: contract new
```

**Mutation: back to 5 requests at a time, and `make kafka-sink ONLY="new"` three times** (the check of the offsets stays)

```text
FAIL  new: the client took records for stored without an answer to them, 4 time(s)
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 8794 requests for a partition it had not opened yet, and the client assumed nothing
ALL PASS: new
FAIL  new: the client took records for stored without an answer to them, 2 time(s)
```

**Throughput: `make kafka-bench ONLY_BACKLOGS=1`** (1 request at a time is the fixed sink as it is, 5 is `CDC_KAFKA_CLIENT=max.in.flight.requests.per.connection=5`; in the order 1, 5, 1, 5)

```text
# 1 request at a time
RESULT  start and one row: seconds  1.65
RESULT  100000 single-row transactions: seconds  2.68
RESULT  100000 single-row transactions: rows/s  37313
RESULT  100000 single-row transactions: rows/s after the start  97087
RESULT  one transaction of 1000000 rows: seconds  5.69
RESULT  one transaction of 1000000 rows: rows/s  175746
RESULT  one transaction of 1000000 rows: rows/s after the start  247524
# 5 requests at a time
RESULT  start and one row: seconds  1.61
RESULT  100000 single-row transactions: seconds  2.61
RESULT  100000 single-row transactions: rows/s  38314
RESULT  100000 single-row transactions: rows/s after the start  100000
RESULT  one transaction of 1000000 rows: seconds  5.77
RESULT  one transaction of 1000000 rows: rows/s  173310
RESULT  one transaction of 1000000 rows: rows/s after the start  240384
# 1 request at a time
RESULT  start and one row: seconds  1.66
RESULT  100000 single-row transactions: seconds  2.53
RESULT  100000 single-row transactions: rows/s  39525
RESULT  100000 single-row transactions: rows/s after the start  114942
RESULT  one transaction of 1000000 rows: seconds  5.86
RESULT  one transaction of 1000000 rows: rows/s  170648
RESULT  one transaction of 1000000 rows: rows/s after the start  238095
# 5 requests at a time
RESULT  start and one row: seconds  2.06
RESULT  100000 single-row transactions: seconds  2.56
RESULT  100000 single-row transactions: rows/s  39062
RESULT  100000 single-row transactions: rows/s after the start  200000
RESULT  one transaction of 1000000 rows: seconds  5.69
RESULT  one transaction of 1000000 rows: rows/s  175746
RESULT  one transaction of 1000000 rows: rows/s after the start  275482
```

**`make kafka-sink` after 1 request at a time was put in: failed** (one contract test: the commit that follows an abandoned transaction)

```text
FAIL  contract: thread 'what_was_not_committed_is_not_read' (6818117) panicked at crates/sink-kafka/tests/broker.rs:284:30:
called `Result::unwrap()` on an `Err` value: Error { transient: true, cause: "committing: skipped sequence numbers [OUT_OF_ORDER_SEQUENCE_NUMBER fatal=false retriable=false requires_abort=true]" }
```

Only that test, repeated (`cargo test -p sink-kafka --test broker what_was_not`, number of failures): 1 request at a time, 5 requests at a time, and 1 request at a time after the change that replaces a producer that abandoned a transaction.

```text
one: 4 of 25 failed
five: 0 of 25 failed
after: 0 of 25 failed
```

The client's log of a run that failed (`debug=eos,msg`, the partition of the schema topic):

```text
2026-12-22 18:00:41.682 PRODUCE [thrd:127.0.0.1:55484/1]: 127.0.0.1:55484/1: t97392-uncommitted.schemas [0]: Produce MessageSet with 1 message(s) (353 bytes, ApiVersion 10, MsgVersion 2, MsgId 1, BaseSeq 0, PID{Id:51,Epoch:3}, uncompressed)
2026-12-22 18:00:41.683 MSGSET [thrd:127.0.0.1:55484/1]: 127.0.0.1:55484/1: t97392-uncommitted.schemas [0]: MessageSet with 1 message(s) (MsgId 1, BaseSeq 0) encountered error: Local: Purged in queue (actions Permanent,MsgNotPersisted)
2026-12-22 18:00:46.720 PRODUCE [thrd:127.0.0.1:55484/1]: 127.0.0.1:55484/1: t97392-uncommitted.schemas [0]: Produce MessageSet with 1 message(s) (353 bytes, ApiVersion 10, MsgVersion 2, MsgId 2, BaseSeq 1, PID{Id:51,Epoch:3}, uncompressed)
2026-12-22 18:00:46.727 MSGSET [thrd:127.0.0.1:55484/1]: 127.0.0.1:55484/1: t97392-uncommitted.schemas [0]: MessageSet with 1 message(s) (MsgId 2, BaseSeq 1) encountered error: Broker: Broker received an out of order sequence number (actions Permanent,MsgPossiblyPersisted)
2026-12-22 18:00:46.727 ERRSEQ [thrd:127.0.0.1:55484/1]: 127.0.0.1:55484/1: ProduceRequest for t97392-uncommitted.schemas [0] with 1 message(s) failed due to skipped sequence numbers (PID{Id:51,Epoch:3}, base seq 1 > next seq 0) caused by previous failed request (_PURGE_QUEUE, actions Permanent,MsgN
2026-12-22 18:00:46.727 ADVBASE [thrd:127.0.0.1:55484/1]: t97392-uncommitted.schemas [0] advancing epoch base msgid to 2 due to 1 message(s) in aborted transaction
```

**`make kafka-faults`** (the sink with 1 request at a time and the check of the offsets, before the change that replaces a producer that abandoned a transaction)

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 2 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (3 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 9 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 1000000 rows in one transaction while the broker was frozen for 40 s; stored 69 s after the transaction, 2 restarts; peak RSS 18 MB while frozen, 20 MB in all
PASS  load: 27 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  kafka topics=222 partitions=662 records=1113250 events=1112264 schemas=758 position=0/10477048 uncommitted=37 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=220 source_rows=1091187 events=1112264 rebuilt_rows=1091187 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/10477048 reference_transactions=12744 reference_events=1112264 sink_transactions=12744 sink_events=1112264 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=14876 committed=12743 rolled_back=2133 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=220 versions=758 events=1112264 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net two big
```

**`make kafka-sink`** (the final code)

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 4098 requests for a partition it had not opened yet, and the client assumed nothing
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19F1850 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1557 rolled_back=243 failed=18 unknown=0 reconnects=0 ddl=55 seconds=8.5
PASS  load (1 partition(s)): kafka topics=18 partitions=18 records=186843 events=186843 schemas=71 position=0/45306B0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184305 events=186843 rebuilt_rows=184305 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/45306B0 reference_transactions=1431 reference_events=186843 sink_transactions=1431 sink_events=186843 missing=0 extra=0 different=0 misordered=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1431 rolled_back=243 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186843 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1556 rolled_back=244 failed=18 unknown=0 reconnects=0 ddl=55 seconds=8.3
PASS  load (3 partition(s)): kafka topics=18 partitions=50 records=186913 events=186819 schemas=71 position=0/4500670 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184289 events=186819 rebuilt_rows=184289 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/4500670 reference_transactions=1430 reference_events=186819 sink_transactions=1430 sink_events=186819 missing=0 extra=0 different=0 misordered=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1430 rolled_back=244 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 68 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186819 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=5 partitions=11 records=94 events=92 schemas=3 position=0/199D470 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  an event that is in its partition twice is reported: duplicated=1
PASS  an event that is also in another partition is reported: misplaced=1 split=1, as read twice, and as out of order behind the later events of that partition
PASS  an event of an earlier transaction after a later one is reported: misordered=2
PASS  a record whose key is not the key of its event is reported: malformed=1
PASS  a TRUNCATE that is not in every partition is reported: truncate_copies=1
PASS  a copy with another content that was never committed is reported: changed=1 (and not as read twice)
PASS  a transaction that is open is not read past: exit code 2 until the broker ended it
PASS  a schema version that is recorded twice is reported: schema_twice=1
PASS  an event beyond the position the sink recorded is reported: ahead=1
PASS  a position that moved back is reported: position_back=1
ALL PASS: contract new setup events crash batch one multi load damage
```

**`make kafka-faults`** (the final code)

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (4 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 10 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 13 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 1000000 rows in one transaction while the broker was frozen for 40 s; stored 73 s after the transaction, 3 restarts; peak RSS 87 MB while frozen, 87 MB in all
PASS  load: 29 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 17 times
PASS  kafka topics=238 partitions=710 records=1122064 events=1121006 schemas=817 position=0/10A4FDC0 uncommitted=17 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=236 source_rows=1098361 events=1121006 rebuilt_rows=1098361 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/10A4FDC0 reference_transactions=13675 reference_events=1121006 sink_transactions=13675 sink_events=1121006 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=15978 committed=13674 rolled_back=2304 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=236 versions=817 events=1121006 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net two big
```

`make check`: passed (the final code; this command has no result lines).

## Step 4: parallel reading, the runtime, measurements

**Baseline before the runtime was changed** (the code of `6a11384`, single-threaded runtime; `make bench` and `make kafka-bench` alternating, twice each)

`make bench, 1st run`

```text
RESULT  added round trip ms  0
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  4.6 / 8.6 / 21.0
RESULT  idle 30s server CPU ms (source + sink)  10
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19120
RESULT  20000 single-row transactions: seconds  0.32
RESULT  20000 single-row transactions: rows/s  62500
RESULT  20000 single-row transactions: peak RSS MB  11
RESULT  one transaction of 200000 rows: seconds  2.10
RESULT  one transaction of 200000 rows: rows/s  95238
RESULT  one transaction of 200000 rows: peak RSS MB  10
```

`make kafka-bench, 1st run`

```text
RESULT  CDC_BATCH_ROWS  1000
RESULT  partitions / queue kbytes  1 / 32768
RESULT  start and one row: seconds  1.64
RESULT  start and one row: peak RSS MB  11
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max, from the answer to COMMIT  9.8 / 16.8 / 28.9
RESULT  latency ms p50 / p95 / max, from sending the INSERT  13.3 / 21.9 / 39.4
RESULT  idle 30s source CPU ms  30
RESULT  idle 30s broker CPU ms  1010
RESULT  idle 30s pipeline CPU ms  20
RESULT  idle 30s source WAL bytes  313896
RESULT  idle 30s broker CPU ms without the pipeline  1020
RESULT  100000 single-row transactions: seconds  2.55
RESULT  100000 single-row transactions: rows/s  39215
RESULT  100000 single-row transactions: rows/s after the start  109890
RESULT  100000 single-row transactions: peak RSS MB  13
RESULT  one transaction of 1000000 rows: seconds  5.75
RESULT  one transaction of 1000000 rows: rows/s  173913
RESULT  one transaction of 1000000 rows: rows/s after the start  243309
RESULT  one transaction of 1000000 rows: peak RSS MB  19
RESULT  events stored  1100201
```

`make bench, 2nd run`

```text
RESULT  added round trip ms  0
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  4.7 / 7.4 / 28.7
RESULT  idle 30s server CPU ms (source + sink)  10
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19120
RESULT  20000 single-row transactions: seconds  0.34
RESULT  20000 single-row transactions: rows/s  58824
RESULT  20000 single-row transactions: peak RSS MB  11
RESULT  one transaction of 200000 rows: seconds  2.04
RESULT  one transaction of 200000 rows: rows/s  98039
RESULT  one transaction of 200000 rows: peak RSS MB  10
```

`make kafka-bench, 2nd run`

```text
RESULT  CDC_BATCH_ROWS  1000
RESULT  partitions / queue kbytes  1 / 32768
RESULT  start and one row: seconds  1.64
RESULT  start and one row: peak RSS MB  11
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max, from the answer to COMMIT  11.2 / 17.6 / 25.9
RESULT  latency ms p50 / p95 / max, from sending the INSERT  15.0 / 23.4 / 33.4
RESULT  idle 30s source CPU ms  30
RESULT  idle 30s broker CPU ms  1140
RESULT  idle 30s pipeline CPU ms  20
RESULT  idle 30s source WAL bytes  313896
RESULT  idle 30s broker CPU ms without the pipeline  960
RESULT  100000 single-row transactions: seconds  3.04
RESULT  100000 single-row transactions: rows/s  32894
RESULT  100000 single-row transactions: rows/s after the start  71428
RESULT  100000 single-row transactions: peak RSS MB  14
RESULT  one transaction of 1000000 rows: seconds  5.73
RESULT  one transaction of 1000000 rows: rows/s  174520
RESULT  one transaction of 1000000 rows: rows/s after the start  244498
RESULT  one transaction of 1000000 rows: peak RSS MB  18
RESULT  events stored  1100201
```

**After the runtime was changed** (multi-threaded runtime, the code with parallel reading; the same method)

`make bench, 1st run`

```text
RESULT  added round trip ms  0
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  4.9 / 8.3 / 13.2
RESULT  idle 30s server CPU ms (source + sink)  0
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19120
RESULT  20000 single-row transactions: seconds  0.36
RESULT  20000 single-row transactions: rows/s  55556
RESULT  20000 single-row transactions: peak RSS MB  12
RESULT  one transaction of 200000 rows: seconds  2.36
RESULT  one transaction of 200000 rows: rows/s  84746
RESULT  one transaction of 200000 rows: peak RSS MB  11
```

`make kafka-bench, 1st run`

```text
RESULT  CDC_BATCH_ROWS  1000
RESULT  partitions / queue kbytes  1 / 32768
RESULT  start and one row: seconds  1.53
RESULT  start and one row: peak RSS MB  12
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max, from the answer to COMMIT  11.3 / 16.5 / 21.9
RESULT  latency ms p50 / p95 / max, from sending the INSERT  15.5 / 22.6 / 32.6
RESULT  idle 30s source CPU ms  20
RESULT  idle 30s broker CPU ms  1130
RESULT  idle 30s pipeline CPU ms  20
RESULT  idle 30s source WAL bytes  313896
RESULT  idle 30s broker CPU ms without the pipeline  890
RESULT  100000 single-row transactions: seconds  2.87
RESULT  100000 single-row transactions: rows/s  34843
RESULT  100000 single-row transactions: rows/s after the start  74626
RESULT  100000 single-row transactions: peak RSS MB  15
RESULT  one transaction of 1000000 rows: seconds  5.14
RESULT  one transaction of 1000000 rows: rows/s  194552
RESULT  one transaction of 1000000 rows: rows/s after the start  277008
RESULT  one transaction of 1000000 rows: peak RSS MB  21
RESULT  events stored  1100201
```

`make bench, 2nd run`

```text
RESULT  added round trip ms  0
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  4.7 / 7.0 / 15.1
RESULT  idle 30s server CPU ms (source + sink)  10
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19120
RESULT  20000 single-row transactions: seconds  0.32
RESULT  20000 single-row transactions: rows/s  62500
RESULT  20000 single-row transactions: peak RSS MB  12
RESULT  one transaction of 200000 rows: seconds  2.12
RESULT  one transaction of 200000 rows: rows/s  94340
RESULT  one transaction of 200000 rows: peak RSS MB  11
```

`make kafka-bench, 2nd run`

```text
RESULT  CDC_BATCH_ROWS  1000
RESULT  partitions / queue kbytes  1 / 32768
RESULT  start and one row: seconds  1.63
RESULT  start and one row: peak RSS MB  12
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max, from the answer to COMMIT  11.2 / 16.3 / 25.3
RESULT  latency ms p50 / p95 / max, from sending the INSERT  15.7 / 22.3 / 35.9
RESULT  idle 30s source CPU ms  10
RESULT  idle 30s broker CPU ms  1080
RESULT  idle 30s pipeline CPU ms  30
RESULT  idle 30s source WAL bytes  313896
RESULT  idle 30s broker CPU ms without the pipeline  920
RESULT  100000 single-row transactions: seconds  2.38
RESULT  100000 single-row transactions: rows/s  42016
RESULT  100000 single-row transactions: rows/s after the start  133333
RESULT  100000 single-row transactions: peak RSS MB  15
RESULT  one transaction of 1000000 rows: seconds  5.19
RESULT  one transaction of 1000000 rows: rows/s  192678
RESULT  one transaction of 1000000 rows: rows/s after the start  280898
RESULT  one transaction of 1000000 rows: peak RSS MB  22
RESULT  events stored  1100201
```

**`make snapshot`** (parallel reading, the first implementation, with a limit of 5 seconds on the workers' locks; 4 workers. Failed in `load`: because of a statement waiting for a lock the snapshot was taken again five times and the pipeline restarted. The `NOTE` before it is the error of the source server seen in Step 3)

```text
NOTE  load: the source server could not decode the WAL of its slot (attempt 1): was terminated by signal 7: Bus error; the part is run again
FAIL  load: the pipeline restarted
```

**`CDC_SNAPSHOT_WORKERS=1 make snapshot`** (the same code, including the new part `wait`)

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created); 18600 rows read; no session left
PASS  load: run 1 before the slot (637 transactions), run 2 during the snapshot (441 of 636 in the stream), run 3 after it (643); 29419 READ events of 20 tables
PASS  load: state tables=28 source_rows=66390 events=68291 rebuilt_rows=66390 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29419 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1273 rolled_back=211 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=832
PASS  load: journal transactions=740 committed=643 rolled_back=97 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27EC028 upto=0/2DE0EC8 reference_transactions=643 reference_events=19763 sink_transactions=643 sink_events=19763 missing=0 extra=0 different=0 misordered=0
PASS  load: schemas tables=28 versions=68 events=68291 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl wait load i7
```

**`CDC_SNAPSHOT_CHUNK_BLOCKS=2 make snapshot`** (the same code, 4 workers; so that every table has several chunks)

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created); 18600 rows read; no session left
PASS  load: run 1 before the slot (643 transactions), run 2 during the snapshot (447 of 636 in the stream), run 3 after it (641); 29411 READ events of 20 tables
PASS  load: state tables=28 source_rows=66395 events=68291 rebuilt_rows=66395 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29411 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1279 rolled_back=205 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=832
PASS  load: journal transactions=740 committed=641 rolled_back=99 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27E6298 upto=0/2DF3938 reference_transactions=641 reference_events=19737 sink_transactions=641 sink_events=19737 missing=0 extra=0 different=0 misordered=0
PASS  load: schemas tables=28 versions=68 events=68291 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl wait load i7
```

**`sh scripts/snapshot.sh`, six times** (after the change that makes the other workers lock at the same time without waiting; 4 workers; the last lines of the six runs, and all of the first)

```text
ALL PASS: rows never ddl wait load i7
ALL PASS: rows never ddl wait load i7
ALL PASS: rows never ddl wait load i7
ALL PASS: rows never ddl wait load i7
ALL PASS: rows never ddl wait load i7
ALL PASS: rows never ddl wait load i7
```

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created); 18600 rows read; no session left
PASS  load: run 1 before the slot (639 transactions), run 2 during the snapshot (447 of 636 in the stream), run 3 after it (641); 29409 READ events of 20 tables
PASS  load: state tables=28 source_rows=66391 events=68291 rebuilt_rows=66391 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29409 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1275 rolled_back=209 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=828
PASS  load: journal transactions=740 committed=641 rolled_back=99 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/2800A28 upto=0/2DF2C78 reference_transactions=641 reference_events=19742 sink_transactions=641 sink_events=19742 missing=0 extra=0 different=0 misordered=0
PASS  load: schemas tables=28 versions=68 events=68291 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl wait load i7
```

**Mutation: the locks of the other workers wait again, and `ONLY=wait sh scripts/snapshot.sh`**

```text
FAIL  wait: the snapshot was not finished
```

**`make snapshot-bench`, first run** (2 million rows. Through an error of the script `wal` and `frozen` ran with chunks of 4,096 blocks: the RSS of those two parts is not that of the default settings)

```text
RESULT  rows  2000000
RESULT  table: blocks  32787
RESULT  COPY of the table to /dev/null in the server: seconds  0.43
RESULT  COPY of the table to /dev/null in the server: seconds  0.39
RESULT  1 reader(s), chunks of default blocks: seconds  22.808
RESULT  1 reader(s), chunks of default blocks: rows/s  87688
RESULT  1 reader(s), chunks of default blocks: peak RSS MB  36
RESULT  2 reader(s), chunks of default blocks: seconds  23.464
RESULT  2 reader(s), chunks of default blocks: rows/s  85236
RESULT  2 reader(s), chunks of default blocks: peak RSS MB  46
RESULT  4 reader(s), chunks of default blocks: seconds  23.546
RESULT  4 reader(s), chunks of default blocks: rows/s  84940
RESULT  4 reader(s), chunks of default blocks: peak RSS MB  61
RESULT  8 reader(s), chunks of default blocks: seconds  23.87
RESULT  8 reader(s), chunks of default blocks: rows/s  83787
RESULT  8 reader(s), chunks of default blocks: peak RSS MB  95
RESULT  4 readers, chunks of 64 blocks: seconds  24.227
RESULT  4 readers, chunks of 64 blocks: rows/s  82552
RESULT  4 readers, chunks of 64 blocks: peak RSS MB  18
RESULT  4 readers, chunks of 512 blocks: seconds  22.386
RESULT  4 readers, chunks of 512 blocks: rows/s  89341
RESULT  4 readers, chunks of 512 blocks: peak RSS MB  64
RESULT  4 readers, chunks of 4096 blocks: seconds  24.571
RESULT  4 readers, chunks of 4096 blocks: rows/s  81396
RESULT  4 readers, chunks of 4096 blocks: peak RSS MB  378
RESULT  4 readers with a writer (one row each 5 ms): seconds  22.876
RESULT  4 readers with a writer (one row each 5 ms): rows/s  87427
RESULT  4 readers with a writer (one row each 5 ms): peak RSS MB  380
RESULT  4 readers with a writer: WAL the slot kept at the end of the snapshot, bytes  658592
RESULT  4 readers, the sink paused for 20 s: seconds  46.632
RESULT  4 readers, the sink paused for 20 s: rows/s  42889
RESULT  4 readers, the sink paused for 20 s: peak RSS MB  378
FAIL  frozen: peak RSS 378 MB, the bound is 300 MB
```

**`make snapshot-bench`** (after the script was fixed; 2 million rows, 32,787 blocks)

```text
RESULT  rows  2000000
RESULT  table: blocks  32787
RESULT  COPY of the table to /dev/null in the server: seconds  0.38
RESULT  read without a sink, 1 reader(s), chunks of 64 blocks: seconds  1.741
RESULT  read without a sink, 2 reader(s), chunks of 64 blocks: seconds  0.746
RESULT  read without a sink, 4 reader(s), chunks of 64 blocks: seconds  0.355
RESULT  read without a sink, 8 reader(s), chunks of 64 blocks: seconds  0.188
RESULT  read without a sink, 1 reader(s), chunks of 512 blocks: seconds  0.706
RESULT  read without a sink, 2 reader(s), chunks of 512 blocks: seconds  0.443
RESULT  read without a sink, 4 reader(s), chunks of 512 blocks: seconds  0.222
RESULT  read without a sink, 8 reader(s), chunks of 512 blocks: seconds  0.142
RESULT  read without a sink, 1 reader(s), chunks of 4096 blocks: seconds  0.809
RESULT  read without a sink, 2 reader(s), chunks of 4096 blocks: seconds  0.469
RESULT  read without a sink, 4 reader(s), chunks of 4096 blocks: seconds  0.267
RESULT  read without a sink, 8 reader(s), chunks of 4096 blocks: seconds  0.201
RESULT  1 reader(s), chunks of 512 blocks: seconds  22.555
RESULT  1 reader(s), chunks of 512 blocks: rows/s  88672
RESULT  1 reader(s), chunks of 512 blocks: peak RSS MB  37
RESULT  2 reader(s), chunks of 512 blocks: seconds  22.655
RESULT  2 reader(s), chunks of 512 blocks: rows/s  88280
RESULT  2 reader(s), chunks of 512 blocks: peak RSS MB  45
RESULT  4 reader(s), chunks of 512 blocks: seconds  22.178
RESULT  4 reader(s), chunks of 512 blocks: rows/s  90179
RESULT  4 reader(s), chunks of 512 blocks: peak RSS MB  64
RESULT  8 reader(s), chunks of 512 blocks: seconds  22.872
RESULT  8 reader(s), chunks of 512 blocks: rows/s  87443
RESULT  8 reader(s), chunks of 512 blocks: peak RSS MB  91
RESULT  4 readers, chunks of 64 blocks: seconds  24.415
RESULT  4 readers, chunks of 64 blocks: rows/s  81916
RESULT  4 readers, chunks of 64 blocks: peak RSS MB  18
RESULT  4 readers, chunks of 512 blocks: seconds  22.82
RESULT  4 readers, chunks of 512 blocks: rows/s  87642
RESULT  4 readers, chunks of 512 blocks: peak RSS MB  62
RESULT  4 readers, chunks of 4096 blocks: seconds  25.434
RESULT  4 readers, chunks of 4096 blocks: rows/s  78634
RESULT  4 readers, chunks of 4096 blocks: peak RSS MB  378
RESULT  4 readers with a writer (one row each 5 ms): seconds  21.928
RESULT  4 readers with a writer (one row each 5 ms): rows/s  91207
RESULT  4 readers with a writer (one row each 5 ms): peak RSS MB  61
RESULT  4 readers with a writer: WAL the slot kept at the end of the snapshot, bytes  633680
RESULT  4 readers, the sink paused for 20 s: seconds  45.682
RESULT  4 readers, the sink paused for 20 s: rows/s  43780
RESULT  4 readers, the sink paused for 20 s: peak RSS MB  62
PASS  frozen: 2000000 rows with the sink paused for 20 s: peak RSS 62 MB, below 300 MB; no restart
DONE
```

**`ROWS=10000000 ONLY="copy frozen" sh scripts/snapshot-bench.sh`** (condition 8)

```text
RESULT  rows  10000000
RESULT  table: blocks  163935
RESULT  COPY of the table to /dev/null in the server: seconds  1.97
RESULT  COPY of the table to /dev/null in the server: seconds  1.98
RESULT  4 readers, the sink paused for 20 s: seconds  134.891
RESULT  4 readers, the sink paused for 20 s: rows/s  74133
RESULT  4 readers, the sink paused for 20 s: peak RSS MB  63
PASS  frozen: 10000000 rows with the sink paused for 20 s: peak RSS 63 MB, below 300 MB; no restart
DONE
```

**Regression** (the final code of Step 4. After `make sim`, `make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120` and `make kafka-sink` together, then `make faults`, `make snapshot`)

`make sim`

```text
		--test simulation seeds_hold_the_invariants -- --nocapture
simulation: seeds 1..5001 run, 0 failed
test seeds_hold_the_invariants ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 3.86s
```

`make verify …`

```text
PASS  4 idle advance: slot moved from 0/199C328 to 0/19EA900 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31410 events, state identical
PASS  9 large transaction: 100000 rows in 6 s, peak RSS 15 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131410 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; it may read the published tables; the server refuses it another table, writing and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199C328 upto=0/19A1800 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2D30 upto=0/19B1740 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1548 rolled_back=252 failed=30 unknown=0 reconnects=0 ddl=55 seconds=9.5; 186842 events, state identical; 415 transactions spilled to disk, 338 long values
PASS  load: events from=0/199C328 upto=0/456C238 reference_transactions=1422 reference_events=186842 sink_transactions=1422 sink_events=186842 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1422 rolled_back=252 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables, 277 transactions of three tables or more; schemas tables=16 versions=71 events=186842 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

`make kafka-sink` (it ran together with `make verify`): **failed**

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 4266 requests for a partition it had not opened yet, and the client assumed nothing
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
FAIL  crash mid-sink: a consumer of everything reads 0 events that were sent, expected 6
```

`make kafka-sink ONLY="crash"`, five times, with nothing else running

```text
ALL PASS: crash
ALL PASS: crash
ALL PASS: crash
ALL PASS: crash
ALL PASS: crash
```

`make kafka-sink`, with nothing else running

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 4656 requests for a partition it had not opened yet, and the client assumed nothing
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19F91D0 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
FAIL  one: a superseded pipeline started again 1 times (busy)
```

`make faults`

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 8659216 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 16 restarts so far
PASS  load: 25 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 16 times
PASS  state tables=204 source_rows=84537 events=104209 rebuilt_rows=84537 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/59E7E68 reference_transactions=11825 reference_events=104209 sink_transactions=11825 sink_events=104209 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13778 committed=11825 rolled_back=1953 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=204 versions=698 events=104209 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

`make snapshot`

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created); 18600 rows read; no session left
PASS  load: run 1 before the slot (639 transactions), run 2 during the snapshot (442 of 634 in the stream), run 3 after it (643); 29413 READ events of 20 tables
PASS  load: state tables=28 source_rows=66391 events=68287 rebuilt_rows=66391 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29413 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1273 rolled_back=211 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=831
PASS  load: journal transactions=740 committed=643 rolled_back=97 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27E95B8 upto=0/2DFB310 reference_transactions=643 reference_events=19751 sink_transactions=643 sink_events=19751 missing=0 extra=0 different=0 misordered=0
PASS  load: schemas tables=28 versions=68 events=68287 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl wait load i7
```

**The cause of the failure of `make kafka-sink`: `new` did not remove the broker's CPU limit**

`make kafka-sink`, with nothing else running, the second time (after the script was changed to measure how long it stood still)

```text
FAIL  one: the pipeline was stopped for 52 s while another one took the sink; the check needs less than 45 s
```

`make kafka-sink ONLY="one"`, three times: passed (109, 111, 109 s)

```text
ALL PASS: one
ALL PASS: one
ALL PASS: one
```

`make kafka-sink ONLY="new one"` (when each step ended after the pipeline was stopped)

```text
FAIL  one: the pipeline was stopped for 47 s while another one took the sink; the check needs less than 45 s
3 s after the stop: position read
17 s after the stop: record written
18 s after the stop: position read again
32 s after the stop: topic for the other producer
47 s after the stop: producer with the sink's id
```

The time of one `kafka-topics.sh --list` on a new broker, and `docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.CpuQuota}} {{.HostConfig.CpuPeriod}}'` after `docker update --cpus 0`

```text
fresh: 1 s
limited: 15 s
after --cpus 0: 19 s
250000000 0 0
with 1280 partitions: 35 s
again: 39 s
```

`make kafka-sink` (after the change that sets the limit back to the number of CPUs and checks the value)

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 4263 requests for a partition it had not opened yet, and the client assumed nothing
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19F1808 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1553 rolled_back=247 failed=24 unknown=0 reconnects=0 ddl=55 seconds=9.1
PASS  load (1 partition(s)): kafka topics=18 partitions=18 records=186829 events=186829 schemas=71 position=0/452FC60 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184301 events=186829 rebuilt_rows=184301 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/452FC60 reference_transactions=1427 reference_events=186829 sink_transactions=1427 sink_events=186829 missing=0 extra=0 different=0 misordered=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1427 rolled_back=247 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 14 not delivered, 71 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186829 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1549 rolled_back=251 failed=26 unknown=0 reconnects=0 ddl=55 seconds=8.3
PASS  load (3 partition(s)): kafka topics=18 partitions=50 records=186894 events=186800 schemas=71 position=0/4526778 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184303 events=186800 rebuilt_rows=184303 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/4526778 reference_transactions=1423 reference_events=186800 sink_transactions=1423 sink_events=186800 missing=0 extra=0 different=0 misordered=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1423 rolled_back=251 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 10 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186800 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=5 partitions=11 records=94 events=92 schemas=3 position=0/199D470 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  an event that is in its partition twice is reported: duplicated=1
PASS  an event that is also in another partition is reported: misplaced=1 split=1, as read twice, and as out of order behind the later events of that partition
PASS  an event of an earlier transaction after a later one is reported: misordered=2
PASS  a record whose key is not the key of its event is reported: malformed=1
PASS  a TRUNCATE that is not in every partition is reported: truncate_copies=1
PASS  a copy with another content that was never committed is reported: changed=1 (and not as read twice)
PASS  a transaction that is open is not read past: exit code 2 until the broker ended it
PASS  a schema version that is recorded twice is reported: schema_twice=1
PASS  an event beyond the position the sink recorded is reported: ahead=1
PASS  a position that moved back is reported: position_back=1
ALL PASS: contract new setup events crash batch one multi load damage
```

`make kafka-faults` (the Kafka path after the runtime became multi-threaded, 2026-12-24)

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 2 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (3 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 9 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 1000000 rows in one transaction while the broker was frozen for 40 s; stored 69 s after the transaction, 3 restarts; peak RSS 87 MB while frozen, 88 MB in all
PASS  load: 26 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 16 times
PASS  kafka topics=214 partitions=638 records=1109685 events=1108747 schemas=723 position=0/1027EB28 uncommitted=21 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=212 source_rows=1088384 events=1108747 rebuilt_rows=1088384 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/1027EB28 reference_transactions=12300 reference_events=1108747 sink_transactions=12300 sink_events=1108747 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=14340 committed=12299 rolled_back=2041 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=212 versions=723 events=1108747 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net two big
```

## Step 5: interruption and going on, fault injection

`make snapshot ONLY=crash` (first run, 2026-12-24)

```text
PASS  crash slot (after-slot): the sink had 0 0 7 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18613 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash slot: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash begun (after-sink:1): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18614 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash begun: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-open (mid-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=20095 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-open: snapshot tables=7 done=7 reads=20077 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-stored (after-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=21576 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-stored: snapshot tables=7 done=7 reads=21558 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash between (after-sink:13): the sink had 1 0 6 tables done, copying, pending; the next start read 6 tables and none that was done; 5 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18618 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash between: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-open (mid-sink:30): the sink had 6 1 0 tables done, copying, pending; the next start read 1 tables and none that was done; 13 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18632 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-open: snapshot tables=7 done=7 reads=18601 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-stored (after-sink:30): the sink had 7 0 0 tables done, copying, pending; the next start read 0 tables and none that was done; 14 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18631 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-stored: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
ALL PASS: crash
```

`make snapshot-faults` (the first full run. The failure of `net` was a matter of timing in the test: the snapshot finished within the 10 seconds in which latency was added)

```text
PASS  reader: a reading connection ended by the server: 1 restarts; snap_a was not read again (20001 rows); snap_b was begun 2 times and has 28351 READ events for 20018 rows; state tables=6 source_rows=40431 events=49254 rebuilt_rows=40431 missing=0 extra=0 different=0
PASS  reader: snapshot tables=6 done=6 reads=48654 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  source: the source restarted: 1 restarts; snap_a was not read again (20001 rows); snap_b was begun 2 times and has 28368 READ events for 20018 rows; state tables=6 source_rows=40433 events=49291 rebuilt_rows=40433 missing=0 extra=0 different=0
PASS  source: snapshot tables=6 done=6 reads=48671 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  down: sink unreachable for 20 s: 5 restarts; snap_a was not read again (19998 rows); snap_b was begun 2 times and has 22787 READ events for 20001 rows; state tables=6 source_rows=40515 events=43997 rebuilt_rows=40515 missing=0 extra=0 different=0
PASS  down: snapshot tables=6 done=6 reads=43087 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  two: a second pipeline during the snapshot: the first ended as superseded (exit code 1); snap_a was not read again (19999 rows); snap_b was begun 2 times and has 22799 READ events for 20021 rows; state tables=6 source_rows=40436 events=43651 rebuilt_rows=40436 missing=0 extra=0 different=0
PASS  two: snapshot tables=6 done=6 reads=43100 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
FAIL  net: snap_b was begun 1 times, expected 2 or more
```

`make snapshot-faults ONLY="net long"` (after the order and the rate limit in `net` were fixed; `long` was still a transaction of 25 seconds)

```text
PASS  net: source and sink 300 ms late, then reset: 2 restarts; snap_a was not read again (19998 rows); snap_b was begun 3 times and has 33892 READ events for 19993 rows; state tables=6 source_rows=40571 events=55543 rebuilt_rows=40571 missing=0 extra=0 different=0
PASS  net: snapshot tables=6 done=6 reads=54192 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  long: a transaction open for 25 s at the start: creating the slot was given up 1 times and tried again (1 restarts); state tables=6 source_rows=40504 events=41038 rebuilt_rows=40504 missing=0 extra=0 different=0
PASS  long: snapshot tables=6 done=6 reads=40391 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
ALL PASS: net long
```

`ONLY=long sh scripts/snapshot-faults.sh` (after the transaction was made 60 seconds long, before the fix)

```text
FAIL  long: the pipeline ended while a transaction was open: 2026-12-24 22:20:50.314 ERROR cdc: replication slot row_lab_slot is in use by another connection (server process 146) after 30 s: another pipeline is running on this slot
```

The same command (after the fix that ends the server process of a slot creation that was given up, and after the case of the temporary slot was added)

```text
PASS  long: a transaction open for 60 s: creating the replication slot was given up 6 times and tried again, 1 slots at most meanwhile; state tables=6 source_rows=40616 events=41181 rebuilt_rows=40616 missing=0 extra=0 different=0
PASS  long: snapshot tables=6 done=6 reads=40534 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  long.snapshot: a transaction open for 60 s: starting the snapshot was given up 6 times and tried again, 2 slots at most meanwhile; state tables=6 source_rows=40689 events=41284 rebuilt_rows=40689 missing=0 extra=0 different=0
PASS  long.snapshot: snapshot tables=6 done=6 reads=40598 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
ALL PASS: long
```

The same command with the fix turned off, only the case of the temporary slot (a mutation)

```text
FAIL  long.snapshot: 7 slots at a time while the pipeline waited
```

`make snapshot` (the final code, after the chunks in `load` were reduced to 8 blocks)

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created); 18600 rows read; no session left
PASS  crash slot (after-slot): the sink had 0 0 7 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18613 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash slot: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash begun (after-sink:1): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18614 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash begun: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-open (mid-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=20096 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-open: snapshot tables=7 done=7 reads=20078 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-stored (after-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=21576 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-stored: snapshot tables=7 done=7 reads=21558 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash between (after-sink:13): the sink had 1 0 6 tables done, copying, pending; the next start read 6 tables and none that was done; 5 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18618 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash between: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-open (mid-sink:30): the sink had 6 1 0 tables done, copying, pending; the next start read 1 tables and none that was done; 13 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18632 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-open: snapshot tables=7 done=7 reads=18601 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-stored (after-sink:30): the sink had 7 0 0 tables done, copying, pending; the next start read 0 tables and none that was done; 14 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18631 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-stored: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: run 1 before the slot (640 transactions), run 2 during the snapshot (445 of 636 in the stream), run 3 after it (642); 29408 READ events of 20 tables, up to 46 chunks a table
PASS  load: state tables=28 source_rows=66383 events=68279 rebuilt_rows=66383 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29408 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1276 rolled_back=208 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=831
PASS  load: journal transactions=740 committed=642 rolled_back=98 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27824C0 upto=0/2D96060 reference_transactions=642 reference_events=19745 sink_transactions=642 sink_events=19745 missing=0 extra=0 different=0 misordered=0
PASS  load: schemas tables=28 versions=68 events=68279 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl wait load i7 crash
```

`make snapshot-faults` (the final code)

```text
PASS  reader: a reading connection ended by the server: 1 restarts; snap_a was not read again (20000 rows); snap_b was begun 2 times and has 28360 READ events for 20008 rows; state tables=6 source_rows=40433 events=49294 rebuilt_rows=40433 missing=0 extra=0 different=0
PASS  reader: snapshot tables=6 done=6 reads=48662 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  source: the source restarted: 1 restarts; snap_a was not read again (20000 rows); snap_b was begun 2 times and has 28346 READ events for 19986 rows; state tables=6 source_rows=40404 events=49281 rebuilt_rows=40404 missing=0 extra=0 different=0
PASS  source: snapshot tables=6 done=6 reads=48648 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  down: sink unreachable for 20 s: 5 restarts; snap_a was not read again (20001 rows); snap_b was begun 2 times and has 22785 READ events for 19986 rows; state tables=6 source_rows=40468 events=44040 rebuilt_rows=40468 missing=0 extra=0 different=0
PASS  down: snapshot tables=6 done=6 reads=43088 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  two: a second pipeline during the snapshot: the first ended as superseded (exit code 1); snap_a was not read again (19998 rows); snap_b was begun 2 times and has 22789 READ events for 20007 rows; state tables=6 source_rows=40421 events=43667 rebuilt_rows=40421 missing=0 extra=0 different=0
PASS  two: snapshot tables=6 done=6 reads=43089 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  net: source and sink 300 ms late, then reset: 2 restarts; snap_a was not read again (20002 rows); snap_b was begun 3 times and has 33862 READ events for 19958 rows; state tables=6 source_rows=40536 events=55499 rebuilt_rows=40536 missing=0 extra=0 different=0
PASS  net: snapshot tables=6 done=6 reads=54166 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  long: a transaction open for 60 s: creating the replication slot was given up 6 times and tried again, 1 slots at most meanwhile; state tables=6 source_rows=40677 events=41245 rebuilt_rows=40677 missing=0 extra=0 different=0
PASS  long: snapshot tables=6 done=6 reads=40579 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  long.snapshot: a transaction open for 60 s: starting the snapshot was given up 6 times and tried again, 2 slots at most meanwhile; state tables=6 source_rows=40663 events=41251 rebuilt_rows=40663 missing=0 extra=0 different=0
PASS  long.snapshot: snapshot tables=6 done=6 reads=40578 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
ALL PASS: reader source down two net long
```

`make check`: passed.

`make faults ONLY=crash`, then `make kafka-sink ONLY=crash` (regression after `--crash-at` was changed)

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 0 times
PASS  state tables=12 source_rows=2634 events=3476 rebuilt_rows=2634 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/1BF90B8 reference_transactions=494 reference_events=3476 sink_transactions=494 sink_events=3476 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=563 committed=494 rolled_back=69 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=12 versions=28 events=3476 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19E2948 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
ALL PASS: crash
```

## Step 6: `cdc snapshot`, a new snapshot of chosen tables (2026-12-24)

The first run after requests were added to the simulation (`cargo test --release -p cdc-testkit --test simulation seeds`, 200 seeds): **failed**. With seeds 129, 136 and 181 the sink received different events with the same key (`Conflict`), and the checker reported `a row of the snapshot twice`. The output of that run was not kept. The cause and the fix are in Step 6 of `dev-log-v0.7.md`.

`make sim` after the fix (5,000 seeds; run again after the state for withdrawn requests was added)

```text
simulation: seeds 1..5001 run, 0 failed
```

`cargo test --release -p cdc-testkit --test simulation -- --nocapture` (the two tests that count the paths the seeds take)

```text
asked for again: in 77 of 400 seeds, more than once in 22; changes the sink held already in 40, changes only in the new rows in 63; a snapshot at the position of the one before in 11; asked for while not done in 32; withdrawn for a table the publication does not have in 5
snapshots: 134 of 400 seeds; taken again in 94, read on in 93, lost in 40, process died in 58; a commit at the snapshot's position in 23, changes left out in 113, a table without a snapshot in 50; slot created in 184, without the answer in 24
test result: ok. 7 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.04s
```

The first run of `make snapshot ONLY=again` passed (the same as the `again` lines of the full run below). After that only the order of the checks was changed (`events` before `snapshot`).

Mutation: `make snapshot ONLY=again` with code in which the engine does not leave out the changes from before the snapshot (`&& current.commit_lsn == 0` added to the condition in `sink_actor.rs`). **It has to fail, and did.**

```text
PASS  again: sql/sink.sql, run twice on a sink as Step 5 created it, keeps the record of 3 tables and replaces its checks (row_snapshots_made,row_snapshots_numbered,row_snapshots_state); a table asked for again and a withdrawn request are taken, three records that make no sense are not
PASS  again: refused, with the pipeline left running: before the first start, no table, an unknown flag, --all with a table, a table that does not exist, one of another schema, one that is not published, a Kafka sink
FAIL  again: the events differ from the reference: events from=0/20E2668 upto=0/20E3D58 reference_transactions=3 reference_events=13 sink_transactions=3 sink_events=13 missing=0 extra=5 different=3 misordered=0 before_snapshot=5
```

The same mutation with a copy of the script without the check `events`: `verifier snapshot` failed (the `FAIL` line was not kept; the lines the verifier printed are these).

```text
early table=public.orders commit=0/20E3B08 index=0 op=UPDATE before the snapshot of 0/20E3B70
early table=public.orders commit=0/20E3B08 index=1 op=UPDATE before the snapshot of 0/20E3B70
early table=public.orders commit=0/20E3B08 index=2 op=DELETE before the snapshot of 0/20E3B70
early table=public.orders commit=0/20E3B08 index=3 op=INSERT before the snapshot of 0/20E3B70
early table=public.accounts commit=0/20E3B08 index=4 op=DELETE before the snapshot of 0/20E3B70
```

Regression: run one after the other in one go (`make check && make snapshot && make snapshot-faults && make verifier-check && make kafka-sink ONLY="multi load" && make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`). All passed.

`make check`: passed.

`make snapshot`

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created); 18600 rows read; no session left
PASS  crash slot (after-slot): the sink had 0 0 7 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18613 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash slot: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash begun (after-sink:1): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18614 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash begun: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-open (mid-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=20095 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-open: snapshot tables=7 done=7 reads=20077 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-stored (after-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=21577 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-stored: snapshot tables=7 done=7 reads=21559 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash between (after-sink:13): the sink had 1 0 6 tables done, copying, pending; the next start read 6 tables and none that was done; 5 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18618 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash between: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-open (mid-sink:30): the sink had 6 1 0 tables done, copying, pending; the next start read 1 tables and none that was done; 13 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18632 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-open: snapshot tables=7 done=7 reads=18601 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-stored (after-sink:30): the sink had 7 0 0 tables done, copying, pending; the next start read 0 tables and none that was done; 14 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18631 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-stored: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  again: sql/sink.sql, run twice on a sink as Step 5 created it, keeps the record of 3 tables and replaces its checks (row_snapshots_made,row_snapshots_numbered,row_snapshots_state); a table asked for again and a withdrawn request are taken, three records that make no sense are not
PASS  again: refused, with the pipeline left running: before the first start, no table, an unknown flag, --all with a table, a table that does not exist, one of another schema, one that is not published, a Kafka sink
PASS  again: after ADD COLUMN with a default and RENAME COLUMN the events did not give the rows (state tables=7 source_rows=18600 events=18617 rebuilt_rows=18600 missing=0 extra=0 different=17640)
PASS  again: `cdc snapshot public.orders accounts` ended the pipeline as superseded; the next start read 2 of 7 tables; state tables=7 source_rows=18600 events=36268 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  again: one row's events (READ:created UPDATE:a READ:b UPDATE:c): the change before the request is kept, the one between request and snapshot is in the rows only, the one after the snapshot came from the stream; events from=0/20E2668 upto=0/20E3D58 reference_transactions=3 reference_events=13 sink_transactions=3 sink_events=8 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  again: snapshot tables=7 done=7 reads=36242 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  again: a table published later: 2 changes delivered and one warning, the state wrong; after `cdc snapshot public.snap_late` 103 rows read; state tables=8 source_rows=18703 events=36375 rebuilt_rows=18703 missing=0 extra=0 different=0
PASS  again: the pipeline ended after the first chunk of a table that was asked for again; the next start read it from its beginning (4 SNAPSHOT_BEGIN, 3 SNAPSHOT_END in all); state tables=8 source_rows=18702 events=55001 rebuilt_rows=18702 missing=0 extra=0 different=0
PASS  again: `cdc snapshot --all` named 8 tables and the next start read them; state tables=8 source_rows=18703 events=73720 rebuilt_rows=18703 missing=0 extra=0 different=0
PASS  again: a table dropped while its request was open: the request is withdrawn with a warning, the other table of the request is read and the pipeline goes on; state tables=7 source_rows=18602 events=90867 rebuilt_rows=18602 missing=0 extra=0 different=0
PASS  again: snapshot tables=8 done=7 reads=90813 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: run 1 before the slot (639 transactions), run 2 during the snapshot (446 of 636 in the stream), run 3 after it (640); 29401 READ events of 20 tables, up to 46 chunks a table
PASS  load: state tables=28 source_rows=66382 events=68278 rebuilt_rows=66382 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29401 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1275 rolled_back=209 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=829
PASS  load: journal transactions=740 committed=640 rolled_back=100 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/2778810 upto=0/2D6D050 reference_transactions=640 reference_events=19737 sink_transactions=640 sink_events=19737 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load: schemas tables=28 versions=68 events=68278 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl wait load i7 crash again
```

`make snapshot-faults`

```text
PASS  reader: a reading connection ended by the server: 1 restarts; snap_a was not read again (19999 rows); snap_b was begun 2 times and has 28352 READ events for 20009 rows; state tables=6 source_rows=40423 events=49272 rebuilt_rows=40423 missing=0 extra=0 different=0
PASS  reader: snapshot tables=6 done=6 reads=48653 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  source: the source restarted: 1 restarts; snap_a was not read again (19999 rows); snap_b was begun 2 times and has 28346 READ events for 19987 rows; state tables=6 source_rows=40402 events=49266 rebuilt_rows=40402 missing=0 extra=0 different=0
PASS  source: snapshot tables=6 done=6 reads=48647 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  down: sink unreachable for 20 s: 5 restarts; snap_a was not read again (20001 rows); snap_b was begun 2 times and has 22760 READ events for 19984 rows; state tables=6 source_rows=40478 events=43986 rebuilt_rows=40478 missing=0 extra=0 different=0
PASS  down: snapshot tables=6 done=6 reads=43063 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  two: a second pipeline during the snapshot: the first ended as superseded (exit code 1); snap_a was not read again (20000 rows); snap_b was begun 2 times and has 23705 READ events for 19987 rows; state tables=6 source_rows=40388 events=44578 rebuilt_rows=40388 missing=0 extra=0 different=0
PASS  two: snapshot tables=6 done=6 reads=44007 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  net: source and sink 300 ms late, then reset: 3 restarts; snap_a was not read again (20001 rows); snap_b was begun 3 times and has 32973 READ events for 20023 rows; state tables=6 source_rows=40590 events=54650 rebuilt_rows=40590 missing=0 extra=0 different=0
PASS  net: snapshot tables=6 done=6 reads=53276 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  long: a transaction open for 60 s: creating the replication slot was given up 6 times and tried again, 1 slots at most meanwhile; state tables=6 source_rows=40707 events=41288 rebuilt_rows=40707 missing=0 extra=0 different=0
PASS  long: snapshot tables=6 done=6 reads=40629 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  long.snapshot: a transaction open for 60 s: starting the snapshot was given up 6 times and tried again, 2 slots at most meanwhile; state tables=6 source_rows=40700 events=41312 rebuilt_rows=40700 missing=0 extra=0 different=0
PASS  long.snapshot: snapshot tables=6 done=6 reads=40629 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
ALL PASS: reader source down two net long
```

`make verifier-check`

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB810 upto=0/1AC8FB8 reference_transactions=201 reference_events=2382 sink_transactions=201 sink_events=2382 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  a removed event is reported as missing
PASS  a changed value is reported as different
PASS  a number stored as a text of the same digits is reported as different
PASS  an event that points to a schema version that is not recorded is reported
PASS  an event without the key of its row is reported as different
PASS  a value in the place of one that was not delivered is reported as different
PASS  a removed TRUNCATE is reported as missing
PASS  a TRUNCATE with another option is reported as different
PASS  a changed value in the old row is reported as different
PASS  two events that exchanged places are reported as different
PASS  an event the server did not decode is reported as extra
PASS  a transaction the server did not decode is reported as extra
PASS  a transaction at another place in the order of commits is reported as misordered
PASS  the reference slot is dropped after the comparison; without it there is no verdict
PASS  undamaged state of the load: state tables=10 source_rows=2077 events=2461 rebuilt_rows=2077 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2461 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  events whose schema version is not recorded are reported
PASS  a schema version equal to the one before it is reported as repeated
PASS  version numbers with a gap are reported
PASS  an event with a column its schema version does not have is reported as stray
PASS  an event without a column of its schema version is reported as stray
PASS  a newest schema version that is not what the catalog says is reported as stale
PASS  a schema version that is not what the DDL of the journal made is reported
PASS  without the journal that damage is not seen: the journal is what the check adds
PASS  undamaged journal: journal transactions=224 committed=200 rolled_back=24 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  a committed transaction that is not in the sink is reported as missing
PASS  a committed transaction that is in the sink twice is reported as duplicated
PASS  an event of a transaction that was rolled back is reported
PASS  an event of a statement whose savepoint was rolled back is reported
PASS  a statement with fewer rows in the sink than it wrote is reported
PASS  a transaction of the load that the journal does not know is reported as unrecorded
PASS  cdc setup names a reference slot that was left; verifier reference stop drops it
ALL PASS
```

`make kafka-sink ONLY="multi load"`

```text
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1558 rolled_back=242 failed=17 unknown=0 reconnects=0 ddl=55 seconds=8.5
PASS  load (1 partition(s)): kafka topics=18 partitions=18 records=186829 events=186829 schemas=71 position=0/4525988 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184302 events=186829 rebuilt_rows=184302 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/4525988 reference_transactions=1432 reference_events=186829 sink_transactions=1432 sink_events=186829 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1432 rolled_back=242 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186829 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=18 unknown=0 reconnects=0 ddl=55 seconds=8.3
PASS  load (3 partition(s)): kafka topics=18 partitions=50 records=186964 events=186870 schemas=71 position=0/4531108 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184328 events=186870 rebuilt_rows=184328 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/4531108 reference_transactions=1429 reference_events=186870 sink_transactions=1429 sink_events=186870 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186870 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: multi load
```

`make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`

```text
PASS  4 idle advance: slot moved from 0/199C2F0 to 0/19EA900 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31389 events, state identical
PASS  9 large transaction: 100000 rows in 6 s, peak RSS 15 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131389 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; it may read the published tables; the server refuses it another table, writing and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
PASS  one: second pipeline ended after 30 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199C328 upto=0/19A1800 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2D30 upto=0/19B1740 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0 before_snapshot=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0 before_snapshot=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1548 rolled_back=252 failed=25 unknown=0 reconnects=0 ddl=55 seconds=9.1; 186795 events, state identical; 280 transactions spilled to disk, 342 long values
PASS  load: events from=0/199C328 upto=0/44F7718 reference_transactions=1422 reference_events=186795 sink_transactions=1422 sink_events=186795 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load: journal transactions=1674 committed=1422 rolled_back=252 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables, 271 transactions of three tables or more; schemas tables=16 versions=71 events=186795 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

## After Step 6: the failure of `sim` in CI and its reproduction (2026-12-25)

`sim` of CI 51613189494 (`make sim SEEDS=20000 START=1160000`)

```text
simulation: seeds 1160000..1180000 run, 3 failed
  seed 1163813 (Transactional, Ready, batch of 4000 rows, ...): [Unknown { key: (17123735, 5) }, Unknown { key: (17123735, 6) }, Unknown { key: (17123735, 7) }, Unknown { key: (17123735, 10) }, Unknown { key: (17123735, 11) }]
  seed 1175831 (Transactional, SlotOnly, batch of 3 rows, ...): life 0 made no progress
  seed 1179333 (TransactionalLog, SlotOnly, batch of 1 rows, ...): life 3 made no progress
```

(The settings of the faults, `Faults { … }`, were shortened.) All three seeds were reproduced locally with the same result.

After the fix, `make sim SEEDS=20000 START=1160000`, `START=1`, `START=2000000`

```text
simulation: seeds 1160000..1180000 run, 0 failed
simulation: seeds 1..20001 run, 0 failed
simulation: seeds 2000000..2020000 run, 0 failed
```

`cargo test --workspace` after the same change: **one failure** (`the_batch_limit_closes_a_commit_at_a_transaction_boundary`, `Transactional [39, 10, 10]`). It passed after the middle limit of the test was changed from 30 to 8 (`dev-log-v0.7.md`).

The test `a_sink_that_does_not_compare_its_position_is_caught` **failed** in `make check` after the same change too.

```text
careless sink: an event stored twice in 1 of 300 seeds
test result: FAILED. 6 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 33.73s
```

After the commits that are given up in that test were raised to one in 4: `careless sink: an event stored twice in 30 of 300 seeds`.

Regression after the two tests were fixed (`make check && make snapshot ONLY="rows again crash" && make faults ONLY=crash && make kafka-sink ONLY="crash one"`): `make check` passed, then

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  crash slot (after-slot): the sink had 0 0 7 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18613 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash slot: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash begun (after-sink:1): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18614 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash begun: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-open (mid-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=20095 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-open: snapshot tables=7 done=7 reads=20077 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-stored (after-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=21577 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-stored: snapshot tables=7 done=7 reads=21559 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash between (after-sink:13): the sink had 1 0 6 tables done, copying, pending; the next start read 6 tables and none that was done; 5 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18618 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash between: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-open (mid-sink:30): the sink had 6 1 0 tables done, copying, pending; the next start read 1 tables and none that was done; 13 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18632 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-open: snapshot tables=7 done=7 reads=18601 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-stored (after-sink:30): the sink had 7 0 0 tables done, copying, pending; the next start read 0 tables and none that was done; 14 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18631 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-stored: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  again: sql/sink.sql, run twice on a sink as Step 5 created it, keeps the record of 3 tables and replaces its checks (row_snapshots_made,row_snapshots_numbered,row_snapshots_state); a table asked for again and a withdrawn request are taken, three records that make no sense are not
PASS  again: refused, with the pipeline left running: before the first start, no table, an unknown flag, --all with a table, a table that does not exist, one of another schema, one that is not published, a Kafka sink
PASS  again: after ADD COLUMN with a default and RENAME COLUMN the events did not give the rows (state tables=7 source_rows=18600 events=18617 rebuilt_rows=18600 missing=0 extra=0 different=17640)
PASS  again: `cdc snapshot public.orders accounts` ended the pipeline as superseded; the next start read 2 of 7 tables; state tables=7 source_rows=18600 events=36268 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  again: one row's events (READ:created UPDATE:a READ:b UPDATE:c): the change before the request is kept, the one between request and snapshot is in the rows only, the one after the snapshot came from the stream; events from=0/20E2668 upto=0/20E3D58 reference_transactions=3 reference_events=13 sink_transactions=3 sink_events=8 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  again: snapshot tables=7 done=7 reads=36242 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  again: a table published later: 2 changes delivered and one warning, the state wrong; after `cdc snapshot public.snap_late` 103 rows read; state tables=8 source_rows=18703 events=36375 rebuilt_rows=18703 missing=0 extra=0 different=0
PASS  again: the pipeline ended after the first chunk of a table that was asked for again; the next start read it from its beginning (4 SNAPSHOT_BEGIN, 3 SNAPSHOT_END in all); state tables=8 source_rows=18702 events=55000 rebuilt_rows=18702 missing=0 extra=0 different=0
PASS  again: `cdc snapshot --all` named 8 tables and the next start read them; state tables=8 source_rows=18703 events=73719 rebuilt_rows=18703 missing=0 extra=0 different=0
PASS  again: a table dropped while its request was open: the request is withdrawn with a warning, the other table of the request is read and the pipeline goes on; state tables=7 source_rows=18602 events=90866 rebuilt_rows=18602 missing=0 extra=0 different=0
PASS  again: snapshot tables=8 done=7 reads=90812 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
ALL PASS: rows again crash
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 0 times
PASS  state tables=12 source_rows=2634 events=3476 rebuilt_rows=2634 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/1BF7300 reference_transactions=494 reference_events=3476 sink_transactions=494 sink_events=3476 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=563 committed=494 rolled_back=69 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=12 versions=28 events=3476 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19E6240 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
ALL PASS: crash one
```

Finally `make sim SEEDS=20000 START=1160000` once more: `simulation: seeds 1160000..1180000 run, 0 failed`.

## Step 7: snapshots of the Kafka sink, `verifier kafka`, `verifier-check` (2026-12-25)

`make kafka-sink ONLY="contract"` (after the new scenarios were added)

```text
PASS  contract: 11 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
ALL PASS: contract
```

`make kafka-sink ONLY="contract"` with a mutation (a sink that applies the position rule `floor` to snapshot events too): **failed** (the expected result). The code was put back.

```text
FAIL  contract: thread 'the_record_of_snapshots_is_stored_with_its_events' (8639941) panicked at crates/sink-kafka/tests/broker.rs:718:5:
test the_record_of_snapshots_is_stored_with_its_events ... FAILED
test result: FAILED. 10 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 29.28s
```

`make kafka-sink ONLY="snapshot"`: it failed four times and then passed in the regression. All the failures were mistakes of the script ("Mistakes" of Step 7 in `dev-log-v0.7.md`).

1. First run: the script ended after the eight lines of the checks of the first start had passed. The new function `ended` was hidden by an existing function of the same name.

```text
scripts/kafka-sink.sh: line 432: taken: unbound variable
```

2. Second run: **failed**. The load's DDL made the snapshot invalid five times, so the first start began again once (`restarting in 0.8s error=taking the snapshot: these tables were changed (DDL or TRUNCATE) each of the 5 times a snapshot was made: load_r2_s0, load_r2_s2, load_r2_s4 attempt=1`), and the check demanded 0 restarts. The `FAIL` line was not kept (the output was read cut to its last 40 lines).

3. Third run: **failed**. `caught_up` overwrote the variable `at`. All the lines before that passed.

```text
PASS  snapshot: run 1 before the slot (1427 transactions), run 2 during the snapshot (266 of 1410 in the stream), run 3 after it (1406); 391092 READ events of 28 tables in 3 partitions, up to 557 chunks a table; the first start began again 1 time(s) for tables that DDL kept changing
FAIL  snapshot: the record (done, positions, asked for at 0/C480600) is: 28 2 0
```

4. Fourth run: **failed**. All the checks of the part passed, and the loop that runs the part again read `rc=1`, which the damage check had left behind.

```text
PASS  snapshot: run 1 before the slot (1430 transactions), run 2 during the snapshot (855 of 1409 in the stream), run 3 after it (1396); 236441 READ events of 28 tables in 3 partitions, up to 399 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=43 partitions=123 records=731634 events=731344 schemas=136 position=0/C341800 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=40 source_rows=727317 events=731344 rebuilt_rows=727317 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=28 done=28 reads=236441 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=3317 committed=2839 rolled_back=478 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=1984
PASS  snapshot: journal transactions=1649 committed=1396 rolled_back=253 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/87F8F78 upto=0/C341800 reference_transactions=1396 reference_events=246681 sink_transactions=1396 sink_events=246681 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=40 versions=136 events=731344 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=43 partitions=123 records=1512210 events=1511910 schemas=136 position=0/C4803E8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=40 source_rows=727368 events=1511910 rebuilt_rows=727368 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=28 done=28 reads=1016950 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/C458918 upto=0/C4803E8 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=28 done=28 reads=1016950 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
FAIL  snapshot: the source server could not decode the WAL of its slot, 1 times
```

`make kafka-faults ONLY="snapshot"` (only this part; a small source on which the load had run once)

```text
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 0 times
PASS  kafka topics=15 partitions=39 records=3504 events=3474 schemas=28 position=0/1BD4EF8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=12 source_rows=2634 events=3474 rebuilt_rows=2634 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/1BD4EF8 reference_transactions=494 reference_events=3474 sink_transactions=494 sink_events=3474 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=563 committed=494 rolled_back=69 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=12 versions=28 events=3474 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 12 tables asked for again; the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
PASS  kafka topics=15 partitions=39 records=206214 events=206134 schemas=28 position=0/2CAFE08 uncommitted=1012 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=12 done=12 reads=102635 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=12 source_rows=102635 events=206134 rebuilt_rows=102635 missing=0 extra=0 different=0
ALL PASS: snapshot
```

`make verifier-check`: first run **failed** (for the damage that deletes a `SNAPSHOT_END`, `gaps` was expected too; the deleted marker had the last number of its position, so no number is missing)

```text
FAIL  a marker removed: gaps=0
snapshot tables=4 done=4 reads=90 unpaired=0 mismatch=1 stray=0 repeated=0 early=0 gaps=0
mismatch table=public.accounts state=done, and a SNAPSHOT_BEGIN without an end follows
```

### Regression

`make check && make sim SEEDS=20000 && make verifier-check && make snapshot && make kafka-sink && make kafka-faults` (01:59–03:07, exit code 0 for all)

`make sim SEEDS=20000`

```text
simulation: seeds 1..20001 run, 0 failed
```

`make verifier-check` (the part about snapshots; the lines before it are as before)

```text
PASS  undamaged snapshots: snapshot tables=4 done=4 reads=90 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  undamaged state after a snapshot: state tables=4 source_rows=89 events=101 rebuilt_rows=89 missing=0 extra=0 different=0
PASS  a row that the snapshot does not have is reported: a number is missing among its events (gaps), and the row in the state (missing=1)
PASS  a row that the snapshot delivered twice is reported as repeated
PASS  a snapshot without its SNAPSHOT_END is reported: the record says done and the events do not (mismatch)
PASS  a snapshot without its SNAPSHOT_BEGIN is reported as unpaired
PASS  a change of a table that committed before its snapshot is reported as early
PASS  a READ that names a source transaction is reported as stray
PASS  a READ that is not between the markers of its table is reported as stray
PASS  a record that says a table is still being read, when its snapshot has an end, is reported as mismatch
PASS  a record with another position than the snapshot's events is reported as mismatch
ALL PASS
```

`make snapshot`

```text
NOTE  load: the source server could not decode the WAL of its slot (attempt 1): was terminated by signal 7: Bus error; the part is run again
ALL PASS: rows never ddl wait load i7 crash again
```

`make kafka-sink` (the lines of `contract` and `snapshot`; 28 min 34 s)

```text
PASS  contract: 11 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
PASS  snapshot: run 1 before the slot (1418 transactions), run 2 during the snapshot (859 of 1413 in the stream), run 3 after it (1403); 236301 READ events of 28 tables in 3 partitions, up to 398 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=43 partitions=123 records=742099 events=741811 schemas=136 position=0/C3E3748 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=40 source_rows=737763 events=741811 rebuilt_rows=737763 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=28 done=28 reads=236301 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=3317 committed=2831 rolled_back=486 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=1972
PASS  snapshot: journal transactions=1649 committed=1403 rolled_back=246 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/8865988 upto=0/C3E3748 reference_transactions=1403 reference_events=257118 sink_transactions=1403 sink_events=257118 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=40 versions=136 events=741811 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=43 partitions=123 records=1533117 events=1532819 schemas=136 position=0/C508E28 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=40 source_rows=737814 events=1532819 rebuilt_rows=737814 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=28 done=28 reads=1027252 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/C4E1710 upto=0/C508E28 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=28 done=28 reads=1027252 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
ALL PASS: contract new setup events crash batch one multi load damage snapshot
```

`make kafka-faults` (the checks at the end and the lines of `snapshot`; 32 min 9 s)

```text
PASS  load: 29 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 18 times
PASS  snapshot: 236 tables asked for again; the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
PASS  kafka topics=239 partitions=711 records=2421194 events=2419190 schemas=817 position=0/11E25468 uncommitted=865 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=236 done=236 reads=1198039 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=236 source_rows=1198039 events=2419190 rebuilt_rows=1198039 missing=0 extra=0 different=0
ALL PASS: crash servers down net two big snapshot
```

### After the regression: the load of the part `snapshot` was reduced

The CI job `kafka-sink` had a limit of 45 minutes and took 18 minutes before. With the load above (6 sessions, 300 transactions, 20,000 rows in the large table) this part takes about 15 minutes locally. The load was reduced to that of `load` in `make snapshot` (4 sessions, 200 transactions, 5,000 rows), and the limit of the two Kafka jobs was raised to 60 minutes.

`make kafka-sink ONLY="snapshot"` (03:09–03:16)

```text
PASS  snapshot: run 1 before the slot (641 transactions), run 2 during the snapshot (360 of 636 in the stream), run 3 after it (640); 32519 READ events of 20 tables in 3 partitions, up to 50 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68300 events=68142 schemas=63 position=0/2EADFE0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66389 events=68142 rebuilt_rows=66389 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=32519 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1277 rolled_back=207 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=917
PASS  snapshot: journal transactions=740 committed=640 rolled_back=100 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/28B2310 upto=0/2EADFE0 reference_transactions=640 reference_events=19733 sink_transactions=640 sink_events=19733 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=63 events=68142 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=145981 events=145813 schemas=63 position=0/2EC9560 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66440 events=145813 rebuilt_rows=66440 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=110133 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2EC3DD0 upto=0/2EC9560 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=20 done=20 reads=110133 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
ALL PASS: snapshot
```

## After Step 7: a request while the pipeline commits (2026-12-25)

The lines that failed in CI run 51643404810 (`a476d04`):

```text
FAIL  snapshot: run 2 was not on both sides of the snapshot: 0 of 635 transactions in the stream
FAIL  snapshot: the request was refused: 2026-12-24 18:44:25.842 ERROR cdc: the sink's position moved from 0/8F669C0 to 0/8F66A00 before this sink was opened
```

`make kafka-faults ONLY="snapshot"` with a load that writes to the source during the request, and with code that does not open the sink again (`REQUEST_ATTEMPTS = 1`): **failed** (the expected result)

```text
FAIL  snapshot: the request was refused: 2026-12-25 03:52:55.399 ERROR cdc: the sink's position moved from 0/2CD5B40 to 0/2CD6258 before this sink was opened
```

The same command, the fixed code

```text
PASS  snapshot: 12 tables asked for again while the pipeline committed (the request opened the sink 2 time(s)); the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
PASS  kafka topics=15 partitions=39 records=206411 events=206331 schemas=28 position=0/2CD8AB8 uncommitted=1011 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=12 done=12 reads=102773 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=12 source_rows=102773 events=206331 rebuilt_rows=102773 missing=0 extra=0 different=0
ALL PASS: snapshot
```

`make kafka-sink ONLY="snapshot"` (`SNAP_PAUSE_MS=100`; the first and the last lines)

```text
PASS  snapshot: run 1 before the slot (639 transactions), run 2 during the snapshot (542 of 635 in the stream), run 3 after it (640); 21934 READ events of 20 tables in 3 partitions, up to 33 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
ALL PASS: snapshot
```

## Step 8: PostgreSQL 15–19 (2026-12-25)

`make versions VERSIONS="15 16 18 19" CHECKS="verifier-check snapshot"` (first run: **failed** on 16 and 19; both mistakes of the check)

```text
PASS  PostgreSQL 15 verifier-check (36 s): ALL PASS
PASS  PostgreSQL 15 snapshot (263 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 16 verifier-check (35 s): ALL PASS
FAIL  PostgreSQL 16 snapshot (92 s): FAIL  i7: the first start made the source write 6176 bytes of WAL
PASS  PostgreSQL 18 verifier-check (34 s): ALL PASS
PASS  PostgreSQL 18 snapshot (265 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 19 verifier-check (33 s): ALL PASS
FAIL  PostgreSQL 19 snapshot (6 s): FAIL  rows: the sink has a position before the first start
```

`PG_VERSION=16 make snapshot ONLY=i7`, repeated: before the fix 3 of 10 **failed**

```text
FAIL  i7: the first start made the source write 6176 bytes of WAL: Standby:RUNNING_XACTS x2
first record is after 0/21AE000, at 0/21AF7B0, skipping over 6064 bytes
```

After the fix all 10 passed

```text
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created: Standby:RUNNING_XACTS x2 ); 18600 rows read; no session left
```

`make versions VERSIONS="16 19" CHECKS="snapshot"` (after the fix)

```text
PASS  PostgreSQL 16 snapshot (259 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 19 snapshot (256 s): ALL PASS: rows never ddl wait load i7 crash again
```

`make versions` (all, 04:06–06:07)

```text
PASS  PostgreSQL 15 verifier-check (35 s): ALL PASS
PASS  PostgreSQL 15 verify (626 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 15 faults (534 s): ALL PASS: crash servers down net
PASS  PostgreSQL 15 snapshot (259 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 16 verifier-check (31 s): ALL PASS
PASS  PostgreSQL 16 verify (628 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 16 faults (527 s): ALL PASS: crash servers down net
PASS  PostgreSQL 16 snapshot (259 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 17 verifier-check (30 s): ALL PASS
PASS  PostgreSQL 17 verify (618 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 17 faults (483 s): ALL PASS: crash servers down net
PASS  PostgreSQL 17 snapshot (257 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 18 verifier-check (31 s): ALL PASS
PASS  PostgreSQL 18 verify (630 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 18 faults (546 s): ALL PASS: crash servers down net
PASS  PostgreSQL 18 snapshot (263 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 19 verifier-check (30 s): ALL PASS
PASS  PostgreSQL 19 verify (630 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 19 faults (524 s): ALL PASS: crash servers down net
PASS  PostgreSQL 19 snapshot (272 s): ALL PASS: rows never ddl wait load i7 crash again
```

The changes after the review, in a separate working tree: `make kafka-faults ONLY="snapshot"`, `make kafka-sink ONLY="contract new setup events crash snapshot"`

```text
PASS  snapshot: 12 tables asked for again while the pipeline committed (the request opened the sink 2 time(s)); the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
ALL PASS: snapshot
ALL PASS: contract new setup events crash snapshot
```

## After Step 8: `caught_up` did not wait for the tables (2026-12-25)

The job `snapshot` of CI run 51667543874 (`e9a2c9c`):

```text
FAIL  again: the record of snapshots (tables, done, positions) is: 7 2 1
```

`make snapshot` (after the fix)

```text
ALL PASS: rows never ddl wait load i7 crash again
```

`CDC_SNAPSHOT_TEST_PAUSE_MS=3000 make snapshot ONLY=again`: the fixed script

```text
ALL PASS: again
```

The same command with the script of before the fix: **failed** (the expected result)

```text
FAIL  again: the slots of the source are: row_lab_slot false,row_lab_slot_snapshot_36417_1 true
```

## After the PR of Phase 7: two CI runs of the same commit (`0455842`) (2026-12-25)

Run 51676351211 (pull_request): seven jobs passed. Run 51676295041 (push): `kafka-faults` and `snapshot` **failed**.

```text
FAIL  the verifier reports the Kafka sink (exit code 1): kafka topics=271 partitions=807 records=237748 events=236554 schemas=911 position=0/7FFEB30 uncommitted=643 duplicated=22 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=1 schema_twice=0 changed=0 unknown_topics=0
position_back: offset 344: 0/1FC5400 generation 8 after 0/1FC60A8 generation 7
duplicated: faults.public.load_r3_s1 [1] offset 5: 0/1FC6070#1 again
```

The broker's log (the same run)

```text
[2026-12-24 22:15:44,615] INFO [Transaction Marker Channel Manager 1]: Couldn't find leader endpoint for partitions Set(faults.public.load_r3_s1-1, faults.public.orders-0, faults.checkpoint-0) while trying to send transaction markers for pg-row-cdc.faults, these partitions are likely deleted already and hence can be skipped (kafka.coordinator.transaction.TransactionMarkerChannelManager)
```

The job `snapshot`

```text
NOTE  load: the source server could not decode the WAL of its slot (attempt 1): could not map filenumber "base/16384/16947" to relation OID; the part is run again
NOTE  load: the source server could not decode the WAL of its slot (attempt 2): could not map filenumber "base/16384/16946" to relation OID; the part is run again
NOTE  load: the source server could not decode the WAL of its slot (attempt 3): could not map filenumber "base/16384/16943" to relation OID; the part is run again
FAIL  load: the source server could not decode the WAL of its slot, 4 times
```

## CI

| Commit | Content | Run | Result |
|---|---|---|---|
| `b9b259f` | Merge of PR #8 (`main`) | 50727407705 | six jobs passed |
| `a87cf54` | Step 1 | 50757684259 | **failed**: `kafka-faults` (1 event is not in Kafka). `check`, `sim`, `verify`, `faults`, `kafka-sink` passed |
| `b404170` | Step 2 | 50771112619 | **failed**: `sim` (8 seeds did not finish within the time limit; the limit of the simulation was too short). `check`, `verify`, `faults`, `kafka-sink`, `kafka-faults` passed |
| `554a53f` | After Step 2 | 50936436462 | **failed**: `kafka-sink` (`load (3)`: 1 event is not in Kafka; the first record of a new topic). `check`, `sim`, `verify`, `faults`, `kafka-faults` passed |
| `4ce99b6` | Step 3 | 50974722487 | **failed**: `kafka-faults` (1 event is not in Kafka; the first record of a new topic; a broker dump was kept). `check`, `sim`, `verify`, `faults`, `kafka-sink` passed |
| `db6e406`, `6a11384` | After Step 3: the loss in Kafka fixed, README | 51023643523 | six jobs passed. `new` ran in CI for the first time: `rounds=20 refused=0 written=5220 read=5220 missing=0`, 2,870 refusals by the broker. The job `kafka-sink` took 18 min 14 s |
| `011e21c` | Step 4 | 51590233090 | six jobs passed |
| `8dcb89f` | Step 5 | 51599609621 | six jobs passed |
| `4c6a5d1` | Step 6 | 51613189494 | **failed**: `sim` (3 of 20,000 seeds: 1163813, 5 events from between the request and the snapshot are in the sink; 1175831 and 1179333, `made no progress`). `check`, `verify`, `faults`, `kafka-sink`, `kafka-faults` passed |
| `37ba1fe` | After Step 6: a request between the start check and the opening | 51620696700 | six jobs passed |
| `a476d04` | Step 7 | 51643404810 | **failed**: `kafka-sink` (`snapshot`: run 2 ended before the slot was made; a mistake of the check), `kafka-faults` (`snapshot`: a request made while the pipeline was committing was refused; a defect). `check`, `sim`, `verify`, `faults` passed |
| `685a148` | After Step 7: a request while the pipeline commits | 51649718384 | six jobs passed. `kafka-sink` 24 min, `kafka-faults` 27 min |
| `227b063` (branch `v0.7-step7-review`; `d4b72c5` on `v0.7-snapshot`) | After Step 7: the two things found in the review | 51652559743 | six jobs passed |
| `e9a2c9c` | Step 8 | 51667543874 | **failed**: `snapshot` (the first run of the new job; `again` read the record in the middle of a snapshot; a mistake of the check). The other six jobs passed |
| `11d8e86` | After Step 8: `caught_up` waits for the tables too | 51672403399 | seven jobs passed. The job `snapshot` took 6 min, `kafka-sink` 24 min, `kafka-faults` 27 min |
| `0455842` | One line of CI results | 51676351211(pull_request), 51676295041(push) | pull_request: seven jobs passed. push: **failed**: `kafka-faults` (after a kill the broker completed a transaction without its markers: 22 events twice, the position record went back), `snapshot` (`load`: the source server could not decode the WAL of the slot, four times in a row) |
| `e255a1c` | The record after the PR | 51681374822(push), 51681380574(pull_request) | push: seven jobs passed. pull_request: **failed**: `snapshot` (`load: the pipeline restarted`; a restart that is part of the design was judged a failure; a mistake of the check) |
| `832ab3c` | After Step 8: `load` allows the restart that is part of the design | 51685424465(push), 51685433314(pull_request) | seven jobs passed in both runs |
