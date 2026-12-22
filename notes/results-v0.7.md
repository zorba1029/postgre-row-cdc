# v0.7(Phase 7) 실행 결과

각 Step의 dev-log 항목이 근거로 삼는 실행의 결과 줄(`PASS`, `FAIL`, `ALL PASS`, `RESULT`)을 명령과 함께 그대로 둔다. 실패한 실행도 둔다. 커밋별 CI 실행은 끝에 있다.

## Step 1: 선행 확인 (2026-12-21)

**`make snapshot-precheck`** (PostgreSQL 15–19. `FAIL types`는 세션 설정을 일부러 다르게 준 실행이며 실패해야 한다)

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

**`SNAPSHOTS=30 LOAD_SECS=75 sh experiments/snapshot-precheck/run.sh boundary`** (PostgreSQL 17. 커밋 위치가 `S`와 같은 경우를 더 보려고 스냅샷을 30번 만들었다)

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

**실패한 실행** (스크립트의 잘못. `dev-log-v0.7.md` Step 1의 "실수")

- 첫 실행: `psql -c`에 여러 문장을 주어 한 트랜잭션이 되었고 슬롯 생성과 VACUUM이 거부됐다. 경계와 Relation 검사가 0건으로 `PASS`를 냈다.
- 두 번째 실행: 경계 검사가 변경 하나를 빼거나 더해도 `match=True`였다(판정이 무디었다). 타입 검사는 다른 부분이 넣은 행 때문에 `5 rows by pgoutput, 6 by COPY`로 실패했다.
- PostgreSQL 15의 첫 실행: `FAIL  the snapshot cannot be imported after the connection that made it ended: got '0', expected '1'`. 15와 16은 오류 문구가 달랐다.

## Step 2: 모델, 엔진의 스냅샷 단계, 시뮬레이션 (2026-12-21)

**`make check`** (형식, clippy, 단위 시험, 의존 규칙. 시뮬레이션 200개 시드 포함): 통과. 시험 수: `cdc-core` 14, `cdc-engine` 9, `cdc-json` 13, `cdc-testkit` 19(lib)·9(`pipeline`)·6(`simulation`).

**`make sim`** (릴리스 빌드, 시드 1–5,000)

```text
simulation: seeds 1..5001 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 3.70s
```

**`cargo test -p cdc-testkit --test simulation -- --nocapture`** (시뮬레이션이 지나는 경우의 수)

```text
simulation: seeds 1..201 run, 0 failed
snapshots: 99 of 400 seeds; taken again in 74, read on in 62, lost in 30, process died in 67; a commit at the snapshot's position in 14, changes left out in 84, a table without a snapshot in 22; slot created in 184, without the answer in 22
```

**변이** (`SIM_SEEDS=1500 cargo test --release -p cdc-testkit --test simulation seeds`, 네 번째는 `SIM_SEEDS=3000`. 모두 실패해야 하며 실패했다. `Opened`로 바꾸기 전의 코드에서 실행했다)

| 변이 | 실패한 시드 | 위반 |
|---|---:|---|
| Sink Actor가 거르지 않는다 | 337 / 1,500 | `Unknown` |
| `<` 대신 `<=`로 거른다 | 64 / 1,500 | `Missing` |
| 일련번호를 실행마다 2³²부터 매긴다 | 298 / 1,500 | `Conflict`, `Snapshot` |
| Sink를 열기 전에 읽은 진행 상태로 일한다 | 60 / 3,000 | `Conflict`, `Snapshot` |

**`make verifier-check`**: `PASS` 43줄, 끝줄 `ALL PASS`.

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

**실패한 실행: `a87cf54`의 CI, `kafka-faults` 작업** (실행 50757684259. `make kafka-faults BIG_ROWS=100000`. 원인은 모른다. `dev-log-v0.7.md` Step 2)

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

## Step 2 뒤: `sim` 실패와 재현 (2026-12-22)

**실패한 실행: `b404170`의 CI, `sim` 작업** (실행 50771112619. `make sim SEEDS=20000 START=1040000`. 시드의 줄은 앞부분만 둔다)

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

**같은 8개 시드, 제한 시간별** (`SIM_PATIENCE_HOURS=<h> SIM_SEED=<seed> cargo test --release -p cdc-testkit --test simulation seeds -- --nocapture`)

| 시드 | 4시간 | 40시간 | 400시간 | 40·400시간의 기록 |
|---|---|---|---|---|
| 1043589 | 실패 | 통과 | 통과 | 실패한 커밋 11, 스냅샷 20 |
| 1050106 | 실패 | 통과 | 통과 | 27, 43 |
| 1053119 | 실패 | 통과 | 통과 | 29, 52 |
| 1053439 | 실패 | 통과 | 통과 | 29, 59 |
| 1056382 | 실패 | 통과 | 통과 | 17, 31 |
| 1058353 | 실패 | 통과 | 통과 | 32, 40 |
| 1058632 | 실패 | 통과 | 통과 | 16, 42 |
| 1059191 | 실패 | 통과 | 통과 | 21, 30 |

**제한을 96시간으로 한 뒤**

```text
make sim SEEDS=20000 START=1040000
simulation: seeds 1040000..1060000 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 14.44s
make sim SEEDS=100000 START=2000000
simulation: seeds 2000000..2100000 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 66.40s
```

`make check`: 통과.

**`make kafka-faults ONLY=down`을 7번** (이벤트 누락의 재현 시도. 7번 모두 `PASS` 7줄과 `ALL PASS: down`, 누락 없음)

## Step 3: PostgreSQL에서의 처음 시작 (2026-12-22)

**`make check`**: 통과. 시험 수: `cdc-core` 14, `cdc-engine` 9, `cdc-json` 13, `cdc-testkit` 19(lib)·10(`pipeline`)·6(`simulation`), `source-postgres` 30, `verifier` 29.

**`make sim`** (릴리스 빌드, 시드 1–5,000. 엔진이 목록을 다시 읽게 한 뒤)

```text
make sim
simulation: seeds 1..5001 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 3.68s
```

**`make snapshot`** (PostgreSQL 17, 다섯 부분)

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

**`make snapshot ONLY=load`을 8번, `snapshot.sh`를 마지막으로 고친 뒤 1번** (9번 모두 `ALL PASS: load`, `NOTE` 줄 없음. 첫 번째와 마지막의 결과 줄)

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

**PostgreSQL 18과 15**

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

**실패한 실행**

잠금을 스냅샷보다 먼저 잡던 코드(교착. 파이프라인의 로그: `starting the snapshot took longer than 300 s`):

```text
make snapshot ONLY="load i7"
FAIL  load: the snapshot was not finished
```

`verifier snapshot`의 `repeated`와 `snapshot.sh`의 `check`를 고치기 전(검사의 결함):

```text
make snapshot ONLY="load i7"
FAIL  load: run 3 committed 0 transactions, the stream has 643
```

원본 서버가 슬롯의 WAL을 디코딩하다 끝난 실행(`terminated by signal 7: Bus error`, 두 번):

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

**변이** (`PgSnapshot`이 정의를 비교하지 않게 한 코드. 실패해야 하며 실패했다)

```text
make snapshot ONLY=ddl
FAIL  ddl: the snapshot was taken again 0 times, expected once
```

**원본 서버의 디코딩 실패: 실험** (스크립트는 저장소에 없다. 부하 `producer load --seed 1 --sessions 4 --transactions 200 --big-rows 5000 --two-phase`의 실행 1 뒤, 실행 2(`--pause-ms 20`)가 도는 동안 슬롯 없이 `CDC_SNAPSHOT=never`로 `cdc`를 시작한다. 서버 설정 `logical_decoding_work_mem=64kB`, `max_prepared_transactions=20`, `deadlock_timeout=100ms`. 한 줄이 실행 하나다)

| 이미지 | 방식 | 실행 | 따라잡음 | 서버가 디코딩 실패 |
|---|---|---:|---:|---:|
| `postgres:17-alpine` (17.12, musl) | 차례로 | 53 | 51 | 2 (`Bus error`) |
| `postgres:17-alpine` | 네 묶음 동시에(부하의 인자 세 가지) | 30 | 30 | 0 |
| `postgres:17` (17.12, Debian) | 차례로 | 16 | 16 | 0 |
| `postgres:17` | 네 묶음 동시에 | 10 | 9 | 1 (`could not map filenumber`) |
| `postgres:16-alpine` | 차례로 | 4 | 4 | 0 |
| `postgres:18-alpine` | 차례로 | 4 | 4 | 0 |

실패한 실행의 줄과 서버의 로그:

```text
17-alpine never [--two-phase]: restarting; server processes ended by a signal: 4; terminated by signal 7: Bus error
LOG:  server process (PID 91) was terminated by signal 7: Bus error
DETAIL:  Failed process was running: START_REPLICATION SLOT row_lab_slot LOGICAL 0/21BCE08 (proto_version '1', publication_names 'row_lab_pub', messages 'true')
DETAIL:  Failed process was running: SELECT count(*), min(lsn), max(lsn) FROM pg_logical_slot_peek_changes('copy_td', NULL, NULL)
17 never [--two-phase]: timeout; server processes ended by a signal: 0;
ERROR:  could not map filenumber "base/16384/16943" to relation OID
STATEMENT:  START_REPLICATION SLOT row_lab_slot LOGICAL 0/22EB8B8 (proto_version '1', publication_names 'row_lab_pub', messages 'true')
```

**회귀**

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

**`554a53f`의 CI에서 실패한 `kafka-sink`** (실행 50936436462. 실패한 줄과 `verifier`의 줄)

```text
FAIL  load (3): the events differ from the reference
events from=0/1999588 upto=0/45976C8 reference_transactions=1430 reference_events=186860 sink_transactions=1430 sink_events=186859 missing=1 extra=0 different=13 misordered=0
kafka topics=18 partitions=50 records=186953 events=186859 schemas=71 position=0/45976C8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
```

파이프라인의 로그(토픽을 만든 시각과 그 트랜잭션):

```text
2026-12-22 00:44:56.229  INFO stream{run=1}: sink_kafka::sink: schema version table=public.load_r1_s1 relation=16450 version=1 first=0/1DC5D10
2026-12-22 00:44:56.256  INFO stream{run=1}: sink_kafka::sink: topic created topic=load3.public.load_r1_s1 partitions=3
2026-12-22 00:44:56.269  INFO stream{run=1}: sink_kafka::sink: stored commit=0/1DC5D10 xid=928 events=19 written=19
```

## CI

| 커밋 | 내용 | 실행 | 결과 |
|---|---|---|---|
| `b9b259f` | PR #8의 병합(`main`) | 50727407705 | 여섯 작업 통과 |
| `a87cf54` | Step 1 | 50757684259 | **실패**: `kafka-faults`(이벤트 1건이 Kafka에 없다). `check`, `sim`, `verify`, `faults`, `kafka-sink`는 통과 |
| `b404170` | Step 2 | 50771112619 | **실패**: `sim`(8개 시드가 제한 시간 안에 끝나지 않았다. 시뮬레이션의 제한이 짧았다). `check`, `verify`, `faults`, `kafka-sink`, `kafka-faults`는 통과 |
| `554a53f` | Step 2 뒤 | 50936436462 | **실패**: `kafka-sink`(`load (3)`: 이벤트 1건이 Kafka에 없다. 새 토픽의 첫 레코드). `check`, `sim`, `verify`, `faults`, `kafka-faults`는 통과 |
