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

## CI

| 커밋 | 내용 | 실행 | 결과 |
|---|---|---|---|
| `b9b259f` | PR #8의 병합(`main`) | 50727407705 | 여섯 작업 통과 |
