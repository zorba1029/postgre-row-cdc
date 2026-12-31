# Results of the runs of v0.8 (Phase 8)

English | [한국어](results-v0.8-kr.md)

The result lines (`PASS`, `FAIL`, `ALL PASS`, `RESULT`) of the runs that the development log's entry of each step relies on, verbatim, with the command. Runs that failed are kept too. The CI runs of each commit are at the end. In this phase the steps were not committed one by one (`dev-log-v0.8.md`), so the runs were made on the working tree at the time when the code of the step was in it. All runs are of 2026-12-25.

## Step 1: prechecks

**`make ops-precheck`** (`PG_VERSION=N sh experiments/ops-precheck/run.sh`, PostgreSQL 15–19. "the rule of 3.5 as written" and "design" are the rules of the first draft of the spec; they have to come out wrong, which is the reason for dropping that draft. "xmin" is the rule that was implemented)

```text
server: 15.20
RESULT subxact rolled back savepoint: top=727 sub=[728] snapshot=727:729:[727]; the top-level xid is listed, xmax is past it
RESULT subxact first write in a savepoint: top=729 subs=[730, 731]; the top-level xid is the smaller one
RESULT subxact 70 subtransactions: plpgsql top=732 subs=733..802, savepoints top=803 subs=804..873, cached subxids/overflowed of the two backends: ? ?
RESULT subxact snapshot with four open transactions: snapshot=727:875:[727, 729, 732, 803] rows seen=1; xip is exactly the four top-level xids [727, 729, 732, 803], none of the 143 subxids below xmax
RESULT subxact decoded: test_decoding rows per xid [(727, 1), (729, 2), (732, 71), (803, 71), (874, 1)]; xid of pgoutput's Begin messages [727, 729, 732, 803, 874]; no subxid appears
PASS subxact: pg_current_snapshot() lists top-level xids only, also after the subxid cache overflowed; a subxid moves xmax but is never in xip; the slot reports every change under the top-level xid
RESULT sync prepared, newest xid: xid=877 >= xmax (snapshot 877:877:[]), the snapshot does not see the row; commit record 0/15548D8..0/1554910, L0=0/1554828 L1=0/1554828: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync prepared, a newer xid committed: xid=877 in xip (snapshot 877:879:[877]), the snapshot does not see the row; commit record 0/15548D8..0/1554910, L0=0/15548D8 L1=0/15548D8: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync after COMMIT PREPARED: xid=877 below xmax, not in xip (snapshot 879:879:[]), the snapshot sees the row; commit record 0/15548D8..0/1554910, L0=0/1554910 L1=0/1554910: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync commit waits, newest xid: xid=879 >= xmax (snapshot 879:879:[]), the snapshot does not see the row; commit record 0/1554990..0/15549C0, L0=0/15549C0 L1=0/15549C0: the commit is before L0 and before L1; rules: design=seen xmin=not seen
RESULT sync commit waits, a newer xid rolled back: xid=879 in xip (snapshot 879:881:[879]), the snapshot does not see the row; commit record 0/1554990..0/15549C0, L0=0/15549C0 L1=0/15549C0: the commit is before L0 and before L1; rules: design=not seen xmin=not seen
RESULT sync after the commit ended: xid=879 below xmax, not in xip (snapshot 881:881:[]), the snapshot sees the row; commit record 0/1554990..0/15549C0, L0=0/1554A68 L1=0/1554A68: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync the rule of 3.5 as written is wrong in 1 of 6 snapshots: commit waits, newest xid
PASS sync: a prepared transaction is not seen and is in xip once a newer xid ended; the commit of a prepared transaction is after L1 of the snapshots before it; the backend waited for the standby; a commit that is flushed before L0 is not seen while it waits; that transaction is >= xmax when it is the newest, in xip after a newer one ended; the rule by xmin is right in all six
RESULT async wal_writer_delay=200ms: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
RESULT async wal_writer_delay=10s: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
PASS async: only pg_current_wal_insert_lsn() is past every commit the snapshot saw; the write and the flush position are behind a commit that did not wait for its flush
RESULT boundary load: 12 clients + 4 with long transactions for 11 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 38462 number of failed transactions: 0 tps = 3417.408222; long: number of transactions actually processed: 53 number of failed transactions: 0 tps = 4.675129; the load ran until the last snapshot: True
RESULT boundary decoded: 33308 transactions, 33308 with changes; xids 1291..68020 (64 bits), snapshots 40 (before 2^32: 40, across it: 0, after it: 0); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT boundary snapshots: xip not empty in 40 of 40 (largest 16, xmax - xmin at most 9044); a transaction the snapshot did not see with its commit record before L1 (insert) in 31 snapshots (125 transactions)
RESULT boundary P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 31 of 31)
RESULT boundary P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 3 snapshots, and the tables then differed from the copy in 3 of them; it left out a seen one 0 times
RESULT boundary P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=10/16 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=10/16; whose commit record starts after L1: 16 0 16
RESULT boundary P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 9/48, xid >= xmax 3/3; whose commit record starts before L0: in xip 9/48, xid >= xmax 3/3
RESULT boundary rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 3/3, design (commit_lsn = its end) 3/3, xmin 0/0, naive 0/0
PASS boundary: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
server (wrap): 15.20, next xid 4294937296
RESULT wrap load: 12 clients + 4 with long transactions for 26 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 97728 number of failed transactions: 1 tps = 3719.286714; long: number of transactions actually processed: 123 number of failed transactions: 0 tps = 4.559396; the load ran until the last snapshot: True
RESULT wrap decoded: 84484 transactions, 84484 with changes; xids 4294937305..4295106544 (64 bits), snapshots 40 (before 2^32: 24, across it: 13, after it: 3); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT wrap snapshots: xip not empty in 40 of 40 (largest 16, xmax - xmin at most 21188); a transaction the snapshot did not see with its commit record before L1 (insert) in 24 snapshots (65 transactions)
RESULT wrap P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 24 of 24)
RESULT wrap P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 3 snapshots, and the tables then differed from the copy in 3 of them; it left out a seen one 0 times
RESULT wrap P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=12/17 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=13/19; whose commit record starts after L1: 16 0 19
RESULT wrap P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 5/6, xid >= xmax 3/3; whose commit record starts before L0: in xip 5/6, xid >= xmax 3/3
RESULT wrap rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 3/3, design (commit_lsn = its end) 3/3, xmin 0/0, naive 40/2760290
PASS wrap: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
ALL PASS: PostgreSQL 15: subxact sync async boundary wrap
```

```text
server: 16.16
RESULT subxact rolled back savepoint: top=733 sub=[734] snapshot=733:735:[733]; the top-level xid is listed, xmax is past it
RESULT subxact first write in a savepoint: top=735 subs=[736, 737]; the top-level xid is the smaller one
RESULT subxact 70 subtransactions: plpgsql top=738 subs=739..808, savepoints top=809 subs=810..879, cached subxids/overflowed of the two backends: 64/true 64/true
RESULT subxact snapshot with four open transactions: snapshot=733:881:[733, 735, 738, 809] rows seen=1; xip is exactly the four top-level xids [733, 735, 738, 809], none of the 143 subxids below xmax
RESULT subxact decoded: test_decoding rows per xid [(733, 1), (735, 2), (738, 71), (809, 71), (880, 1)]; xid of pgoutput's Begin messages [733, 735, 738, 809, 880]; no subxid appears
PASS subxact: pg_current_snapshot() lists top-level xids only, also after the subxid cache overflowed; a subxid moves xmax but is never in xip; the slot reports every change under the top-level xid
RESULT sync prepared, newest xid: xid=883 >= xmax (snapshot 883:883:[]), the snapshot does not see the row; commit record 0/153FDF8..0/153FE30, L0=0/153FD48 L1=0/153FD48: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync prepared, a newer xid committed: xid=883 in xip (snapshot 883:885:[883]), the snapshot does not see the row; commit record 0/153FDF8..0/153FE30, L0=0/153FDF8 L1=0/153FDF8: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync after COMMIT PREPARED: xid=883 below xmax, not in xip (snapshot 885:885:[]), the snapshot sees the row; commit record 0/153FDF8..0/153FE30, L0=0/153FE30 L1=0/153FE30: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync commit waits, newest xid: xid=885 >= xmax (snapshot 885:885:[]), the snapshot does not see the row; commit record 0/153FEB0..0/153FEE0, L0=0/153FEE0 L1=0/153FEE0: the commit is before L0 and before L1; rules: design=seen xmin=not seen
RESULT sync commit waits, a newer xid rolled back: xid=885 in xip (snapshot 885:887:[885]), the snapshot does not see the row; commit record 0/153FEB0..0/153FEE0, L0=0/153FEE0 L1=0/153FEE0: the commit is before L0 and before L1; rules: design=not seen xmin=not seen
RESULT sync after the commit ended: xid=885 below xmax, not in xip (snapshot 887:887:[]), the snapshot sees the row; commit record 0/153FEB0..0/153FEE0, L0=0/153FF88 L1=0/153FF88: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync the rule of 3.5 as written is wrong in 1 of 6 snapshots: commit waits, newest xid
PASS sync: a prepared transaction is not seen and is in xip once a newer xid ended; the commit of a prepared transaction is after L1 of the snapshots before it; the backend waited for the standby; a commit that is flushed before L0 is not seen while it waits; that transaction is >= xmax when it is the newest, in xip after a newer one ended; the rule by xmin is right in all six
RESULT async wal_writer_delay=200ms: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
RESULT async wal_writer_delay=10s: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
PASS async: only pg_current_wal_insert_lsn() is past every commit the snapshot saw; the write and the flush position are behind a commit that did not wait for its flush
RESULT boundary load: 12 clients + 4 with long transactions for 11 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 32163 number of failed transactions: 0 tps = 2732.119749; long: number of transactions actually processed: 47 number of failed transactions: 0 tps = 3.894428; the load ran until the last snapshot: True
RESULT boundary decoded: 27892 transactions, 27892 with changes; xids 1297..56889 (64 bits), snapshots 40 (before 2^32: 40, across it: 0, after it: 0); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT boundary snapshots: xip not empty in 40 of 40 (largest 16, xmax - xmin at most 6987); a transaction the snapshot did not see with its commit record before L1 (insert) in 24 snapshots (72 transactions)
RESULT boundary P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 24 of 24)
RESULT boundary P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 4 snapshots, and the tables then differed from the copy in 4 of them; it left out a seen one 0 times
RESULT boundary P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=7/15 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=7/15; whose commit record starts after L1: 15 0 15
RESULT boundary P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 6/8, xid >= xmax 4/4; whose commit record starts before L0: in xip 6/8, xid >= xmax 4/4
RESULT boundary rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 4/4, design (commit_lsn = its end) 2/2, xmin 0/0, naive 0/0
PASS boundary: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
server (wrap): 16.16, next xid 4294937296
RESULT wrap load: 12 clients + 4 with long transactions for 26 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 89780 number of failed transactions: 0 tps = 3300.748157; long: number of transactions actually processed: 122 number of failed transactions: 0 tps = 4.477423; the load ran until the last snapshot: True
RESULT wrap decoded: 77699 transactions, 77699 with changes; xids 4294937305..4295092659 (64 bits), snapshots 40 (before 2^32: 27, across it: 8, after it: 5); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT wrap snapshots: xip not empty in 40 of 40 (largest 16, xmax - xmin at most 15547); a transaction the snapshot did not see with its commit record before L1 (insert) in 29 snapshots (138 transactions)
RESULT wrap P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 29 of 29)
RESULT wrap P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 4 snapshots, and the tables then differed from the copy in 4 of them; it left out a seen one 0 times
RESULT wrap P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=6/9 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=7/11; whose commit record starts after L1: 9 0 11
RESULT wrap P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 9/44, xid >= xmax 4/12; whose commit record starts before L0: in xip 9/44, xid >= xmax 4/12
RESULT wrap rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 4/12, design (commit_lsn = its end) 4/10, xmin 0/0, naive 40/2471820
PASS wrap: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
ALL PASS: PostgreSQL 16: subxact sync async boundary wrap
```

```text
server: 17.12
RESULT subxact rolled back savepoint: top=741 sub=[742] snapshot=741:743:[741]; the top-level xid is listed, xmax is past it
RESULT subxact first write in a savepoint: top=743 subs=[744, 745]; the top-level xid is the smaller one
RESULT subxact 70 subtransactions: plpgsql top=746 subs=747..816, savepoints top=817 subs=818..887, cached subxids/overflowed of the two backends: 64/true 64/true
RESULT subxact snapshot with four open transactions: snapshot=741:889:[741, 743, 746, 817] rows seen=1; xip is exactly the four top-level xids [741, 743, 746, 817], none of the 143 subxids below xmax
RESULT subxact decoded: test_decoding rows per xid [(741, 1), (743, 2), (746, 71), (817, 71), (888, 1)]; xid of pgoutput's Begin messages [741, 743, 746, 817, 888]; no subxid appears
PASS subxact: pg_current_snapshot() lists top-level xids only, also after the subxid cache overflowed; a subxid moves xmax but is never in xip; the slot reports every change under the top-level xid
RESULT sync prepared, newest xid: xid=891 >= xmax (snapshot 891:891:[]), the snapshot does not see the row; commit record 0/15458D0..0/1545908, L0=0/1545820 L1=0/1545820: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync prepared, a newer xid committed: xid=891 in xip (snapshot 891:893:[891]), the snapshot does not see the row; commit record 0/15458D0..0/1545908, L0=0/15458D0 L1=0/15458D0: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync after COMMIT PREPARED: xid=891 below xmax, not in xip (snapshot 893:893:[]), the snapshot sees the row; commit record 0/15458D0..0/1545908, L0=0/1545908 L1=0/1545908: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync commit waits, newest xid: xid=893 >= xmax (snapshot 893:893:[]), the snapshot does not see the row; commit record 0/1545988..0/15459B8, L0=0/15459B8 L1=0/15459B8: the commit is before L0 and before L1; rules: design=seen xmin=not seen
RESULT sync commit waits, a newer xid rolled back: xid=893 in xip (snapshot 893:895:[893]), the snapshot does not see the row; commit record 0/1545988..0/15459B8, L0=0/15459B8 L1=0/15459B8: the commit is before L0 and before L1; rules: design=not seen xmin=not seen
RESULT sync after the commit ended: xid=893 below xmax, not in xip (snapshot 895:895:[]), the snapshot sees the row; commit record 0/1545988..0/15459B8, L0=0/1545A60 L1=0/1545A60: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync the rule of 3.5 as written is wrong in 1 of 6 snapshots: commit waits, newest xid
PASS sync: a prepared transaction is not seen and is in xip once a newer xid ended; the commit of a prepared transaction is after L1 of the snapshots before it; the backend waited for the standby; a commit that is flushed before L0 is not seen while it waits; that transaction is >= xmax when it is the newest, in xip after a newer one ended; the rule by xmin is right in all six
RESULT async wal_writer_delay=200ms: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
RESULT async wal_writer_delay=10s: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
PASS async: only pg_current_wal_insert_lsn() is past every commit the snapshot saw; the write and the flush position are behind a commit that did not wait for its flush
RESULT boundary load: 12 clients + 4 with long transactions for 11 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 32067 number of failed transactions: 0 tps = 2776.184807; long: number of transactions actually processed: 56 number of failed transactions: 0 tps = 4.809830; the load ran until the last snapshot: True
RESULT boundary decoded: 27603 transactions, 27603 with changes; xids 1305..56869 (64 bits), snapshots 40 (before 2^32: 40, across it: 0, after it: 0); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT boundary snapshots: xip not empty in 40 of 40 (largest 16, xmax - xmin at most 7600); a transaction the snapshot did not see with its commit record before L1 (insert) in 30 snapshots (155 transactions)
RESULT boundary P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 30 of 30)
RESULT boundary P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 4 snapshots, and the tables then differed from the copy in 4 of them; it left out a seen one 0 times
RESULT boundary P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=12/25 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=12/25; whose commit record starts after L1: 25 0 25
RESULT boundary P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 7/34, xid >= xmax 4/4; whose commit record starts before L0: in xip 7/34, xid >= xmax 4/4
RESULT boundary rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 4/4, design (commit_lsn = its end) 1/1, xmin 0/0, naive 0/0
PASS boundary: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
server (wrap): 17.12, next xid 4294937296
RESULT wrap load: 12 clients + 4 with long transactions for 26 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 66144 number of failed transactions: 2 tps = 2510.363733; long: number of transactions actually processed: 119 number of failed transactions: 0 tps = 4.495548; the load ran until the last snapshot: True
RESULT wrap decoded: 57105 transactions, 57105 with changes; xids 4294937305..4295051475 (64 bits), snapshots 40 (before 2^32: 32, across it: 8, after it: 0); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT wrap snapshots: xip not empty in 40 of 40 (largest 15, xmax - xmin at most 8333); a transaction the snapshot did not see with its commit record before L1 (insert) in 30 snapshots (105 transactions)
RESULT wrap P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 30 of 30)
RESULT wrap P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 7 snapshots, and the tables then differed from the copy in 7 of them; it left out a seen one 0 times
RESULT wrap P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=7/9 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=7/9; whose commit record starts after L1: 9 0 9
RESULT wrap P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 10/34, xid >= xmax 7/11; whose commit record starts before L0: in xip 10/34, xid >= xmax 7/11
RESULT wrap rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 7/11, design (commit_lsn = its end) 4/5, xmin 0/0, naive 40/1675097
PASS wrap: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
ALL PASS: PostgreSQL 17: subxact sync async boundary wrap
```

```text
server: 18.7
RESULT subxact rolled back savepoint: top=755 sub=[756] snapshot=755:757:[755]; the top-level xid is listed, xmax is past it
RESULT subxact first write in a savepoint: top=757 subs=[758, 759]; the top-level xid is the smaller one
RESULT subxact 70 subtransactions: plpgsql top=760 subs=761..830, savepoints top=831 subs=832..901, cached subxids/overflowed of the two backends: 64/true 64/true
RESULT subxact snapshot with four open transactions: snapshot=755:903:[755, 757, 760, 831] rows seen=1; xip is exactly the four top-level xids [755, 757, 760, 831], none of the 143 subxids below xmax
RESULT subxact decoded: test_decoding rows per xid [(755, 1), (757, 2), (760, 71), (831, 71), (902, 1)]; xid of pgoutput's Begin messages [755, 757, 760, 831, 902]; no subxid appears
PASS subxact: pg_current_snapshot() lists top-level xids only, also after the subxid cache overflowed; a subxid moves xmax but is never in xip; the slot reports every change under the top-level xid
RESULT sync prepared, newest xid: xid=905 >= xmax (snapshot 905:905:[]), the snapshot does not see the row; commit record 0/17BF240..0/17BF278, L0=0/17BF190 L1=0/17BF190: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync prepared, a newer xid committed: xid=905 in xip (snapshot 905:907:[905]), the snapshot does not see the row; commit record 0/17BF240..0/17BF278, L0=0/17BF240 L1=0/17BF240: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync after COMMIT PREPARED: xid=905 below xmax, not in xip (snapshot 907:907:[]), the snapshot sees the row; commit record 0/17BF240..0/17BF278, L0=0/17BF278 L1=0/17BF278: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync commit waits, newest xid: xid=907 >= xmax (snapshot 907:907:[]), the snapshot does not see the row; commit record 0/17BF2F8..0/17BF328, L0=0/17BF328 L1=0/17BF328: the commit is before L0 and before L1; rules: design=seen xmin=not seen
RESULT sync commit waits, a newer xid rolled back: xid=907 in xip (snapshot 907:909:[907]), the snapshot does not see the row; commit record 0/17BF2F8..0/17BF328, L0=0/17BF328 L1=0/17BF328: the commit is before L0 and before L1; rules: design=not seen xmin=not seen
RESULT sync after the commit ended: xid=907 below xmax, not in xip (snapshot 909:909:[]), the snapshot sees the row; commit record 0/17BF2F8..0/17BF328, L0=0/17BF3D0 L1=0/17BF3D0: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync the rule of 3.5 as written is wrong in 1 of 6 snapshots: commit waits, newest xid
PASS sync: a prepared transaction is not seen and is in xip once a newer xid ended; the commit of a prepared transaction is after L1 of the snapshots before it; the backend waited for the standby; a commit that is flushed before L0 is not seen while it waits; that transaction is >= xmax when it is the newest, in xip after a newer one ended; the rule by xmin is right in all six
RESULT async wal_writer_delay=200ms: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
RESULT async wal_writer_delay=10s: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
PASS async: only pg_current_wal_insert_lsn() is past every commit the snapshot saw; the write and the flush position are behind a commit that did not wait for its flush
RESULT boundary load: 12 clients + 4 with long transactions for 11 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 34278 number of failed transactions: 0 tps = 2984.121943; long: number of transactions actually processed: 52 number of failed transactions: 0 tps = 4.241285; the load ran until the last snapshot: True
RESULT boundary decoded: 29587 transactions, 29587 with changes; xids 1320..60749 (64 bits), snapshots 40 (before 2^32: 40, across it: 0, after it: 0); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT boundary snapshots: xip not empty in 40 of 40 (largest 13, xmax - xmin at most 9945); a transaction the snapshot did not see with its commit record before L1 (insert) in 30 snapshots (131 transactions)
RESULT boundary P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 30 of 30)
RESULT boundary P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 7 snapshots, and the tables then differed from the copy in 7 of them; it left out a seen one 0 times
RESULT boundary P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=11/18 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=11/18; whose commit record starts after L1: 18 0 18
RESULT boundary P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 10/46, xid >= xmax 7/10; whose commit record starts before L0: in xip 10/46, xid >= xmax 7/10
RESULT boundary rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 7/10, design (commit_lsn = its end) 7/10, xmin 0/0, naive 0/0
PASS boundary: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
server (wrap): 18.7, next xid 4294937296
RESULT wrap load: 12 clients + 4 with long transactions for 26 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 89164 number of failed transactions: 3 tps = 3352.065864; long: number of transactions actually processed: 122 number of failed transactions: 0 tps = 4.586818; the load ran until the last snapshot: True
RESULT wrap decoded: 77122 transactions, 77122 with changes; xids 4294937305..4295091587 (64 bits), snapshots 40 (before 2^32: 30, across it: 10, after it: 0); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT wrap snapshots: xip not empty in 40 of 40 (largest 16, xmax - xmin at most 7581); a transaction the snapshot did not see with its commit record before L1 (insert) in 29 snapshots (154 transactions)
RESULT wrap P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 29 of 29)
RESULT wrap P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 9 snapshots, and the tables then differed from the copy in 9 of them; it left out a seen one 0 times
RESULT wrap P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=5/7 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=5/7; whose commit record starts after L1: 7 0 7
RESULT wrap P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 10/53, xid >= xmax 9/24; whose commit record starts before L0: in xip 10/53, xid >= xmax 9/24
RESULT wrap rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 9/24, design (commit_lsn = its end) 9/22, xmin 0/0, naive 40/2474685
PASS wrap: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
ALL PASS: PostgreSQL 18: subxact sync async boundary wrap
```

```text
server: 19.0
RESULT subxact rolled back savepoint: top=665 sub=[666] snapshot=665:667:[665]; the top-level xid is listed, xmax is past it
RESULT subxact first write in a savepoint: top=667 subs=[668, 669]; the top-level xid is the smaller one
RESULT subxact 70 subtransactions: plpgsql top=670 subs=671..740, savepoints top=741 subs=742..811, cached subxids/overflowed of the two backends: 64/true 64/true
RESULT subxact snapshot with four open transactions: snapshot=665:813:[665, 667, 670, 741] rows seen=1; xip is exactly the four top-level xids [665, 667, 670, 741], none of the 143 subxids below xmax
RESULT subxact decoded: test_decoding rows per xid [(665, 1), (667, 2), (670, 71), (741, 71), (812, 1)]; xid of pgoutput's Begin messages [665, 667, 670, 741, 812]; no subxid appears
PASS subxact: pg_current_snapshot() lists top-level xids only, also after the subxid cache overflowed; a subxid moves xmax but is never in xip; the slot reports every change under the top-level xid
RESULT sync prepared, newest xid: xid=815 >= xmax (snapshot 815:815:[]), the snapshot does not see the row; commit record 0/17A4438..0/17A4470, L0=0/17A4388 L1=0/17A4388: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync prepared, a newer xid committed: xid=815 in xip (snapshot 815:817:[815]), the snapshot does not see the row; commit record 0/17A4438..0/17A4470, L0=0/17A4438 L1=0/17A4438: the commit is after L0 and after L1; rules: design=not seen xmin=not seen
RESULT sync after COMMIT PREPARED: xid=815 below xmax, not in xip (snapshot 817:817:[]), the snapshot sees the row; commit record 0/17A4438..0/17A4470, L0=0/17A4470 L1=0/17A4470: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync commit waits, newest xid: xid=817 >= xmax (snapshot 817:817:[]), the snapshot does not see the row; commit record 0/17A44F0..0/17A4520, L0=0/17A4520 L1=0/17A4520: the commit is before L0 and before L1; rules: design=seen xmin=not seen
RESULT sync commit waits, a newer xid rolled back: xid=817 in xip (snapshot 817:819:[817]), the snapshot does not see the row; commit record 0/17A44F0..0/17A4520, L0=0/17A4520 L1=0/17A4520: the commit is before L0 and before L1; rules: design=not seen xmin=not seen
RESULT sync after the commit ended: xid=817 below xmax, not in xip (snapshot 819:819:[]), the snapshot sees the row; commit record 0/17A44F0..0/17A4520, L0=0/17A45C8 L1=0/17A45C8: the commit is before L0 and before L1; rules: design=seen xmin=seen
RESULT sync the rule of 3.5 as written is wrong in 1 of 6 snapshots: commit waits, newest xid
PASS sync: a prepared transaction is not seen and is in xip once a newer xid ended; the commit of a prepared transaction is after L1 of the snapshots before it; the backend waited for the standby; a commit that is flushed before L0 is not seen while it waits; that transaction is >= xmax when it is the newest, in xip after a newer one ended; the rule by xmin is right in all six
RESULT async wal_writer_delay=200ms: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
RESULT async wal_writer_delay=10s: 200 commits with synchronous_commit=off, each followed by a snapshot that saw it (not seen: 0); L1 was before the end of the commit record: pg_current_wal_lsn()=200 pg_current_wal_insert_lsn()=0 pg_current_wal_flush_lsn()=200
PASS async: only pg_current_wal_insert_lsn() is past every commit the snapshot saw; the write and the flush position are behind a commit that did not wait for its flush
RESULT boundary load: 12 clients + 4 with long transactions for 11 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 39331 number of failed transactions: 0 tps = 3303.667440; long: number of transactions actually processed: 49 number of failed transactions: 0 tps = 4.077019; the load ran until the last snapshot: True
RESULT boundary decoded: 33869 transactions, 33869 with changes; xids 1229..69668 (64 bits), snapshots 40 (before 2^32: 40, across it: 0, after it: 0); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT boundary snapshots: xip not empty in 40 of 40 (largest 15, xmax - xmin at most 8898); a transaction the snapshot did not see with its commit record before L1 (insert) in 27 snapshots (85 transactions)
RESULT boundary P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 27 of 27)
RESULT boundary P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 6 snapshots, and the tables then differed from the copy in 6 of them; it left out a seen one 0 times
RESULT boundary P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=8/10 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=8/10; whose commit record starts after L1: 10 0 10
RESULT boundary P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 8/20, xid >= xmax 6/6; whose commit record starts before L0: in xip 8/20, xid >= xmax 6/6
RESULT boundary rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 6/6, design (commit_lsn = its end) 6/6, xmin 0/0, naive 0/0
PASS boundary: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
server (wrap): 19.0, next xid 4294937296
RESULT wrap load: 12 clients + 4 with long transactions for 26 s, commits held for 300 ms every second; pgbench: number of transactions actually processed: 90716 number of failed transactions: 0 tps = 3410.368504; long: number of transactions actually processed: 131 number of failed transactions: 0 tps = 4.925505; the load ran until the last snapshot: True
RESULT wrap decoded: 78435 transactions, 78435 with changes; xids 4294937305..4295094356 (64 bits), snapshots 40 (before 2^32: 36, across it: 4, after it: 0); pgoutput's Begin xid differs from the slot's in 0, a transaction with changes without a Begin: 0; all of them applied give the final table: True
RESULT wrap snapshots: xip not empty in 40 of 40 (largest 15, xmax - xmin at most 12421); a transaction the snapshot did not see with its commit record before L1 (insert) in 32 snapshots (136 transactions)
RESULT wrap P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to the copy in 40 of 40; the last seen one left out: found in 40 of 40; the first unseen one added: found in 40 of 40 (of these, added ones committed before L1: found in 32 of 32)
RESULT wrap P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the commit record): it picked a transaction the snapshot did not see in 6 snapshots, and the tables then differed from the copy in 6 of them; it left out a seen one 0 times
RESULT wrap P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: pg_current_wal_lsn()=6/8 pg_current_wal_insert_lsn()=0/0 pg_current_wal_flush_lsn()=6/8; whose commit record starts after L1: 8 0 8
RESULT wrap P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() [snapshots/transactions]: in xip 9/53, xid >= xmax 6/12; whose commit record starts before L0: in xip 9/53, xid >= xmax 6/12
RESULT wrap rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: design (commit_lsn = start of the commit record) 6/12, design (commit_lsn = its end) 4/8, xmin 0/0, naive 40/2535533
PASS wrap: the set (xmin, xmax, xip) is an exact boundary in 40 snapshots; the rule by xmin picks it from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw
ALL PASS: PostgreSQL 19: subxact sync async boundary wrap
```

## Steps 2–4 and 6: settings, names, metrics, status, idle check, TLS

The parts of **`make ops`**. What failed in the first runs (mistakes of the checks, and defects; see "Mistakes" of each step in `dev-log-v0.8.md`):

```text
FAIL  status: --json is not the same report
FAIL  status: the owner of the sink is not shown
FAIL  idle: without the check the quiet pipeline ended: 2026-12-25 14:04:13.379 ERROR cdc: sink stopped: superseded: another pipeline opened this sink after this one (generation 2), or the sink was initialised again. Only one pipeline may write to a sink
FAIL  metrics: 2 lines of statistics in the log
FAIL  tls: the first start did not finish its snapshot
FAIL  tls: plain: failed for another reason: 2026-12-25 14:22:39.937  INFO cdc::admin: status and metrics over HTTP: /metrics, /status, /health address=127.0.0.1:55533
FAIL  ktls: other: failed for another reason: 2026-12-25 14:29:57.821  INFO cdc: the source has no slot: the sink starts without a position slot=ops_slot
```

- `status: --json`: the `kind` of the item was overwritten by the kind of the sink (a defect; the sink's is now `type`). `the owner`: the check expected generation 1 (a mistake of the check).
- `idle`: the check did not take into account that an idle advance makes a commit (a mistake of the check).
- `metrics`: it counted before the third line of statistics (a mistake of the check).
- `tls: the first start`: `target()` in `apps/cdc` parsed the URL with the driver directly (a defect). `tls: plain`: the text the check expected matched another line of the log (a mistake of the check; the certificate directory and the log had the same name).
- `ktls: other`: with a wrong certificate authority `cdc setup sink` showed only a timeout (a defect; the initialisation now asks as a consumer first).

**`make ops`** (before TLS, six parts)

```text
PASS  config: a setting comes from the environment, then the file, then the default; --config before CDC_CONFIG; a password is not printed; 8 wrong settings are refused before anything is opened
PASS  names: slot ops_slot and publication ops_pub from a settings file: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (7871 events of the stream, 16427 READ)
PASS  names: state tables=28 source_rows=29507 events=30791 rebuilt_rows=29507 missing=0 extra=0 different=0
PASS  names: snapshot tables=20 done=20 reads=16427 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  names: journal transactions=1115 committed=970 rolled_back=145 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=685
PASS  names: journal transactions=550 committed=484 rolled_back=66 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  names: events from=0/21B6C58 upto=0/24F7680 reference_transactions=484 reference_events=6453 sink_transactions=484 sink_events=6453 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  names: schemas tables=28 versions=57 events=30791 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  names: with another slot's name, --once, setup sink, status and snapshot are refused, the sink is unchanged and no slot is created
PASS  metrics: /metrics, /status, /health answer; with the sink stopped the pipeline was 198584 bytes and 6.100 s behind, then 0; 1200 rows received and committed in 3 transactions; 3 lines of statistics; 67 lines of a JSON log read
PASS  status: exit code 1 with its reason before the sink is set up, before the first start, with a table that cannot be read, stopped and behind, with a snapshot that waits, with the slot gone; 0 while running, also after DDL (versions_since_snapshot=1); 2 without the source; --json
PASS  idle: with idle advances an hour apart and no check, a pipeline ran on for 15 s after tables were asked for; with a check every 3 s it ended as superseded after 3 s, and the next one read the tables
PASS  idle: state tables=4 source_rows=350 events=712 rebuilt_rows=350 missing=0 extra=0 different=0
PASS  kafka: slot ops_slot and publication ops_pub into topics of 3 partitions: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (11890 events of the stream, 12561 READ)
PASS  kafka: kafka topics=31 partitions=87 records=31112 events=30964 schemas=60 position=0/258DFB0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  kafka: state tables=28 source_rows=29519 events=30964 rebuilt_rows=29519 missing=0 extra=0 different=0
PASS  kafka: snapshot tables=20 done=20 reads=12561 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  kafka: journal transactions=1115 committed=970 rolled_back=145 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=601
PASS  kafka: journal transactions=550 committed=485 rolled_back=65 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  kafka: events from=0/2246000 upto=0/258DFB0 reference_transactions=485 reference_events=6473 sink_transactions=485 sink_events=6473 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  kafka: schemas tables=28 versions=60 events=30964 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  kafka: `cdc status` reads a Kafka sink; with another slot's name, --once, setup sink, status and snapshot are refused and the sink is unchanged
ALL PASS: config names metrics status idle kafka
```

**`make sim SEEDS=20000`** (after the changes of the engine in Steps 3 and 4)

```text
seeds 1..20001 run, 0 failed
```

## Step 5: comparison while the source is written to

**`make ops ONLY=online`** (first run)

```text
PASS  online: 63 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 63 cut where transactions were running or events followed; none differs
PASS  online: the last one: boundary xmin=3810 xmax=3813 running=1 position=0/27B80B8 events_after=0 state tables=20 source_rows=45651 events=47405 rebuilt_rows=45651 missing=0 extra=0 different=0
PASS  online: afterwards, with the writes stopped: state tables=20 source_rows=45666 events=47421 rebuilt_rows=45666 missing=0 extra=0 different=0
PASS  online: Kafka: 3 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 3 cut where transactions were running or events followed; none differs
PASS  online: Kafka: the last one: kafka topics=23 partitions=63 records=36857 events=36759 schemas=51 position=0/2525970 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0 later=39 waited_ms=537
PASS  online: Kafka: the last one: boundary xmin=2891 xmax=2900 running=1 position=0/23B8700 events_after=6844 state tables=20 source_rows=28785 events=29915 rebuilt_rows=28785 missing=0 extra=0 different=0
PASS  online: Kafka: afterwards, with the writes stopped: state tables=20 source_rows=45661 events=47400 rebuilt_rows=45661 missing=0 extra=0 different=0
ALL PASS: online
```

**`make verifier-check`**. The first two runs failed because of mistakes of the check ("Mistakes" of Step 5 in `dev-log-v0.8.md`):

```text
FAIL  removed event of an older transaction: exit code 0, expected 1
FAIL  a transaction that commits after the snapshot: the boundary is: boundary xmin=746 xmax=748 running=1 position=0/199AA38 events_after=0
```

The third run:

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB810 upto=0/1AC8FC0 reference_transactions=201 reference_events=2378 sink_transactions=201 sink_events=2378 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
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
PASS  undamaged state of the load: state tables=10 source_rows=2077 events=2457 rebuilt_rows=2077 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2457 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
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
PASS  undamaged, with a transaction running at the boundary: boundary xmin=746 xmax=748 running=1 position=0/199AA38 events_after=0 state tables=4 source_rows=22 events=30 rebuilt_rows=22 missing=0 extra=0 different=0
PASS  online: a removed INSERT of a transaction that began after the one that is running is reported as missing
PASS  online: a removed INSERT of a transaction that ended before the one that is running is reported as missing
PASS  online: a removed READ is reported as missing
PASS  online: a changed value is reported as different
PASS  online: an added event of a transaction the snapshot saw is reported as extra
PASS  online: the event of a transaction that committed after the snapshot is left out: boundary xmin=746 xmax=749 running=1 position=0/199AB08 events_after=1
PASS  online: once the transaction is seen, its removed INSERT is reported as missing
PASS  online: a table that is asked for again, and a sink that does not come, end with code 2, not with a verdict
ALL PASS
```

## Step 7: the investigation (`experiments/failover`)

This is the output of the last run with the binaries of before the timeline fix (`target/failover-bin` as it was when the report was written). The lines quoted by the report (`failover-report.md`) are the lines here.

**`PG_VERSION=17 sh experiments/failover/run.sh` (all)**

```text
RESULT pg=17.12 part=slot how=sql_before_setup command="cdc setup" exit=0 said=" WARN cdc: the slot exists; left unchanged slot=row_lab_slot"
RESULT pg=17.12 part=slot how=sql_before_setup primary: confirmed_flush_lsn=0/1945BD0 restart_lsn=0/1945B98 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=sql_before_setup standby, base backup taken after the slot was made: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=17.12 part=slot standby log: [24] LOG:  could not synchronize replication slot "row_lab_slot" [24] DETAIL:  Synchronization could lead to data loss, because the remote slot needs WAL at LSN 0/1945B98 and catalog xmin 741, but the standby has LSN 0/2000028 and catalog xmin 745. 
RESULT pg=17.12 part=slot how=sql_before_setup standby, after the pipeline moved the slot (7.25 s after its start): confirmed_flush_lsn=0/35D1D48 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=first_start_of_cdc primary: confirmed_flush_lsn=0/1999C48 restart_lsn=0/1999C48 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=alter_while_pipeline_runs exit=143 after_s=8.12 (given up after 8 s) said="" primary: confirmed_flush_lsn=0/1999C80 restart_lsn=0/1999C48 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=alter_while_pipeline_stopped said="" primary: confirmed_flush_lsn=0/1999C80 restart_lsn=0/1999C48 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=sql_function_to_alter said="ERROR:  function pg_alter_replication_slot(unknown, boolean) does not exist"
RESULT pg=17.12 part=slot how=plain_setup primary: confirmed_flush_lsn=0/1999C10 restart_lsn=0/1999BD8 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=plain_setup_then_alter standby before promotion: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=plain_setup_then_alter promoted: absent
RESULT pg=17.12 part=slot step=no_slot command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
PASS  slot: a slot made by SQL with failover => true is taken by cdc setup; a slot cdc made is altered by replication command while no pipeline runs; a copy that is not sync-ready is gone after promotion
RESULT pg=17.12 part=clean synchronized_standby_slots=failover_b
RESULT pg=17.12 part=clean before: primary confirmed_flush_lsn=0/36839D8 restart_lsn=0/36839D8 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=clean before: standby confirmed_flush_lsn=0/36839D8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=clean promoted: system=7723127059143012385 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=clean promoted: slot confirmed_flush_lsn=0/36839D8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=clean promoted: timeline_2_begins_at=0/3683A88 sink_position=0/3683A10 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=17.12 part=clean step=at_once status: source id=7723127059143012385/row_lab timeline=1 wal_end=0/3683AC0 version=17.12
RESULT pg=17.12 part=clean step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/36839D8 retained_bytes=23607960
RESULT pg=17.12 part=clean step=at_once status: sink type=postgres initialised=true source=7723127059143012385/row_lab timeline=1 position=0/3683A10 owner=18f46bc6ad952198-96586 generation=1
RESULT pg=17.12 part=clean step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=clean step=at_once command="cdc status" exit=1
RESULT pg=17.12 part=clean after CHECKPOINT: system=7723127059143012385 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=clean step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3683A10 does not name a position of the new timeline"
RESULT pg=17.12 part=clean step=refused status: source id=7723127059143012385/row_lab timeline=2 wal_end=0/3687260 version=17.12
RESULT pg=17.12 part=clean step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/36839D8 retained_bytes=23622200
RESULT pg=17.12 part=clean step=refused status: sink type=postgres initialised=true source=7723127059143012385/row_lab timeline=1 position=0/3683A10 owner=18f46bc6ad952198-96586 generation=1
RESULT pg=17.12 part=clean step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=clean step=refused status: attention the sink belongs to another source or timeline (7723127059143012385/row_lab, timeline 1) than the one that was asked (7723127059143012385/row_lab, timeline 2)
RESULT pg=17.12 part=clean step=refused command="cdc status" exit=1
RESULT pg=17.12 part=clean step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723127059143012385/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723127059143012385/row_lab"), timeline 2)"
RESULT pg=17.12 part=clean manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=clean after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=17.12 part=clean after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29999 events=30993 rebuilt_rows=29999 missing=0 extra=0 different=0
PASS  clean: the copy of the slot was usable, the sink was not beyond the promoted server's WAL, and with the timeline set by hand the pipeline went on and the tables are equal
RESULT pg=17.12 part=crash synchronized_standby_slots=failover_b
RESULT pg=17.12 part=crash before: primary confirmed_flush_lsn=0/368AB58 restart_lsn=0/368AB58 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=crash before: standby confirmed_flush_lsn=0/368AB58 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=crash the primary was killed 4 s into a load of 8000 transactions
RESULT pg=17.12 part=crash promoted: system=7723127170610540577 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=crash promoted: slot confirmed_flush_lsn=0/3ADEF88 restart_lsn=0/368AB58 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=crash promoted: timeline_2_begins_at=0/3AEC250 sink_position=0/3AEC250 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=17.12 part=crash step=at_once status: source id=7723127170610540577/row_lab timeline=1 wal_end=0/3AEE000 version=17.12
RESULT pg=17.12 part=crash step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3ADEF88 retained_bytes=4601000
RESULT pg=17.12 part=crash step=at_once status: sink type=postgres initialised=true source=7723127170610540577/row_lab timeline=1 position=0/3AEC250 owner=18f46bccb4886a90-96823 generation=1
RESULT pg=17.12 part=crash step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=crash step=at_once command="cdc status" exit=1
RESULT pg=17.12 part=crash after CHECKPOINT: system=7723127170610540577 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=crash step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3AEC250 does not name a position of the new timeline"
RESULT pg=17.12 part=crash step=refused status: source id=7723127170610540577/row_lab timeline=2 wal_end=0/3AFA7F0 version=17.12
RESULT pg=17.12 part=crash step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3ADEF88 retained_bytes=4652184
RESULT pg=17.12 part=crash step=refused status: sink type=postgres initialised=true source=7723127170610540577/row_lab timeline=1 position=0/3AEC250 owner=18f46bccb4886a90-96823 generation=1
RESULT pg=17.12 part=crash step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=crash step=refused status: attention the sink belongs to another source or timeline (7723127170610540577/row_lab, timeline 1) than the one that was asked (7723127170610540577/row_lab, timeline 2)
RESULT pg=17.12 part=crash step=refused command="cdc status" exit=1
RESULT pg=17.12 part=crash step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723127170610540577/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723127170610540577/row_lab"), timeline 2)"
RESULT pg=17.12 part=crash manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=crash after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=17.12 part=crash after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=46420 events=48416 rebuilt_rows=46420 missing=0 extra=0 different=0
PASS  crash: killed under load with synchronized_standby_slots: the sink was not beyond the promoted server's WAL, and the tables are equal after going on
RESULT pg=17.12 part=async round=1
RESULT pg=17.12 part=async synchronized_standby_slots=
RESULT pg=17.12 part=async before: primary confirmed_flush_lsn=0/368C0E8 restart_lsn=0/368C0E8 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=async before: standby confirmed_flush_lsn=0/368C0E8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=17.12 part=async promoted: system=7723127295091834913 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=async promoted: slot confirmed_flush_lsn=0/38C10D8 restart_lsn=0/368C0E8 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=async promoted: timeline_2_begins_at=0/38C10D8 sink_position=0/38C10D8 slot_is=equal_the_sink_position sink_position_is=equal_the_switch
RESULT pg=17.12 part=async step=at_once status: source id=7723127295091834913/row_lab timeline=1 wal_end=0/38C4000 version=17.12
RESULT pg=17.12 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/38C10D8 retained_bytes=2326296
RESULT pg=17.12 part=async step=at_once status: sink type=postgres initialised=true source=7723127295091834913/row_lab timeline=1 position=0/38C10D8 owner=18f46bd41f563260-97102 generation=1
RESULT pg=17.12 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=async step=at_once command="cdc status" exit=1
RESULT pg=17.12 part=async after CHECKPOINT: system=7723127295091834913 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/38C10D8 does not name a position of the new timeline"
RESULT pg=17.12 part=async step=refused status: source id=7723127295091834913/row_lab timeline=2 wal_end=0/38CF678 version=17.12
RESULT pg=17.12 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/38C10D8 retained_bytes=2373008
RESULT pg=17.12 part=async step=refused status: sink type=postgres initialised=true source=7723127295091834913/row_lab timeline=1 position=0/38C10D8 owner=18f46bd41f563260-97102 generation=1
RESULT pg=17.12 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=async step=refused status: attention the sink belongs to another source or timeline (7723127295091834913/row_lab, timeline 1) than the one that was asked (7723127295091834913/row_lab, timeline 2)
RESULT pg=17.12 part=async step=refused command="cdc status" exit=1
RESULT pg=17.12 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723127295091834913/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723127295091834913/row_lab"), timeline 2)"
RESULT pg=17.12 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.1
RESULT pg=17.12 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=35795 events=37522 rebuilt_rows=35795 missing=0 extra=0 different=0
RESULT pg=17.12 part=async round=2
RESULT pg=17.12 part=async synchronized_standby_slots=
RESULT pg=17.12 part=async before: primary confirmed_flush_lsn=0/3677328 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=async before: standby confirmed_flush_lsn=0/3677328 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=17.12 part=async promoted: system=7723127430612901921 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=async promoted: slot confirmed_flush_lsn=0/3AE6608 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=async promoted: timeline_2_begins_at=0/3AE6608 sink_position=0/3AE6608 slot_is=equal_the_sink_position sink_position_is=equal_the_switch
RESULT pg=17.12 part=async step=at_once status: source id=7723127430612901921/row_lab timeline=1 wal_end=0/3AE6698 version=17.12
RESULT pg=17.12 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3AE6608 retained_bytes=28206704
RESULT pg=17.12 part=async step=at_once status: sink type=postgres initialised=true source=7723127430612901921/row_lab timeline=1 position=0/3AE6608 owner=18f46bdb3ca18e08-97412 generation=1
RESULT pg=17.12 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=async step=at_once command="cdc status" exit=1
RESULT pg=17.12 part=async after CHECKPOINT: system=7723127430612901921 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3AE6608 does not name a position of the new timeline"
RESULT pg=17.12 part=async step=refused status: source id=7723127430612901921/row_lab timeline=2 wal_end=0/3AE7F70 version=17.12
RESULT pg=17.12 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3AE6608 retained_bytes=28213064
RESULT pg=17.12 part=async step=refused status: sink type=postgres initialised=true source=7723127430612901921/row_lab timeline=1 position=0/3AE6608 owner=18f46bdb3ca18e08-97412 generation=1
RESULT pg=17.12 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=async step=refused status: attention the sink belongs to another source or timeline (7723127430612901921/row_lab, timeline 1) than the one that was asked (7723127430612901921/row_lab, timeline 2)
RESULT pg=17.12 part=async step=refused command="cdc status" exit=1
RESULT pg=17.12 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723127430612901921/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723127430612901921/row_lab"), timeline 2)"
RESULT pg=17.12 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=17.12 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=46413 events=48398 rebuilt_rows=46413 missing=0 extra=0 different=0
RESULT pg=17.12 part=async round=3
RESULT pg=17.12 part=async synchronized_standby_slots=
RESULT pg=17.12 part=async before: primary confirmed_flush_lsn=0/3688978 restart_lsn=0/3688978 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=async before: standby confirmed_flush_lsn=0/3688978 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=17.12 part=async promoted: system=7723127562033659937 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=async promoted: slot confirmed_flush_lsn=0/38BCDC8 restart_lsn=0/3688978 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=async promoted: timeline_2_begins_at=0/38BDA00 sink_position=0/38BDA00 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=17.12 part=async step=at_once status: source id=7723127562033659937/row_lab timeline=1 wal_end=0/38C0000 version=17.12
RESULT pg=17.12 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/38BCDC8 retained_bytes=2324104
RESULT pg=17.12 part=async step=at_once status: sink type=postgres initialised=true source=7723127562033659937/row_lab timeline=1 position=0/38BDA00 owner=18f46be229b76018-97652 generation=1
RESULT pg=17.12 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=async step=at_once command="cdc status" exit=1
RESULT pg=17.12 part=async after CHECKPOINT: system=7723127562033659937 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/38BDA00 does not name a position of the new timeline"
RESULT pg=17.12 part=async step=refused status: source id=7723127562033659937/row_lab timeline=2 wal_end=0/38CBFA0 version=17.12
RESULT pg=17.12 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/38BCDC8 retained_bytes=2373160
RESULT pg=17.12 part=async step=refused status: sink type=postgres initialised=true source=7723127562033659937/row_lab timeline=1 position=0/38BDA00 owner=18f46be229b76018-97652 generation=1
RESULT pg=17.12 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=async step=refused status: attention the sink belongs to another source or timeline (7723127562033659937/row_lab, timeline 1) than the one that was asked (7723127562033659937/row_lab, timeline 2)
RESULT pg=17.12 part=async step=refused command="cdc status" exit=1
RESULT pg=17.12 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723127562033659937/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723127562033659937/row_lab"), timeline 2)"
RESULT pg=17.12 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=17.12 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=35794 events=37520 rebuilt_rows=35794 missing=0 extra=0 different=0
RESULT pg=17.12 part=async rounds=3 sink_beyond_the_switch=0 outcome_not_as_the_positions_say=0
PASS  async: killed under load without synchronized_standby_slots, 3 rounds: the sink was beyond the promoted server's WAL in 0; the tables were equal exactly when it was not
RESULT pg=17.12 part=diverge synchronized_standby_slots=
RESULT pg=17.12 part=diverge committed on the primary while the standby is cut off: rows=20000
RESULT pg=17.12 part=diverge 10 s later at most: sink_rows=20000 sink_position=0/3A0F028 primary_wal_end=0/3A100A8 primary: confirmed_flush_lsn=0/3A0F028 restart_lsn=0/3674F80 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=diverge promoted: system=7723127693673111585 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=diverge promoted: slot confirmed_flush_lsn=0/3674F80 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=diverge promoted: timeline_2_begins_at=0/3675DA8 sink_position=0/3A0F028 slot_is=before_the_sink_position sink_position_is=after_the_switch
RESULT pg=17.12 part=diverge rows 'only on the old primary': sink=20000 promoted_server=0
RESULT pg=17.12 part=diverge step=at_once status: source id=7723127693673111585/row_lab timeline=1 wal_end=0/36AE000 version=17.12
RESULT pg=17.12 part=diverge step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3674F80 retained_bytes=23781336
RESULT pg=17.12 part=diverge step=at_once status: sink type=postgres initialised=true source=7723127693673111585/row_lab timeline=1 position=0/3A0F028 owner=18f46be97dcb9320-97899 generation=1
RESULT pg=17.12 part=diverge step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=diverge step=at_once command="cdc status" exit=1
RESULT pg=17.12 part=diverge step=at_once command="cdc --once" exit=1 said="ERROR cdc: the sink checkpoint 0/3A0F028 is beyond the end of the source's WAL 0/36B6000: the source was taken back to an earlier state, and changes it makes before reaching 0/3A0F028 again would be skipped"
RESULT pg=17.12 part=diverge committed on the promoted server: 1 row 'after the promotion' at 0/36B7898, the sink's position is 0/3A0F028
RESULT pg=17.12 part=diverge committed on the promoted server: 40000 rows of order_items 'later on the new timeline', its WAL ends at 0/3E1B258 now: after_the_sink_position
RESULT pg=17.12 part=diverge promoted, 0.82 s after the promotion: system=7723127693673111585 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=diverge step=wal_passed command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A0F028 until=0/3E1B258"
RESULT pg=17.12 part=diverge rows in the sink: 'after the promotion'=0 of 1, 'later on the new timeline'=40000 of 40000, 'only on the old primary'=20000 of 0
RESULT pg=17.12 part=diverge verifier after going on: state tables=12 source_rows=65436 events=86257 rebuilt_rows=85435 missing=0 extra=19999 different=1
RESULT pg=17.12 part=diverge the promoted server's control file names timeline 2 from 66.28 s after the promotion (checkpoint_timeout=5min, checkpoint_completion_target=0.9)
RESULT pg=17.12 part=diverge step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3E1B258 does not name a position of the new timeline"
RESULT pg=17.12 part=diverge step=refused status: source id=7723127693673111585/row_lab timeline=2 wal_end=0/3E30058 version=17.12
RESULT pg=17.12 part=diverge step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3E1B258 retained_bytes=85504
RESULT pg=17.12 part=diverge step=refused status: sink type=postgres initialised=true source=7723127693673111585/row_lab timeline=1 position=0/3E1B258 owner=18f46bec177814b0-98040 generation=2
RESULT pg=17.12 part=diverge step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=diverge step=refused status: attention the sink belongs to another source or timeline (7723127693673111585/row_lab, timeline 1) than the one that was asked (7723127693673111585/row_lab, timeline 2)
RESULT pg=17.12 part=diverge step=refused command="cdc status" exit=1
RESULT pg=17.12 part=diverge step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723127693673111585/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723127693673111585/row_lab"), timeline 2)"
RESULT pg=17.12 part=diverge manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=diverge step=asked command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=17.12 part=diverge step=snapshot command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3E1B258 until=0/3E30090"
RESULT pg=17.12 part=diverge verifier after the snapshot of every table: state tables=12 source_rows=65436 events=151717 rebuilt_rows=65436 missing=0 extra=0 different=0
RESULT pg=17.12 part=diverge after the snapshot: consumer=plain table=orders source_rows=25146 rows=45145 extra=19999 missing=0 different=0 extra_ids=2,3,4,5,6,7,8,9
RESULT pg=17.12 part=diverge after the snapshot: consumer=reset table=orders source_rows=25146 rows=25146 extra=0 missing=0 different=0
RESULT pg=17.12 part=diverge keys in the sink: greatest commit_lsn of the old timeline=0/3A0EFF8 commit_lsn of the snapshot=0/3E3008F
PASS  diverge: the sink held 20000 rows the promoted server never had. cdc refused while the server's WAL ended before the sink's position, and STARTED once it had passed it, because the control file named the old timeline until 66.28 s after the promotion: one committed row was skipped and the tables differed. After the timeline was set by hand, a snapshot of every table made the verifier's comparison equal; a consumer that ignores SNAPSHOT_BEGIN keeps 19999 of the 20000 rows (the promoted server used the id of one again)
RESULT pg=17.12 part=held synchronized_standby_slots=failover_b
RESULT pg=17.12 part=held committed on the primary while the standby is cut off: rows=20000
RESULT pg=17.12 part=held 10 s later at most: sink_rows=0 sink_position=0/369CB58 primary_wal_end=0/3A36AD0 primary: confirmed_flush_lsn=0/369CB58 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=held promoted: system=7723128092938530848 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=held promoted: slot confirmed_flush_lsn=0/35EA3F0 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=held promoted: timeline_2_begins_at=0/369D8B0 sink_position=0/369CB58 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=17.12 part=held rows 'only on the old primary': sink=0 promoted_server=0
RESULT pg=17.12 part=held after CHECKPOINT: system=7723128092938530848 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=held step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/369CB58 does not name a position of the new timeline"
RESULT pg=17.12 part=held step=refused status: source id=7723128092938530848/row_lab timeline=2 wal_end=0/36D84E8 version=17.12
RESULT pg=17.12 part=held step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/35EA3F0 retained_bytes=23954624
RESULT pg=17.12 part=held step=refused status: sink type=postgres initialised=true source=7723128092938530848/row_lab timeline=1 position=0/369CB58 owner=18f46bfee3c89870-98499 generation=1
RESULT pg=17.12 part=held step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=held step=refused status: attention the sink belongs to another source or timeline (7723128092938530848/row_lab, timeline 1) than the one that was asked (7723128092938530848/row_lab, timeline 2)
RESULT pg=17.12 part=held step=refused command="cdc status" exit=1
RESULT pg=17.12 part=held step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723128092938530848/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723128092938530848/row_lab"), timeline 2)"
RESULT pg=17.12 part=held manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=held after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=17.12 part=held after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30003 events=31011 rebuilt_rows=30003 missing=0 extra=0 different=0
PASS  held: with synchronized_standby_slots the pipeline was sent nothing the standby did not have: the sink stayed within the promoted server's WAL, and the tables are equal after going on
RESULT pg=17.12 part=resnap after the pipeline ended, on the old primary: deleted orders 1000000000000011,1000000000000003,1000000000000016,1000000000000001,1000000000000008, 1 row updated, 1 inserted
RESULT pg=17.12 part=resnap promoted: system=7723128240364630049 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=resnap promoted: slot absent
RESULT pg=17.12 part=resnap promoted: timeline_2_begins_at=0/369F2D0 sink_position=0/369D950 slot_is=absent sink_position_is=before_the_switch
RESULT pg=17.12 part=resnap promoted: logical_slots=0
RESULT pg=17.12 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=17.12 part=resnap step=refused status: source id=7723128240364630049/row_lab timeline=2 wal_end=0/36A2000 version=17.12
RESULT pg=17.12 part=resnap step=refused status: slot name=row_lab_slot exists=false
RESULT pg=17.12 part=resnap step=refused status: sink type=postgres initialised=true source=7723128240364630049/row_lab timeline=1 position=0/369D950 owner=18f46c067486bf70-98793 generation=1
RESULT pg=17.12 part=resnap step=refused status: attention the sink belongs to another source or timeline (7723128240364630049/row_lab, timeline 1) than the one that was asked (7723128240364630049/row_lab, timeline 2)
RESULT pg=17.12 part=resnap step=refused status: attention the sink has a position and the slot row_lab_slot does not exist: changes after that position cannot be delivered
RESULT pg=17.12 part=resnap step=refused command="cdc status" exit=1
RESULT pg=17.12 part=resnap step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723128240364630049/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723128240364630049/row_lab"), timeline 2)"
RESULT pg=17.12 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: no pipeline has started on this sink yet: its first start takes the snapshot (CDC_SNAPSHOT), and tables can be asked for again afterwards"
RESULT pg=17.12 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=17.12 part=resnap manual step: pg_create_logical_replication_slot('row_lab_slot', 'pgoutput') on the promoted server: confirmed_flush_lsn=0/36AC1F0 restart_lsn=0/36AC1B8 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=resnap step=slot_made command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=17.12 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/36AC1F0, ahead of the sink checkpoint 0/369D950: changes between the two were confirmed without being stored and may be missing"
RESULT pg=17.12 part=resnap manual step: UPDATE row_checkpoint SET end_lsn = '0/36AC1F0' (the new slot's position; in the sink, by hand)
RESULT pg=17.12 part=resnap step=position_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/36AC1F0 until=0/36EA000"
RESULT pg=17.12 part=resnap verifier state: state tables=12 source_rows=25433 events=51726 rebuilt_rows=25433 missing=0 extra=0 different=0
RESULT pg=17.12 part=resnap verifier snapshot: snapshot tables=12 done=12 reads=25433 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
RESULT pg=17.12 part=resnap consumer=plain table=orders source_rows=25142 rows=25147 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=17.12 part=resnap consumer=reset table=orders source_rows=25142 rows=25142 extra=0 missing=0 different=0
RESULT pg=17.12 part=resnap after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=17.12 part=resnap after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30001 events=56469 rebuilt_rows=30001 missing=0 extra=0 different=0
RESULT pg=17.12 part=resnap new sink: command="cdc setup sink" exit=0 said=" INFO cdc: sink initialised source=7723128240364630049/row_lab position=0/0"
RESULT pg=17.12 part=resnap step=new_sink command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/385F2A0 until=0/385F2D8"
RESULT pg=17.12 part=resnap new sink: verifier state: state tables=20 source_rows=30001 events=30041 rebuilt_rows=30001 missing=0 extra=0 different=0
PASS  resnap: cdc and cdc snapshot refuse the promoted server; after three manual steps (timeline, a new slot, the sink's position) a snapshot of every table gives the tables to the verifier and to a consumer that empties a table at SNAPSHOT_BEGIN, and a consumer that does not keeps the 5 deleted rows; a new sink with a first start gives the tables too
RESULT pg=17.12 part=spare step=on_standby command="cdc --once" exit=1 said="ERROR cdc: db error: ERROR: recovery is in progress"
RESULT pg=17.12 part=spare step=on_standby status: 2026-12-25 15:42:35.041 ERROR cdc: db error: ERROR: recovery is in progress
RESULT pg=17.12 part=spare step=on_standby command="cdc status" exit=2
RESULT pg=17.12 part=spare on the standby: pg_create_logical_replication_slot said="(row_lab_slot,0/3000060)"
RESULT pg=17.12 part=spare standby: confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=spare after a load through the primary: standby confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 synced=false failover=false temporary=false invalidation_reason=- active=false wal_kept_for_it_bytes=6777520 sink_position=0/3676AB0
RESULT pg=17.12 part=spare promoted: system=7723128363222708257 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=spare promoted: slot confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=spare promoted: timeline_2_begins_at=0/3676AB0 sink_position=0/3676AB0 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=17.12 part=spare after CHECKPOINT: system=7723128363222708257 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=spare step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3676AB0 does not name a position of the new timeline"
RESULT pg=17.12 part=spare step=refused status: source id=7723128363222708257/row_lab timeline=2 wal_end=0/3676C88 version=17.12
RESULT pg=17.12 part=spare step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3000060 retained_bytes=6777992
RESULT pg=17.12 part=spare step=refused status: sink type=postgres initialised=true source=7723128363222708257/row_lab timeline=1 position=0/3676AB0 owner=18f46c0db582ee70-99113 generation=1
RESULT pg=17.12 part=spare step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=spare step=refused status: attention the sink belongs to another source or timeline (7723128363222708257/row_lab, timeline 1) than the one that was asked (7723128363222708257/row_lab, timeline 2)
RESULT pg=17.12 part=spare step=refused command="cdc status" exit=1
RESULT pg=17.12 part=spare step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723128363222708257/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723128363222708257/row_lab"), timeline 2)"
RESULT pg=17.12 part=spare manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=spare after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=17.12 part=spare after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29989 events=30975 rebuilt_rows=29989 missing=0 extra=0 different=0
PASS  spare: cdc cannot read from a standby; a logical slot made on the standby beforehand is there after the promotion, behind the sink, and with the timeline set by hand the pipeline went on from the sink's position and the tables are equal
RESULT pg=17.12 part=two second pipeline: exit=1 after_s=30.49 said="ERROR cdc: replication slot row_lab_slot is in use by another connection (server process 121) after 30 s: another pipeline is running on this slot"
RESULT pg=17.12 part=two first pipeline: running=yes restarts=0 superseded=0 generation_before=1 generation_after=1
PASS  two: a second pipeline ended with exit code 1 after 30.49 s and left the first and the sink as they were
RESULT pg=17.12 part=takeover run=1 slot_free_s=0.00 second_streams_s=0.07 second_stored_first_event_s=0.16 second_restarts=0
RESULT pg=17.12 part=takeover run=2 slot_free_s=0.02 second_streams_s=0.08 second_stored_first_event_s=0.19 second_restarts=0
RESULT pg=17.12 part=takeover run=3 slot_free_s=0.02 second_streams_s=0.10 second_stored_first_event_s=0.21 second_restarts=0
RESULT pg=17.12 part=takeover run=4 slot_free_s=0.03 second_streams_s=0.09 second_stored_first_event_s=0.20 second_restarts=0
RESULT pg=17.12 part=takeover run=5 slot_free_s=0.04 second_streams_s=0.09 second_stored_first_event_s=0.19 second_restarts=0
RESULT pg=17.12 part=takeover runs=5 median_slot_free_s=0.02 median_second_streams_s=0.09 median_second_stored_first_event_s=0.19
PASS  takeover: after kill -9 of the first pipeline a second one, started at once, stored events in every run
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=1 slot_free_s=60.01 second_stored_first_event_s=61.09 second_ended_before="attempt=1 exit=1 at_s=30.46;"
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=1 first pipeline: lost_the_stream_s=60.01 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 7.5s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=2 slot_free_s=59.04 second_stored_first_event_s=59.88 second_ended_before="attempt=1 exit=1 at_s=30.39;"
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=2 first pipeline: lost_the_stream_s=59.02 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 4.1s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=3 slot_free_s=59.07 second_stored_first_event_s=59.97 second_ended_before="attempt=1 exit=1 at_s=30.48;"
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=3 first pipeline: lost_the_stream_s=59.05 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 6.2s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=60s runs=3 median_slot_free_s=59.07 median_second_stored_first_event_s=59.97
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 slot_free_s=9.04 second_stored_first_event_s=9.33 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 first pipeline: lost_the_stream_s=9.02 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 6.5s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=2 slot_free_s=9.04 second_stored_first_event_s=9.32 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=2 first pipeline: lost_the_stream_s=9.03 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 6.2s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=3 slot_free_s=9.04 second_stored_first_event_s=9.33 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=3 first pipeline: lost_the_stream_s=9.04 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 4.9s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=10s runs=3 median_slot_free_s=9.04 median_second_stored_first_event_s=9.33
PASS  cut: with the first pipeline cut off from the source the slot stayed in use until the server's wal_sender_timeout; a second pipeline that was started again each time it ended took over after that
ALL PASS: PostgreSQL 17.12: slot clean crash async diverge held resnap spare two takeover cut
```

**`PG_VERSION=18 sh experiments/failover/run.sh` (slot clean crash async diverge held resnap spare)**

```text
RESULT pg=18.7 part=slot how=sql_before_setup command="cdc setup" exit=0 said=" WARN cdc: the slot exists; left unchanged slot=row_lab_slot"
RESULT pg=18.7 part=slot how=sql_before_setup primary: confirmed_flush_lsn=0/1BD0FE0 restart_lsn=0/1BD0FA8 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=slot how=sql_before_setup standby, base backup taken after the slot was made: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=18.7 part=slot standby log: [31] LOG:  could not synchronize replication slot "row_lab_slot" [31] DETAIL:  Synchronization could lead to data loss, because the remote slot needs WAL at LSN 0/1BD0FA8 and catalog xmin 755, but the standby has LSN 0/2000028 and catalog xmin 759. 
RESULT pg=18.7 part=slot how=sql_before_setup standby, after the pipeline moved the slot (8.37 s after its start): confirmed_flush_lsn=0/35ECB60 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=slot how=first_start_of_cdc primary: confirmed_flush_lsn=0/1C35468 restart_lsn=0/1C35468 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=slot how=alter_while_pipeline_runs exit=143 after_s=8.12 (given up after 8 s) said="" primary: confirmed_flush_lsn=0/1C354A0 restart_lsn=0/1C35468 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=slot how=alter_while_pipeline_stopped said="" primary: confirmed_flush_lsn=0/1C354A0 restart_lsn=0/1C35468 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=slot how=sql_function_to_alter said="ERROR:  function pg_alter_replication_slot(unknown, boolean) does not exist"
RESULT pg=18.7 part=slot how=plain_setup primary: confirmed_flush_lsn=0/1C35430 restart_lsn=0/1C353F8 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=slot how=plain_setup_then_alter standby before promotion: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=18.7 part=slot how=plain_setup_then_alter promoted: absent
RESULT pg=18.7 part=slot step=no_slot command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
PASS  slot: a slot made by SQL with failover => true is taken by cdc setup; a slot cdc made is altered by replication command while no pipeline runs; a copy that is not sync-ready is gone after promotion
RESULT pg=18.7 part=clean synchronized_standby_slots=failover_b
RESULT pg=18.7 part=clean before: primary confirmed_flush_lsn=0/3686E18 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=clean before: standby confirmed_flush_lsn=0/3686E18 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=clean promoted: system=7723131372916793382 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=clean promoted: slot confirmed_flush_lsn=0/3686E18 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=clean promoted: timeline_2_begins_at=0/36B1638 sink_position=0/36B15C0 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=18.7 part=clean step=at_once status: source id=7723131372916793382/row_lab timeline=1 wal_end=0/36B1670 version=18.7
RESULT pg=18.7 part=clean step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3686E18 retained_bytes=23795272
RESULT pg=18.7 part=clean step=at_once status: sink type=postgres initialised=true source=7723131372916793382/row_lab timeline=1 position=0/36B15C0 owner=18f46cb10de78758-4942 generation=1
RESULT pg=18.7 part=clean step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=clean step=at_once command="cdc status" exit=1
RESULT pg=18.7 part=clean after CHECKPOINT: system=7723131372916793382 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=clean step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/36B15C0 does not name a position of the new timeline"
RESULT pg=18.7 part=clean step=refused status: source id=7723131372916793382/row_lab timeline=2 wal_end=0/36B4E10 version=18.7
RESULT pg=18.7 part=clean step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3686E18 retained_bytes=23809512
RESULT pg=18.7 part=clean step=refused status: sink type=postgres initialised=true source=7723131372916793382/row_lab timeline=1 position=0/36B15C0 owner=18f46cb10de78758-4942 generation=1
RESULT pg=18.7 part=clean step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=clean step=refused status: attention the sink belongs to another source or timeline (7723131372916793382/row_lab, timeline 1) than the one that was asked (7723131372916793382/row_lab, timeline 2)
RESULT pg=18.7 part=clean step=refused command="cdc status" exit=1
RESULT pg=18.7 part=clean step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723131372916793382/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723131372916793382/row_lab"), timeline 2)"
RESULT pg=18.7 part=clean manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=clean after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=18.7 part=clean after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30002 events=31001 rebuilt_rows=30002 missing=0 extra=0 different=0
PASS  clean: the copy of the slot was usable, the sink was not beyond the promoted server's WAL, and with the timeline set by hand the pipeline went on and the tables are equal
RESULT pg=18.7 part=crash synchronized_standby_slots=failover_b
RESULT pg=18.7 part=crash before: primary confirmed_flush_lsn=0/36AA548 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=crash before: standby confirmed_flush_lsn=0/35F7FF8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=crash the primary was killed 4 s into a load of 8000 transactions
RESULT pg=18.7 part=crash promoted: system=7723131480080293926 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=crash promoted: slot confirmed_flush_lsn=0/3AA1A70 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=crash promoted: timeline_2_begins_at=0/3B1C3E8 sink_position=0/3B1C3E8 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=18.7 part=crash step=at_once status: source id=7723131480080293926/row_lab timeline=1 wal_end=0/3B1C478 version=18.7
RESULT pg=18.7 part=crash step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3AA1A70 retained_bytes=28427344
RESULT pg=18.7 part=crash step=at_once status: sink type=postgres initialised=true source=7723131480080293926/row_lab timeline=1 position=0/3B1C3E8 owner=18f46cb6c8e0ec70-5203 generation=1
RESULT pg=18.7 part=crash step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=crash step=at_once command="cdc status" exit=1
RESULT pg=18.7 part=crash after CHECKPOINT: system=7723131480080293926 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=crash step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3B1C3E8 does not name a position of the new timeline"
RESULT pg=18.7 part=crash step=refused status: source id=7723131480080293926/row_lab timeline=2 wal_end=0/3B1E2C8 version=18.7
RESULT pg=18.7 part=crash step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3AA1A70 retained_bytes=28435104
RESULT pg=18.7 part=crash step=refused status: sink type=postgres initialised=true source=7723131480080293926/row_lab timeline=1 position=0/3B1C3E8 owner=18f46cb6c8e0ec70-5203 generation=1
RESULT pg=18.7 part=crash step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=crash step=refused status: attention the sink belongs to another source or timeline (7723131480080293926/row_lab, timeline 1) than the one that was asked (7723131480080293926/row_lab, timeline 2)
RESULT pg=18.7 part=crash step=refused command="cdc status" exit=1
RESULT pg=18.7 part=crash step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723131480080293926/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723131480080293926/row_lab"), timeline 2)"
RESULT pg=18.7 part=crash manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=crash after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=1.9
RESULT pg=18.7 part=crash after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=46417 events=48405 rebuilt_rows=46417 missing=0 extra=0 different=0
PASS  crash: killed under load with synchronized_standby_slots: the sink was not beyond the promoted server's WAL, and the tables are equal after going on
RESULT pg=18.7 part=async round=1
RESULT pg=18.7 part=async synchronized_standby_slots=
RESULT pg=18.7 part=async before: primary confirmed_flush_lsn=0/36AE620 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=async before: standby confirmed_flush_lsn=0/35FCD68 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=18.7 part=async promoted: system=7723131604736884774 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=async promoted: slot confirmed_flush_lsn=0/38DB318 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=async promoted: timeline_2_begins_at=0/3A9E1B8 sink_position=0/3A9E1B8 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=18.7 part=async step=at_once status: source id=7723131604736884774/row_lab timeline=1 wal_end=0/3A9E248 version=18.7
RESULT pg=18.7 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/38DB318 retained_bytes=27910688
RESULT pg=18.7 part=async step=at_once status: sink type=postgres initialised=true source=7723131604736884774/row_lab timeline=1 position=0/3A9E1B8 owner=18f46cbd9c4f7bc0-5434 generation=1
RESULT pg=18.7 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=async step=at_once command="cdc status" exit=1
RESULT pg=18.7 part=async after CHECKPOINT: system=7723131604736884774 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3A9E1B8 does not name a position of the new timeline"
RESULT pg=18.7 part=async step=refused status: source id=7723131604736884774/row_lab timeline=2 wal_end=0/3A9E3C8 version=18.7
RESULT pg=18.7 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/38DB318 retained_bytes=27911072
RESULT pg=18.7 part=async step=refused status: sink type=postgres initialised=true source=7723131604736884774/row_lab timeline=1 position=0/3A9E1B8 owner=18f46cbd9c4f7bc0-5434 generation=1
RESULT pg=18.7 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=async step=refused status: attention the sink belongs to another source or timeline (7723131604736884774/row_lab, timeline 1) than the one that was asked (7723131604736884774/row_lab, timeline 2)
RESULT pg=18.7 part=async step=refused command="cdc status" exit=1
RESULT pg=18.7 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723131604736884774/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723131604736884774/row_lab"), timeline 2)"
RESULT pg=18.7 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=1.9
RESULT pg=18.7 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=44189 events=46024 rebuilt_rows=44189 missing=0 extra=0 different=0
RESULT pg=18.7 part=async round=2
RESULT pg=18.7 part=async synchronized_standby_slots=
RESULT pg=18.7 part=async before: primary confirmed_flush_lsn=0/36AAA48 restart_lsn=0/36AAA48 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=async before: standby confirmed_flush_lsn=0/36AAA48 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=18.7 part=async promoted: system=7723131730297081894 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=async promoted: slot confirmed_flush_lsn=0/38EFE08 restart_lsn=0/36AAA48 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=async promoted: timeline_2_begins_at=0/3AB7370 sink_position=0/3AB7370 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=18.7 part=async step=at_once status: source id=7723131730297081894/row_lab timeline=1 wal_end=0/3ABA000 version=18.7
RESULT pg=18.7 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/38EFE08 retained_bytes=4257208
RESULT pg=18.7 part=async step=at_once status: sink type=postgres initialised=true source=7723131730297081894/row_lab timeline=1 position=0/3AB7370 owner=18f46cc3e5af0690-5861 generation=1
RESULT pg=18.7 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=async step=at_once command="cdc status" exit=1
RESULT pg=18.7 part=async after CHECKPOINT: system=7723131730297081894 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3AB7370 does not name a position of the new timeline"
RESULT pg=18.7 part=async step=refused status: source id=7723131730297081894/row_lab timeline=2 wal_end=0/3AC5768 version=18.7
RESULT pg=18.7 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/38EFE08 retained_bytes=4304160
RESULT pg=18.7 part=async step=refused status: sink type=postgres initialised=true source=7723131730297081894/row_lab timeline=1 position=0/3AB7370 owner=18f46cc3e5af0690-5861 generation=1
RESULT pg=18.7 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=async step=refused status: attention the sink belongs to another source or timeline (7723131730297081894/row_lab, timeline 1) than the one that was asked (7723131730297081894/row_lab, timeline 2)
RESULT pg=18.7 part=async step=refused command="cdc status" exit=1
RESULT pg=18.7 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723131730297081894/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723131730297081894/row_lab"), timeline 2)"
RESULT pg=18.7 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=18.7 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=44436 events=46389 rebuilt_rows=44436 missing=0 extra=0 different=0
RESULT pg=18.7 part=async round=3
RESULT pg=18.7 part=async synchronized_standby_slots=
RESULT pg=18.7 part=async before: primary confirmed_flush_lsn=0/36BB2F0 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=async before: standby confirmed_flush_lsn=0/36BB2F0 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=18.7 part=async promoted: system=7723131853772804134 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=async promoted: slot confirmed_flush_lsn=0/3B232E0 restart_lsn=0/36BB2F0 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=async promoted: timeline_2_begins_at=0/3B2BD78 sink_position=0/3B2BD78 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=18.7 part=async step=at_once status: source id=7723131853772804134/row_lab timeline=1 wal_end=0/3B2E000 version=18.7
RESULT pg=18.7 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3B232E0 retained_bytes=4664592
RESULT pg=18.7 part=async step=at_once status: sink type=postgres initialised=true source=7723131853772804134/row_lab timeline=1 position=0/3B2BD78 owner=18f46cca7a03e238-6210 generation=1
RESULT pg=18.7 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=async step=at_once command="cdc status" exit=1
RESULT pg=18.7 part=async after CHECKPOINT: system=7723131853772804134 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3B2BD78 does not name a position of the new timeline"
RESULT pg=18.7 part=async step=refused status: source id=7723131853772804134/row_lab timeline=2 wal_end=0/3B382F8 version=18.7
RESULT pg=18.7 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3B232E0 retained_bytes=4706312
RESULT pg=18.7 part=async step=refused status: sink type=postgres initialised=true source=7723131853772804134/row_lab timeline=1 position=0/3B2BD78 owner=18f46cca7a03e238-6210 generation=1
RESULT pg=18.7 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=async step=refused status: attention the sink belongs to another source or timeline (7723131853772804134/row_lab, timeline 1) than the one that was asked (7723131853772804134/row_lab, timeline 2)
RESULT pg=18.7 part=async step=refused command="cdc status" exit=1
RESULT pg=18.7 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723131853772804134/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723131853772804134/row_lab"), timeline 2)"
RESULT pg=18.7 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=18.7 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=46420 events=48398 rebuilt_rows=46420 missing=0 extra=0 different=0
RESULT pg=18.7 part=async rounds=3 sink_beyond_the_switch=0 outcome_not_as_the_positions_say=0
PASS  async: killed under load without synchronized_standby_slots, 3 rounds: the sink was beyond the promoted server's WAL in 0; the tables were equal exactly when it was not
RESULT pg=18.7 part=diverge synchronized_standby_slots=
RESULT pg=18.7 part=diverge committed on the primary while the standby is cut off: rows=20000
RESULT pg=18.7 part=diverge 10 s later at most: sink_rows=20000 sink_position=0/3A362A8 primary_wal_end=0/3A362A8 primary: confirmed_flush_lsn=0/3A35480 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=diverge promoted: system=7723131974756085798 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=diverge promoted: slot confirmed_flush_lsn=0/369B190 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=diverge promoted: timeline_2_begins_at=0/369BF60 sink_position=0/3A362A8 slot_is=before_the_sink_position sink_position_is=after_the_switch
RESULT pg=18.7 part=diverge rows 'only on the old primary': sink=20000 promoted_server=0
RESULT pg=18.7 part=diverge step=at_once status: source id=7723131974756085798/row_lab timeline=1 wal_end=0/369BF98 version=18.7
RESULT pg=18.7 part=diverge step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/369B190 retained_bytes=23707504
RESULT pg=18.7 part=diverge step=at_once status: sink type=postgres initialised=true source=7723131974756085798/row_lab timeline=1 position=0/3A362A8 owner=18f46cd1efe3f810-6834 generation=1
RESULT pg=18.7 part=diverge step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=diverge step=at_once command="cdc status" exit=1
RESULT pg=18.7 part=diverge step=at_once command="cdc --once" exit=1 said="ERROR cdc: the sink checkpoint 0/3A362A8 is beyond the end of the source's WAL 0/36D6000: the source was taken back to an earlier state, and changes it makes before reaching 0/3A362A8 again would be skipped"
RESULT pg=18.7 part=diverge committed on the promoted server: 1 row 'after the promotion' at 0/36DA858, the sink's position is 0/3A362A8
RESULT pg=18.7 part=diverge committed on the promoted server: 40000 rows of order_items 'later on the new timeline', its WAL ends at 0/3E401B8 now: after_the_sink_position
RESULT pg=18.7 part=diverge promoted, 0.84 s after the promotion: system=7723131974756085798 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=diverge step=wal_passed command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A362A8 until=0/3E401B8"
RESULT pg=18.7 part=diverge rows in the sink: 'after the promotion'=0 of 1, 'later on the new timeline'=40000 of 40000, 'only on the old primary'=20000 of 0
RESULT pg=18.7 part=diverge verifier after going on: state tables=12 source_rows=65434 events=86241 rebuilt_rows=85433 missing=0 extra=19999 different=1
RESULT pg=18.7 part=diverge the promoted server's control file names timeline 2 from 67.08 s after the promotion (checkpoint_timeout=5min, checkpoint_completion_target=0.9)
RESULT pg=18.7 part=diverge step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3E401B8 does not name a position of the new timeline"
RESULT pg=18.7 part=diverge step=refused status: source id=7723131974756085798/row_lab timeline=2 wal_end=0/3E799A0 version=18.7
RESULT pg=18.7 part=diverge step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3E401B8 retained_bytes=235496
RESULT pg=18.7 part=diverge step=refused status: sink type=postgres initialised=true source=7723131974756085798/row_lab timeline=1 position=0/3E401B8 owner=18f46cd4bf0d3d48-6968 generation=2
RESULT pg=18.7 part=diverge step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=diverge step=refused status: attention the sink belongs to another source or timeline (7723131974756085798/row_lab, timeline 1) than the one that was asked (7723131974756085798/row_lab, timeline 2)
RESULT pg=18.7 part=diverge step=refused command="cdc status" exit=1
RESULT pg=18.7 part=diverge step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723131974756085798/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723131974756085798/row_lab"), timeline 2)"
RESULT pg=18.7 part=diverge manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=diverge step=asked command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=18.7 part=diverge step=snapshot command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3E401B8 until=0/3E799D8"
RESULT pg=18.7 part=diverge verifier after the snapshot of every table: state tables=12 source_rows=65434 events=151699 rebuilt_rows=65434 missing=0 extra=0 different=0
RESULT pg=18.7 part=diverge after the snapshot: consumer=plain table=orders source_rows=25144 rows=45143 extra=19999 missing=0 different=0 extra_ids=2,3,4,5,6,7,8,9
RESULT pg=18.7 part=diverge after the snapshot: consumer=reset table=orders source_rows=25144 rows=25144 extra=0 missing=0 different=0
RESULT pg=18.7 part=diverge keys in the sink: greatest commit_lsn of the old timeline=0/3A35450 commit_lsn of the snapshot=0/3E799D7
PASS  diverge: the sink held 20000 rows the promoted server never had. cdc refused while the server's WAL ended before the sink's position, and STARTED once it had passed it, because the control file named the old timeline until 67.08 s after the promotion: one committed row was skipped and the tables differed. After the timeline was set by hand, a snapshot of every table made the verifier's comparison equal; a consumer that ignores SNAPSHOT_BEGIN keeps 19999 of the 20000 rows (the promoted server used the id of one again)
RESULT pg=18.7 part=held synchronized_standby_slots=failover_b
RESULT pg=18.7 part=held committed on the primary while the standby is cut off: rows=20000
RESULT pg=18.7 part=held 10 s later at most: sink_rows=0 sink_position=0/36B8218 primary_wal_end=0/3AA09B0 primary: confirmed_flush_lsn=0/36B8218 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=held promoted: system=7723132388508307494 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=held promoted: slot confirmed_flush_lsn=0/368D568 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=held promoted: timeline_2_begins_at=0/36B8FE8 sink_position=0/36B8218 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=18.7 part=held rows 'only on the old primary': sink=0 promoted_server=0
RESULT pg=18.7 part=held after CHECKPOINT: system=7723132388508307494 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=held step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/36B8218 does not name a position of the new timeline"
RESULT pg=18.7 part=held step=refused status: source id=7723132388508307494/row_lab timeline=2 wal_end=0/36D0148 version=18.7
RESULT pg=18.7 part=held step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/368D568 retained_bytes=23920928
RESULT pg=18.7 part=held step=refused status: sink type=postgres initialised=true source=7723132388508307494/row_lab timeline=1 position=0/36B8218 owner=18f46ce84efb0260-7341 generation=1
RESULT pg=18.7 part=held step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=held step=refused status: attention the sink belongs to another source or timeline (7723132388508307494/row_lab, timeline 1) than the one that was asked (7723132388508307494/row_lab, timeline 2)
RESULT pg=18.7 part=held step=refused command="cdc status" exit=1
RESULT pg=18.7 part=held step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723132388508307494/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723132388508307494/row_lab"), timeline 2)"
RESULT pg=18.7 part=held manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=held after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=18.7 part=held after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29996 events=30992 rebuilt_rows=29996 missing=0 extra=0 different=0
PASS  held: with synchronized_standby_slots the pipeline was sent nothing the standby did not have: the sink stayed within the promoted server's WAL, and the tables are equal after going on
RESULT pg=18.7 part=resnap after the pipeline ended, on the old primary: deleted orders 1000000000000011,1000000000000003,1000000000000016,1000000000000001,1000000000000008, 1 row updated, 1 inserted
RESULT pg=18.7 part=resnap promoted: system=7723132560226570278 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=resnap promoted: slot absent
RESULT pg=18.7 part=resnap promoted: timeline_2_begins_at=0/36BD160 sink_position=0/36B9148 slot_is=absent sink_position_is=before_the_switch
RESULT pg=18.7 part=resnap promoted: logical_slots=0
RESULT pg=18.7 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=18.7 part=resnap step=refused status: source id=7723132560226570278/row_lab timeline=2 wal_end=0/36C0000 version=18.7
RESULT pg=18.7 part=resnap step=refused status: slot name=row_lab_slot exists=false
RESULT pg=18.7 part=resnap step=refused status: sink type=postgres initialised=true source=7723132560226570278/row_lab timeline=1 position=0/36B9148 owner=18f46cf0a21aaab0-7698 generation=1
RESULT pg=18.7 part=resnap step=refused status: attention the sink belongs to another source or timeline (7723132560226570278/row_lab, timeline 1) than the one that was asked (7723132560226570278/row_lab, timeline 2)
RESULT pg=18.7 part=resnap step=refused status: attention the sink has a position and the slot row_lab_slot does not exist: changes after that position cannot be delivered
RESULT pg=18.7 part=resnap step=refused command="cdc status" exit=1
RESULT pg=18.7 part=resnap step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723132560226570278/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723132560226570278/row_lab"), timeline 2)"
RESULT pg=18.7 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: no pipeline has started on this sink yet: its first start takes the snapshot (CDC_SNAPSHOT), and tables can be asked for again afterwards"
RESULT pg=18.7 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=18.7 part=resnap manual step: pg_create_logical_replication_slot('row_lab_slot', 'pgoutput') on the promoted server: confirmed_flush_lsn=0/36E2CF0 restart_lsn=0/36E2CB8 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=resnap step=slot_made command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=18.7 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/36E2CF0, ahead of the sink checkpoint 0/36B9148: changes between the two were confirmed without being stored and may be missing"
RESULT pg=18.7 part=resnap manual step: UPDATE row_checkpoint SET end_lsn = '0/36E2CF0' (the new slot's position; in the sink, by hand)
RESULT pg=18.7 part=resnap step=position_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/36E2CF0 until=0/38DE000"
RESULT pg=18.7 part=resnap verifier state: state tables=12 source_rows=25426 events=51691 rebuilt_rows=25426 missing=0 extra=0 different=0
RESULT pg=18.7 part=resnap verifier snapshot: snapshot tables=12 done=12 reads=25426 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
RESULT pg=18.7 part=resnap consumer=plain table=orders source_rows=25139 rows=25144 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=18.7 part=resnap consumer=reset table=orders source_rows=25139 rows=25139 extra=0 missing=0 different=0
RESULT pg=18.7 part=resnap after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=18.7 part=resnap after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29991 events=56433 rebuilt_rows=29991 missing=0 extra=0 different=0
RESULT pg=18.7 part=resnap new sink: command="cdc setup sink" exit=0 said=" INFO cdc: sink initialised source=7723132560226570278/row_lab position=0/0"
RESULT pg=18.7 part=resnap step=new_sink command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A70AF8 until=0/3A70B30"
RESULT pg=18.7 part=resnap new sink: verifier state: state tables=20 source_rows=29991 events=30031 rebuilt_rows=29991 missing=0 extra=0 different=0
PASS  resnap: cdc and cdc snapshot refuse the promoted server; after three manual steps (timeline, a new slot, the sink's position) a snapshot of every table gives the tables to the verifier and to a consumer that empties a table at SNAPSHOT_BEGIN, and a consumer that does not keeps the 5 deleted rows; a new sink with a first start gives the tables too
RESULT pg=18.7 part=spare step=on_standby command="cdc --once" exit=1 said="ERROR cdc: db error: ERROR: recovery is in progress"
RESULT pg=18.7 part=spare step=on_standby status: 2026-12-25 15:59:23.081 ERROR cdc: db error: ERROR: recovery is in progress
RESULT pg=18.7 part=spare step=on_standby command="cdc status" exit=2
RESULT pg=18.7 part=spare on the standby: pg_create_logical_replication_slot said="(row_lab_slot,0/3000060)"
RESULT pg=18.7 part=spare standby: confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=spare after a load through the primary: standby confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 synced=false failover=false temporary=false invalidation_reason=- active=false wal_kept_for_it_bytes=6969240 sink_position=0/36A5798
RESULT pg=18.7 part=spare promoted: system=7723132693464244262 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=spare promoted: slot confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=spare promoted: timeline_2_begins_at=0/36A5798 sink_position=0/36A5798 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=18.7 part=spare after CHECKPOINT: system=7723132693464244262 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=18.7 part=spare step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/36A5798 does not name a position of the new timeline"
RESULT pg=18.7 part=spare step=refused status: source id=7723132693464244262/row_lab timeline=2 wal_end=0/36A5970 version=18.7
RESULT pg=18.7 part=spare step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3000060 retained_bytes=6969712
RESULT pg=18.7 part=spare step=refused status: sink type=postgres initialised=true source=7723132693464244262/row_lab timeline=1 position=0/36A5798 owner=18f46cf86a7131f8-8035 generation=1
RESULT pg=18.7 part=spare step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=18.7 part=spare step=refused status: attention the sink belongs to another source or timeline (7723132693464244262/row_lab, timeline 1) than the one that was asked (7723132693464244262/row_lab, timeline 2)
RESULT pg=18.7 part=spare step=refused command="cdc status" exit=1
RESULT pg=18.7 part=spare step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723132693464244262/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723132693464244262/row_lab"), timeline 2)"
RESULT pg=18.7 part=spare manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=18.7 part=spare after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=18.7 part=spare after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30000 events=31001 rebuilt_rows=30000 missing=0 extra=0 different=0
PASS  spare: cdc cannot read from a standby; a logical slot made on the standby beforehand is there after the promotion, behind the sink, and with the timeline set by hand the pipeline went on from the sink's position and the tables are equal
ALL PASS: PostgreSQL 18.7: slot clean crash async diverge held resnap spare
```

**`PG_VERSION=19 sh experiments/failover/run.sh` (slot clean crash async diverge held resnap spare)**

```text
RESULT pg=19.0 part=slot how=sql_before_setup command="cdc setup" exit=0 said=" WARN cdc: the slot exists; left unchanged slot=row_lab_slot"
RESULT pg=19.0 part=slot how=sql_before_setup primary: confirmed_flush_lsn=0/01BB8738 restart_lsn=0/01BB8700 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=slot how=sql_before_setup standby, base backup taken after the slot was made: confirmed_flush_lsn=- restart_lsn=0/02000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=19.0 part=slot standby log: [25] LOG:  could not synchronize replication slot "row_lab_slot" [25] DETAIL:  Synchronization could lead to data loss, because the remote slot needs WAL at LSN 0/01BB8700 and catalog xmin 665, but the standby has LSN 0/02000028 and catalog xmin 669. 
RESULT pg=19.0 part=slot how=sql_before_setup standby, after the pipeline moved the slot (7.48 s after its start): confirmed_flush_lsn=0/0361B388 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=slot how=first_start_of_cdc primary: confirmed_flush_lsn=0/01C1F220 restart_lsn=0/01C1F220 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=slot how=alter_while_pipeline_runs exit=143 after_s=8.13 (given up after 8 s) said="" primary: confirmed_flush_lsn=0/01C1F258 restart_lsn=0/01C1F220 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=slot how=alter_while_pipeline_stopped said="" primary: confirmed_flush_lsn=0/01C1F258 restart_lsn=0/01C1F220 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=slot how=sql_function_to_alter said="ERROR:  function pg_alter_replication_slot(unknown, boolean) does not exist"
RESULT pg=19.0 part=slot how=plain_setup primary: confirmed_flush_lsn=0/01C1F1E8 restart_lsn=0/01C1F1B0 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=slot how=plain_setup_then_alter standby before promotion: confirmed_flush_lsn=- restart_lsn=0/02000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=19.0 part=slot how=plain_setup_then_alter promoted: absent
RESULT pg=19.0 part=slot step=no_slot command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
PASS  slot: a slot made by SQL with failover => true is taken by cdc setup; a slot cdc made is altered by replication command while no pipeline runs; a copy that is not sync-ready is gone after promotion
RESULT pg=19.0 part=clean synchronized_standby_slots=failover_b
RESULT pg=19.0 part=clean before: primary confirmed_flush_lsn=0/036B68C0 restart_lsn=0/02000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=clean before: standby confirmed_flush_lsn=0/036B68C0 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=clean promoted: system=7723133012155478054 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=clean promoted: slot confirmed_flush_lsn=0/036B68C0 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=clean promoted: timeline_2_begins_at=0/036B89B0 sink_position=0/036B8930 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=19.0 part=clean step=at_once status: source id=7723133012155478054/row_lab timeline=1 wal_end=0/36B89E8 version=19.0
RESULT pg=19.0 part=clean step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/036B68C0 retained_bytes=23824832
RESULT pg=19.0 part=clean step=at_once status: sink type=postgres initialised=true source=7723133012155478054/row_lab timeline=1 position=0/36B8930 owner=18f46d09b3252218-8820 generation=1
RESULT pg=19.0 part=clean step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=clean step=at_once command="cdc status" exit=1
RESULT pg=19.0 part=clean after CHECKPOINT: system=7723133012155478054 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=clean step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/36B8930 does not name a position of the new timeline"
RESULT pg=19.0 part=clean step=refused status: source id=7723133012155478054/row_lab timeline=2 wal_end=0/36BE5D8 version=19.0
RESULT pg=19.0 part=clean step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/036B68C0 retained_bytes=23848368
RESULT pg=19.0 part=clean step=refused status: sink type=postgres initialised=true source=7723133012155478054/row_lab timeline=1 position=0/36B8930 owner=18f46d09b3252218-8820 generation=1
RESULT pg=19.0 part=clean step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=clean step=refused status: attention the sink belongs to another source or timeline (7723133012155478054/row_lab, timeline 1) than the one that was asked (7723133012155478054/row_lab, timeline 2)
RESULT pg=19.0 part=clean step=refused command="cdc status" exit=1
RESULT pg=19.0 part=clean step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723133012155478054/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723133012155478054/row_lab"), timeline 2)"
RESULT pg=19.0 part=clean manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=clean after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=19.0 part=clean after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30000 events=30981 rebuilt_rows=30000 missing=0 extra=0 different=0
PASS  clean: the copy of the slot was usable, the sink was not beyond the promoted server's WAL, and with the timeline set by hand the pipeline went on and the tables are equal
RESULT pg=19.0 part=crash synchronized_standby_slots=failover_b
RESULT pg=19.0 part=crash before: primary confirmed_flush_lsn=0/036A1048 restart_lsn=0/036A1048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=crash before: standby confirmed_flush_lsn=0/036A1048 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=crash the primary was killed 4 s into a load of 8000 transactions
RESULT pg=19.0 part=crash promoted: system=7723133129025962022 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=crash promoted: slot confirmed_flush_lsn=0/038D7770 restart_lsn=0/036A1048 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=crash promoted: timeline_2_begins_at=0/038FC140 sink_position=0/038FC140 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=19.0 part=crash step=at_once status: source id=7723133129025962022/row_lab timeline=1 wal_end=0/3900000 version=19.0
RESULT pg=19.0 part=crash step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/038D7770 retained_bytes=2486200
RESULT pg=19.0 part=crash step=at_once status: sink type=postgres initialised=true source=7723133129025962022/row_lab timeline=1 position=0/38FC140 owner=18f46d1056c8c8b0-9156 generation=1
RESULT pg=19.0 part=crash step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=crash step=at_once command="cdc status" exit=1
RESULT pg=19.0 part=crash after CHECKPOINT: system=7723133129025962022 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=crash step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/38FC140 does not name a position of the new timeline"
RESULT pg=19.0 part=crash step=refused status: source id=7723133129025962022/row_lab timeline=2 wal_end=0/39125C8 version=19.0
RESULT pg=19.0 part=crash step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/038D7770 retained_bytes=2561408
RESULT pg=19.0 part=crash step=refused status: sink type=postgres initialised=true source=7723133129025962022/row_lab timeline=1 position=0/38FC140 owner=18f46d1056c8c8b0-9156 generation=1
RESULT pg=19.0 part=crash step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=crash step=refused status: attention the sink belongs to another source or timeline (7723133129025962022/row_lab, timeline 1) than the one that was asked (7723133129025962022/row_lab, timeline 2)
RESULT pg=19.0 part=crash step=refused command="cdc status" exit=1
RESULT pg=19.0 part=crash step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723133129025962022/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723133129025962022/row_lab"), timeline 2)"
RESULT pg=19.0 part=crash manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=crash after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=19.0 part=crash after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=35853 events=37587 rebuilt_rows=35853 missing=0 extra=0 different=0
PASS  crash: killed under load with synchronized_standby_slots: the sink was not beyond the promoted server's WAL, and the tables are equal after going on
RESULT pg=19.0 part=async round=1
RESULT pg=19.0 part=async synchronized_standby_slots=
RESULT pg=19.0 part=async before: primary confirmed_flush_lsn=0/036B0B80 restart_lsn=0/02000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=async before: standby confirmed_flush_lsn=0/036B0B80 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=19.0 part=async promoted: system=7723133267303497766 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=async promoted: slot confirmed_flush_lsn=0/03971CD8 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=async promoted: timeline_2_begins_at=0/03AA7B10 sink_position=0/03AA7B10 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=19.0 part=async step=at_once status: source id=7723133267303497766/row_lab timeline=1 wal_end=0/3AA7BA0 version=19.0
RESULT pg=19.0 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/03971CD8 retained_bytes=27949944
RESULT pg=19.0 part=async step=at_once status: sink type=postgres initialised=true source=7723133267303497766/row_lab timeline=1 position=0/3AA7B10 owner=18f46d17bdc49538-9411 generation=1
RESULT pg=19.0 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=async step=at_once command="cdc status" exit=1
RESULT pg=19.0 part=async after CHECKPOINT: system=7723133267303497766 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3AA7B10 does not name a position of the new timeline"
RESULT pg=19.0 part=async step=refused status: source id=7723133267303497766/row_lab timeline=2 wal_end=0/3AABBB0 version=19.0
RESULT pg=19.0 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/03971CD8 retained_bytes=27966344
RESULT pg=19.0 part=async step=refused status: sink type=postgres initialised=true source=7723133267303497766/row_lab timeline=1 position=0/3AA7B10 owner=18f46d17bdc49538-9411 generation=1
RESULT pg=19.0 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=async step=refused status: attention the sink belongs to another source or timeline (7723133267303497766/row_lab, timeline 1) than the one that was asked (7723133267303497766/row_lab, timeline 2)
RESULT pg=19.0 part=async step=refused command="cdc status" exit=1
RESULT pg=19.0 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723133267303497766/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723133267303497766/row_lab"), timeline 2)"
RESULT pg=19.0 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=19.0 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=44306 events=46199 rebuilt_rows=44306 missing=0 extra=0 different=0
RESULT pg=19.0 part=async round=2
RESULT pg=19.0 part=async synchronized_standby_slots=
RESULT pg=19.0 part=async before: primary confirmed_flush_lsn=0/036A5D60 restart_lsn=0/02000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=async before: standby confirmed_flush_lsn=0/036A5D60 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=19.0 part=async promoted: system=7723133404771741734 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=async promoted: slot confirmed_flush_lsn=0/03977A10 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=async promoted: timeline_2_begins_at=0/03A04000 sink_position=0/03988C48 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=19.0 part=async step=at_once status: source id=7723133404771741734/row_lab timeline=1 wal_end=0/3A040A8 version=19.0
RESULT pg=19.0 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/03977A10 retained_bytes=27279488
RESULT pg=19.0 part=async step=at_once status: sink type=postgres initialised=true source=7723133404771741734/row_lab timeline=1 position=0/3988C48 owner=18f46d1f48f4c4c8-9917 generation=1
RESULT pg=19.0 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=async step=at_once command="cdc status" exit=1
RESULT pg=19.0 part=async after CHECKPOINT: system=7723133404771741734 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3988C48 does not name a position of the new timeline"
RESULT pg=19.0 part=async step=refused status: source id=7723133404771741734/row_lab timeline=2 wal_end=0/3A07820 version=19.0
RESULT pg=19.0 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/03977A10 retained_bytes=27293688
RESULT pg=19.0 part=async step=refused status: sink type=postgres initialised=true source=7723133404771741734/row_lab timeline=1 position=0/3988C48 owner=18f46d1f48f4c4c8-9917 generation=1
RESULT pg=19.0 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=async step=refused status: attention the sink belongs to another source or timeline (7723133404771741734/row_lab, timeline 1) than the one that was asked (7723133404771741734/row_lab, timeline 2)
RESULT pg=19.0 part=async step=refused command="cdc status" exit=1
RESULT pg=19.0 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723133404771741734/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723133404771741734/row_lab"), timeline 2)"
RESULT pg=19.0 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.1
RESULT pg=19.0 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=38510 events=40383 rebuilt_rows=38510 missing=0 extra=0 different=0
RESULT pg=19.0 part=async round=3
RESULT pg=19.0 part=async synchronized_standby_slots=
RESULT pg=19.0 part=async before: primary confirmed_flush_lsn=0/036BA828 restart_lsn=0/02000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=async before: standby confirmed_flush_lsn=0/036BA828 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=async the primary was killed 4 s into a load of 8000 transactions
RESULT pg=19.0 part=async promoted: system=7723133540553289766 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=async promoted: slot confirmed_flush_lsn=0/03A18298 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=async promoted: timeline_2_begins_at=0/03B21870 sink_position=0/03B21870 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=19.0 part=async step=at_once status: source id=7723133540553289766/row_lab timeline=1 wal_end=0/3B21900 version=19.0
RESULT pg=19.0 part=async step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/03A18298 retained_bytes=28448984
RESULT pg=19.0 part=async step=at_once status: sink type=postgres initialised=true source=7723133540553289766/row_lab timeline=1 position=0/3B21870 owner=18f46d272f463d38-10248 generation=1
RESULT pg=19.0 part=async step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=async step=at_once command="cdc status" exit=1
RESULT pg=19.0 part=async after CHECKPOINT: system=7723133540553289766 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=async step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3B21870 does not name a position of the new timeline"
RESULT pg=19.0 part=async step=refused status: source id=7723133540553289766/row_lab timeline=2 wal_end=0/3B25090 version=19.0
RESULT pg=19.0 part=async step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/03A18298 retained_bytes=28463208
RESULT pg=19.0 part=async step=refused status: sink type=postgres initialised=true source=7723133540553289766/row_lab timeline=1 position=0/3B21870 owner=18f46d272f463d38-10248 generation=1
RESULT pg=19.0 part=async step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=async step=refused status: attention the sink belongs to another source or timeline (7723133540553289766/row_lab, timeline 1) than the one that was asked (7723133540553289766/row_lab, timeline 2)
RESULT pg=19.0 part=async step=refused command="cdc status" exit=1
RESULT pg=19.0 part=async step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723133540553289766/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723133540553289766/row_lab"), timeline 2)"
RESULT pg=19.0 part=async manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=async after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=19.0 part=async after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=28 source_rows=46325 events=48289 rebuilt_rows=46325 missing=0 extra=0 different=0
RESULT pg=19.0 part=async rounds=3 sink_beyond_the_switch=0 outcome_not_as_the_positions_say=0
PASS  async: killed under load without synchronized_standby_slots, 3 rounds: the sink was beyond the promoted server's WAL in 0; the tables were equal exactly when it was not
RESULT pg=19.0 part=diverge synchronized_standby_slots=
RESULT pg=19.0 part=diverge committed on the primary while the standby is cut off: rows=20000
RESULT pg=19.0 part=diverge 10 s later at most: sink_rows=20000 sink_position=0/03A63948 primary_wal_end=0/03A69F70 primary: confirmed_flush_lsn=0/03A63948 restart_lsn=0/02000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=diverge promoted: system=7723133689294602278 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=diverge promoted: slot confirmed_flush_lsn=0/036C7930 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=diverge promoted: timeline_2_begins_at=0/036CA750 sink_position=0/03A63948 slot_is=before_the_sink_position sink_position_is=after_the_switch
RESULT pg=19.0 part=diverge rows 'only on the old primary': sink=20000 promoted_server=0
RESULT pg=19.0 part=diverge step=at_once status: source id=7723133689294602278/row_lab timeline=1 wal_end=0/36CA788 version=19.0
RESULT pg=19.0 part=diverge step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/036C7930 retained_bytes=23897952
RESULT pg=19.0 part=diverge step=at_once status: sink type=postgres initialised=true source=7723133689294602278/row_lab timeline=1 position=0/3A63948 owner=18f46d2f4668ead0-10565 generation=1
RESULT pg=19.0 part=diverge step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=diverge step=at_once command="cdc status" exit=1
RESULT pg=19.0 part=diverge step=at_once command="cdc --once" exit=1 said="ERROR cdc: the sink checkpoint 0/3A63948 is beyond the end of the source's WAL 0/3706000: the source was taken back to an earlier state, and changes it makes before reaching 0/3A63948 again would be skipped"
RESULT pg=19.0 part=diverge committed on the promoted server: 1 row 'after the promotion' at 0/03709940, the sink's position is 0/03A63948
RESULT pg=19.0 part=diverge committed on the promoted server: 40000 rows of order_items 'later on the new timeline', its WAL ends at 0/03E6F380 now: after_the_sink_position
RESULT pg=19.0 part=diverge promoted, 0.87 s after the promotion: system=7723133689294602278 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=diverge step=wal_passed command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A63948 until=0/3E6F380"
RESULT pg=19.0 part=diverge rows in the sink: 'after the promotion'=0 of 1, 'later on the new timeline'=40000 of 40000, 'only on the old primary'=20000 of 0
RESULT pg=19.0 part=diverge verifier after going on: state tables=12 source_rows=65436 events=86256 rebuilt_rows=85435 missing=0 extra=19999 different=1
RESULT pg=19.0 part=diverge the promoted server's control file names timeline 2 from 69.05 s after the promotion (checkpoint_timeout=5min, checkpoint_completion_target=0.9)
RESULT pg=19.0 part=diverge step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3E6F380 does not name a position of the new timeline"
RESULT pg=19.0 part=diverge step=refused status: source id=7723133689294602278/row_lab timeline=2 wal_end=0/3EB3BB0 version=19.0
RESULT pg=19.0 part=diverge step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/03E6F380 retained_bytes=280624
RESULT pg=19.0 part=diverge step=refused status: sink type=postgres initialised=true source=7723133689294602278/row_lab timeline=1 position=0/3E6F380 owner=18f46d31dbeb5e38-10700 generation=2
RESULT pg=19.0 part=diverge step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=diverge step=refused status: attention the sink belongs to another source or timeline (7723133689294602278/row_lab, timeline 1) than the one that was asked (7723133689294602278/row_lab, timeline 2)
RESULT pg=19.0 part=diverge step=refused command="cdc status" exit=1
RESULT pg=19.0 part=diverge step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723133689294602278/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723133689294602278/row_lab"), timeline 2)"
RESULT pg=19.0 part=diverge manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=diverge step=asked command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=19.0 part=diverge step=snapshot command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3E6F380 until=0/3EB3BE8"
RESULT pg=19.0 part=diverge verifier after the snapshot of every table: state tables=12 source_rows=65436 events=151716 rebuilt_rows=65436 missing=0 extra=0 different=0
RESULT pg=19.0 part=diverge after the snapshot: consumer=plain table=orders source_rows=25146 rows=45145 extra=19999 missing=0 different=0 extra_ids=2,3,4,5,6,7,8,9
RESULT pg=19.0 part=diverge after the snapshot: consumer=reset table=orders source_rows=25146 rows=25146 extra=0 missing=0 different=0
RESULT pg=19.0 part=diverge keys in the sink: greatest commit_lsn of the old timeline=0/03A63918 commit_lsn of the snapshot=0/03EB3BE7
PASS  diverge: the sink held 20000 rows the promoted server never had. cdc refused while the server's WAL ended before the sink's position, and STARTED once it had passed it, because the control file named the old timeline until 69.05 s after the promotion: one committed row was skipped and the tables differed. After the timeline was set by hand, a snapshot of every table made the verifier's comparison equal; a consumer that ignores SNAPSHOT_BEGIN keeps 19999 of the 20000 rows (the promoted server used the id of one again)
RESULT pg=19.0 part=held synchronized_standby_slots=failover_b
RESULT pg=19.0 part=held committed on the primary while the standby is cut off: rows=20000
RESULT pg=19.0 part=held 10 s later at most: sink_rows=0 sink_position=0/036B6B70 primary_wal_end=0/03A9E498 primary: confirmed_flush_lsn=0/036B6B70 restart_lsn=0/02000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=held promoted: system=7723134115543920678 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=held promoted: slot confirmed_flush_lsn=0/036A98B8 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=held promoted: timeline_2_begins_at=0/036B9978 sink_position=0/036B6B70 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=19.0 part=held rows 'only on the old primary': sink=0 promoted_server=0
RESULT pg=19.0 part=held after CHECKPOINT: system=7723134115543920678 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=held step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/36B6B70 does not name a position of the new timeline"
RESULT pg=19.0 part=held step=refused status: source id=7723134115543920678/row_lab timeline=2 wal_end=0/36DAE68 version=19.0
RESULT pg=19.0 part=held step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/036A98B8 retained_bytes=23965248
RESULT pg=19.0 part=held step=refused status: sink type=postgres initialised=true source=7723134115543920678/row_lab timeline=1 position=0/36B6B70 owner=18f46d45e2a13040-11115 generation=1
RESULT pg=19.0 part=held step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=held step=refused status: attention the sink belongs to another source or timeline (7723134115543920678/row_lab, timeline 1) than the one that was asked (7723134115543920678/row_lab, timeline 2)
RESULT pg=19.0 part=held step=refused command="cdc status" exit=1
RESULT pg=19.0 part=held step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723134115543920678/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723134115543920678/row_lab"), timeline 2)"
RESULT pg=19.0 part=held manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=held after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=138 rolled_back=22 failed=1 unknown=0 reconnects=0 ddl=0 seconds=2.0
RESULT pg=19.0 part=held after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30000 events=30981 rebuilt_rows=30000 missing=0 extra=0 different=0
PASS  held: with synchronized_standby_slots the pipeline was sent nothing the standby did not have: the sink stayed within the promoted server's WAL, and the tables are equal after going on
RESULT pg=19.0 part=resnap after the pipeline ended, on the old primary: deleted orders 1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016, 1 row updated, 1 inserted
RESULT pg=19.0 part=resnap promoted: system=7723134278653095974 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=resnap promoted: slot absent
RESULT pg=19.0 part=resnap promoted: timeline_2_begins_at=0/036BC2E8 sink_position=0/036BA820 slot_is=absent sink_position_is=before_the_switch
RESULT pg=19.0 part=resnap promoted: logical_slots=0
RESULT pg=19.0 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=19.0 part=resnap step=refused status: source id=7723134278653095974/row_lab timeline=2 wal_end=0/36C2000 version=19.0
RESULT pg=19.0 part=resnap step=refused status: slot name=row_lab_slot exists=false
RESULT pg=19.0 part=resnap step=refused status: sink type=postgres initialised=true source=7723134278653095974/row_lab timeline=1 position=0/36BA820 owner=18f46d4e3648b9b8-11388 generation=1
RESULT pg=19.0 part=resnap step=refused status: attention the sink belongs to another source or timeline (7723134278653095974/row_lab, timeline 1) than the one that was asked (7723134278653095974/row_lab, timeline 2)
RESULT pg=19.0 part=resnap step=refused status: attention the sink has a position and the slot row_lab_slot does not exist: changes after that position cannot be delivered
RESULT pg=19.0 part=resnap step=refused command="cdc status" exit=1
RESULT pg=19.0 part=resnap step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723134278653095974/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723134278653095974/row_lab"), timeline 2)"
RESULT pg=19.0 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: no pipeline has started on this sink yet: its first start takes the snapshot (CDC_SNAPSHOT), and tables can be asked for again afterwards"
RESULT pg=19.0 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=19.0 part=resnap manual step: pg_create_logical_replication_slot('row_lab_slot', 'pgoutput') on the promoted server: confirmed_flush_lsn=0/036E0DD8 restart_lsn=0/036E0DA0 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=resnap step=slot_made command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=19.0 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/36E0DD8, ahead of the sink checkpoint 0/36BA820: changes between the two were confirmed without being stored and may be missing"
RESULT pg=19.0 part=resnap manual step: UPDATE row_checkpoint SET end_lsn = '0/036E0DD8' (the new slot's position; in the sink, by hand)
RESULT pg=19.0 part=resnap step=position_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/36E0DD8 until=0/3978000"
RESULT pg=19.0 part=resnap verifier state: state tables=12 source_rows=25428 events=51690 rebuilt_rows=25428 missing=0 extra=0 different=0
RESULT pg=19.0 part=resnap verifier snapshot: snapshot tables=12 done=12 reads=25428 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
RESULT pg=19.0 part=resnap consumer=plain table=orders source_rows=25138 rows=25143 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=19.0 part=resnap consumer=reset table=orders source_rows=25138 rows=25138 extra=0 missing=0 different=0
RESULT pg=19.0 part=resnap after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=19.0 part=resnap after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29995 events=56432 rebuilt_rows=29995 missing=0 extra=0 different=0
RESULT pg=19.0 part=resnap new sink: command="cdc setup sink" exit=0 said=" INFO cdc: sink initialised source=7723134278653095974/row_lab position=0/0"
RESULT pg=19.0 part=resnap step=new_sink command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3B13528 until=0/3B13560"
RESULT pg=19.0 part=resnap new sink: verifier state: state tables=20 source_rows=29995 events=30035 rebuilt_rows=29995 missing=0 extra=0 different=0
PASS  resnap: cdc and cdc snapshot refuse the promoted server; after three manual steps (timeline, a new slot, the sink's position) a snapshot of every table gives the tables to the verifier and to a consumer that empties a table at SNAPSHOT_BEGIN, and a consumer that does not keeps the 5 deleted rows; a new sink with a first start gives the tables too
RESULT pg=19.0 part=spare step=on_standby command="cdc --once" exit=1 said="ERROR cdc: db error: ERROR: recovery is in progress"
RESULT pg=19.0 part=spare step=on_standby status: 2026-12-25 16:06:04.768 ERROR cdc: db error: ERROR: recovery is in progress
RESULT pg=19.0 part=spare step=on_standby command="cdc status" exit=2
RESULT pg=19.0 part=spare on the standby: pg_create_logical_replication_slot said="(row_lab_slot,0/03000060)"
RESULT pg=19.0 part=spare standby: confirmed_flush_lsn=0/03000060 restart_lsn=0/03000000 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=spare after a load through the primary: standby confirmed_flush_lsn=0/03000060 restart_lsn=0/03000000 synced=false failover=false temporary=false invalidation_reason=- active=false wal_kept_for_it_bytes=6958896 sink_position=0/036A2F30
RESULT pg=19.0 part=spare promoted: system=7723134418230702118 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=spare promoted: slot confirmed_flush_lsn=0/03000060 restart_lsn=0/03000000 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=spare promoted: timeline_2_begins_at=0/036A2F30 sink_position=0/036A2F30 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=19.0 part=spare after CHECKPOINT: system=7723134418230702118 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=19.0 part=spare step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/36A2F30 does not name a position of the new timeline"
RESULT pg=19.0 part=spare step=refused status: source id=7723134418230702118/row_lab timeline=2 wal_end=0/36A3118 version=19.0
RESULT pg=19.0 part=spare step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/03000060 retained_bytes=6959384
RESULT pg=19.0 part=spare step=refused status: sink type=postgres initialised=true source=7723134418230702118/row_lab timeline=1 position=0/36A2F30 owner=18f46d55ef9487d8-11725 generation=1
RESULT pg=19.0 part=spare step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=19.0 part=spare step=refused status: attention the sink belongs to another source or timeline (7723134418230702118/row_lab, timeline 1) than the one that was asked (7723134418230702118/row_lab, timeline 2)
RESULT pg=19.0 part=spare step=refused command="cdc status" exit=1
RESULT pg=19.0 part=spare step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723134418230702118/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723134418230702118/row_lab"), timeline 2)"
RESULT pg=19.0 part=spare manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=19.0 part=spare after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=19.0 part=spare after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30001 events=30996 rebuilt_rows=30001 missing=0 extra=0 different=0
PASS  spare: cdc cannot read from a standby; a logical slot made on the standby beforehand is there after the promotion, behind the sink, and with the timeline set by hand the pipeline went on from the sink's position and the tables are equal
ALL PASS: PostgreSQL 19.0: slot clean crash async diverge held resnap spare
```

**`PG_VERSION=16 sh experiments/failover/run.sh` (resnap spare)**

```text
RESULT pg=16.16 part=resnap after the pipeline ended, on the old primary: deleted orders 1000000000000011,1000000000000003,1000000000000016,1000000000000001,1000000000000008, 1 row updated, 1 inserted
RESULT pg=16.16 part=resnap promoted: system=7723134525148409894 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=16.16 part=resnap promoted: slot absent
RESULT pg=16.16 part=resnap promoted: timeline_2_begins_at=0/3672EA0 sink_position=0/36711B0 slot_is=absent sink_position_is=before_the_switch
RESULT pg=16.16 part=resnap promoted: logical_slots=0
RESULT pg=16.16 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=16.16 part=resnap step=refused status: source id=7723134525148409894/row_lab timeline=2 wal_end=0/367E000 version=16.16
RESULT pg=16.16 part=resnap step=refused status: slot name=row_lab_slot exists=false
RESULT pg=16.16 part=resnap step=refused status: sink type=postgres initialised=true source=7723134525148409894/row_lab timeline=1 position=0/36711B0 owner=18f46d5bf5d1f620-11928 generation=1
RESULT pg=16.16 part=resnap step=refused status: attention the sink belongs to another source or timeline (7723134525148409894/row_lab, timeline 1) than the one that was asked (7723134525148409894/row_lab, timeline 2)
RESULT pg=16.16 part=resnap step=refused status: attention the sink has a position and the slot row_lab_slot does not exist: changes after that position cannot be delivered
RESULT pg=16.16 part=resnap step=refused command="cdc status" exit=1
RESULT pg=16.16 part=resnap step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723134525148409894/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723134525148409894/row_lab"), timeline 2)"
RESULT pg=16.16 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=16.16 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: no pipeline has started on this sink yet: its first start takes the snapshot (CDC_SNAPSHOT), and tables can be asked for again afterwards"
RESULT pg=16.16 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=16.16 part=resnap manual step: pg_create_logical_replication_slot('row_lab_slot', 'pgoutput') on the promoted server: confirmed_flush_lsn=0/367F5E8 restart_lsn=0/367F5B0 temporary=false active=false
RESULT pg=16.16 part=resnap step=slot_made command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=16.16 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/367F5E8, ahead of the sink checkpoint 0/36711B0: changes between the two were confirmed without being stored and may be missing"
RESULT pg=16.16 part=resnap manual step: UPDATE row_checkpoint SET end_lsn = '0/367F5E8' (the new slot's position; in the sink, by hand)
RESULT pg=16.16 part=resnap step=position_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/367F5E8 until=0/36B0000"
RESULT pg=16.16 part=resnap verifier state: state tables=12 source_rows=25428 events=51690 rebuilt_rows=25428 missing=0 extra=0 different=0
RESULT pg=16.16 part=resnap verifier snapshot: snapshot tables=12 done=12 reads=25428 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
RESULT pg=16.16 part=resnap consumer=plain table=orders source_rows=25138 rows=25143 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=16.16 part=resnap consumer=reset table=orders source_rows=25138 rows=25138 extra=0 missing=0 different=0
RESULT pg=16.16 part=resnap after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=16.16 part=resnap after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29995 events=56432 rebuilt_rows=29995 missing=0 extra=0 different=0
RESULT pg=16.16 part=resnap new sink: command="cdc setup sink" exit=0 said=" INFO cdc: sink initialised source=7723134525148409894/row_lab position=0/0"
RESULT pg=16.16 part=resnap step=new_sink command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3838270 until=0/38382A8"
RESULT pg=16.16 part=resnap new sink: verifier state: state tables=20 source_rows=29995 events=30035 rebuilt_rows=29995 missing=0 extra=0 different=0
PASS  resnap: cdc and cdc snapshot refuse the promoted server; after three manual steps (timeline, a new slot, the sink's position) a snapshot of every table gives the tables to the verifier and to a consumer that empties a table at SNAPSHOT_BEGIN, and a consumer that does not keeps the 5 deleted rows; a new sink with a first start gives the tables too
RESULT pg=16.16 part=spare step=on_standby command="cdc --once" exit=1 said="ERROR cdc: db error: ERROR: recovery is in progress"
RESULT pg=16.16 part=spare step=on_standby status: 2026-12-25 16:07:08.116 ERROR cdc: db error: ERROR: recovery is in progress
RESULT pg=16.16 part=spare step=on_standby command="cdc status" exit=2
RESULT pg=16.16 part=spare on the standby: pg_create_logical_replication_slot said="(row_lab_slot,0/3000060)"
RESULT pg=16.16 part=spare standby: confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 temporary=false active=false
RESULT pg=16.16 part=spare after a load through the primary: standby confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 temporary=false active=false wal_kept_for_it_bytes=6766904 sink_position=0/3674138
RESULT pg=16.16 part=spare promoted: system=7723134678966939681 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=16.16 part=spare promoted: slot confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 temporary=false active=false
RESULT pg=16.16 part=spare promoted: timeline_2_begins_at=0/3674138 sink_position=0/3674138 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=16.16 part=spare after CHECKPOINT: system=7723134678966939681 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=16.16 part=spare step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3674138 does not name a position of the new timeline"
RESULT pg=16.16 part=spare step=refused status: source id=7723134678966939681/row_lab timeline=2 wal_end=0/36742C8 version=16.16
RESULT pg=16.16 part=spare step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/3000060 retained_bytes=6767304
RESULT pg=16.16 part=spare step=refused status: sink type=postgres initialised=true source=7723134678966939681/row_lab timeline=1 position=0/3674138 owner=18f46d64ac2da038-12320 generation=1
RESULT pg=16.16 part=spare step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=16.16 part=spare step=refused status: attention the sink belongs to another source or timeline (7723134678966939681/row_lab, timeline 1) than the one that was asked (7723134678966939681/row_lab, timeline 2)
RESULT pg=16.16 part=spare step=refused command="cdc status" exit=1
RESULT pg=16.16 part=spare step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723134678966939681/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723134678966939681/row_lab"), timeline 2)"
RESULT pg=16.16 part=spare manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=16.16 part=spare after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=16.16 part=spare after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29997 events=30984 rebuilt_rows=29997 missing=0 extra=0 different=0
PASS  spare: cdc cannot read from a standby; a logical slot made on the standby beforehand is there after the promotion, behind the sink, and with the timeline set by hand the pipeline went on from the sink's position and the tables are equal
ALL PASS: PostgreSQL 16.16: resnap spare
```

**`PG_VERSION=15 sh experiments/failover/run.sh` (resnap spare)**

```text
RESULT pg=15.20 part=resnap after the pipeline ended, on the old primary: deleted orders 1000000000000011,1000000000000003,1000000000000016,1000000000000001,1000000000000008, 1 row updated, 1 inserted
RESULT pg=15.20 part=resnap promoted: system=7723134801599860774 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=15.20 part=resnap promoted: slot absent
RESULT pg=15.20 part=resnap promoted: timeline_2_begins_at=0/368DB28 sink_position=0/368C1C0 slot_is=absent sink_position_is=before_the_switch
RESULT pg=15.20 part=resnap promoted: logical_slots=0
RESULT pg=15.20 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=15.20 part=resnap step=refused status: source id=7723134801599860774/row_lab timeline=2 wal_end=0/3692000 version=15.20
RESULT pg=15.20 part=resnap step=refused status: slot name=row_lab_slot exists=false
RESULT pg=15.20 part=resnap step=refused status: sink type=postgres initialised=true source=7723134801599860774/row_lab timeline=1 position=0/368C1C0 owner=18f46d6aa86bf1b0-12519 generation=1
RESULT pg=15.20 part=resnap step=refused status: attention the sink belongs to another source or timeline (7723134801599860774/row_lab, timeline 1) than the one that was asked (7723134801599860774/row_lab, timeline 2)
RESULT pg=15.20 part=resnap step=refused status: attention the sink has a position and the slot row_lab_slot does not exist: changes after that position cannot be delivered
RESULT pg=15.20 part=resnap step=refused command="cdc status" exit=1
RESULT pg=15.20 part=resnap step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723134801599860774/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723134801599860774/row_lab"), timeline 2)"
RESULT pg=15.20 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=15.20 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: no pipeline has started on this sink yet: its first start takes the snapshot (CDC_SNAPSHOT), and tables can be asked for again afterwards"
RESULT pg=15.20 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=15.20 part=resnap manual step: pg_create_logical_replication_slot('row_lab_slot', 'pgoutput') on the promoted server: confirmed_flush_lsn=0/3692E10 restart_lsn=0/3692DD8 temporary=false active=false
RESULT pg=15.20 part=resnap step=slot_made command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=15.20 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/3692E10, ahead of the sink checkpoint 0/368C1C0: changes between the two were confirmed without being stored and may be missing"
RESULT pg=15.20 part=resnap manual step: UPDATE row_checkpoint SET end_lsn = '0/3692E10' (the new slot's position; in the sink, by hand)
RESULT pg=15.20 part=resnap step=position_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3692E10 until=0/36CC000"
RESULT pg=15.20 part=resnap verifier state: state tables=12 source_rows=25431 events=51711 rebuilt_rows=25431 missing=0 extra=0 different=0
RESULT pg=15.20 part=resnap verifier snapshot: snapshot tables=12 done=12 reads=25431 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
RESULT pg=15.20 part=resnap consumer=plain table=orders source_rows=25141 rows=25146 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=15.20 part=resnap consumer=reset table=orders source_rows=25141 rows=25141 extra=0 missing=0 different=0
RESULT pg=15.20 part=resnap after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=137 rolled_back=23 failed=2 unknown=0 reconnects=0 ddl=0 seconds=3.0
RESULT pg=15.20 part=resnap after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29999 events=56455 rebuilt_rows=29999 missing=0 extra=0 different=0
RESULT pg=15.20 part=resnap new sink: command="cdc setup sink" exit=0 said=" INFO cdc: sink initialised source=7723134801599860774/row_lab position=0/0"
RESULT pg=15.20 part=resnap step=new_sink command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/38484E8 until=0/3848520"
RESULT pg=15.20 part=resnap new sink: verifier state: state tables=20 source_rows=29999 events=30039 rebuilt_rows=29999 missing=0 extra=0 different=0
PASS  resnap: cdc and cdc snapshot refuse the promoted server; after three manual steps (timeline, a new slot, the sink's position) a snapshot of every table gives the tables to the verifier and to a consumer that empties a table at SNAPSHOT_BEGIN, and a consumer that does not keeps the 5 deleted rows; a new sink with a first start gives the tables too
RESULT pg=15.20 part=spare step=on_standby command="cdc --once" exit=1 said="ERROR cdc: db error: ERROR: recovery is in progress"
RESULT pg=15.20 part=spare step=on_standby status: 2026-12-25 16:08:07.610 ERROR cdc: db error: ERROR: recovery is in progress
RESULT pg=15.20 part=spare step=on_standby command="cdc status" exit=2
RESULT pg=15.20 part=spare on the standby: pg_create_logical_replication_slot said="ERROR:  logical decoding cannot be used while in recovery"
PASS  spare: PostgreSQL 15 makes no logical slot on a standby: after a promotion there is none
ALL PASS: PostgreSQL 15.20: resnap spare
```

**`PG_VERSION=17 sh experiments/failover/run.sh slot` (only this part, again)**

```text
RESULT pg=17.12 part=slot how=sql_before_setup command="cdc setup" exit=0 said=" WARN cdc: the slot exists; left unchanged slot=row_lab_slot"
RESULT pg=17.12 part=slot how=sql_before_setup primary: confirmed_flush_lsn=0/1945BD0 restart_lsn=0/1945B98 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=sql_before_setup standby, base backup taken after the slot was made: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=17.12 part=slot standby log: [59] LOG:  could not synchronize replication slot "row_lab_slot" [59] DETAIL:  Synchronization could lead to data loss, because the remote slot needs WAL at LSN 0/1945B98 and catalog xmin 741, but the standby has LSN 0/2000028 and catalog xmin 745. 
RESULT pg=17.12 part=slot how=sql_before_setup standby, after the pipeline moved the slot (8.25 s after its start): confirmed_flush_lsn=0/35CE4C8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=first_start_of_cdc primary: confirmed_flush_lsn=0/1999C48 restart_lsn=0/1999C48 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=alter_while_pipeline_runs exit=143 after_s=8.11 (given up after 8 s) said="" primary: confirmed_flush_lsn=0/1999C80 restart_lsn=0/1999C48 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=alter_while_pipeline_stopped said="" primary: confirmed_flush_lsn=0/1999C80 restart_lsn=0/1999C48 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot SQL functions with replication_slot in their name: pg_copy_logical_replication_slot pg_copy_physical_replication_slot pg_create_logical_replication_slot pg_create_physical_replication_slot pg_drop_replication_slot pg_get_replication_slots pg_replication_slot_advance pg_stat_get_replication_slot pg_stat_reset_replication_slot pg_sync_replication_slots
RESULT pg=17.12 part=slot how=plain_setup primary: confirmed_flush_lsn=0/1999C10 restart_lsn=0/1999BD8 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=plain_setup_then_alter standby before promotion: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=plain_setup_then_alter promoted: absent
RESULT pg=17.12 part=slot step=no_slot command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
PASS  slot: a slot made by SQL with failover => true is taken by cdc setup; a slot cdc made is altered by replication command while no pipeline runs; a copy that is not sync-ready is gone after promotion
ALL PASS: PostgreSQL 17.12: slot
```

**`PG_VERSION=18 sh experiments/failover/run.sh slot` (only this part, again)**

```text
RESULT pg=18.7 part=slot how=sql_before_setup command="cdc setup" exit=0 said=" WARN cdc: the slot exists; left unchanged slot=row_lab_slot"
RESULT pg=18.7 part=slot how=sql_before_setup primary: confirmed_flush_lsn=0/1BD0FE0 restart_lsn=0/1BD0FA8 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=slot how=sql_before_setup standby, base backup taken after the slot was made: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=18.7 part=slot standby log: [26] LOG:  could not synchronize replication slot "row_lab_slot" [26] DETAIL:  Synchronization could lead to data loss, because the remote slot needs WAL at LSN 0/1BD0FA8 and catalog xmin 755, but the standby has LSN 0/2000028 and catalog xmin 759. 
RESULT pg=18.7 part=slot how=sql_before_setup standby, after the pipeline moved the slot (8.32 s after its start): confirmed_flush_lsn=0/368F350 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=slot how=first_start_of_cdc primary: confirmed_flush_lsn=0/1C35468 restart_lsn=0/1C35468 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=slot how=alter_while_pipeline_runs exit=143 after_s=8.11 (given up after 8 s) said="" primary: confirmed_flush_lsn=0/1C354A0 restart_lsn=0/1C35468 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=18.7 part=slot how=alter_while_pipeline_stopped said="" primary: confirmed_flush_lsn=0/1C354A0 restart_lsn=0/1C35468 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=slot SQL functions with replication_slot in their name: pg_copy_logical_replication_slot pg_copy_physical_replication_slot pg_create_logical_replication_slot pg_create_physical_replication_slot pg_drop_replication_slot pg_get_replication_slots pg_replication_slot_advance pg_stat_get_replication_slot pg_stat_reset_replication_slot pg_sync_replication_slots
RESULT pg=18.7 part=slot how=plain_setup primary: confirmed_flush_lsn=0/1C35430 restart_lsn=0/1C353F8 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=18.7 part=slot how=plain_setup_then_alter standby before promotion: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=18.7 part=slot how=plain_setup_then_alter promoted: absent
RESULT pg=18.7 part=slot step=no_slot command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
PASS  slot: a slot made by SQL with failover => true is taken by cdc setup; a slot cdc made is altered by replication command while no pipeline runs; a copy that is not sync-ready is gone after promotion
ALL PASS: PostgreSQL 18.7: slot
```

**`PG_VERSION=19 sh experiments/failover/run.sh slot` (only this part, again)**

```text
RESULT pg=19.0 part=slot how=sql_before_setup command="cdc setup" exit=0 said=" WARN cdc: the slot exists; left unchanged slot=row_lab_slot"
RESULT pg=19.0 part=slot how=sql_before_setup primary: confirmed_flush_lsn=0/01BB8738 restart_lsn=0/01BB8700 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=slot how=sql_before_setup standby, base backup taken after the slot was made: confirmed_flush_lsn=- restart_lsn=0/02000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=19.0 part=slot standby log: [40] LOG:  could not synchronize replication slot "row_lab_slot" [40] DETAIL:  Synchronization could lead to data loss, because the remote slot needs WAL at LSN 0/01BB8700 and catalog xmin 665, but the standby has LSN 0/02000028 and catalog xmin 669. 
RESULT pg=19.0 part=slot how=sql_before_setup standby, after the pipeline moved the slot (8.42 s after its start): confirmed_flush_lsn=0/036A6968 restart_lsn=0/02000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=slot how=first_start_of_cdc primary: confirmed_flush_lsn=0/01C1F220 restart_lsn=0/01C1F220 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=slot how=alter_while_pipeline_runs exit=143 after_s=8.20 (given up after 8 s) said="" primary: confirmed_flush_lsn=0/01C1F258 restart_lsn=0/01C1F220 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=19.0 part=slot how=alter_while_pipeline_stopped said="" primary: confirmed_flush_lsn=0/01C1F258 restart_lsn=0/01C1F220 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=slot SQL functions with replication_slot in their name: pg_copy_logical_replication_slot pg_copy_physical_replication_slot pg_create_logical_replication_slot pg_create_physical_replication_slot pg_drop_replication_slot pg_get_replication_slots pg_replication_slot_advance pg_stat_get_replication_slot pg_stat_reset_replication_slot pg_sync_replication_slots
RESULT pg=19.0 part=slot how=plain_setup primary: confirmed_flush_lsn=0/01C1F1E8 restart_lsn=0/01C1F1B0 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=19.0 part=slot how=plain_setup_then_alter standby before promotion: confirmed_flush_lsn=- restart_lsn=0/02000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=19.0 part=slot how=plain_setup_then_alter promoted: absent
RESULT pg=19.0 part=slot step=no_slot command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
PASS  slot: a slot made by SQL with failover => true is taken by cdc setup; a slot cdc made is altered by replication command while no pipeline runs; a copy that is not sync-ready is gone after promotion
ALL PASS: PostgreSQL 19.0: slot
```

**After the timeline fix: `PG_VERSION=17 sh experiments/failover/run.sh diverge clean`**

```text
RESULT pg=17.12 part=diverge synchronized_standby_slots=
RESULT pg=17.12 part=diverge committed on the primary while the standby is cut off: rows=20000
RESULT pg=17.12 part=diverge 10 s later at most: sink_rows=20000 sink_position=0/3A35108 primary_wal_end=0/3A35F40 primary: confirmed_flush_lsn=0/3A35108 restart_lsn=0/369BEE8 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=diverge promoted: system=7723145102448250913 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=diverge promoted: slot confirmed_flush_lsn=0/369B190 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=diverge promoted: timeline_2_begins_at=0/369BEE8 sink_position=0/3A35108 slot_is=before_the_sink_position sink_position_is=after_the_switch
RESULT pg=17.12 part=diverge rows 'only on the old primary': sink=20000 promoted_server=0
RESULT pg=17.12 part=diverge step=at_once status: source id=7723145102448250913/row_lab timeline=2 wal_end=0/369BF20 version=17.12
RESULT pg=17.12 part=diverge step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/369B190 retained_bytes=23707384
RESULT pg=17.12 part=diverge step=at_once status: sink type=postgres initialised=true source=7723145102448250913/row_lab timeline=1 position=0/3A35108 owner=18f46f991f0a61a0-52579 generation=1
RESULT pg=17.12 part=diverge step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=diverge step=at_once status: attention the sink belongs to another source or timeline (7723145102448250913/row_lab, timeline 1) than the one that was asked (7723145102448250913/row_lab, timeline 2)
RESULT pg=17.12 part=diverge step=at_once command="cdc status" exit=1
RESULT pg=17.12 part=diverge step=at_once command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3A35108 does not name a position of the new timeline"
RESULT pg=17.12 part=diverge committed on the promoted server: 1 row 'after the promotion' at 0/36DB1A0, the sink's position is 0/3A35108
RESULT pg=17.12 part=diverge committed on the promoted server: 40000 rows of order_items 'later on the new timeline', its WAL ends at 0/3E3E890 now: after_the_sink_position
RESULT pg=17.12 part=diverge promoted, 0.87 s after the promotion: system=7723145102448250913 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=diverge step=wal_passed command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3A35108 does not name a position of the new timeline"
RESULT pg=17.12 part=diverge manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=diverge step=wal_passed_timeline_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A35108 until=0/3E3E890"
RESULT pg=17.12 part=diverge rows in the sink: 'after the promotion'=0 of 1, 'later on the new timeline'=40000 of 40000, 'only on the old primary'=20000 of 0
RESULT pg=17.12 part=diverge verifier after going on: state tables=12 source_rows=65438 events=86264 rebuilt_rows=85437 missing=0 extra=19999 different=1
RESULT pg=17.12 part=diverge the promoted server's control file names timeline 2 from 68.32 s after the promotion (checkpoint_timeout=5min, checkpoint_completion_target=0.9)
RESULT pg=17.12 part=diverge step=asked command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=17.12 part=diverge step=snapshot command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3E3E890 until=0/3E55470"
RESULT pg=17.12 part=diverge verifier after the snapshot of every table: state tables=12 source_rows=65438 events=151726 rebuilt_rows=65438 missing=0 extra=0 different=0
RESULT pg=17.12 part=diverge after the snapshot: consumer=plain table=orders source_rows=25147 rows=45146 extra=19999 missing=0 different=0 extra_ids=2,3,4,5,6,7,8,9
RESULT pg=17.12 part=diverge after the snapshot: consumer=reset table=orders source_rows=25147 rows=25147 extra=0 missing=0 different=0
RESULT pg=17.12 part=diverge keys in the sink: greatest commit_lsn of the old timeline=0/3A350D8 commit_lsn of the snapshot=0/3E5546F
PASS  diverge: the sink held 20000 rows the promoted server never had. cdc refused while the server's WAL ended before the sink's position, and refused for the timeline once the WAL had passed it, while the control file still named timeline 1 (it named timeline 2 from 68.32 s after the promotion). With the timeline set by hand, as an operator who went on regardless would, one committed row was skipped and the tables differed. A snapshot of every table made the verifier's comparison equal; a consumer that ignores SNAPSHOT_BEGIN keeps 19999 of the 20000 rows (the promoted server used the id of one again)
RESULT pg=17.12 part=clean synchronized_standby_slots=failover_b
RESULT pg=17.12 part=clean before: primary confirmed_flush_lsn=0/367B7F8 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=clean before: standby confirmed_flush_lsn=0/367B7F8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=clean promoted: system=7723145508012339233 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=clean promoted: slot confirmed_flush_lsn=0/367B7F8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=clean promoted: timeline_2_begins_at=0/3688B28 sink_position=0/3688AB0 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=17.12 part=clean step=at_once status: source id=7723145508012339233/row_lab timeline=2 wal_end=0/3688B60 version=17.12
RESULT pg=17.12 part=clean step=at_once status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/367B7F8 retained_bytes=23628600
RESULT pg=17.12 part=clean step=at_once status: sink type=postgres initialised=true source=7723145508012339233/row_lab timeline=1 position=0/3688AB0 owner=18f46faed660ac78-53044 generation=1
RESULT pg=17.12 part=clean step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=clean step=at_once status: attention the sink belongs to another source or timeline (7723145508012339233/row_lab, timeline 1) than the one that was asked (7723145508012339233/row_lab, timeline 2)
RESULT pg=17.12 part=clean step=at_once command="cdc status" exit=1
RESULT pg=17.12 part=clean after CHECKPOINT: system=7723145508012339233 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=clean step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3688AB0 does not name a position of the new timeline"
RESULT pg=17.12 part=clean step=refused status: source id=7723145508012339233/row_lab timeline=2 wal_end=0/368C860 version=17.12
RESULT pg=17.12 part=clean step=refused status: slot name=row_lab_slot exists=true wal_status=reserved active=false active_pid=0 confirmed=0/367B7F8 retained_bytes=23644216
RESULT pg=17.12 part=clean step=refused status: sink type=postgres initialised=true source=7723145508012339233/row_lab timeline=1 position=0/3688AB0 owner=18f46faed660ac78-53044 generation=1
RESULT pg=17.12 part=clean step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=clean step=refused status: attention the sink belongs to another source or timeline (7723145508012339233/row_lab, timeline 1) than the one that was asked (7723145508012339233/row_lab, timeline 2)
RESULT pg=17.12 part=clean step=refused command="cdc status" exit=1
RESULT pg=17.12 part=clean step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723145508012339233/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723145508012339233/row_lab"), timeline 2)"
RESULT pg=17.12 part=clean manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=clean after promotion: load seed=1 run=9 sessions=4 transactions=160 committed=138 rolled_back=22 failed=1 unknown=0 reconnects=0 ddl=0 seconds=2.0
RESULT pg=17.12 part=clean after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30001 events=30987 rebuilt_rows=30001 missing=0 extra=0 different=0
PASS  clean: the copy of the slot was usable, the sink was not beyond the promoted server's WAL, and with the timeline set by hand the pipeline went on and the tables are equal
ALL PASS: PostgreSQL 17.12: diverge clean
```

## Full regression

### First run: before the timeline fix and the two fixes of `ops.sh`

**`make ops`**

```text
PASS  config: a setting comes from the environment, then the file, then the default; --config before CDC_CONFIG; a password is not printed; 8 wrong settings are refused before anything is opened
PASS  names: slot ops_slot and publication ops_pub from a settings file: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (7863 events of the stream, 16429 READ)
PASS  names: state tables=28 source_rows=29512 events=30794 rebuilt_rows=29512 missing=0 extra=0 different=0
PASS  names: snapshot tables=20 done=20 reads=16429 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  names: journal transactions=1115 committed=969 rolled_back=146 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=685
PASS  names: journal transactions=550 committed=485 rolled_back=65 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  names: events from=0/21A25A8 upto=0/2547BE8 reference_transactions=485 reference_events=6462 sink_transactions=485 sink_events=6462 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  names: schemas tables=28 versions=57 events=30794 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  names: with another slot's name, --once, setup sink, status and snapshot are refused, the sink is unchanged and no slot is created
PASS  metrics: /metrics, /status, /health answer; with the sink stopped the pipeline was 198584 bytes and 6.135 s behind, then 0; 1200 rows received and committed in 3 transactions; 3 lines of statistics; 67 lines of a JSON log read
PASS  status: exit code 1 with its reason before the sink is set up, before the first start, with a table that cannot be read or has a row filter or a column list, stopped and behind, with a snapshot that waits (and the one that asked as owner), with the slot gone, with the slot invalidated; 0 while running, also after DDL (versions_since_snapshot=1); 2 without the source; --json
PASS  idle: with idle advances an hour apart and no check, a pipeline ran on for 15 s after tables were asked for; with a check every 3 s it ended as superseded after 3 s, and the next one read the tables
PASS  idle: state tables=4 source_rows=350 events=712 rebuilt_rows=350 missing=0 extra=0 different=0
PASS  kafka: slot ops_slot and publication ops_pub into topics of 3 partitions: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (11971 events of the stream, 12525 READ)
PASS  kafka: kafka topics=31 partitions=87 records=31153 events=31003 schemas=60 position=0/258F338 uncommitted=9 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  kafka: state tables=28 source_rows=29513 events=31003 rebuilt_rows=29513 missing=0 extra=0 different=0
PASS  kafka: snapshot tables=20 done=20 reads=12525 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  kafka: journal transactions=1115 committed=969 rolled_back=146 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=584
PASS  kafka: journal transactions=550 committed=485 rolled_back=65 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  kafka: events from=0/2246750 upto=0/258F338 reference_transactions=485 reference_events=6467 sink_transactions=485 sink_events=6467 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  kafka: schemas tables=28 versions=60 events=31003 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  kafka: `cdc status` reads a Kafka sink; with another slot's name, --once, setup sink, status and snapshot are refused and the sink is unchanged
PASS  online: 61 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 60 cut where transactions were running or events followed; none differs
PASS  online: the last one: boundary xmin=3814 xmax=3816 running=1 position=0/2819E08 events_after=4 state tables=20 source_rows=45655 events=47407 rebuilt_rows=45655 missing=0 extra=0 different=0
PASS  online: afterwards, with the writes stopped: state tables=20 source_rows=45663 events=47416 rebuilt_rows=45663 missing=0 extra=0 different=0
PASS  online: Kafka: 3 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 3 cut where transactions were running or events followed; none differs
PASS  online: Kafka: the last one: kafka topics=23 partitions=63 records=36927 events=36827 schemas=52 position=0/252C700 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0 later=12 waited_ms=498
PASS  online: Kafka: the last one: boundary xmin=2934 xmax=2934 running=0 position=0/24809C8 events_after=2724 state tables=20 source_rows=32929 events=34103 rebuilt_rows=32929 missing=0 extra=0 different=0
PASS  online: Kafka: afterwards, with the writes stopped: state tables=20 source_rows=45666 events=47412 rebuilt_rows=45666 missing=0 extra=0 different=0
PASS  tls: both servers refuse unencrypted connections; with sslmode=verify-full and passwords from files: the first start, a load, 1 encrypted replication connection, TLS on all connections from outside (source: 2 0, sink: 2 0 with and without)
PASS  tls: state tables=8 source_rows=947 events=1169 rebuilt_rows=947 missing=0 extra=0 different=0
PASS  tls: events from=0/19A5D00 upto=0/1A6C460 reference_transactions=131 reference_events=861 sink_transactions=131 sink_events=861 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  tls: journal transactions=145 committed=131 rolled_back=14 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  tls: a certificate of another authority (source, sink, , verifier, producer), a host the certificate does not name, an unencrypted connection, sslmode=prefer and a missing sslrootcert end the command without a retry and without a slot; sslmode=require runs; no password in the logs, `cdc config` or `cdc status`
PASS  ktls: a broker with TLS and SCRAM-SHA-256: setup, the first start with its snapshot, changes, a request for a table and the next start, `cdc status`, `cdc inspect`, and the verifier with its own client
PASS  ktls: kafka topics=7 partitions=15 records=1196 events=1176 schemas=4 position=0/19C4438 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  ktls: state tables=4 source_rows=429 events=1176 rebuilt_rows=429 missing=0 extra=0 different=0
PASS  ktls: snapshot tables=4 done=4 reads=729 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  ktls: no encryption, a certificate of another authority and a wrong password are refused (setup); no encryption is refused to the verifier; no password in the logs or `cdc config`
ALL PASS: config names metrics status idle kafka online tls ktls
```

**`make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`**

```text
PASS  4 idle advance: slot moved from 0/199C2F0 to 0/19EA900 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31409 events, state identical
PASS  9 large transaction: 100000 rows in 5 s, peak RSS 18 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131409 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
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
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1551 rolled_back=249 failed=22 unknown=0 reconnects=0 ddl=55 seconds=9.2; 186806 events, state identical; 333 transactions spilled to disk, 338 long values
PASS  load: events from=0/199C328 upto=0/44E0D10 reference_transactions=1425 reference_events=186806 sink_transactions=1425 sink_events=186806 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load: journal transactions=1674 committed=1425 rolled_back=249 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables, 275 transactions of three tables or more; schemas tables=16 versions=71 events=186806 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 5795240 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 24 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=196 source_rows=79598 events=98491 rebuilt_rows=79598 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/5790548 reference_transactions=11361 reference_events=98491 sink_transactions=11361 sink_events=98491 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=13227 committed=11361 rolled_back=1866 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=196 versions=674 events=98491 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

**`make snapshot`**

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created: Standby:RUNNING_XACTS x2 ); 18600 rows read; no session left
PASS  crash slot (after-slot): the sink had 0 0 7 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18613 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash slot: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash begun (after-sink:1): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18614 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash begun: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-open (mid-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=20095 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-open: snapshot tables=7 done=7 reads=20077 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-stored (after-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=21575 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-stored: snapshot tables=7 done=7 reads=21557 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash between (after-sink:13): the sink had 1 0 6 tables done, copying, pending; the next start read 6 tables and none that was done; 5 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18618 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash between: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-open (mid-sink:30): the sink had 6 1 0 tables done, copying, pending; the next start read 1 tables and none that was done; 13 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18632 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-open: snapshot tables=7 done=7 reads=18601 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-stored (after-sink:30): the sink had 7 0 0 tables done, copying, pending; the next start read 0 tables and none that was done; 14 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18631 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-stored: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  again: sql/sink.sql, run twice on a sink as Step 5 created it, keeps the record of 3 tables and replaces its checks (row_snapshots_made,row_snapshots_numbered,row_snapshots_state); a table asked for again and a withdrawn request are taken, three records that make no sense are not
PASS  again: refused, with the pipeline left running: before the first start, no table, an unknown flag, --all with a table, a table that does not exist, one of another schema, one that is not published
PASS  again: after ADD COLUMN with a default and RENAME COLUMN the events did not give the rows (state tables=7 source_rows=18600 events=18617 rebuilt_rows=18600 missing=0 extra=0 different=17640)
PASS  again: `cdc snapshot public.orders accounts` ended the pipeline as superseded; the next start read 2 of 7 tables; state tables=7 source_rows=18600 events=36268 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  again: one row's events (READ:created UPDATE:a READ:b UPDATE:c): the change before the request is kept, the one between request and snapshot is in the rows only, the one after the snapshot came from the stream; events from=0/20E2668 upto=0/20E3D58 reference_transactions=3 reference_events=13 sink_transactions=3 sink_events=8 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  again: snapshot tables=7 done=7 reads=36242 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  again: a table published later: 2 changes delivered and one warning, the state wrong; after `cdc snapshot public.snap_late` 103 rows read; state tables=8 source_rows=18703 events=36375 rebuilt_rows=18703 missing=0 extra=0 different=0
PASS  again: the pipeline ended after the first chunk of a table that was asked for again; the next start read it from its beginning (4 SNAPSHOT_BEGIN, 3 SNAPSHOT_END in all); state tables=8 source_rows=18702 events=55000 rebuilt_rows=18702 missing=0 extra=0 different=0
PASS  again: `cdc snapshot --all` named 8 tables and the next start read them; state tables=8 source_rows=18703 events=73719 rebuilt_rows=18703 missing=0 extra=0 different=0
PASS  again: a table dropped while its request was open: the request is withdrawn with a warning, the other table of the request is read and the pipeline goes on; state tables=7 source_rows=18602 events=90866 rebuilt_rows=18602 missing=0 extra=0 different=0
PASS  again: snapshot tables=8 done=7 reads=90812 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: run 1 before the slot (635 transactions), run 2 during the snapshot (448 of 635 in the stream), run 3 after it (638); 29393 READ events of 20 tables, up to 47 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  load: state tables=28 source_rows=66368 events=68265 rebuilt_rows=66368 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29393 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1270 rolled_back=214 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=822
PASS  load: journal transactions=740 committed=638 rolled_back=102 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27DA7F8 upto=0/2DCE050 reference_transactions=638 reference_events=19725 sink_transactions=638 sink_events=19725 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load: schemas tables=28 versions=68 events=68265 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl wait load i7 crash again
```

**`make kafka-sink`**

```text
PASS  contract: 11 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 3507 requests for a partition it had not opened yet, and the client assumed nothing
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=5 partitions=9 records=28 events=28 schemas=2 position=0/19E9980 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=7 partitions=15 records=27 events=21 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1547 rolled_back=253 failed=26 unknown=0 reconnects=0 ddl=55 seconds=9.6
PASS  load (1 partition(s)): kafka topics=19 partitions=19 records=186730 events=186730 schemas=71 position=0/4502E40 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184240 events=186730 rebuilt_rows=184240 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/4502E40 reference_transactions=1421 reference_events=186730 sink_transactions=1421 sink_events=186730 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1421 rolled_back=253 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186730 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1549 rolled_back=251 failed=25 unknown=0 reconnects=0 ddl=55 seconds=9.2
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186847 events=186761 schemas=71 position=0/4515748 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184286 events=186761 rebuilt_rows=184286 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/4515748 reference_transactions=1423 reference_events=186761 sink_transactions=1423 sink_events=186761 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1423 rolled_back=251 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 67 changed keys, 43 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186761 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=6 partitions=12 records=94 events=92 schemas=3 position=0/199D470 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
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
PASS  snapshot: run 1 before the slot (641 transactions), run 2 during the snapshot (525 of 636 in the stream), run 3 after it (642); 21975 READ events of 20 tables in 3 partitions, up to 33 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68615 events=68443 schemas=71 position=0/2E4A420 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66389 events=68443 rebuilt_rows=66389 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21975 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1277 rolled_back=207 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=752
PASS  snapshot: journal transactions=740 committed=642 rolled_back=98 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/2849628 upto=0/2E4A420 reference_transactions=642 reference_events=19748 sink_transactions=642 sink_events=19748 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68443 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=146158 events=145976 schemas=71 position=0/2E6CAB0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66440 events=145976 rebuilt_rows=66440 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=99451 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2E69DC0 upto=0/2E6CAB0 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=20 done=20 reads=99451 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
ALL PASS: contract new setup events crash batch one multi load damage snapshot
```

**`make kafka-faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (3 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 9 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 100000 rows in one transaction while the broker was frozen for 40 s; stored 50 s after the transaction, 3 restarts; peak RSS 93 MB while frozen, 93 MB in all
PASS  load: 28 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 16 times
PASS  kafka topics=231 partitions=687 records=217606 events=216592 schemas=786 position=0/7431058 uncommitted=372 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=228 source_rows=194795 events=216592 rebuilt_rows=194795 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/7431058 reference_transactions=13201 reference_events=216592 sink_transactions=13201 sink_events=216592 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=15430 committed=13200 rolled_back=2230 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=228 versions=786 events=216592 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 228 tables asked for again while the pipeline committed (the request opened the sink 2 time(s)); the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
PASS  kafka topics=231 partitions=687 records=613981 events=612053 schemas=786 position=0/872D648 uncommitted=1191 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=228 done=228 reads=294930 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=228 source_rows=294930 events=612053 rebuilt_rows=294930 missing=0 extra=0 different=0
ALL PASS: crash servers down net two big snapshot
```

**`make versions VERSIONS="15 16 18 19" CHECKS="verifier-check ops"` (**`ops` on 19 failed**)**

```text
PASS  PostgreSQL 15 verifier-check (56 s): ALL PASS
PASS  PostgreSQL 15 ops (565 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 16 verifier-check (49 s): ALL PASS
PASS  PostgreSQL 16 ops (565 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 18 verifier-check (48 s): ALL PASS
PASS  PostgreSQL 18 ops (532 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 19 verifier-check (47 s): ALL PASS
FAIL  PostgreSQL 19 ops (164 s): FAIL  idle0: the pipeline did not catch up after its snapshot
```

**The lines `ops` printed on PostgreSQL 19 in the run above**

```text
PASS  config: a setting comes from the environment, then the file, then the default; --config before CDC_CONFIG; a password is not printed; 8 wrong settings are refused before anything is opened
PASS  names: slot ops_slot and publication ops_pub from a settings file: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (7896 events of the stream, 16413 READ)
PASS  names: state tables=28 source_rows=29518 events=30825 rebuilt_rows=29518 missing=0 extra=0 different=0
PASS  names: snapshot tables=20 done=20 reads=16413 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  names: journal transactions=1115 committed=969 rolled_back=146 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=678
PASS  names: journal transactions=550 committed=486 rolled_back=64 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  names: events from=0/02451C08 upto=0/0279AAC0 reference_transactions=486 reference_events=6476 sink_transactions=486 sink_events=6476 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  names: schemas tables=28 versions=57 events=30825 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  names: with another slot's name, --once, setup sink, status and snapshot are refused, the sink is unchanged and no slot is created
PASS  metrics: /metrics, /status, /health answer; with the sink stopped the pipeline was 198584 bytes and 6.140 s behind, then 0; 1200 rows received and committed in 3 transactions; 7 lines of statistics; 67 lines of a JSON log read
PASS  status: exit code 1 with its reason before the sink is set up, before the first start, with a table that cannot be read or has a row filter or a column list, stopped and behind, with a snapshot that waits (and the one that asked as owner), with the slot gone, with the slot invalidated; 0 while running, also after DDL (versions_since_snapshot=1); 2 without the source; --json
FAIL  idle0: the pipeline did not catch up after its snapshot
```

**`make bench`**

```text
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	3.6 / 7.2 / 19.3
RESULT	idle 30s server CPU ms (source + sink)	0
RESULT	idle 30s consumer CPU ms	0
RESULT	idle 30s source WAL bytes	19120
RESULT	20000 single-row transactions: seconds	0.33
RESULT	20000 single-row transactions: rows/s	60606
RESULT	20000 single-row transactions: peak RSS MB	13
RESULT	one transaction of 200000 rows: seconds	2.30
RESULT	one transaction of 200000 rows: rows/s	86957
RESULT	one transaction of 200000 rows: peak RSS MB	13
```

### After the fixes: the timeline read from the WAL, `idle` of `ops.sh`

**`make check`**

```text
(No result lines. Exit code 0, last line `dependency rules hold`)
```

**`PG_VERSION=19 make ops` (**failed in `tls`**: the script compared the text of the position with `0/0`, and 19 writes `0/00000000`)**

```text
PASS  config: a setting comes from the environment, then the file, then the default; --config before CDC_CONFIG; a password is not printed; 8 wrong settings are refused before anything is opened
PASS  names: slot ops_slot and publication ops_pub from a settings file: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (7890 events of the stream, 16415 READ)
PASS  names: state tables=28 source_rows=29516 events=30822 rebuilt_rows=29516 missing=0 extra=0 different=0
PASS  names: snapshot tables=20 done=20 reads=16415 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  names: journal transactions=1115 committed=972 rolled_back=143 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=683
PASS  names: journal transactions=550 committed=486 rolled_back=64 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  names: events from=0/02420858 upto=0/0276CF30 reference_transactions=486 reference_events=6477 sink_transactions=486 sink_events=6477 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  names: schemas tables=28 versions=57 events=30822 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  names: with another slot's name, --once, setup sink, status and snapshot are refused, the sink is unchanged and no slot is created
PASS  metrics: /metrics, /status, /health answer; with the sink stopped the pipeline was 244656 bytes and 6.117 s behind, then 0; 1200 rows received and committed in 3 transactions; 12 lines of statistics; 67 lines of a JSON log read
PASS  status: exit code 1 with its reason before the sink is set up, before the first start, with a table that cannot be read or has a row filter or a column list, stopped and behind, with a snapshot that waits (and the one that asked as owner), with the slot gone, with the slot invalidated; 0 while running, also after DDL (versions_since_snapshot=1); 2 without the source; --json
PASS  idle: with idle advances an hour apart and no check, a pipeline ran on for 15 s after tables were asked for; with a check every 3 s it ended as superseded after 4 s, and the next one read the tables
PASS  idle: state tables=4 source_rows=350 events=712 rebuilt_rows=350 missing=0 extra=0 different=0
PASS  kafka: slot ops_slot and publication ops_pub into topics of 3 partitions: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (11955 events of the stream, 12532 READ)
PASS  kafka: kafka topics=31 partitions=87 records=31145 events=30995 schemas=60 position=0/2879380 uncommitted=1 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  kafka: state tables=28 source_rows=29516 events=30995 rebuilt_rows=29516 missing=0 extra=0 different=0
PASS  kafka: snapshot tables=20 done=20 reads=12532 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  kafka: journal transactions=1115 committed=970 rolled_back=145 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=588
PASS  kafka: journal transactions=550 committed=485 rolled_back=65 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  kafka: events from=0/02530A78 upto=0/02879380 reference_transactions=485 reference_events=6468 sink_transactions=485 sink_events=6468 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  kafka: schemas tables=28 versions=60 events=30995 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  kafka: `cdc status` reads a Kafka sink; with another slot's name, --once, setup sink, status and snapshot are refused and the sink is unchanged
PASS  online: 69 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 68 cut where transactions were running or events followed; none differs
PASS  online: the last one: boundary xmin=3655 xmax=3655 running=0 position=0/02AA9690 events_after=145 state tables=20 source_rows=45490 events=47236 rebuilt_rows=45490 missing=0 extra=0 different=0
PASS  online: afterwards, with the writes stopped: state tables=20 source_rows=45665 events=47418 rebuilt_rows=45665 missing=0 extra=0 different=0
PASS  online: Kafka: 3 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 3 cut where transactions were running or events followed; none differs
PASS  online: Kafka: the last one: kafka topics=23 partitions=63 records=36835 events=36737 schemas=49 position=0/280B320 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0 later=29 waited_ms=536
PASS  online: Kafka: the last one: boundary xmin=2803 xmax=2803 running=0 position=0/02624B40 events_after=9235 state tables=20 source_rows=26374 events=27502 rebuilt_rows=26374 missing=0 extra=0 different=0
PASS  online: Kafka: afterwards, with the writes stopped: state tables=20 source_rows=45666 events=47420 rebuilt_rows=45666 missing=0 extra=0 different=0
FAIL  tls: a refused command opened the sink
```

**`make ops`**

```text
PASS  config: a setting comes from the environment, then the file, then the default; --config before CDC_CONFIG; a password is not printed; 8 wrong settings are refused before anything is opened
PASS  names: slot ops_slot and publication ops_pub from a settings file: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (7889 events of the stream, 16417 READ)
PASS  names: state tables=28 source_rows=29518 events=30818 rebuilt_rows=29518 missing=0 extra=0 different=0
PASS  names: snapshot tables=20 done=20 reads=16417 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  names: journal transactions=1115 committed=970 rolled_back=145 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=681
PASS  names: journal transactions=550 committed=486 rolled_back=64 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  names: events from=0/2169C40 upto=0/24B0198 reference_transactions=486 reference_events=6472 sink_transactions=486 sink_events=6472 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  names: schemas tables=28 versions=57 events=30818 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  names: with another slot's name, --once, setup sink, status and snapshot are refused, the sink is unchanged and no slot is created
PASS  metrics: /metrics, /status, /health answer; with the sink stopped the pipeline was 198584 bytes and 6.135 s behind, then 0; 1200 rows received and committed in 3 transactions; 3 lines of statistics; 67 lines of a JSON log read
PASS  status: exit code 1 with its reason before the sink is set up, before the first start, with a table that cannot be read or has a row filter or a column list, stopped and behind, with a snapshot that waits (and the one that asked as owner), with the slot gone, with the slot invalidated; 0 while running, also after DDL (versions_since_snapshot=1); 2 without the source; --json
PASS  idle: with idle advances an hour apart and no check, a pipeline ran on for 15 s after tables were asked for; with a check every 3 s it ended as superseded after 3 s, and the next one read the tables
PASS  idle: state tables=4 source_rows=350 events=712 rebuilt_rows=350 missing=0 extra=0 different=0
PASS  kafka: slot ops_slot and publication ops_pub into topics of 3 partitions: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (11968 events of the stream, 12532 READ)
PASS  kafka: kafka topics=31 partitions=87 records=31167 events=31017 schemas=60 position=0/2561C08 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  kafka: state tables=28 source_rows=29521 events=31017 rebuilt_rows=29521 missing=0 extra=0 different=0
PASS  kafka: snapshot tables=20 done=20 reads=12532 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  kafka: journal transactions=1115 committed=973 rolled_back=142 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=588
PASS  kafka: journal transactions=550 committed=486 rolled_back=64 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  kafka: events from=0/2218A80 upto=0/2561C08 reference_transactions=486 reference_events=6477 sink_transactions=486 sink_events=6477 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  kafka: schemas tables=28 versions=60 events=31017 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  kafka: `cdc status` reads a Kafka sink; with another slot's name, --once, setup sink, status and snapshot are refused and the sink is unchanged
PASS  online: 62 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 61 cut where transactions were running or events followed; none differs
PASS  online: the last one: boundary xmin=3817 xmax=3817 running=0 position=0/280FBF8 events_after=11 state tables=20 source_rows=45654 events=47405 rebuilt_rows=45654 missing=0 extra=0 different=0
PASS  online: afterwards, with the writes stopped: state tables=20 source_rows=45665 events=47417 rebuilt_rows=45665 missing=0 extra=0 different=0
PASS  online: Kafka: 3 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 3 cut where transactions were running or events followed; none differs
PASS  online: Kafka: the last one: kafka topics=23 partitions=63 records=36946 events=36846 schemas=52 position=0/2542600 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0 later=16 waited_ms=518
PASS  online: Kafka: the last one: boundary xmin=2898 xmax=2903 running=1 position=0/247E8E0 events_after=2857 state tables=20 source_rows=32861 events=33989 rebuilt_rows=32861 missing=0 extra=0 different=0
PASS  online: Kafka: afterwards, with the writes stopped: state tables=20 source_rows=45664 events=47409 rebuilt_rows=45664 missing=0 extra=0 different=0
PASS  tls: both servers refuse unencrypted connections; with sslmode=verify-full and passwords from files: the first start, a load, 1 encrypted replication connection, TLS on all connections from outside (source: 2 0, sink: 2 0 with and without)
PASS  tls: state tables=8 source_rows=947 events=1169 rebuilt_rows=947 missing=0 extra=0 different=0
PASS  tls: events from=0/19A5D00 upto=0/1A6C4E8 reference_transactions=131 reference_events=861 sink_transactions=131 sink_events=861 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  tls: journal transactions=145 committed=131 rolled_back=14 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  tls: a certificate of another authority (source, sink, , verifier, producer), a host the certificate does not name, an unencrypted connection, sslmode=prefer and a missing sslrootcert end the command without a retry and without a slot; sslmode=require runs; no password in the logs, `cdc config` or `cdc status`
PASS  ktls: a broker with TLS and SCRAM-SHA-256: setup, the first start with its snapshot, changes, a request for a table and the next start, `cdc status`, `cdc inspect`, and the verifier with its own client
PASS  ktls: kafka topics=7 partitions=15 records=1196 events=1176 schemas=4 position=0/19C4438 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  ktls: state tables=4 source_rows=429 events=1176 rebuilt_rows=429 missing=0 extra=0 different=0
PASS  ktls: snapshot tables=4 done=4 reads=729 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  ktls: no encryption, a certificate of another authority and a wrong password are refused (setup); no encryption is refused to the verifier; no password in the logs or `cdc config`
ALL PASS: config names metrics status idle kafka online tls ktls
```

**`make snapshot`**

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
PASS  never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before
PASS  ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; state tables=5 source_rows=1000 events=1010 rebuilt_rows=1000 missing=0 extra=0 different=0
PASS  i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; 112 bytes of WAL (two slots created: Standby:RUNNING_XACTS x2 ); 18600 rows read; no session left
PASS  crash slot (after-slot): the sink had 0 0 7 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18613 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash slot: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash begun (after-sink:1): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18614 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash begun: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-open (mid-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=20095 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-open: snapshot tables=7 done=7 reads=20077 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash chunk-stored (after-sink:3): the sink had 0 1 6 tables done, copying, pending; the next start read 7 tables and none that was done; 0 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=21575 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash chunk-stored: snapshot tables=7 done=7 reads=21557 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash between (after-sink:13): the sink had 1 0 6 tables done, copying, pending; the next start read 6 tables and none that was done; 5 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18618 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash between: snapshot tables=7 done=7 reads=18596 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-open (mid-sink:30): the sink had 6 1 0 tables done, copying, pending; the next start read 1 tables and none that was done; 13 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18632 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-open: snapshot tables=7 done=7 reads=18601 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  crash end-stored (after-sink:30): the sink had 7 0 0 tables done, copying, pending; the next start read 0 tables and none that was done; 14 changes made meanwhile came from the stream, the others from the snapshot; state tables=7 source_rows=18596 events=18631 rebuilt_rows=18596 missing=0 extra=0 different=0
PASS  crash end-stored: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  again: sql/sink.sql, run twice on a sink as Step 5 created it, keeps the record of 3 tables and replaces its checks (row_snapshots_made,row_snapshots_numbered,row_snapshots_state); a table asked for again and a withdrawn request are taken, three records that make no sense are not
PASS  again: refused, with the pipeline left running: before the first start, no table, an unknown flag, --all with a table, a table that does not exist, one of another schema, one that is not published
PASS  again: after ADD COLUMN with a default and RENAME COLUMN the events did not give the rows (state tables=7 source_rows=18600 events=18617 rebuilt_rows=18600 missing=0 extra=0 different=17640)
PASS  again: `cdc snapshot public.orders accounts` ended the pipeline as superseded; the next start read 2 of 7 tables; state tables=7 source_rows=18600 events=36268 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  again: one row's events (READ:created UPDATE:a READ:b UPDATE:c): the change before the request is kept, the one between request and snapshot is in the rows only, the one after the snapshot came from the stream; events from=0/20E2668 upto=0/20E3D58 reference_transactions=3 reference_events=13 sink_transactions=3 sink_events=8 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  again: snapshot tables=7 done=7 reads=36242 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  again: a table published later: 2 changes delivered and one warning, the state wrong; after `cdc snapshot public.snap_late` 103 rows read; state tables=8 source_rows=18703 events=36375 rebuilt_rows=18703 missing=0 extra=0 different=0
PASS  again: the pipeline ended after the first chunk of a table that was asked for again; the next start read it from its beginning (4 SNAPSHOT_BEGIN, 3 SNAPSHOT_END in all); state tables=8 source_rows=18702 events=55000 rebuilt_rows=18702 missing=0 extra=0 different=0
PASS  again: `cdc snapshot --all` named 8 tables and the next start read them; state tables=8 source_rows=18703 events=73719 rebuilt_rows=18703 missing=0 extra=0 different=0
PASS  again: a table dropped while its request was open: the request is withdrawn with a warning, the other table of the request is read and the pipeline goes on; state tables=7 source_rows=18602 events=90866 rebuilt_rows=18602 missing=0 extra=0 different=0
PASS  again: snapshot tables=8 done=7 reads=90812 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: run 1 before the slot (639 transactions), run 2 during the snapshot (447 of 636 in the stream), run 3 after it (641); 29405 READ events of 20 tables, up to 47 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  load: state tables=28 source_rows=66388 events=68271 rebuilt_rows=66388 missing=0 extra=0 different=0
PASS  load: snapshot tables=20 done=20 reads=29405 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  load: journal transactions=1484 committed=1275 rolled_back=209 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=828
PASS  load: journal transactions=740 committed=641 rolled_back=99 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: events from=0/27D0D30 upto=0/2DE0BA8 reference_transactions=641 reference_events=19729 sink_transactions=641 sink_events=19729 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load: schemas tables=28 versions=68 events=68271 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: rows never ddl wait load i7 crash again
```

**`make versions VERSIONS="15 16 18" CHECKS="ops"`**

```text
PASS  PostgreSQL 15 ops (551 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 16 ops (588 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 18 ops (544 s): ALL PASS: config names metrics status idle kafka online tls ktls
```

**`PG_VERSION=19 make ops` (after the comparison in `tls` was fixed)**

```text
PASS  config: a setting comes from the environment, then the file, then the default; --config before CDC_CONFIG; a password is not printed; 8 wrong settings are refused before anything is opened
PASS  names: slot ops_slot and publication ops_pub from a settings file: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (7889 events of the stream, 16417 READ)
PASS  names: state tables=28 source_rows=29518 events=30824 rebuilt_rows=29518 missing=0 extra=0 different=0
PASS  names: snapshot tables=20 done=20 reads=16417 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  names: journal transactions=1115 committed=970 rolled_back=145 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=681
PASS  names: journal transactions=550 committed=486 rolled_back=64 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  names: events from=0/02451D10 upto=0/0279CE98 reference_transactions=486 reference_events=6478 sink_transactions=486 sink_events=6478 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  names: schemas tables=28 versions=57 events=30824 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  names: with another slot's name, --once, setup sink, status and snapshot are refused, the sink is unchanged and no slot is created
PASS  metrics: /metrics, /status, /health answer; with the sink stopped the pipeline was 244656 bytes and 6.135 s behind, then 0; 1200 rows received and committed in 3 transactions; 12 lines of statistics; 67 lines of a JSON log read
PASS  status: exit code 1 with its reason before the sink is set up, before the first start, with a table that cannot be read or has a row filter or a column list, stopped and behind, with a snapshot that waits (and the one that asked as owner), with the slot gone, with the slot invalidated; 0 while running, also after DDL (versions_since_snapshot=1); 2 without the source; --json
PASS  idle: with idle advances an hour apart and no check, a pipeline ran on for 15 s after tables were asked for; with a check every 3 s it ended as superseded after 3 s, and the next one read the tables
PASS  idle: state tables=4 source_rows=350 events=712 rebuilt_rows=350 missing=0 extra=0 different=0
PASS  kafka: slot ops_slot and publication ops_pub into topics of 3 partitions: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (11966 events of the stream, 12531 READ)
PASS  kafka: kafka topics=31 partitions=87 records=31141 events=30991 schemas=60 position=0/2823FE0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  kafka: state tables=28 source_rows=29508 events=30991 rebuilt_rows=29508 missing=0 extra=0 different=0
PASS  kafka: snapshot tables=20 done=20 reads=12531 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  kafka: journal transactions=1115 committed=971 rolled_back=144 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=586
PASS  kafka: journal transactions=550 committed=483 rolled_back=67 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  kafka: events from=0/024DE730 upto=0/02823FE0 reference_transactions=483 reference_events=6454 sink_transactions=483 sink_events=6454 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  kafka: schemas tables=28 versions=60 events=30991 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  kafka: `cdc status` reads a Kafka sink; with another slot's name, --once, setup sink, status and snapshot are refused and the sink is unchanged
PASS  online: 65 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 62 cut where transactions were running or events followed; none differs
PASS  online: the last one: boundary xmin=3733 xmax=3736 running=1 position=0/02A8DB90 events_after=11 state tables=20 source_rows=45649 events=47403 rebuilt_rows=45649 missing=0 extra=0 different=0
PASS  online: afterwards, with the writes stopped: state tables=20 source_rows=45664 events=47419 rebuilt_rows=45664 missing=0 extra=0 different=0
PASS  online: Kafka: 3 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 3 cut where transactions were running or events followed; none differs
PASS  online: Kafka: the last one: kafka topics=23 partitions=63 records=36806 events=36708 schemas=49 position=0/27EE8C0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0 later=30 waited_ms=509
PASS  online: Kafka: the last one: boundary xmin=2799 xmax=2799 running=0 position=0/02607788 events_after=9230 state tables=20 source_rows=26366 events=27478 rebuilt_rows=26366 missing=0 extra=0 different=0
PASS  online: Kafka: afterwards, with the writes stopped: state tables=20 source_rows=45664 events=47403 rebuilt_rows=45664 missing=0 extra=0 different=0
PASS  tls: both servers refuse unencrypted connections; with sslmode=verify-full and passwords from files: the first start, a load, 1 encrypted replication connection, TLS on all connections from outside (source: 2 0, sink: 2 0 with and without)
PASS  tls: state tables=8 source_rows=947 events=1169 rebuilt_rows=947 missing=0 extra=0 different=0
PASS  tls: events from=0/01C38868 upto=0/01D0A3D0 reference_transactions=131 reference_events=861 sink_transactions=131 sink_events=861 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  tls: journal transactions=145 committed=131 rolled_back=14 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  tls: a certificate of another authority (source, sink, , verifier, producer), a host the certificate does not name, an unencrypted connection, sslmode=prefer and a missing sslrootcert end the command without a retry and without a slot; sslmode=require runs; no password in the logs, `cdc config` or `cdc status`
PASS  ktls: a broker with TLS and SCRAM-SHA-256: setup, the first start with its snapshot, changes, a request for a table and the next start, `cdc status`, `cdc inspect`, and the verifier with its own client
PASS  ktls: kafka topics=7 partitions=15 records=1196 events=1176 schemas=4 position=0/1C55C38 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  ktls: state tables=4 source_rows=429 events=1176 rebuilt_rows=429 missing=0 extra=0 different=0
PASS  ktls: snapshot tables=4 done=4 reads=729 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  ktls: no encryption, a certificate of another authority and a wrong password are refused (setup); no encryption is refused to the verifier; no password in the logs or `cdc config`
ALL PASS: config names metrics status idle kafka online tls ktls
```

**`make check` (after the last fix)**

```text
(No result lines. Exit code 0, last line `dependency rules hold`)
```

## CI

| Commit | Content | Run | Result |
|---|---|---|---|
| `71d4d8b` | All of Phase 8 | 51758626964(pull_request), 51758586835(push) | eight jobs passed in both runs (`check`, `sim`, `verify`, `faults`, `snapshot`, `ops`, `kafka-sink`, `kafka-faults`). `ops` ran in CI for the first time |
