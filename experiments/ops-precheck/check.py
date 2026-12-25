"""Drives the server run.sh started (psql and pgbench inside the container, through
`docker exec`) and prints PASS, FAIL and RESULT lines. Standard library only.

    python3 check.py subxact|sync|async|boundary|wrap CONTAINER

What is asked (notes/v0.8-spec.md, 3.5): a verifier reads L0 = pg_current_wal_lsn(), opens a
REPEATABLE READ transaction, reads pg_current_snapshot() and the tables, reads L1, and then
picks from the change events (32-bit xid, commit LSN) those of the transactions the snapshot
saw. Three rules are compared with what the snapshot really saw (64-bit xids, known here):

  design  commit_lsn >= L0: xid precedes xmax (modulo 2^32) and is not in xip;
          commit_lsn <  L0: xid is not in xip                       (3.5 as it was written)
  xmin    d = (xid - xmin) mod 2^32; seen if d >= 2^31, or if d < xmax - xmin and xid not in xip
  naive   xid < xmax and xid not in xip, the 32-bit value compared with the 64-bit ones
"""
import collections
import os
import re
import subprocess
import sys
import threading
import time

M32 = 1 << 32
HALF = 1 << 31
END = "__END__"
CUT = "__T__"
LSNS = ("SELECT pg_current_wal_lsn() || ' ' || pg_current_wal_insert_lsn() || ' ' || "
        "pg_current_wal_flush_lsn();")
KINDS = ("write", "insert", "flush")


def lsn(text):
    high, low = text.strip().split("/")
    return (int(high, 16) << 32) | int(low, 16)


def show(value):
    return "%X/%X" % (value >> 32, value & 0xFFFFFFFF)


def psql(container):
    return ["docker", "exec", "-i", container, "psql", "-U", "postgres", "-X", "-q", "-At"]


def q(container, sql):
    """Statements in a session of their own; the lines they print."""
    done = subprocess.run(psql(container) + ["-v", "ON_ERROR_STOP=1"], input=sql,
                          capture_output=True, text=True)
    if done.returncode:
        raise SystemExit("FAIL  psql: %s\n%s" % (done.stderr.strip(), sql))
    return [line for line in done.stdout.split("\n") if line]


class Session:
    """A psql that stays open. Errors come with the output."""

    def __init__(self, container):
        self.p = subprocess.Popen(psql(container), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True, bufsize=1)

    def send(self, sql):
        self.p.stdin.write(sql + "\n\\echo " + END + "\n")
        self.p.stdin.flush()

    def read(self):
        out = []
        for line in self.p.stdout:
            line = line.rstrip("\n")
            if line == END:
                return out
            if line:
                out.append(line)
        raise SystemExit("FAIL  a session ended: %s" % out)

    def run(self, sql):
        self.send(sql)
        return self.read()

    def close(self):
        self.p.stdin.close()
        self.p.wait()


def take(session, tables=(), extra=""):
    """Steps 1 to 3 of the design in one batch: L0, the snapshot, L1, then what is read under it."""
    sql = LSNS + "\nBEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSELECT pg_current_snapshot();\n" + LSNS + "\n"
    for name in tables:
        sql += "\\echo %s\nCOPY %s TO STDOUT;\n" % (CUT, name)
    if extra:
        sql += "\\echo %s\n%s\n" % (CUT, extra)
    out = session.run(sql + "COMMIT;")
    xmin, xmax, xip = out[1].split(":")
    parts, at = [], None
    for line in out[3:]:
        if line == CUT:
            at = []
            parts.append(at)
        else:
            at.append(line)
    return {
        "l0": [lsn(x) for x in out[0].split()],
        "l1": [lsn(x) for x in out[2].split()],
        "xmin": int(xmin), "xmax": int(xmax),
        "xip": {int(x) for x in xip.split(",") if x},
        "parts": parts,
    }


def decoded(container, text_slot, out_slot, publication):
    """The slot's transactions in the order of their commits: (xid, start of the commit record,
    its end, rows). The start is pgoutput's (Begin: final_lsn), the end test_decoding's (the
    lsn of its COMMIT row); `own` is the xid inside pgoutput's Begin message."""
    starts = {}
    for line in q(container, """
        SELECT xid, encode(substring(data from 2 for 8),'hex'), encode(substring(data from 18 for 4),'hex')
        FROM pg_logical_slot_peek_binary_changes('%s',NULL,NULL,'proto_version','1','publication_names','%s')
        WHERE get_byte(data,0)=66""" % (out_slot, publication)):
        xid, final, own = line.split("|")
        starts[int(xid)] = (int(final, 16), int(own, 16))
    txs, current = [], None
    for line in q(container, "SELECT xid, lsn, data FROM pg_logical_slot_peek_changes('%s',NULL,NULL,'include-xids','1')" % text_slot):
        xid, at, data = line.split("|", 2)
        if data.startswith("BEGIN"):
            current = (int(xid), [])
        elif data.startswith("COMMIT"):
            start = starts.get(current[0], (None, None))[0]
            txs.append((current[0], start, lsn(at), current[1]))
        else:
            if int(xid) != current[0]:
                raise SystemExit("FAIL  a row of xid %s inside the transaction %d: %s" % (xid, current[0], data))
            current[1].append(data)
    return txs, starts


def design_rule(xid, commit, l0, s):
    if commit >= l0:
        return (xid - s["xmax"]) % M32 >= HALF and xid not in s["xip32"]
    return xid not in s["xip32"]


def xmin_rule(xid, s):
    d = (xid - s["xmin"]) % M32
    return d >= HALF or (d < s["xmax"] - s["xmin"] and xid not in s["xip32"])


def naive_rule(xid, s):
    return xid < s["xmax"] and xid not in s["xip"]


# ---------------------------------------------------------------------------------------------
# P1: subtransactions


def subxact(c):
    bad = []
    version = int(q(c, "SHOW server_version_num")[0]) // 10000
    q(c, """CREATE TABLE sx(id int PRIMARY KEY, who text);
            CREATE PUBLICATION sx_pub FOR TABLE sx;
            SELECT pg_create_logical_replication_slot('sx_txt','test_decoding');
            SELECT pg_create_logical_replication_slot('sx_out','pgoutput');""")
    verifier, other = Session(c), Session(c)

    def xids(session, rows):
        top = int(session.run("SELECT pg_current_xact_id();")[0])
        subs = {int(x) for x in session.run("SELECT DISTINCT xmin FROM sx WHERE id IN (%s);" % rows)}
        return top, subs

    def overflowed(session):
        if version < 16:
            return "?"
        pid = session.run("SELECT pg_backend_pid();")[0]
        return q(c, """SELECT s.subxact_count || '/' || s.subxact_overflowed FROM pg_stat_get_backend_idset() b,
                       pg_stat_get_backend_subxact(b) s WHERE pg_stat_get_backend_pid(b) = %s""" % pid)[0]

    def expect(what, ok, detail):
        print("RESULT subxact %s: %s" % (what, detail))
        if not ok:
            bad.append(what)

    # 1. A savepoint that was rolled back, on a server where nothing else runs: the xid of the
    # subtransaction is the newest one that ended, so xmax is beyond the top-level xid.
    s1 = Session(c)
    s1.run("BEGIN; INSERT INTO sx VALUES (1,'top'); SAVEPOINT a; INSERT INTO sx VALUES (2,'sub');")
    top1, sub1 = xids(s1, "2")
    s1.run("ROLLBACK TO SAVEPOINT a;")
    s = take(verifier)
    expect("rolled back savepoint", top1 in s["xip"] and not sub1 & s["xip"] and s["xmax"] > top1,
           "top=%d sub=%s snapshot=%d:%d:%s; the top-level xid is listed, xmax is past it"
           % (top1, sorted(sub1), s["xmin"], s["xmax"], sorted(s["xip"])))

    # 2. The first statement that writes is inside a savepoint: the top-level xid comes first.
    s2 = Session(c)
    s2.run("BEGIN; SAVEPOINT a; INSERT INTO sx VALUES (10,'a'); SAVEPOINT b; INSERT INTO sx VALUES (11,'b');")
    top2, sub2 = xids(s2, "10,11")
    expect("first write in a savepoint", len(sub2) == 2 and top2 < min(sub2),
           "top=%d subs=%s; the top-level xid is the smaller one" % (top2, sorted(sub2)))

    # 3. More than 64 subtransactions (the cache of a backend overflows), by PL/pgSQL
    # EXCEPTION blocks and by SAVEPOINT.
    s3 = Session(c)
    s3.run("""BEGIN; INSERT INTO sx VALUES (20,'top');
              DO $$ BEGIN FOR i IN 21..90 LOOP
                BEGIN INSERT INTO sx VALUES (i,'plpgsql'); EXCEPTION WHEN division_by_zero THEN NULL; END;
              END LOOP; END $$;""")
    top3, sub3 = xids(s3, ",".join(str(i) for i in range(21, 91)))
    s4 = Session(c)
    s4.run("BEGIN; INSERT INTO sx VALUES (100,'top');" +
           "".join(" SAVEPOINT s%d; INSERT INTO sx VALUES (%d,'savepoint');" % (i, i) for i in range(101, 171)))
    top4, sub4 = xids(s4, ",".join(str(i) for i in range(101, 171)))
    flags = "%s %s" % (overflowed(s3), overflowed(s4))
    expect("70 subtransactions", len(sub3) == 70 and len(sub4) == 70 and top3 < min(sub3) and top4 < min(sub4)
           and (version < 16 or flags == "64/true 64/true"),
           "plpgsql top=%d subs=%d..%d, savepoints top=%d subs=%d..%d, cached subxids/overflowed of the two backends: %s"
           % (top3, min(sub3), max(sub3), top4, min(sub4), max(sub4), flags))

    # 4. Another transaction commits after all of them, so that xmax is past every subxid.
    last = int(other.run("INSERT INTO sx VALUES (1000,'other') RETURNING xmin;")[0])
    s = take(verifier, extra="SELECT count(*) FROM sx;")
    tops, subs = {top1, top2, top3, top4}, sub1 | sub2 | sub3 | sub4
    expect("snapshot with four open transactions", s["xip"] == tops and s["xmax"] == last + 1 and s["parts"][0] == ["1"],
           "snapshot=%d:%d:%s rows seen=%s; xip is exactly the four top-level xids %s, none of the %d subxids below xmax"
           % (s["xmin"], s["xmax"], sorted(s["xip"]), s["parts"][0][0], sorted(tops), len(subs)))

    # 5. What the slot says after they committed: every row under the top-level xid.
    for session in (s1, s2, s3, s4):
        session.run("COMMIT;")
        session.close()
    txs, starts = decoded(c, "sx_txt", "sx_out", "sx_pub")
    by_xid = {xid: len(rows) for xid, _, _, rows in txs}
    want = {top1: 1, top2: 2, top3: 71, top4: 71, last: 1}
    own = {xid: begin[1] for xid, begin in starts.items()}
    expect("decoded", by_xid == want and own == {x: x for x in want},
           "test_decoding rows per xid %s; xid of pgoutput's Begin messages %s; no subxid appears"
           % (sorted(by_xid.items()), sorted(own.values())))
    q(c, "SELECT pg_drop_replication_slot('sx_txt'); SELECT pg_drop_replication_slot('sx_out');")
    print("%s subxact: pg_current_snapshot() lists top-level xids only, also after the subxid cache overflowed; "
          "a subxid moves xmax but is never in xip; the slot reports every change under the top-level xid%s"
          % ("FAIL" if bad else "PASS", " (wrong: %s)" % ", ".join(bad) if bad else ""))
    return bool(bad)


# ---------------------------------------------------------------------------------------------
# P3, the cases that can be made on purpose: prepared transactions, and a commit that is in
# the WAL but not finished (it waits for a synchronous standby that does not exist).


def sync(c):
    bad = []
    q(c, """CREATE TABLE sy(id int PRIMARY KEY);
            CREATE PUBLICATION sy_pub FOR TABLE sy;
            SELECT pg_create_logical_replication_slot('sy_txt','test_decoding');
            SELECT pg_create_logical_replication_slot('sy_out','pgoutput');""")
    verifier, other = Session(c), Session(c)
    snaps = []

    def snapshot(name, row):
        s = take(verifier, extra="SELECT count(*) FROM sy WHERE id = %d;" % row)
        s["name"], s["sees"], s["xip32"] = name, s["parts"][0] == ["1"], {x % M32 for x in s["xip"]}
        snaps.append(s)
        return s

    # A prepared transaction: first as the newest xid, then with a newer one that ended.
    a = Session(c)
    a.run("BEGIN; INSERT INTO sy VALUES (1);")
    prepared = int(a.run("SELECT pg_current_xact_id();")[0])
    a.run("PREPARE TRANSACTION 'ops1';")
    p1 = snapshot("prepared, newest xid", 1)
    other.run("INSERT INTO sy VALUES (2);")
    p2 = snapshot("prepared, a newer xid committed", 1)
    a.run("COMMIT PREPARED 'ops1';")
    p3 = snapshot("after COMMIT PREPARED", 1)

    # A commit whose record is written and flushed while the transaction is still in progress.
    q(c, "ALTER SYSTEM SET synchronous_standby_names = 'ops_precheck_none'; SELECT pg_reload_conf();")
    time.sleep(1)
    b = Session(c)
    b.run("BEGIN; INSERT INTO sy VALUES (10);")
    waiting = int(b.run("SELECT pg_current_xact_id();")[0])
    pid = b.run("SELECT pg_backend_pid();")[0]
    b.send("COMMIT;")
    event = ""
    for _ in range(50):
        time.sleep(0.1)
        event = "".join(q(c, "SELECT wait_event FROM pg_stat_activity WHERE pid = %s" % pid))
        if event == "SyncRep":
            break
    w1 = snapshot("commit waits, newest xid", 10)
    other.run("BEGIN; INSERT INTO sy VALUES (11); ROLLBACK;")
    w2 = snapshot("commit waits, a newer xid rolled back", 10)
    q(c, "ALTER SYSTEM RESET synchronous_standby_names; SELECT pg_reload_conf();")
    b.read()
    w3 = snapshot("after the commit ended", 10)

    txs, _ = decoded(c, "sy_txt", "sy_out", "sy_pub")
    commit = {xid: (start, end) for xid, start, end, _ in txs}
    for s, xid in ((p1, prepared), (p2, prepared), (p3, prepared), (w1, waiting), (w2, waiting), (w3, waiting)):
        start, end = commit[xid]
        where = "in xip" if xid in s["xip"] else ">= xmax" if xid >= s["xmax"] else "below xmax, not in xip"
        rules = "design=%s xmin=%s" % tuple("seen" if r else "not seen" for r in
                                            (design_rule(xid, start, s["l0"][0], s), xmin_rule(xid, s)))
        print("RESULT sync %s: xid=%d %s (snapshot %d:%d:%s), the snapshot %s the row; commit record %s..%s, "
              "L0=%s L1=%s: the commit is %s L0 and %s L1; rules: %s"
              % (s["name"], xid, where, s["xmin"], s["xmax"], sorted(s["xip"]),
                 "sees" if s["sees"] else "does not see", show(start), show(end), show(s["l0"][0]), show(s["l1"][0]),
                 "before" if end <= s["l0"][0] else "after", "before" if end <= s["l1"][0] else "after", rules))
        s["design"], s["rule"], s["end"] = design_rule(xid, start, s["l0"][0], s), xmin_rule(xid, s), end
    facts = [
        ("a prepared transaction is not seen and is in xip once a newer xid ended",
         not p1["sees"] and prepared >= p1["xmax"] and not p2["sees"] and prepared in p2["xip"] and p3["sees"]),
        ("the commit of a prepared transaction is after L1 of the snapshots before it",
         p1["end"] > max(p1["l1"]) and p2["end"] > max(p2["l1"]) and p3["end"] <= min(p3["l1"])),
        ("the backend waited for the standby", event == "SyncRep"),
        ("a commit that is flushed before L0 is not seen while it waits",
         not w1["sees"] and not w2["sees"] and w1["end"] <= min(w1["l0"]) and w2["end"] <= min(w2["l0"]) and w3["sees"]),
        ("that transaction is >= xmax when it is the newest, in xip after a newer one ended",
         waiting >= w1["xmax"] and waiting not in w1["xip"] and waiting in w2["xip"]),
        ("the rule by xmin is right in all six", all(s["rule"] == s["sees"] for s in snaps)),
    ]
    for what, ok in facts:
        if not ok:
            bad.append(what)
    wrong = [s["name"] for s in snaps if s["design"] != s["sees"]]
    print("RESULT sync the rule of 3.5 as written is wrong in %d of 6 snapshots%s"
          % (len(wrong), ": " + "; ".join(wrong) if wrong else ""))
    q(c, "SELECT pg_drop_replication_slot('sy_txt'); SELECT pg_drop_replication_slot('sy_out');")
    print("%s sync: %s" % ("FAIL" if bad else "PASS",
                           "wrong: " + "; ".join(bad) if bad else "; ".join(what for what, _ in facts)))
    return bool(bad)


# ---------------------------------------------------------------------------------------------
# P3: which position is past every commit the snapshot saw, when a commit does not wait for
# its flush (synchronous_commit = off).


def asynchronous(c):
    bad = False
    q(c, """CREATE TABLE asy(id int PRIMARY KEY);
            SELECT pg_create_logical_replication_slot('asy_txt','test_decoding');""")
    rounds = int(os.environ.get("ASYNC_ROUNDS", "200"))
    taken = []
    for delay in ("200ms", "10s"):
        q(c, "ALTER SYSTEM SET wal_writer_delay = '%s'; SELECT pg_reload_conf();" % delay)
        time.sleep(1)
        session = Session(c)
        session.run("SET synchronous_commit = off;")
        for _ in range(rounds):
            i = len(taken)
            session.send("INSERT INTO asy VALUES (%d);" % i)
            session.read()
            s = take(session, extra="SELECT count(*) FROM asy WHERE id = %d;" % i)
            s["delay"] = delay
            taken.append(s)
        session.close()
    q(c, "ALTER SYSTEM RESET wal_writer_delay; SELECT pg_reload_conf(); CREATE TABLE asy_end(); ")
    ends, rows = [], 0
    for line in q(c, "SELECT lsn, data FROM pg_logical_slot_peek_changes('asy_txt',NULL,NULL)"):
        at, data = line.split("|", 1)
        if data.startswith("BEGIN"):
            rows = 0
        elif data.startswith("COMMIT"):
            if rows:
                ends.append(lsn(at))
        else:
            rows += 1
    if len(ends) != len(taken):
        raise SystemExit("FAIL  async: %d commits decoded, %d made" % (len(ends), len(taken)))
    for delay in ("200ms", "10s"):
        behind, unseen, n = [0, 0, 0], 0, 0
        for s, end in zip(taken, ends):
            if s["delay"] != delay:
                continue
            n += 1
            unseen += s["parts"][0] != ["1"]
            for k in range(3):
                behind[k] += s["l1"][k] < end
        print("RESULT async wal_writer_delay=%s: %d commits with synchronous_commit=off, each followed by a snapshot "
              "that saw it (not seen: %d); L1 was before the end of the commit record: pg_current_wal_lsn()=%d "
              "pg_current_wal_insert_lsn()=%d pg_current_wal_flush_lsn()=%d"
              % (delay, n, unseen, behind[0], behind[1], behind[2]))
        bad = bad or unseen or behind[1] or (delay == "10s" and not (behind[0] and behind[2]))
    q(c, "SELECT pg_drop_replication_slot('asy_txt');")
    print("%s async: only pg_current_wal_insert_lsn() is past every commit the snapshot saw; the write and the "
          "flush position are behind a commit that did not wait for its flush" % ("FAIL" if bad else "PASS"))
    return bool(bad)


# ---------------------------------------------------------------------------------------------
# P2, P3, P4: snapshots under load


KEYS = 2000
SETUP = """
CREATE TABLE k(id int PRIMARY KEY, v int NOT NULL);
INSERT INTO k SELECT g, 0 FROM generate_series(1, 1000) g;
CREATE TABLE n(a int NOT NULL, b int NOT NULL);
ALTER TABLE n REPLICA IDENTITY FULL;
CREATE INDEX ON n(a);
INSERT INTO n SELECT g, 0 FROM generate_series(1, 300) g;
CREATE FUNCTION bump(i int, r int) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  BEGIN
    UPDATE k SET v = v + 1 WHERE id = i;
    IF r <= 50 THEN RAISE EXCEPTION 'undo'; END IF;
  EXCEPTION WHEN raise_exception THEN
    UPDATE k SET v = v + 1 WHERE id = i % 2000 + 1;
  END;
END $$;
CREATE PUBLICATION ops_pub FOR TABLE k, n;
SELECT pg_create_logical_replication_slot('ops_txt','test_decoding');
SELECT pg_create_logical_replication_slot('ops_out','pgoutput');
"""
HEAD = """\\set id random(1, 2000)
\\set id2 random(1, 2000)
\\set r random(1, 100)
\\set na random(1, 300)
\\set nb random(301, 400)
\\set ms random(200, 1500)
"""
SCRIPTS = {
    # several statements on both tables
    "a": """BEGIN;
INSERT INTO k VALUES (:id, 0) ON CONFLICT (id) DO UPDATE SET v = k.v + 1;
UPDATE k SET v = v + 1 WHERE id = :id2;
DELETE FROM k WHERE id = (:id * 7) % 2000 + 1 AND :r <= 20;
INSERT INTO n VALUES (:na, :r);
UPDATE n SET b = b + 1 WHERE a = (:na * 3) % 300 + 1 AND :r <= 50;
DELETE FROM n WHERE a = (:na * 5) % 300 + 1 AND :r <= 40;
COMMIT;
""",
    # savepoints, one rolled back, and a PL/pgSQL block that catches an error
    "s": """BEGIN;
SAVEPOINT a;
INSERT INTO k VALUES (:id, 0) ON CONFLICT (id) DO UPDATE SET v = k.v + 1;
SAVEPOINT b;
INSERT INTO n VALUES (:nb, :r);
UPDATE k SET v = v + 1 WHERE id = :id;
ROLLBACK TO SAVEPOINT b;
DELETE FROM n WHERE a = :nb AND :r <= 60;
INSERT INTO n VALUES (:nb, -:r);
RELEASE SAVEPOINT a;
SELECT bump(:id, :r);
COMMIT;
""",
    # rolled back
    "r": """BEGIN;
INSERT INTO k VALUES (:id, 0) ON CONFLICT (id) DO UPDATE SET v = k.v + 1;
INSERT INTO n VALUES (:na, 1000);
ROLLBACK;
""",
    # a commit that does not wait for its flush
    "o": """BEGIN;
SET LOCAL synchronous_commit = off;
UPDATE k SET v = v + 1 WHERE id = :id;
INSERT INTO n VALUES (:na, :r);
COMMIT;
""",
    # prepared, committed or rolled back at once
    "p": """BEGIN;
UPDATE k SET v = v + 1 WHERE id = :id;
INSERT INTO n VALUES (:na, :r);
PREPARE TRANSACTION 'p:client_id';
COMMIT PREPARED 'p:client_id';
""",
    "q": """BEGIN;
UPDATE k SET v = v + 1 WHERE id = :id;
PREPARE TRANSACTION 'p:client_id';
ROLLBACK PREPARED 'p:client_id';
""",
    # open for 0.2 to 1.5 s, across several snapshots
    "l": """BEGIN;
UPDATE k SET v = v + 1 WHERE id = :id;
SAVEPOINT a;
INSERT INTO n VALUES (:na, :r);
\\sleep :ms ms
UPDATE k SET v = v + 1 WHERE id = :id2;
COMMIT;
""",
    "m": """BEGIN;
UPDATE k SET v = v + 1 WHERE id = :id;
PREPARE TRANSACTION 'm:client_id';
\\sleep :ms ms
COMMIT PREPARED 'm:client_id';
""",
}
FAST = "-f /tmp/a.sql@10 -f /tmp/s.sql@4 -f /tmp/r.sql@2 -f /tmp/o.sql@3 -f /tmp/p.sql@2 -f /tmp/q.sql@1"
SLOW = "-f /tmp/l.sql@2 -f /tmp/m.sql@1"
PAIR = re.compile(r"\[integer\]:(-?\d+)")


def change(data):
    """A row of test_decoding as (table, operation, numbers)."""
    table = data[13]  # "table public.k: ..."
    op = data[16]
    return table, op, tuple(int(x) for x in PAIR.findall(data))


def apply(k, n, changes):
    """Applies changes strictly: an INSERT of a key that is there, a change of a row that is
    not, or an UPDATE of k that is not one step from the row's value is counted."""
    broken = 0
    for table, op, v in changes:
        if table == "k":
            if op == "I":
                broken += v[0] in k
                k[v[0]] = v[1]
            elif op == "U":
                broken += k.get(v[0]) != v[1] - 1
                k[v[0]] = v[1]
            else:
                broken += v[0] not in k
                k.pop(v[0], None)
        else:
            if op != "I":
                old = (v[0], v[1])
                broken += n[old] <= 0
                n[old] -= 1
                if n[old] <= 0:
                    del n[old]
            if op != "D":
                n[(v[-2], v[-1])] += 1
    return broken


def tables(s):
    k = {}
    for line in s["parts"][0]:
        key, value = line.split("\t")
        k[int(key)] = int(value)
    n = collections.Counter()
    for line in s["parts"][1]:
        a, b = line.split("\t")
        n[(int(a), int(b))] += 1
    return k, n


def load(c, name):
    count = int(os.environ.get("SNAPSHOTS", "40"))
    gap = int(os.environ.get("GAP_MS", "100")) / 1000
    clients = os.environ.get("CLIENTS", "12")
    q(c, SETUP)
    for script, text in SCRIPTS.items():
        subprocess.run(["docker", "exec", "-i", c, "sh", "-c", "cat > /tmp/%s.sql" % script],
                       input=HEAD + text, text=True, check=True)
    verifier = Session(c)
    base = take(verifier, ("k", "n"))
    period = count * (gap + 0.03)
    seconds = int(period) + 6 + (15 if name == "wrap" else 0)

    def bench(args):
        return subprocess.Popen(["docker", "exec", c, "sh", "-c", "pgbench -U postgres -n -T %d %s postgres" % (seconds, args)],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    # Now and then every commit waits, for STALL_MS, for a synchronous standby that does not
    # exist: its record is flushed, the transaction is still in progress. Without a standby
    # this state lasts as long as one flush; a snapshot seldom meets it.
    stall = int(os.environ.get("STALL_MS", "300")) / 1000
    done = threading.Event()

    def stalls():
        while stall and not done.wait(1.0):
            q(c, "ALTER SYSTEM SET synchronous_standby_names = 'ops_precheck_none'; SELECT pg_reload_conf();")
            done.wait(stall)
            q(c, "ALTER SYSTEM RESET synchronous_standby_names; SELECT pg_reload_conf();")

    fast, slow = bench("-c %s -j 4 %s" % (clients, FAST)), bench("-c 4 " + SLOW)
    staller = threading.Thread(target=stalls)
    time.sleep(0.5 if name == "wrap" else 2)
    staller.start()
    snaps = []
    try:
        # The snapshots of `wrap` begin when, at the speed the load had in the last half
        # second, 2^32 is a third of their period away.
        seen = collections.deque()
        while name == "wrap":
            now = time.time()
            xmax = int(verifier.run("SELECT pg_snapshot_xmax(pg_current_snapshot());")[0])
            seen.append((now, xmax))
            while now - seen[0][0] > 0.5:
                seen.popleft()
            then, before = seen[0]
            if now - then >= 0.4 and (M32 - xmax) * (now - then) <= (xmax - before) * period / 3:
                break
            time.sleep(0.02)
        while len(snaps) < count:
            snaps.append(take(verifier, ("k", "n")))
            time.sleep(gap)
    finally:
        done.set()
        staller.join()
    still = fast.poll() is None and slow.poll() is None
    summary = []
    for p in (fast, slow):
        out = p.communicate()[0].split("SQL script")[0]
        summary.append(" ".join(re.findall(r"(?:number of transactions actually processed|number of failed transactions|tps)\s*[:=]\s*\S+", out)))
        if "aborted" in out:
            print("RESULT %s pgbench: %s" % (name, " | ".join(x for x in out.split("\n") if "aborted" in x or "ERROR" in x)[:600]))
    q(c, "CHECKPOINT;")
    final = take(verifier, ("k", "n"))
    txs, starts = decoded(c, "ops_txt", "ops_out", "ops_pub")
    q(c, "SELECT pg_drop_replication_slot('ops_txt'); SELECT pg_drop_replication_slot('ops_out');")
    print("RESULT %s load: %s clients + 4 with long transactions for %d s, commits held for %d ms every second; pgbench: %s; long: %s; the load ran until the last snapshot: %s"
          % (name, clients, seconds, stall * 1000, summary[0], summary[1], still))
    return analyse(name, base, snaps, final, txs, starts) or not still


def analyse(name, base, snaps, final, raw, starts):
    # The 64-bit xid of every decoded transaction, from the snapshot before the load: all of
    # them are within 2^31 of it. This is what the rules, which get 32 bits, are judged by.
    anchor = base["xmax"]
    txs = []
    for xid, start, end, rows in raw:
        full = anchor + ((xid - anchor + HALF) % M32 - HALF)
        txs.append((xid, full, start, end, [change(r) for r in rows]))
    with_changes = sum(1 for t in txs if t[4])
    own_differs = sum(1 for xid, begin in starts.items() if begin[1] != xid)
    missing_begin = sum(1 for t in txs if t[4] and t[2] is None)

    k, n = tables(base)
    at = 0  # the transactions before this one are applied to k, n
    c = collections.Counter()
    hidden = []
    for s in snaps:
        xmin, xmax, xip = s["xmin"], s["xmax"], s["xip"]
        rule_s = {"xmin": xmin, "xmax": xmax, "xip32": {x % M32 for x in xip}, "xip": xip}
        l0, l1 = s["l0"], s["l1"]
        seen, first_unseen, last_seen_end, last_seen_start = [], None, 0, 0
        wrong = collections.Counter()
        late = [0, 0, 0]
        late_start = [0, 0, 0]
        early = collections.Counter()
        extra = []  # what the rule of 3.5 takes for seen and the snapshot did not see
        for j, (xid, full, start, end, changes) in enumerate(txs):
            truth = full < xmax and full not in xip
            if truth:
                if j >= at:
                    seen.append(j)
                for i in range(3):
                    late[i] += end > l1[i]
                    late_start[i] += start is not None and start > l1[i]
            else:
                if first_unseen is None:
                    first_unseen = j
                if end <= l1[1]:
                    early["before_l1"] += 1
                if end <= l0[0]:
                    early["end_before_l0_in_xip" if full in xip else "end_before_l0_past_xmax"] += 1
                if start is not None and start < l0[0]:
                    early["start_before_l0_in_xip" if full in xip else "start_before_l0_past_xmax"] += 1
            if not changes:
                continue
            as_designed = design_rule(xid, end if start is None else start, l0[0], rule_s)
            wrong["design_start"] += as_designed != truth
            wrong["design_missed"] += truth and not as_designed
            if as_designed and not truth:
                extra.append(j)
            wrong["design_end"] += design_rule(xid, end, l0[0], rule_s) != truth
            wrong["xmin"] += xmin_rule(xid, rule_s) != truth
            wrong["naive"] += naive_rule(xid, rule_s) != truth
        if first_unseen is None:
            first_unseen = len(txs)
        # Keep the last transaction with changes before the first unseen one out of the base,
        # so that "one fewer" can leave it out.
        upto = first_unseen
        while upto > at and not txs[upto - 1][4]:
            upto -= 1
        upto = max(at, upto - 1)
        for j in range(at, upto):
            if apply(k, n, txs[j][4]):
                raise SystemExit("FAIL  %s: the decoded stream does not apply to the table at transaction %d" % (name, j))
        at = upto
        chosen = [j for j in seen if j >= at and txs[j][4]]
        want = tables(s)

        def replay(indexes):
            rk, rn = dict(k), collections.Counter(n)
            broken = sum(apply(rk, rn, txs[j][4]) for j in indexes)
            return (rk, rn) == want and not broken

        equal = replay(chosen)
        c["snapshots"] += 1
        c["equal"] += equal
        c["xip"] += bool(xip)
        c["xip_max"] = max(c["xip_max"], len(xip))
        c["span_max"] = max(c["span_max"], xmax - xmin)
        c["after_wrap"] += xmin >= M32
        c["xmax_after_wrap"] += xmax >= M32
        c["before_wrap"] += xmax < M32
        for key in ("before_l1", "end_before_l0_in_xip", "end_before_l0_past_xmax",
                    "start_before_l0_in_xip", "start_before_l0_past_xmax"):
            c[key] += early[key]
            c["snaps_" + key] += bool(early[key])
        for i in range(3):
            c["late_" + KINDS[i]] += late[i]
            c["snaps_late_" + KINDS[i]] += bool(late[i])
            c["late_start_" + KINDS[i]] += late_start[i]
        for key in ("design_start", "design_end", "xmin", "naive"):
            c["wrong_" + key] += wrong[key]
            c["snaps_wrong_" + key] += bool(wrong[key])
        c["design_missed"] += wrong["design_missed"]
        if extra:
            c["design_tried"] += 1
            c["design_found"] += not replay(sorted(chosen + extra))
        # Teeth: the last seen transaction left out; the first unseen one added.
        if chosen:
            c["fewer_tried"] += 1
            if replay(chosen[:-1]):
                hidden.append(("left out", txs[chosen[-1]][4]))
            else:
                c["fewer_seen"] += 1
        more = next((j for j in range(first_unseen, len(txs)) if txs[j][4] and not
                     (txs[j][1] < xmax and txs[j][1] not in xip)), None)
        if more is not None:
            near = txs[more][3] <= l1[1]
            c["more_tried"] += 1
            c["more_near_tried"] += near
            if replay(sorted(chosen + [more])):
                hidden.append(("added", txs[more][4]))
            else:
                c["more_seen"] += 1
                c["more_near_seen"] += near
    # Everything applied must give the table as it was after the load.
    for j in range(at, len(txs)):
        apply(k, n, txs[j][4])
    whole = (k, n) == tables(final)

    print("RESULT %s decoded: %d transactions, %d with changes; xids %d..%d (64 bits), snapshots %d (before 2^32: %d, "
          "across it: %d, after it: %d); pgoutput's Begin xid differs from the slot's in %d, a transaction with "
          "changes without a Begin: %d; all of them applied give the final table: %s"
          % (name, len(txs), with_changes, min(t[1] for t in txs), max(t[1] for t in txs), c["snapshots"],
             c["before_wrap"], c["snapshots"] - c["before_wrap"] - c["after_wrap"], c["after_wrap"], own_differs,
             missing_begin, whole))
    print("RESULT %s snapshots: xip not empty in %d of %d (largest %d, xmax - xmin at most %d); a transaction the "
          "snapshot did not see with its commit record before L1 (insert) in %d snapshots (%d transactions)"
          % (name, c["xip"], c["snapshots"], c["xip_max"], c["span_max"], c["snaps_before_l1"], c["before_l1"]))
    print("RESULT %s P2 rebuilt from the transactions the snapshot saw (xid < xmax, not in xip; 64 bits): equal to "
          "the copy in %d of %d; the last seen one left out: found in %d of %d; the first unseen one added: found in "
          "%d of %d (of these, added ones committed before L1: found in %d of %d)"
          % (name, c["equal"], c["snapshots"], c["fewer_seen"], c["fewer_tried"], c["more_seen"], c["more_tried"],
             c["more_near_seen"], c["more_near_tried"]))
    print("RESULT %s P2 rebuilt from the transactions the rule of 3.5 as written picks (commit_lsn = start of the "
          "commit record): it picked a transaction the snapshot did not see in %d snapshots, and the tables then "
          "differed from the copy in %d of them; it left out a seen one %d times"
          % (name, c["design_tried"], c["design_found"], c["design_missed"]))
    for kind, changes in hidden[:6]:
        print("RESULT %s not found: %s a transaction with the changes %s" % (name, kind, changes[:8]))
    print("RESULT %s P3 seen transactions whose commit record ends after L1 [snapshots/transactions]: "
          "pg_current_wal_lsn()=%d/%d pg_current_wal_insert_lsn()=%d/%d pg_current_wal_flush_lsn()=%d/%d; "
          "whose commit record starts after L1: %d %d %d"
          % (name, c["snaps_late_write"], c["late_write"], c["snaps_late_insert"], c["late_insert"],
             c["snaps_late_flush"], c["late_flush"], c["late_start_write"], c["late_start_insert"], c["late_start_flush"]))
    print("RESULT %s P3 unseen transactions whose commit record ends before L0 = pg_current_wal_lsn() "
          "[snapshots/transactions]: in xip %d/%d, xid >= xmax %d/%d; whose commit record starts before L0: "
          "in xip %d/%d, xid >= xmax %d/%d"
          % (name, c["snaps_end_before_l0_in_xip"], c["end_before_l0_in_xip"],
             c["snaps_end_before_l0_past_xmax"], c["end_before_l0_past_xmax"],
             c["snaps_start_before_l0_in_xip"], c["start_before_l0_in_xip"],
             c["snaps_start_before_l0_past_xmax"], c["start_before_l0_past_xmax"]))
    print("RESULT %s rules on 32-bit xids, wrong about a transaction with changes [snapshots/transactions]: "
          "design (commit_lsn = start of the commit record) %d/%d, design (commit_lsn = its end) %d/%d, "
          "xmin %d/%d, naive %d/%d"
          % (name, c["snaps_wrong_design_start"], c["wrong_design_start"], c["snaps_wrong_design_end"],
             c["wrong_design_end"], c["snaps_wrong_xmin"], c["wrong_xmin"], c["snaps_wrong_naive"], c["wrong_naive"]))
    bad = []
    if not whole:
        bad.append("the decoded stream does not give the final table")
    if c["equal"] != c["snapshots"]:
        bad.append("the transactions the snapshot saw do not give its tables")
    if c["wrong_xmin"]:
        bad.append("the rule by xmin differs from what the snapshot saw")
    if c["late_insert"]:
        bad.append("a seen commit is after pg_current_wal_insert_lsn()")
    if not c["fewer_seen"] or not c["more_seen"]:
        bad.append("the comparison cannot tell a wrong choice")
    if not c["xip"] or not c["before_l1"]:
        bad.append("no snapshot with a transaction in progress, or none with an unseen commit before L1")
    if own_differs or missing_begin:
        bad.append("pgoutput and test_decoding disagree about xids")
    if name == "wrap" and not (c["before_wrap"] and c["xmax_after_wrap"] and c["wrong_naive"]):
        bad.append("the snapshots are not on both sides of 2^32, or the 32-bit value compared as it is was never wrong")
    print("%s %s: %s" % ("FAIL" if bad else "PASS", name, "; ".join(bad) if bad else
                         "the set (xmin, xmax, xip) is an exact boundary in %d snapshots; the rule by xmin picks it "
                         "from 32-bit xids; pg_current_wal_insert_lsn() after the snapshot is past every commit it saw"
                         % c["snapshots"]))
    return bool(bad)


if __name__ == "__main__":
    part, container = sys.argv[1], sys.argv[2]
    run = {"subxact": subxact, "sync": sync, "async": asynchronous,
           "boundary": lambda c: load(c, "boundary"), "wrap": lambda c: load(c, "wrap")}[part]
    sys.exit(1 if run(container) else 0)
