#!/usr/bin/env python3
"""Helpers of experiments/failover/run.sh. Standard library only; SQL goes through
`docker exec ... psql`.

  now                                  the clock of this machine, seconds
  until T0 CONTAINER DB SECONDS SQL    ask SQL (one value) every 20 ms until it answers t;
                                       prints the seconds since T0, or `never`
  logtime T0 FILE REGEX                the seconds between T0 and the first line of a log of
                                       cdc that matches, or `never`
  median VALUE...                      the median of numbers (`never` and `-` are left out)
  consumer SINK SOURCE DB TABLE        apply the stored events of one table, in the order of
                                       their key, as a consumer would, and compare the rows
                                       with the table of the source
"""
import datetime
import json
import re
import subprocess
import sys
import time

SEP = "\x1f"


class Psql:
    """One psql session in a container; a query a line, an answer a line."""

    def __init__(self, container, db):
        self.p = subprocess.Popen(
            ["docker", "exec", "-i", container, "psql", "-XAtq", "-U", "postgres", "-d", db],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)

    def one(self, sql):
        self.p.stdin.write(sql.replace("\n", " ") + ";\n\\echo --end--\n")
        self.p.stdin.flush()
        lines = []
        while True:
            line = self.p.stdout.readline()
            if not line:
                raise RuntimeError("psql ended")
            line = line.rstrip("\n")
            if line == "--end--":
                return lines
            lines.append(line)

    def close(self):
        self.p.stdin.close()
        self.p.wait()


def until(t0, container, db, seconds, sql):
    try:
        s = Psql(container, db)
        end = time.time() + seconds
        while time.time() < end:
            answer = s.one(sql)
            at = time.time()
            if answer and answer[0] == "t":
                s.close()
                return "%.2f" % (at - t0)
            time.sleep(0.02)
    except (RuntimeError, BrokenPipeError):
        pass
    return "never"


def logtime(t0, path, pattern):
    try:
        with open(path, errors="replace") as f:
            for line in f:
                if re.search(pattern, line):
                    stamp = datetime.datetime.strptime(line[:23], "%Y-%m-%d %H:%M:%S.%f")
                    return "%.2f" % (stamp.timestamp() - t0)
    except (OSError, ValueError):
        pass
    return "never"


def median(values):
    numbers = sorted(float(v) for v in values if v not in ("never", "-", ""))
    if not numbers:
        return "never"
    n = len(numbers)
    middle = numbers[n // 2] if n % 2 else (numbers[n // 2 - 1] + numbers[n // 2]) / 2
    return "%.2f" % middle


def rows_of(container, db, sql):
    out = subprocess.run(
        ["docker", "exec", "-i", container, "psql", "-XAtq", "-U", "postgres", "-d", db,
         "-F", SEP, "-c", sql], capture_output=True, text=True, check=True).stdout
    return [line.split(SEP) for line in out.splitlines() if line]


def consumer(sink, source, db, table):
    """Two consumers of the events of one table whose rows have the column id. Both apply
    INSERT, UPDATE, DELETE, TRUNCATE and READ in the order of (commit_lsn, event_index).
    `plain` does nothing at SNAPSHOT_BEGIN; `reset` empties the table there."""
    oid = rows_of(source, db, "SELECT '%s'::regclass::oid" % table)[0][0]
    events = rows_of(sink, "row_sink",
                     "SELECT event::text FROM row_events WHERE relation_oid = %s "
                     "ORDER BY commit_lsn, event_index" % oid)
    wanted = {}
    for (text,) in rows_of(source, db, "SELECT row_to_json(t)::text FROM %s t" % table):
        row = json.loads(text)
        wanted[row["id"]] = row
    result = {}
    for mode in ("plain", "reset"):
        rows = {}
        for (text,) in events:
            event = json.loads(text)
            op, before, after = event["op"], event.get("before"), event.get("after")
            key = event.get("key")
            if op in ("INSERT", "READ"):
                rows[after["id"]] = after
            elif op == "UPDATE":
                old = (before or key or after)["id"]
                rows.pop(old, None)
                rows[after["id"]] = after
            elif op == "DELETE":
                rows.pop((before or key)["id"], None)
            elif op == "TRUNCATE":
                rows.clear()
            elif op == "SNAPSHOT_BEGIN" and mode == "reset":
                rows.clear()
        extra = sorted(set(rows) - set(wanted))
        missing = sorted(set(wanted) - set(rows))
        different = sorted(k for k in set(rows) & set(wanted) if rows[k] != wanted[k])
        result[mode] = (extra, missing, different)
        print("RESULT consumer=%s table=%s source_rows=%d rows=%d extra=%d missing=%d different=%d%s" % (
            mode, table, len(wanted), len(rows), len(extra), len(missing), len(different),
            (" extra_ids=" + ",".join(str(i) for i in extra[:8])) if extra else ""))
    return result


def main(argv):
    command = argv[1]
    if command == "now":
        print("%.3f" % time.time())
    elif command == "until":
        print(until(float(argv[2]), argv[3], argv[4], float(argv[5]), argv[6]))
    elif command == "logtime":
        print(logtime(float(argv[2]), argv[3], argv[4]))
    elif command == "median":
        print(median(argv[2:]))
    elif command == "consumer":
        consumer(argv[2], argv[3], argv[4], argv[5])
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
