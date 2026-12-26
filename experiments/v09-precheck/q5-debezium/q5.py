"""Helpers of run.sh: the connector's configuration, times, and the counting of a topic's records."""
import collections
import datetime
import json
import sys


def config(template, name, table, *settings):
    """The template with its placeholders filled. A setting NAME=VALUE is added, NAME= removes one."""
    text = open(template).read().replace("@NAME@", name).replace("@TABLE@", table)
    doc = json.loads(text)
    for setting in settings:
        key, _, value = setting.partition("=")
        if value:
            doc["config"][key] = value
        else:
            doc["config"].pop(key, None)
    print(json.dumps(doc))


def iso_ms(text):
    """An RFC 3339 time as Docker prints it (nanoseconds) in milliseconds since the epoch."""
    head, _, rest = text.partition(".")
    digits = "".join(c for c in rest if c.isdigit())[:6].ljust(6, "0")
    at = datetime.datetime.strptime(head + "+0000", "%Y-%m-%dT%H:%M:%S%z")
    print(int(at.timestamp() * 1000) + int(digits) // 1000)


def lines(path):
    """Records as the console consumer printed them: CreateTime:N, Offset:N, key, value."""
    for line in open(path, encoding="utf-8", errors="replace"):
        parts = line.rstrip("\n").split("\t", 3)
        if len(parts) == 4 and parts[0].startswith("CreateTime:"):
            yield int(parts[0][11:]), int(parts[1][7:]), parts[2], parts[3]


def show(path):
    """One record of each kind, in the order of the topic."""
    seen = set()
    for _, offset, key, value in lines(path):
        kind = "tombstone" if value == "null" else json.loads(value).get("op")
        if kind not in seen:
            seen.add(kind)
            print(f"RECORD kind={kind} offset={offset} key_bytes={len(key.encode())} "
                  f"value_bytes={len(value.encode())}\n  key   {key}\n  value {value}")


def sizes(path):
    """The mean size of the keys and of the values that are not tombstones."""
    keys, values, n = 0, 0, 0
    for _, _, key, value in lines(path):
        if value != "null":
            keys, values, n = keys + len(key.encode()), values + len(value.encode()), n + 1
    print(f"records={n} key_bytes={keys // max(n, 1)} value_bytes={values // max(n, 1)}")


def count(path, transactions, killed_ms, started_ms):
    """Records per primary key and operation, for a load whose transactions insert, update and
    delete one row each. The seed row (the lowest id) is inserted only."""
    seen = collections.Counter()
    first_after = None
    total = 0
    for at, _, key, value in lines(path):
        total += 1
        ident = json.loads(key)["id"]
        kind = "t" if value == "null" else json.loads(value)["op"]
        seen[(ident, kind)] += 1
        if first_after is None and at > int(killed_ms):
            first_after = at
    ids = sorted({ident for ident, _ in seen})
    load = ids[1:]
    missing = sum(1 for ident in load for kind in "cudt" if (ident, kind) not in seen)
    twice = {kind: sum(1 for (ident, k), n in seen.items() if k == kind and n > 1) for kind in "cudt"}
    extra = sum(n - 1 for n in seen.values())
    most = max(seen.values()) if seen else 0
    restart = "none" if first_after is None else first_after - int(started_ms)
    print(f"transactions={transactions} ids={len(load)} records={total} expected={4 * int(transactions) + 1} "
          f"missing={missing} duplicates={extra} keys_twice_c={twice['c']} keys_twice_u={twice['u']} "
          f"keys_twice_d={twice['d']} keys_twice_tombstone={twice['t']} most_copies={most} "
          f"start_to_first_record_ms={restart}")


def last_time(path):
    """The time of the last record of a file of records."""
    at = None
    for at, _, _, _ in lines(path):
        pass
    print(at if at is not None else "")


if __name__ == "__main__":
    globals()[sys.argv[1].replace("-", "_")](*sys.argv[2:])
