"""Compares the records of Debezium with those of pg-row-cdc, one topic after the other.

  records.py DIRECTORY     holds one file a topic for each side: dbz.<table>, cdc.<table>

What may differ is written here and nowhere else (notes/operations.md has the same list);
every other difference is reported and fails the run."""
import json
import re
import sys
from pathlib import Path

# Columns Debezium leaves out, or whose value it loses (`null`, with a warning in its log):
# arrays of several dimensions, composite values, types it has no converter for, `name`,
# arrays of bits, and arrays of decimals that hold no number.
LOST = {
    "types": ["ma", "comp"],
    "more": ["iva", "dom_a", "wa", "pa", "at", "mr", "vba", "moa", "xa", "nm", "bia", "bi1a", "na"],
}
# A TOAST value that was not sent, of types whose placeholder Debezium cannot make: `null`.
UNSENT = {"toasted": ["na", "vb", "tsa"]}
# Written as the server's text here, as geometry there.
GEOMETRY = {"more": ["bx"]}
DROP = ["ts_ms", "ts_us", "ts_ns"]


def records(path):
    out = []
    for line in path.read_text().splitlines():
        partition, offset, headers, key, value = line.split("\t", 4)
        named = dict(re.findall(r"__debezium\.(newkey|oldkey):(\{.*?\})(?=,|$)", headers))
        out.append(
            {
                "key": None if key == "NULL" else json.loads(key),
                "headers": {name: json.loads(text) for name, text in named.items()},
                "value": None if value == "NULL" else json.loads(value),
            }
        )
    return out


def common(record, table):
    """The record without what is allowed to differ."""
    value = record["value"]
    if value is None:
        return record
    for name in DROP:
        assert isinstance(value.pop(name), int), name
    source = value["source"]
    snapshot = source["snapshot"] != "false"
    for name in ["version", "name", *(DROP if snapshot else [])]:
        source.pop(name)
    first, second = json.loads(source["sequence"])
    source["sequence"] = second
    if snapshot:
        source["snapshot"] = "true"
        # The two snapshots are not made at the same position.
        for name in ["txId", "lsn", "sequence"]:
            source.pop(name)
    for side in ["before", "after"]:
        row = value[side] or {}
        for column in LOST.get(table, []) + GEOMETRY.get(table, []):
            row.pop(column, None)
        for column in UNSENT.get(table, []):
            if row.get(column) in ("__debezium_unavailable_value", ["__debezium_unavailable_value"]):
                row[column] = None
    return record


def differences(one, other, path=""):
    if isinstance(one, dict) and isinstance(other, dict):
        for name in sorted(one.keys() | other.keys()):
            if name not in one or name not in other:
                yield f"{path}.{name}: only in {'debezium' if name in one else 'pg-row-cdc'}"
            else:
                yield from differences(one[name], other[name], f"{path}.{name}")
    elif (type(one) is bool) != (type(other) is bool) or one != other:
        yield f"{path}: debezium {str(json.dumps(one))[:150]} pg-row-cdc {str(json.dumps(other))[:150]}"


def main():
    directory = Path(sys.argv[1])
    found = compared = 0
    names = [p.name.split(".", 1) for p in directory.iterdir()]
    tables = sorted({name[1] for name in names if name[0] == "dbz"} | {name[1] for name in names if name[0] == "cdc" and name[1] not in ("log", "setup")})
    for table in tables:
        sides = []
        for side in ["dbz", "cdc"]:
            path = directory / f"{side}.{table}"
            sides.append(records(path) if path.exists() else [])
        # After a DELETE of a table without a key: a record without key and value.
        sides[0] = [r for r in sides[0] if r["key"] is not None or r["value"] is not None]
        if len(sides[0]) != len(sides[1]):
            found += 1
            print(f"DIFFERENT {table}: {len(sides[0])} records of Debezium, {len(sides[1])} of pg-row-cdc")
        for n, (one, other) in enumerate(zip(*sides)):
            compared += 1
            for difference in differences(common(one, table), common(other, table)):
                found += 1
                print(f"DIFFERENT {table} record {n} {difference}")
    print(f"RESULT records tables={len(tables)} compared={compared} different={found}")
    if found or compared < 55:
        sys.exit("FAIL  the records differ")
    print("PASS  the records are those of Debezium but for the differences that are listed")


main()
