"""Reads what run.sh saved and prints RESULT lines. Standard library only."""
import re
import sys


def lsn(text):
    high, low = text.strip().split("/")
    return (int(high, 16) << 32) | int(low, 16)


def lines(path):
    with open(path, encoding="utf-8") as f:
        return [line.rstrip("\n") for line in f if line.strip()]


def table(path):
    rows = {}
    for line in lines(path):
        key, value = line.split("\t")
        rows[int(key)] = int(value)
    return rows


def boundary(d):
    """Snapshot at S plus every change whose commit record starts at or after S must be the
    table as it is in the end."""
    commit = {}
    for line in lines(d + "/begins"):
        xid, final = line.split("|")
        commit[int(xid)] = int(final, 16)
    txs, current = [], None
    for line in lines(d + "/changes"):
        xid, _, data = line.split("|", 2)
        if data.startswith("BEGIN"):
            current = (int(xid), [])
        elif data.startswith("COMMIT"):
            txs.append(current)
        else:
            op = re.search(r": (INSERT|UPDATE|DELETE):", data).group(1)
            key = int(re.search(r"id\[integer\]:(-?\d+)", data).group(1))
            value = re.search(r"v\[integer\]:(-?\d+)", data)
            current[1].append((op, key, int(value.group(1)) if value else None))
    final = table(d + "/final.tsv")

    def replay(k, chosen):
        """Applies the chosen transactions strictly: an INSERT of a row that is there, a
        change of a row that is not, or an UPDATE that is not one step (+1, +1000) from
        the row's value means that a change was applied twice or left out."""
        rows, broken = table(d + "/snap" + k + ".tsv"), 0
        for i in chosen:
            for op, key, value in txs[i][1]:
                if op == "INSERT":
                    broken += key in rows
                    rows[key] = value
                elif op == "UPDATE":
                    broken += key not in rows or value - rows[key] not in (1, 1000)
                    rows[key] = value
                else:
                    broken += key not in rows
                    rows.pop(key, None)
        return "ok" if rows == final and not broken else "wrong(%d)" % broken

    failed, with_changes = 0, [i for i, (_, c) in enumerate(txs) if c]
    seen = {"one_fewer": 0, "one_more": 0, "at_S": 0, "only_after_S": 0}
    for line in lines(d + "/snaps"):
        k, s_text = line.split()
        s = lsn(s_text)
        at_or_after = [i for i in with_changes if commit[txs[i][0]] >= s]
        after = [i for i in with_changes if commit[txs[i][0]] > s]
        before = [i for i in with_changes if commit[txs[i][0]] < s]
        # Commit order is LSN order: the chosen ones are the tail of the stream.
        ordered = not before or not at_or_after or before[-1] < at_or_after[0]
        rule = replay(k, at_or_after)
        fewer = replay(k, at_or_after[1:])
        more = replay(k, before[-1:] + at_or_after)
        strictly_after = replay(k, after) if len(after) != len(at_or_after) else "same"
        failed += not (rule == "ok" and ordered)
        # The other three are there to show that the check can tell: a wrong choice is
        # usually seen, but not always (an UPDATE left out before a DELETE of the row).
        seen["one_fewer"] += fewer != "ok"
        seen["one_more"] += more != "ok"
        if strictly_after != "same":
            seen["at_S"] += 1
            seen["only_after_S"] += strictly_after != "ok"
        print("RESULT boundary snapshot=%s S=%s before=%d at_S=%d after=%d ordered=%s at_or_after_S=%s "
              "one_fewer=%s one_more=%s only_after_S=%s"
              % (k, s_text, len(before), len(at_or_after) - len(after), len(after), ordered, rule, fewer,
                 more, strictly_after))
    blind = not (seen["one_fewer"] and seen["one_more"])
    bad = failed or not txs or blind
    print("%s boundary: %d transactions with changes, %d snapshots; 'at or after S' wrong in %d; one "
          "transaction fewer seen as wrong in %d, one more in %d; a commit exactly at S in %d snapshots, "
          "leaving it out seen as wrong in %d"
          % ("FAIL" if bad else "PASS", len(with_changes), len(lines(d + "/snaps")), failed,
             seen["one_fewer"], seen["one_more"], seen["at_S"], seen["only_after_S"]))
    return bad


class Reader:
    def __init__(self, data):
        self.data, self.at = data, 0

    def take(self, n):
        part = self.data[self.at:self.at + n]
        self.at += n
        return part

    def number(self, n):
        return int.from_bytes(self.take(n), "big", signed=True)

    def text(self):
        end = self.data.index(b"\0", self.at)
        part = self.data[self.at:end]
        self.at = end + 1
        return part.decode()


def relation(d):
    """The Relation the server sends against one made from the catalog."""
    sent, sent_types = {}, {}
    for line in lines(d + "/rel.hex"):
        r = Reader(bytes.fromhex(line))
        tag = r.take(1)
        if tag == b"R":
            oid, schema, name, identity = r.number(4), r.text(), r.text(), r.take(1).decode()
            columns = []
            for _ in range(r.number(2)):
                flags, column, type_oid, type_mod = r.number(1), r.text(), r.number(4), r.number(4)
                columns.append((column, type_oid, type_mod, flags == 1))
            sent[oid] = (schema or "pg_catalog", name, identity, columns)
        elif tag == b"Y":
            oid, schema, name = r.number(4), r.text(), r.text()
            sent_types[oid] = (schema or "pg_catalog", name)
    catalog = {}
    for line in lines(d + "/rel.cat"):
        oid, schema, name, identity, column, type_oid, type_mod, key = line.split("|")
        entry = catalog.setdefault(int(oid), (schema, name, identity, []))
        entry[3].append((column, int(type_oid), int(type_mod), key == "t"))
    catalog_types = {}
    for line in lines(d + "/type.cat"):
        oid, schema, name = line.split("|")
        catalog_types[int(oid)] = (schema, name)
    failed = 0
    for oid, rel in sorted(sent.items()):
        same = catalog.get(oid) == rel
        failed += not same
        print("RESULT relation %s.%s identity=%s columns=%d keys=%d same_as_catalog=%s"
              % (rel[0], rel[1], rel[2], len(rel[3]), sum(c[3] for c in rel[3]), same))
        if not same:
            print("  sent    %r\n  catalog %r" % (rel, catalog.get(oid)))
    for oid, named in sorted(sent_types.items()):
        same = catalog_types.get(oid) == named
        failed += not same
        print("RESULT type oid=%d sent=%s.%s same_as_catalog=%s" % (oid, named[0], named[1], same))
        if not same:
            print("  catalog %r" % (catalog_types.get(oid),))
    print("%s relation: %d relations, %d types, %d different"
          % ("FAIL" if failed or not sent else "PASS", len(sent), len(sent_types), failed))
    return failed or not sent


ESCAPES = {"b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t", "v": "\v"}


def copy_field(field):
    if field == "\\N":
        return None
    out, i = [], 0
    while i < len(field):
        ch = field[i]
        if ch != "\\":
            out.append(ch)
            i += 1
            continue
        nxt = field[i + 1]
        if nxt in ESCAPES:
            out.append(ESCAPES[nxt])
            i += 2
        elif nxt in "01234567":
            j = i + 1
            while j < len(field) and j < i + 4 and field[j] in "01234567":
                j += 1
            out.append(chr(int(field[i + 1:j], 8)))
            i = j
        elif nxt == "x":
            out.append(chr(int(field[i + 2:i + 4], 16)))
            i += 4
        else:
            out.append(nxt)
            i += 2
    return "".join(out)


def types(d):
    """Every value as COPY prints it against the text pgoutput sent for the same row."""
    sent = []
    for line in lines(d + "/type.hex"):
        r = Reader(bytes.fromhex(line))
        assert r.take(1) == b"I"
        r.number(4)
        assert r.take(1) == b"N"
        row = []
        for _ in range(r.number(2)):
            kind = r.take(1)
            row.append(None if kind == b"n" else r.take(r.number(4)).decode())
        sent.append(row)
    with open(d + "/type.copy", encoding="utf-8") as f:
        copied = [[copy_field(x) for x in line.rstrip("\n").split("\t")] for line in f if line != "\n"]
    different = 0
    for a, b in zip(sent, copied):
        for i, (x, y) in enumerate(zip(a, b)):
            if x != y:
                different += 1
                print("  row id=%s column %d: pgoutput %r, COPY %r" % (a[0], i, x, y))
    values = sum(len(r) for r in sent)
    bad = different or len(sent) != len(copied) or not sent
    print("%s types: %d rows by pgoutput, %d by COPY, %d values, %d different"
          % ("FAIL" if bad else "PASS", len(sent), len(copied), values, different))
    return bad


if __name__ == "__main__":
    sys.exit(1 if {"boundary": boundary, "relation": relation, "types": types}[sys.argv[1]](sys.argv[2]) else 0)
