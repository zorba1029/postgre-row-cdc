#!/usr/bin/env python3
"""Asks one Kafka broker from the host, with the wire protocol and nothing else.

  ask.py HOST:PORT brokers                 id, host and port of every broker, as announced
  ask.py HOST:PORT leader TOPIC PARTITION  "<leader id> <isr like 1,2,3>" (leader -1: none)
  ask.py HOST:PORT coordinator TXN_ID      "<broker id> <host> <port>" of the transaction
                                           coordinator of a transactional.id (FindCoordinator)

Metadata version 4 and FindCoordinator version 2: the oldest shapes without tagged fields
that Kafka 4 still answers. Exit code 1 when the broker cannot be reached or reports an error.
"""
import socket
import struct
import sys


def string(s):
    b = s.encode()
    return struct.pack(">h", len(b)) + b


def call(address, key, version, body):
    host, port = address.rsplit(":", 1)
    header = struct.pack(">hhi", key, version, 1) + string("q2-ask")
    with socket.create_connection((host, int(port)), timeout=3) as conn:
        conn.settimeout(5)
        message = header + body
        conn.sendall(struct.pack(">i", len(message)) + message)
        data = b""
        while len(data) < 4:
            data += more(conn)
        (size,) = struct.unpack(">i", data[:4])
        while len(data) < 4 + size:
            data += more(conn)
    return Reader(data[8:])  # past the size and the correlation id


def more(conn):
    got = conn.recv(65536)
    if not got:
        raise OSError("the broker closed the connection")
    return got


class Reader:
    def __init__(self, data):
        self.data, self.at = data, 0

    def take(self, fmt):
        size = struct.calcsize(fmt)
        (value,) = struct.unpack(fmt, self.data[self.at:self.at + size])
        self.at += size
        return value

    def string(self):
        size = self.take(">h")
        if size < 0:
            return None
        value = self.data[self.at:self.at + size].decode()
        self.at += size
        return value

    def ints(self):
        return [self.take(">i") for _ in range(self.take(">i"))]


def metadata(address, topics):
    body = struct.pack(">i", len(topics)) + b"".join(string(t) for t in topics) + b"\x00"
    r = call(address, 3, 4, body)
    r.take(">i")  # throttle time
    brokers = []
    for _ in range(r.take(">i")):
        node, host, port = r.take(">i"), r.string(), r.take(">i")
        r.string()  # rack
        brokers.append((node, host, port))
    r.string()  # cluster id
    r.take(">i")  # "controller": with KRaft some broker, not the quorum's leader
    found = {}
    for _ in range(r.take(">i")):
        error, name = r.take(">h"), r.string()
        r.take(">b")  # internal
        partitions = {}
        for _ in range(r.take(">i")):
            p_error, index, leader = r.take(">h"), r.take(">i"), r.take(">i")
            r.ints()  # replicas
            partitions[index] = (p_error, leader, r.ints())
        found[name] = (error, partitions)
    return brokers, found


def main():
    address, what = sys.argv[1], sys.argv[2]
    if what == "brokers":
        for node, host, port in sorted(metadata(address, [])[0]):
            print(node, host, port)
    elif what == "leader":
        topic, partition = sys.argv[3], int(sys.argv[4])
        error, partitions = metadata(address, [topic])[1][topic]
        if error or partition not in partitions:
            sys.exit(f"topic error {error}")
        # A partition without a leader has the error 5 (LEADER_NOT_AVAILABLE) and leader -1.
        _, leader, isr = partitions[partition]
        print(leader, ",".join(str(n) for n in isr))
    elif what == "coordinator":
        r = call(address, 10, 2, string(sys.argv[3]) + b"\x01")  # key type 1: transaction
        r.take(">i")  # throttle time
        error, message = r.take(">h"), r.string()
        if error:
            sys.exit(f"error {error} {message}")
        print(r.take(">i"), r.string(), r.take(">i"))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    try:
        main()
    except (OSError, struct.error) as e:
        sys.exit(f"ask.py: {e}")
