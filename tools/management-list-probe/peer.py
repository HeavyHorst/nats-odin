"""A scripted loopback NATS peer for management-list regressions."""
import collections
import json
import socket
import sys
import time


def page(total, offset, rows, limit=10, **fields):
    return dict(total=total, offset=offset, limit=limit, **rows, **fields)


def names(prefix, *indices):
    return {"streams" if prefix == "ML" else "consumers": [f"{prefix}{i:04d}" for i in indices]}


def streams(*indices):
    return {"streams": [{"config": {"name": f"ML{i:04d}"}} for i in indices]}


def consumers(*indices):
    return {"consumers": [{"name": f"MC{i:04d}", "stream_name": "CONSUMERS"} for i in indices]}


# Offsets are checked independently from the response, including short pages
# where the next offset must advance by the number of rows, not the limit.
SCENARIOS = {
    "clamp": ("STREAM.NAMES", [(0, page(5, 0, names("ML", 0, 1))), (2, page(1, 1, {"streams": None}))]),
    "echo": ("CONSUMER.NAMES.CONSUMERS", [(0, page(5, 0, names("MC", 0, 1))), (2, page(1, 2, names("MC")))]),
    "cluster": ("STREAM.LIST", [(0, page(5, 0, streams(0, 1))), (2, page(0, 1, streams()))]),
    "short": ("CONSUMER.LIST.CONSUMERS", [(0, page(3, 0, consumers(0))), (1, page(2, 1, consumers(1)))]),
    "empty": ("STREAM.NAMES", [(0, page(0, 0, {"streams": None}))]),
    "stuck": ("CONSUMER.NAMES.CONSUMERS", [(0, page(3, 0, names("MC", 0))), (1, page(3, 1, names("MC")))]),
    "rewind": ("STREAM.NAMES", [(0, page(3, 0, names("ML", 0))), (1, page(3, 0, names("ML", 0)))]),
    "badlimit": ("STREAM.NAMES", [(0, page(1, 0, names("ML", 0), limit="1"))]),
    "badrow": ("CONSUMER.LIST.CONSUMERS", [(0, page(2, 0, {"consumers": consumers(0)["consumers"] + [{"name": "MC0001", "stream_name": "OTHER"}]}))]),
    "offline": ("STREAM.LIST", [(0, page(3, 0, streams(0))), (1, page(3, 1, streams(1), offline={"ML0002": "offline"}))]),
    "apierror": ("CONSUMER.NAMES.CONSUMERS", [(0, {"error": {"code": 404, "err_code": 10059, "description": "stream not found"}})]),
    "rowstop": ("STREAM.NAMES", [(0, page(3, 0, names("ML", 0, 1)))]),
    "pending": ("CONSUMER.LIST.CONSUMERS", [(0, page(1, 0, consumers(0)))]),
    "between": ("STREAM.NAMES", [(0, page(2, 0, names("ML", 0))), (1, page(2, 1, names("ML", 1)))]),
    "deadline": ("STREAM.NAMES", [(0, page(2, 0, names("ML", 0))), (1, page(2, 1, names("ML", 1)))]),
    "restart": ("STREAM.NAMES", [(0, page(1, 0, names("ML", 0))), (0, page(1, 0, names("ML", 0)))]),
    "close_row": ("STREAM.NAMES", [(0, page(3, 0, names("ML", 0, 1)))]),
}


def serve(conn, scenarios):
    conn.sendall(b'INFO {"version":"2.11.9","max_payload":1048576,"headers":true}\r\n')
    seen = collections.Counter()
    inbox_prefix, inbox_sid = None, None
    late = b""
    with conn.makefile("rb") as wire:
        for line in wire:
            cmd, *args = line.decode().split()
            if cmd == "CONNECT":
                continue
            if cmd == "PING":
                conn.sendall(late + b"PONG\r\n")
                late = b""
                continue
            if cmd == "SUB":
                assert inbox_prefix is None and args[0].endswith(".*")
                inbox_prefix, inbox_sid = args[0][:-1], args[-1]
                continue
            assert cmd == "PUB", line
            subject, inbox, length = args
            assert inbox.startswith(inbox_prefix)
            req = json.loads(wire.read(int(length)))
            assert wire.read(2) == b"\r\n"
            prefix, label, endpoint = subject.split(".", 2)
            assert prefix == "wire"
            expected_endpoint, pages = scenarios[label]
            assert endpoint == expected_endpoint
            i = seen[label]
            assert i < len(pages), f"unexpected follow-up for {label}"
            seen[label] += 1
            offset, response = pages[i]
            expected = {"offset": offset}
            if endpoint.startswith("STREAM."):
                expected["subject"] = "ml.>"
            assert req == expected, (req, expected)
            if response is None:
                continue  # Hold the reply through the client's flush and close.
            body = json.dumps(response).encode()
            frame = f"MSG {inbox} {inbox_sid} {len(body)}\r\n".encode() + body + b"\r\n"
            if label == "pending" or label == "between" and i == 1:
                late = frame  # Deliver only after the caller cancels and sends its flush.
            else:
                if label == "deadline":
                    time.sleep(0.23 if i == 0 else 0.29)  # Both pages individually fit, together exceed 450 ms.
                conn.sendall(frame * 2 if label == "restart" else frame)
    assert seen == {label: len(pages) for label, (_, pages) in scenarios.items()}, seen


with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", int(sys.argv[1])))
    listener.listen(1)
    listener.settimeout(10)
    print("ready", flush=True)
    for scenarios in (SCENARIOS, {"close_pending": ("STREAM.NAMES", [(0, None)])}):
        conn, _ = listener.accept()
        with conn:
            conn.settimeout(10)
            serve(conn, scenarios)
print("wire peer: observed exactly the expected requests and offsets")
