"""Deterministic wire peer for consumer-probe's `wire` mode."""
import collections
import json
import socket
import sys
import time


def serve(conn, session, seen):
    conn.sendall(b'INFO {"version":"2.11.9","max_payload":1048576,"headers":true}\r\n')
    subs = {}
    stale = None
    count_sid = None
    rejected_at = None
    with conn.makefile("rb") as stream:
        for line in stream:
            cmd, *args = line.decode().split()
            if cmd == "CONNECT":
                continue
            if cmd == "PING":
                conn.sendall(b"PONG\r\n")
                continue
            if cmd == "SUB":
                subs[args[0]] = args[-1]
                continue
            if cmd == "UNSUB":
                continue
            assert cmd == "PUB", line
            if args == ["finish.count", "0"]:
                assert stream.read(2) == b"\r\n" and count_sid is not None
                assert seen["COUNT"] == 1
                conn.sendall(f"MSG test {count_sid} $JS.ACK.WIRE.COUNT.1.4.4.1.0 1\r\nd\r\n".encode())
                continue
            subject, inbox, length = args
            request = json.loads(stream.read(int(length))) if int(length) else None
            assert stream.read(2) == b"\r\n"
            if subject.startswith(("$JS.API.CONSUMER.CREATE.", "$JS.API.CONSUMER.DELETE.")):
                _, _, _, action, name, consumer = subject.split(".")
                sid, = (sid for sub, sid in subs.items() if sub.endswith("*") and inbox.startswith(sub[:-1]))
                if action == "DELETE":
                    data = b'{"success":true}'
                else:
                    seen[name] += 1
                    attempt = seen[name]
                    assert attempt <= 2
                    if name == "CAP":
                        data = b'{"error":{"code":503,"err_code":10008,"description":"temporarily unavailable"}}'
                    else:
                        assert name == "ORDERED" and request["config"]["opt_start_seq"] == attempt
                        data = json.dumps({"stream_name": name, "name": consumer}).encode()
                conn.sendall(f"MSG {inbox} {sid} {len(data)}\r\n".encode() + data + b"\r\n")
                continue
            if subject.startswith("$JS.API.CONSUMER.MSG.NEXT.ORDERED."):
                seen["ORDERED_PULL"] += 1
                attempt = seen["ORDERED_PULL"]
                assert attempt <= 2 and request["batch"] == 3 - attempt
                assert request["idle_heartbeat"] == 80_000_000
                ack = f"$JS.ACK.ORDERED.{subject.rsplit('.', 1)[1]}.1.{attempt}.1.1.0"
                conn.sendall(f"MSG test {subs[inbox]} {ack} 1\r\na\r\n".encode())
                continue
            assert subject.startswith("$JS.API.CONSUMER.MSG.NEXT.WIRE."), subject
            name = subject.rsplit(".", 1)[1]
            seen[name] += 1
            attempt = seen[name]
            sid = subs[inbox]

            def send(*sequences, target=sid):
                conn.sendall(b"".join(
                    f"MSG test {target} $JS.ACK.WIRE.{name}.1.{seq}.{seq}.1.0 1\r\n".encode()
                    + bytes([96 + seq]) + b"\r\n" for seq in sequences))

            def status(code, description):
                header = f"NATS/1.0 {code} {description}\r\n\r\n".encode()
                return f"HMSG {inbox} {sid} {len(header)} {len(header)}\r\n".encode() + header + b"\r\n"

            if name in ("ONESHOT", "CONTINUOUS", "HEARTBEAT"):
                assert request["batch"] == 1 and request["idle_heartbeat"] == 80_000_000
                if name == "ONESHOT":
                    assert attempt == 1
                elif name == "CONTINUOUS":
                    assert attempt <= 2
                    if attempt == 2:
                        send(1)
                elif attempt == 1:
                    stale = sid
                elif attempt == 2:
                    send(2, target=stale)  # Late delivery from the superseded pull.
                    send(1)
                else:
                    assert attempt == 3  # Refill after Next, then cancelled by Stop.
            elif name == "COUNT":
                assert attempt <= 2
                assert request["batch"] == (4 if attempt == 1 else 3)
                if attempt == 1:
                    count_sid = sid
                    send(1, 2, 3)  # Hold the only waiting slot until finish.count.
            elif name == "BYTES":
                size = len("test$JS.ACK.WIRE.BYTES.1.1.1.1.0a")
                assert attempt <= 2
                assert request["batch"] == (4 if attempt == 1 else 3)
                assert request["max_bytes"] == (2 * size if attempt == 1 else size)
                send(*(1, 2) if attempt == 1 else (3,))
            elif name == "PIN":
                assert request["batch"] == 2 and request["group"] == "one"
                if attempt == 1:
                    assert request["id"] == "stale"
                    conn.sendall(status(423, "Pin ID Mismatch") * 2)
                else:
                    assert attempt == 2 and "id" not in request
                    send(1)
            elif name == "STOP":
                assert attempt == 1 and request["batch"] == 2
                send(1, 2)
            elif name == "TERMINAL":
                assert attempt == 1 and request["batch"] == 1
                conn.sendall(status(409, "Scripted terminal status"))
            elif name == "RESTART":
                assert attempt <= 4 and request["batch"] == 2
                if attempt == 1:
                    send(1)  # The partial round is still holding the broker slot.
                elif attempt == 4:
                    assert time.monotonic() - rejected_at >= .025
                    send(2)
                else:
                    if attempt == 3:
                        assert time.monotonic() - rejected_at >= .010
                    rejected_at = time.monotonic()
                    conn.sendall(status(409, "Exceeded MaxWaiting"))
            elif name in ("WAIT_STOP", "WAIT_DRAIN", "WAIT_FULL"):
                assert request["batch"] == 1 and attempt <= (3 if name == "WAIT_FULL" else 1)
                conn.sendall(status(409, "Exceeded MaxWaiting"))
            elif name == "RECONNECT":
                assert session == attempt and request["batch"] == 2
                send(attempt)
            elif name in ("CLOSE", "CLOSED"):
                assert session == 2 and attempt == 1 and request["batch"] == 1
                if name == "CLOSED":
                    conn.sendall(status(409, "Exceeded MaxWaiting"))
            else:
                raise AssertionError(name)


if __name__ == "__main__":
    seen = collections.Counter()
    with socket.create_server(("127.0.0.1", int(sys.argv[1]))) as listener:
        listener.settimeout(15)
        print("READY", flush=True)
        for session in (1, 2):
            conn, _ = listener.accept()
            with conn:
                conn.settimeout(10)
                serve(conn, session, seen)
    # Heavy scheduling delays may shorten the number of tries in the budget.
    assert 1 <= seen.pop("WAIT_FULL") <= 3
    assert seen == {"ONESHOT": 1, "CONTINUOUS": 2, "HEARTBEAT": 3, "COUNT": 2,
                    "BYTES": 2, "CAP": 2, "ORDERED": 2, "ORDERED_PULL": 2,
                    "RESTART": 4, "WAIT_STOP": 1, "WAIT_DRAIN": 1,
                    "PIN": 2, "STOP": 1, "TERMINAL": 1, "RECONNECT": 2, "CLOSE": 1, "CLOSED": 1}, seen
    print("PASS: refill credits, MaxWaiting backoff/cancellation, pin recovery, callback teardown, heartbeat recovery, reconnect, reset cap and shutdown")
