"""Script JetStream pull terminal frames and push control frames."""
import json
import socket
import sys
import time

COMPLETE = "Batch Completed"
TOO_LARGE = "Message Size Exceeds MaxBytes"


def serve(conn, version):
    conn.sendall(f'INFO {{"version":"{version}","max_payload":1048576,"headers":true}}\r\n'.encode())
    subs = {}
    seen = []
    ack_payloads = [b"+ACK", b"-NAK", b'-NAK {"delay":37000001}',
                    b'-NAK {"delay":2100000000}', b"+WPI", b"+TERM"]
    ack_calls = 0
    with conn.makefile("rb") as stream:
        for line in stream:
            command, *args = line.decode().split()
            if command == "CONNECT":
                continue
            if command == "PING":
                conn.sendall(b"PONG\r\n")
                continue
            if command == "SUB":
                subs[args[0]] = args[-1]
                continue
            if command == "UNSUB":
                continue
            assert command == "PUB", line
            subject, *reply, size = args
            payload = stream.read(int(size))
            assert stream.read(2) == b"\r\n"
            if subject == "probe.ack.prime" or subject == "$JS.ACK.PULL_PROBE.WIRE.1.1.1.1.0":
                assert version == "2.11.9"
                if subject == "probe.ack.prime":
                    assert ack_calls == len(ack_payloads) and not payload
                elif ack_calls < len(ack_payloads):
                    assert not reply and payload == ack_payloads[ack_calls], (ack_calls, payload)
                    ack_calls += 1
                    continue
                else:
                    assert ack_calls < len(ack_payloads) + 2 and payload == b"+ACK"
                    ack_calls += 1
                inbox, = reply
                wildcard, = (key for key in subs if key.endswith("*") and inbox.startswith(key[:-1]))
                conn.sendall(f"MSG {inbox} {subs[wildcard]} 0\r\n\r\n".encode())
                continue
            if subject.startswith("$JS.ACK."):
                assert not reply and payload == b"+ACK"
                continue
            assert subject.startswith("$JS.API.CONSUMER.MSG.NEXT.PULL_PROBE."), subject
            consumer = subject.rsplit(".", 1)[1]
            seen.append(consumer)
            inbox, = reply
            sid = subs[inbox]
            request = json.loads(payload)
            if consumer in ("NO_WAIT_EMPTY", "NO_WAIT_PARTIAL"):
                assert request["no_wait"] is True and "expires" not in request
            else:
                assert request["expires"] > 0 and "no_wait" not in request

            def delivery(seq, ack_stream="PULL_PROBE", ack_consumer=consumer):
                ack = f"$JS.ACK.{ack_stream}.{ack_consumer}.1.{seq}.{seq}.1767225600000000000.0"
                return f"MSG jet.pull {sid} {ack} 1\r\n".encode() + bytes([96 + seq]) + b"\r\n"

            def status(description, *counts):
                hdr = f"NATS/1.0 409 {description}\r\n"
                hdr += "".join(f"Nats-Pending-Messages: {count}\r\n" for count in counts)
                hdr += "Nats-Pending-Bytes: 1\r\n\r\n"
                return f"HMSG {inbox} {sid} {len(hdr)} {len(hdr)}\r\n".encode() + hdr.encode() + b"\r\n"

            if version == "2.11.8":
                assert consumer == "OLD" and request["batch"] == 1 and "max_bytes" not in request
                conn.sendall(delivery(1))
                continue

            def header_message(header, subject=inbox, reply=b""):
                size = str(len(header)).encode()
                return b"HMSG " + subject.encode() + b" " + sid.encode() + reply + b" " + size + b" " + size + b"\r\n" + header + b"\r\n"

            if consumer in ("SILENT", "SILENT_CAPPED"):
                assert request["batch"] == 3 and request["idle_heartbeat"] == 200_000_000
                assert request.get("max_bytes") == (1024 if consumer == "SILENT_CAPPED" else None)
                # Together these intervals exceed the original 400 ms budget,
                # but each valid activity arrives before the refreshed budget.
                time.sleep(0.23)
                conn.sendall(header_message(b"NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 0\r\n\r\n"))
                time.sleep(0.23)
                ack = f" $JS.ACK.PULL_PROBE.{consumer}.1.1.1.1767225600000000000.0".encode()
                conn.sendall(header_message(b"NATS/1.0 100 Idle Heartbeat\r\n\r\n", "jet.pull", ack))
                time.sleep(0.23)
                conn.sendall(delivery(2))
                time.sleep(0.23)
                conn.sendall(header_message(b"NATS/1.0 100 Idle Heartbeat\r\nmalformed\r\n\r\n"))
                conn.sendall(header_message(b"NATS/1.0 100 Not A Heartbeat\r\n\r\n"))
                continue

            if consumer in ("WRONG_STREAM", "WRONG_CONSUMER"):
                assert request["batch"] == 1 and request["idle_heartbeat"] == 200_000_000
                if consumer == "WRONG_STREAM":
                    conn.sendall(delivery(1, ack_stream="OTHER"))
                else:
                    conn.sendall(delivery(1, ack_consumer="OTHER"))
                continue

            if consumer == "LEGACY_ACK":
                assert request["batch"] == 1 and "idle_heartbeat" not in request
                conn.sendall(delivery(1, ack_stream="OTHER", ack_consumer="OTHER"))
                continue

            if consumer == "ITERATOR":
                assert request["batch"] == 1
                assert request["expires"] == 400_000_001 and request["idle_heartbeat"] == 200_000_000
                if seen.count(consumer) == 1:
                    continue  # Core still answers PING; this pull never responds.
                if seen.count(consumer) == 2:
                    conn.sendall(delivery(1))
                continue

            if consumer == "SHUTDOWN":
                assert request["batch"] == 1
                conn.sendall(header_message(b"NATS/1.0 409 Server Shutdown\r\n\r\n"))
                continue

            assert request["batch"] == (3 if consumer == "PARTIAL" else 2)
            assert request["max_bytes"] == (len("jet.pull$JS.ACK.PULL_PROBE.EXACT.1.1.1.1767225600000000000.0a")
                                            if consumer == "EXACT" else 1024)
            if consumer == "COMPLETE":
                assert request["idle_heartbeat"] == 100_000_000
                conn.sendall(status(COMPLETE, 0))
                time.sleep(0.35)
                conn.sendall(delivery(1) + delivery(2))
            elif consumer == "PARTIAL":
                assert "idle_heartbeat" not in request
                conn.sendall(status(TOO_LARGE, 1) + delivery(1) + delivery(2))
            elif consumer == "EXACT":
                conn.sendall(delivery(1))
            elif consumer == "MISSING":
                conn.sendall(status(COMPLETE))
            elif consumer == "DUPLICATE":
                conn.sendall(status(COMPLETE, 0, 0))
            elif consumer == "SIGNED":
                conn.sendall(status(TOO_LARGE, "+1"))
            elif consumer == "OVERFLOW":
                conn.sendall(status(COMPLETE, 2**64))
            elif consumer == "TOO_BIG":
                conn.sendall(status(TOO_LARGE, 3))
            elif consumer == "WRONG_ZERO":
                conn.sendall(status(TOO_LARGE, 0))
            elif consumer == "ALREADY_DELIVERED":
                conn.sendall(delivery(1) + status(TOO_LARGE, 2))
            elif consumer == "NO_WAIT_EMPTY":
                conn.sendall(header_message(b"NATS/1.0 404 No Messages\r\n\r\n"))
            elif consumer in ("NO_WAIT_PARTIAL", "BROKER_TIMEOUT"):
                if consumer == "BROKER_TIMEOUT":
                    assert request["idle_heartbeat"] == 200_000_000
                remaining = 1024 - len(f"jet.pull$JS.ACK.PULL_PROBE.{consumer}.1.1.1.1767225600000000000.0a")
                hdr = f"NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: 1\r\nNats-Pending-Bytes: {remaining}\r\n\r\n"
                conn.sendall(delivery(1) + header_message(hdr.encode()))
            elif consumer == "TIMEOUT":
                conn.sendall(status(COMPLETE, 0))
            elif consumer == "CANCEL":
                conn.sendall(status(TOO_LARGE, 1) + delivery(1))
            elif consumer == "DISCONNECT":
                conn.sendall(status(COMPLETE, 0) + delivery(1))
                conn.shutdown(socket.SHUT_WR)
            else:
                raise AssertionError(consumer)
    assert ack_calls == (0 if version == "2.11.8" else len(ack_payloads) + 2), ack_calls
    assert seen == (["OLD"] if version == "2.11.8" else [
        "SILENT", "SILENT_CAPPED", "WRONG_STREAM", "WRONG_CONSUMER", "LEGACY_ACK", "ITERATOR", "ITERATOR",
        "COMPLETE", "PARTIAL", "EXACT", "MISSING", "DUPLICATE", "SIGNED", "OVERFLOW", "TOO_BIG", "WRONG_ZERO",
        "ALREADY_DELIVERED", "NO_WAIT_EMPTY", "NO_WAIT_PARTIAL", "BROKER_TIMEOUT", "SHUTDOWN", "TIMEOUT", "CANCEL", "DISCONNECT",
    ]), seen


def serve_push(conn):
    conn.sendall(b'INFO {"version":"2.15.3","max_payload":1048576,"headers":true}\r\n')
    direct = "$JS.FC." + "x" * 255 + "." + "y" * 255 + ".abcd"
    stalled = "$JS.FC.stalled"
    replies = []
    with conn.makefile("rb") as stream:
        for line in stream:
            command, *args = line.decode().split()
            if command == "CONNECT":
                continue
            if command == "PING":
                if replies:
                    time.sleep(0.3)  # Hold each drain barrier past two heartbeats.
                conn.sendall(b"PONG\r\n")
            elif command == "SUB":
                subject, sid = args
                if subject != "probe.push.wire":
                    continue

                def frame(header, reply=""):
                    hdr = f"NATS/1.0 {header}\r\n\r\n".encode()
                    reply = f" {reply}" if reply else ""
                    return f"HMSG {subject} {sid}{reply} {len(hdr)} {len(hdr)}\r\n".encode() + hdr + b"\r\n"

                conn.sendall(frame("100 FlowControl Request", direct)
                             + frame(f"100 Idle Heartbeat\r\nNats-Consumer-Stalled: {stalled}")
                             + frame("404 Application Status", "$JS.ACK.PROBE.1.1.1.1.1.0")
                             + frame("100 FlowControl Request", "$JS.ACK.PROBE.1.1.2.2.1.0"))
            elif command == "PUB":
                subject, size = args
                assert size == "0" and stream.read(2) == b"\r\n"
                replies.append(subject)
            else:
                assert command == "UNSUB", line
    assert replies == [direct, stalled], replies


def serve_ordered_shutdown(conn, reconnect):
    conn.sendall(b'INFO {"version":"2.15.3","max_payload":1048576,"headers":true}\r\n')
    subs = {}
    consumer = None
    shutdown = False
    stalled = False
    prefix = "$JS.API.CONSUMER."
    with conn.makefile("rb") as stream:
        for line in stream:
            command, *args = line.decode().split()
            if command == "PING":
                conn.sendall(b"PONG\r\n")
            elif command == "SUB":
                subs[args[0]] = args[-1]
            elif command not in ("CONNECT", "UNSUB"):
                assert command == "PUB", line
                subject, inbox, size = args
                payload = stream.read(int(size))
                assert stream.read(2) == b"\r\n"
                action, name = subject.removeprefix(prefix).split(".SHUTDOWN.")
                if action == "DELETE":
                    continue
                if action == "CREATE":
                    assert name != consumer and not stalled
                    config = json.loads(payload)["config"]
                    assert config["opt_start_seq"] == (8 if reconnect or shutdown else 1), config
                    if shutdown:
                        return  # Disconnect only after the 409 caused recreation on this socket.
                    consumer = name
                    wildcard, = (s for s in subs if s.endswith("*") and inbox.startswith(s[:-1]))
                    body = json.dumps({"stream_name": "SHUTDOWN", "name": name}).encode()
                    conn.sendall(f"MSG {inbox} {subs[wildcard]} {len(body)}\r\n".encode() + body + b"\r\n")
                else:
                    assert action == "MSG.NEXT" and name == consumer and not (shutdown or stalled)
                    if reconnect:
                        stalled = True  # Client must time out against the pre-disconnect deadline.
                        continue
                    sid = subs[inbox]
                    ack = f"$JS.ACK.SHUTDOWN.{name}.1.7.1.1767225600000000000.0"
                    hdr = b"NATS/1.0 409 Server Shutdown\r\n\r\n"
                    conn.sendall(f"MSG jet.shutdown {sid} {ack} 1\r\nx\r\n"
                                 f"HMSG {inbox} {sid} {len(hdr)} {len(hdr)}\r\n".encode() + hdr + b"\r\n")
                    shutdown = True
    assert reconnect and stalled, "expected replacement pull after reconnect"


with socket.create_server(("127.0.0.1", int(sys.argv[1]))) as server:
    server.settimeout(5)
    print("LISTENING", flush=True)
    if len(sys.argv) > 2 and sys.argv[2] == "ordered-shutdown":
        for reconnect in (False, True):
            conn, _ = server.accept()
            with conn:
                conn.settimeout(5)
                serve_ordered_shutdown(conn, reconnect)
        sys.exit(0)
    if len(sys.argv) > 2 and sys.argv[2] == "push":
        conn, _ = server.accept()
        with conn:
            conn.settimeout(5)
            serve_push(conn)
        sys.exit(0)
    for version in ("2.11.9", "2.11.8"):
        conn, _ = server.accept()
        with conn:
            conn.settimeout(5)
            serve(conn, version)
