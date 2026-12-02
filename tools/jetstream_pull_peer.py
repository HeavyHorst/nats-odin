"""Script JetStream pull heartbeat frames and push control frames."""
import json
import socket
import sys
import time

def serve(conn, version):
    conn.sendall(f'INFO {{"version":"{version}","max_payload":1048576,"headers":true}}\r\n'.encode())
    subs = {}
    seen = []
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
            if subject.startswith("$JS.ACK."):
                assert not reply and payload == b"+ACK"
                continue
            assert subject.startswith("$JS.API.CONSUMER.MSG.NEXT.PULL_PROBE."), subject
            consumer = subject.rsplit(".", 1)[1]
            seen.append(consumer)
            inbox, = reply
            sid = subs[inbox]
            request = json.loads(payload)
            assert request["expires"] > 0

            def delivery(seq, ack_stream="PULL_PROBE", ack_consumer=consumer):
                ack = f"$JS.ACK.{ack_stream}.{ack_consumer}.1.{seq}.{seq}.1767225600000000000.0"
                return f"MSG jet.pull {sid} {ack} 1\r\n".encode() + bytes([96 + seq]) + b"\r\n"

            def header_message(header, subject=inbox, reply=b""):
                size = str(len(header)).encode()
                return b"HMSG " + subject.encode() + b" " + sid.encode() + reply + b" " + size + b" " + size + b"\r\n" + header + b"\r\n"

            if consumer == "SILENT":
                assert request["batch"] == 3 and request["idle_heartbeat"] == 200_000_000
                # Together these intervals exceed the original 400 ms budget,
                # but each valid activity arrives before the refreshed budget.
                time.sleep(0.23)
                conn.sendall(header_message(b"NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 0\r\n\r\n"))
                time.sleep(0.23)
                ack = b" $JS.ACK.PULL_PROBE.SILENT.1.1.1.1767225600000000000.0"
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
                if seen.count(consumer) == 1:
                    assert request["expires"] == 400_000_001 and request["idle_heartbeat"] == 200_000_000
                    continue  # Core still answers PING; this pull never responds.
                assert seen.count(consumer) == 2 and "idle_heartbeat" not in request
                conn.sendall(delivery(1))
                continue

            assert request["batch"] == (3 if consumer == "PARTIAL" else 2)
            raise AssertionError(consumer)
    assert seen == ["SILENT", "WRONG_STREAM", "WRONG_CONSUMER", "LEGACY_ACK", "ITERATOR", "ITERATOR"], seen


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


with socket.create_server(("127.0.0.1", int(sys.argv[1]))) as server:
    server.settimeout(5)
    print("LISTENING", flush=True)
    if len(sys.argv) > 2 and sys.argv[2] == "push":
        conn, _ = server.accept()
        with conn:
            conn.settimeout(5)
            serve_push(conn)
        sys.exit(0)
    conn, _ = server.accept()
    with conn:
        conn.settimeout(5)
        serve(conn, "2.15.3")
