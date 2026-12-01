"""Script JetStream push control frames."""
import socket
import sys
import time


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
