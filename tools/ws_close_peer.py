"""Loopback peer for WebSocket control-frame and NATS handshake ordering."""
import base64
import hashlib
import socket
import ssl
import sys
import time


def run(conn, shutdown):
    with conn.makefile("rb") as stream:
        assert stream.readline().startswith(b"GET / HTTP/1.1\r\n")
        fields = {}
        while (line := stream.readline()) != b"\r\n":
            name, value = line.split(b":", 1)
            fields[name.lower()] = value.strip()
        accept = base64.b64encode(hashlib.sha1(
            fields[b"sec-websocket-key"] + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        ).digest())
        conn.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                     b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")

        def frame(opcode, payload):
            assert len(payload) < 126
            return bytes([0x80 | opcode, len(payload)]) + payload

        def receive(opcode):
            head, size = stream.read(2)
            assert head == 0x80 | opcode and size & 0x80
            size &= 0x7f
            if size in (126, 127):
                size = int.from_bytes(stream.read(2 if size == 126 else 8), "big")
            key = stream.read(4)
            return bytes(b ^ key[i % 4] for i, b in enumerate(stream.read(size)))

        # Exercise initial INFO as the only pre-Ready Lame Duck signal on one connection.
        initial_ldm = shutdown == "close"
        ldm = b',"ldm":true'
        conn.sendall(frame(9, b"before INFO") +
                     frame(2, b'INFO {"max_payload":1048576' + (ldm if initial_ldm else b'') + b'}\r\n'))
        assert receive(10) == b"before INFO"
        connect = receive(2)
        assert connect.endswith(b"PING\r\n") and b'"auth_token":"loopback"' in connect
        conn.sendall(frame(2, b'PONG\r\nINFO {"max_payload":0' + (b'' if initial_ldm else ldm) + b'}\r\nINFO {}\r\n'))
        assert receive(2) == b"PING\r\n"
        conn.sendall(frame(2, b"PONG\r\n"))
        # The probe's flush proves it reached Ready with the updated limit.
        if shutdown == "timeout":
            assert receive(2).startswith(b"SUB probe.push.ws ")
        assert receive(2) == b"PING\r\n"
        conn.sendall(frame(2, b'INFO {"ldm":true}\r\nPONG\r\n'))
        error = frame(2, b"-ERR 'User Authentication Expired'\r\n") if shutdown != "close" else b""
        close_payload = b"\x03\xe8finished"
        start = time.monotonic()
        if shutdown.startswith("drain-"):
            assert receive(2) == b""  # No subscriptions to unsubscribe.
            assert receive(2) == b"PING\r\n"
            if shutdown == "drain-writes":
                conn.sendall(frame(2, b"PONG\r\n"))
                assert receive(2) == b"PING\r\n"
            conn.sendall(error)
            time.sleep(0.5)  # The 350 ms drain deadline elapses before peer Close.
            conn.sendall(frame(8, close_payload))
        else:
            conn.sendall(error + (frame(8, close_payload) if shutdown != "timeout" else b""))
        if shutdown != "timeout":
            assert receive(8) == close_payload
        assert stream.read(1) == b""
        if shutdown == "timeout":
            assert time.monotonic() - start >= 0.8
        print(f"PASS: {shutdown}: expected wire shutdown", flush=True)


with socket.create_server(("127.0.0.1", int(sys.argv[1]))) as server:
    server.settimeout(10)
    print("LISTENING", flush=True)
    context = None
    if len(sys.argv) == 4:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(sys.argv[2], sys.argv[3])
    for shutdown in ("close", "error-close", "timeout", "drain-subscriptions", "drain-writes"):
        conn, _ = server.accept()
        conn.settimeout(5)
        if context is not None:
            conn = context.wrap_socket(conn, server_side=True)
        with conn:
            run(conn, shutdown)
