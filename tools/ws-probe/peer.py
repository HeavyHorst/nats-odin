"""Loopback-only WebSocket compression peer and path-checking reverse proxy."""

import base64
import hashlib
import select
import socket
import struct
import sys
import zlib


EXT = b"permessage-deflate; server_no_context_takeover; client_no_context_takeover"
TAIL = b"\x00\x00\xff\xff"


def frame(head, data):
    size = len(data)
    if size < 126:
        return bytes([head, size]) + data
    if size <= 65535:
        return struct.pack("!BBH", head, 126, size) + data
    return struct.pack("!BBQ", head, 127, size) + data


def compress(data, level=-1):
    codec = zlib.compressobj(level=level, wbits=-15)
    encoded = codec.compress(data) + codec.flush(zlib.Z_SYNC_FLUSH)
    assert encoded.endswith(TAIL)
    return encoded[:-4]


def headers(stream):
    start = stream.readline()
    fields = {}
    for line in stream:
        if line == b"\r\n":
            return start, fields
        key, val = line.split(b":", 1)
        fields[key.lower()] = val.strip()
    raise AssertionError("incomplete upgrade")


def receive(stream):
    head, size = stream.read(2)
    assert size & 128
    size &= 127
    if size in (126, 127):
        size = int.from_bytes(stream.read(2 if size == 126 else 8), "big")
    key, payload = stream.read(4), stream.read(size)
    return head, bytes(b ^ key[i % 4] for i, b in enumerate(payload))


def fake(conn, stream, fields, mode):
    accept = base64.b64encode(hashlib.sha1(
        fields[b"sec-websocket-key"] + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    ).digest())
    burst = mode in ("burst", "burst-stored")
    extensions = b'permessage-deflate; server_no_context_takeover; server_max_window_bits="15"' if burst else EXT
    conn.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                 b"Sec-WebSocket-Accept: " + accept + b"\r\nSec-WebSocket-Extensions: " + extensions + b"\r\n\r\n")
    if mode == "peer" or burst:
        info = b'INFO {"max_payload":1048576,"headers":true,"server_name":"' + b"S" * 128 + b'"}\r\n'
        data = compress(info)
        conn.sendall(frame(0x42, data[:1]) + frame(0x89, b"fragment ping"))
        assert receive(stream) == (0x8A, b"fragment ping")
        conn.sendall(frame(0x80, data[1:]))
        head, payload = receive(stream)
        assert head == 0xC2
        assert zlib.decompressobj(wbits=-15).decompress(payload + TAIL).endswith(b"\r\nPING\r\n")
        # Z_FINISH sets BFINAL. Supply the required empty stored-block header.
        codec = zlib.compressobj(wbits=-15)
        conn.sendall(frame(0xC2, codec.compress(b"PONG\r\n") + codec.flush() + b"\x00"))
        assert receive(stream) == (0x82, b"PING\r\n")
        conn.sendall(frame(0x82, b"PONG\r\n"))
        if burst:
            assert receive(stream) == (0x82, b"SUB ws.probe 1\r\n")
            assert receive(stream) == (0x82, b"PING\r\n")
            deliveries = b"".join(b"MSG ws.probe 1 1048576\r\n" + b * 1048576 + b"\r\n" for b in (b"A", b"B"))
            stored = mode == "burst-stored"
            payload = compress(deliveries + b"PONG\r\n", 0 if stored else -1)
            assert (len(payload) > 2 * 1024 * 1024) == stored
            conn.sendall(frame(0xC2, payload))
        else:
            conn.sendall(frame(0x88, b"\x03\xe8"))
            assert receive(stream) == (0x88, b"\x03\xe8")
    elif mode == "invalid-deflate":
        conn.sendall(frame(0xC2, b"\xff\xff"))
    elif mode == "rsv-continuation":
        conn.sendall(frame(0x42, b"") + frame(0xC0, b""))
    elif mode == "invalid-tail":
        codec = zlib.compressobj(wbits=-15)
        data = codec.compress(b'INFO {"max_payload":1048576}\r\n') + codec.flush()
        conn.sendall(frame(0xC2, data + b"\xff"))
    elif mode == "nats-control-limit":
        conn.sendall(frame(0xC2, compress(b"x" * (65536 + 2))))
    else:
        raise AssertionError(mode)
    assert stream.read(1) == b""


def proxy(conn, fields, broker_port):
    with socket.create_connection(("127.0.0.1", broker_port), timeout=5) as broker:
        # A reverse proxy routes the path and forwards Upgrade to the broker.
        request = b"GET / HTTP/1.1\r\n" + b"".join(k + b": " + v + b"\r\n" for k, v in fields.items())
        broker.sendall(request + b"\r\n")
        with broker.makefile("rb", buffering=0) as stream:
            status, response = headers(stream)
        assert status.startswith(b"HTTP/1.1 101 ")
        assert response.get(b"sec-websocket-extensions") == fields.get(b"sec-websocket-extensions")
        conn.sendall(status + b"".join(k + b": " + v + b"\r\n" for k, v in response.items()) + b"\r\n")
        while True:
            ready, _, _ = select.select([conn, broker], [], [], 5)
            assert ready, "proxy relay timed out"
            for src in ready:
                chunk = src.recv(65536)
                if not chunk:
                    return
                (broker if src is conn else conn).sendall(chunk)


def main():
    mode, port, target, *rest = sys.argv[1:]
    with socket.create_server(("127.0.0.1", int(port))) as listener:
        listener.settimeout(10)
        print(f"READY {listener.getsockname()[1]}", flush=True)
        conn, _ = listener.accept()
        with conn, conn.makefile("rb") as stream:
            conn.settimeout(5)
            start, fields = headers(stream)
            assert start == b"GET " + target.encode() + b" HTTP/1.1\r\n", start
            assert fields.get(b"sec-websocket-extensions") == (None if mode == "plain-proxy" else EXT)
            if mode in ("proxy", "plain-proxy"):
                proxy(conn, fields, int(rest[0]))
            else:
                fake(conn, stream, fields, mode)
    print(f"PASS: {mode} {target}")


if __name__ == "__main__":
    main()
