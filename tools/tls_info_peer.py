"""Loopback NATS peer for the INFO-first TLS lifecycle test."""
import socket
import ssl
import sys

port, cert, key = sys.argv[1:]
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(cert, key)
with socket.create_server(("127.0.0.1", int(port))) as server:
    server.settimeout(5)
    print("LISTENING", flush=True)
    conn, _ = server.accept()
    with conn:
        conn.settimeout(5)
        conn.sendall(b'INFO {"max_payload":1048576,"tls_required":true,"ldm":true}\r\n')
        with context.wrap_socket(conn, server_side=True) as tls, tls.makefile("rb") as stream:
            assert stream.readline().startswith(b"CONNECT ")
            for _ in range(2):
                assert stream.readline() == b"PING\r\n"
                tls.sendall(b"PONG\r\n")
            assert stream.readline() == b"PING\r\n"
            tls.sendall(b'INFO {"ldm":true}\r\nINFO {"ldm":true}\r\nPONG\r\n')
            assert stream.read(1) == b""
