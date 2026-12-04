"""Scripted NATS peer for KV topology mutation requests."""
import json
import socket
import sys
import time


def info(name, *, mirror=None, sources=None):
    config = dict(name=f"KV_{name}", retention="limits", num_replicas=1, storage="memory",
                  max_msgs_per_subject=4, max_msg_size=1024, allow_rollup_hdrs=True,
                  deny_delete=True, allow_direct=True, duplicate_window=1234567890)
    if mirror is None:
        config["subjects"] = [f"$KV.{name}.>"]
    else:
        config["mirror"] = mirror
    if sources is not None:
        config["sources"] = sources
    return {"config": config}


def serve(conn):
    conn.sendall(b'INFO {"max_payload":1048576,"headers":true}\r\n')
    subs = {}
    with conn.makefile("rb") as stream:
        def requests():
            for line in stream:
                command, *args = line.decode().split()
                if command in ("CONNECT", "UNSUB"):
                    continue
                if command == "PING":
                    conn.sendall(b"PONG\r\n")
                    continue
                if command == "SUB":
                    subs[args[0]] = args[-1]
                    continue
                assert command == "PUB", line
                subject, inbox, size = args
                payload = stream.read(int(size))
                assert stream.read(2) == b"\r\n"
                sid = subs.get(inbox) or subs[inbox.rsplit(".", 1)[0] + ".*"]
                yield subject, inbox, sid, payload

        wire = requests()

        def exchange(action, name, response, *, config=None, prefix="$JS.API", delay=0):
            subject, inbox, sid, payload = next(wire)
            assert subject == f"{prefix}.STREAM.{action}.KV_{name}", subject
            if config is None:
                assert not payload, payload
            else:
                config(json.loads(payload))
            if delay:
                time.sleep(delay)
            body = json.dumps(response).encode()
            try:
                conn.sendall(f"MSG {inbox} {sid} {len(body)}\r\n".encode() + body + b"\r\n")
            except BrokenPipeError:
                assert delay and name == "ORIGIN"

        missing = {"error": {"code": 404, "err_code": 10059, "description": "stream not found"}}
        origin = info("ORIGIN")
        mirror = info("MIRROR", mirror={"name": "KV_ORIGIN"})
        edge = {"name": "KV_ORIGIN", "opt_start_seq": 7,
                "subject_transforms": [{"src": "$KV.ORIGIN.keys.*", "dest": "$KV.WIRE.keys.$1"}]}
        replaced = {"name": "KV_MIRROR", "opt_start_seq": 0, "subject_transforms": edge["subject_transforms"]}
        opaque = {**replaced, "future_edge_option": {"large": 9007199254740993}}
        before = info("WIRE", sources=[edge])
        after = info("WIRE", sources=[opaque])

        def check_sources(want):
            def check(config):
                assert config["sources"] == want and "mirror" not in config, config
                assert config["subjects"] == ["$KV.WIRE.>"] and config["deny_delete"] is True, config
            return check

        exchange("INFO", "WIRE", missing)
        exchange("INFO", "ORIGIN", origin)
        exchange("CREATE", "WIRE", before, config=check_sources([edge]))
        exchange("INFO", "ORIGIN", origin)
        exchange("INFO", "WIRE", before)
        exchange("INFO", "MIRROR", mirror)
        exchange("INFO", "ORIGIN", origin)
        exchange("UPDATE", "WIRE", after, config=check_sources([replaced]))
        exchange("INFO", "MIRROR", mirror)
        exchange("INFO", "ORIGIN", origin)
        exchange("INFO", "WIRE", after)
        exchange("INFO", "MIRROR", mirror)
        exchange("INFO", "ORIGIN", origin)
        exchange("UPDATE", "WIRE", after, config=check_sources([opaque]))
        exchange("INFO", "MIRROR", mirror)
        exchange("INFO", "ORIGIN", origin)
        # Clear does not ask the removed origin for access or even existence.
        exchange("INFO", "WIRE", after)
        exchange("UPDATE", "WIRE", info("WIRE"), config=check_sources([]))
        exchange("INFO", "MIRROR", mirror)
        exchange("INFO", "MIRROR", mirror)
        exchange("INFO", "WIRE", info("WIRE"), prefix="TARGET.API")

        # Altering route prefixes does not change a stream's identity. An
        # absent creation time cannot disambiguate a same-named origin either.
        stamp = "2026-01-01T00:00:00.123456789Z"
        alias = {**info("ALIAS"), "created": stamp}
        exchange("INFO", "ALIAS", alias)
        exchange("INFO", "ALIAS", alias, prefix="$JS.LOCAL.API")
        exchange("INFO", "UNKNOWN_ID", {**info("UNKNOWN_ID"), "created": stamp})
        exchange("INFO", "UNKNOWN_ID", info("UNKNOWN_ID"), prefix="$JS.LOCAL.API")
        exchange("INFO", "ANCESTOR", info("ANCESTOR"))
        hop = {**info("HOP", sources=[{"name": "KV_HOP", "external": {"api": "$JS.LOCAL.API"}}]), "created": stamp}
        exchange("INFO", "HOP", hop)
        exchange("INFO", "HOP", hop, prefix="$JS.LOCAL.API")

        # Each INFO fits the timeout alone, but not together. No CREATE may follow.
        exchange("INFO", "SLOW", missing, delay=0.3)
        exchange("INFO", "ORIGIN", origin, delay=0.3)
        assert next(wire, None) is None


with socket.create_server(("127.0.0.1", int(sys.argv[1]))) as server:
    server.settimeout(5)
    print("LISTENING", flush=True)
    conn, _ = server.accept()
    with conn:
        conn.settimeout(5)
        serve(conn)
