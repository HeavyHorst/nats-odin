"""Loopback peer for deterministic KV pull-boundary, timeout and recovery tests."""
import json
import socket
import sys


def serve(conn, scenario):
    subs = {}
    pulls = 0
    end_pending = None
    conflict = scenario in ("leadership", "leadership-default", "unrelated-conflict")
    consumers, removed = [], []
    batch = 1 if conflict else 2 if scenario == "keys-repeat" else 16
    conn.sendall(b'INFO {"max_payload":1048576,"headers":true}\r\n')

    def frame(subject, sid, body, reply=""):
        reply = f" {reply}" if reply else ""
        return f"MSG {subject} {sid}{reply} {len(body)}\r\n".encode() + body + b"\r\n"

    with conn.makefile("rb") as stream:
        for line in stream:
            command, *args = line.decode().split()
            if command == "CONNECT":
                continue
            if command == "SUB":
                subs[args[0]] = args[-1]
                continue
            if command == "UNSUB":
                continue
            if command == "PING":
                conn.sendall(b"PONG\r\n")
                if end_pending:
                    assert pulls == 1, "client pulled again before the previous pull ended"
                    inbox, sid = end_pending
                    hdr = b"NATS/1.0 404 No Messages\r\n\r\n"
                    if scenario != "watch":
                        pending = 14 if scenario == "legacy" else 15
                        hdr = (f"NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: {pending}\r\n"
                               "Nats-Pending-Bytes: 0\r\n\r\n").encode()
                    conn.sendall(f"HMSG {inbox} {sid} {len(hdr)} {len(hdr)}\r\n".encode() + hdr + b"\r\n")
                    end_pending = None
                continue
            assert command == "PUB", line
            subject, inbox, size = args
            payload = stream.read(int(size))
            assert stream.read(2) == b"\r\n"
            sid = subs.get(inbox) or subs[inbox.rsplit(".", 1)[0] + ".*"]
            if subject == "$JS.API.STREAM.INFO.KV_SCRIPT":
                response = {"config": {"name": "KV_SCRIPT", "subjects": ["$KV.SCRIPT.>"], "retention": "limits",
                                       "allow_rollup_hdrs": True, "max_msgs_per_subject": 4, "max_msg_size": 1024}}
            elif subject.startswith("$JS.API.CONSUMER.CREATE.KV_SCRIPT."):
                config = json.loads(payload)["config"]
                assert config.get("inactive_threshold", 0) == 0 and config.get("max_batch", 0) == 0, config
                consumer = subject.rsplit(".", 1)[1]
                assert config["name"] == consumer and consumer not in consumers
                if consumers:
                    assert scenario == "leadership" and len(consumers) == 1 and pulls == 2 and removed == consumers
                    assert config["deliver_policy"] == "by_start_sequence" and config["opt_start_seq"] == 42, config
                elif conflict:
                    assert config["deliver_policy"] == "last_per_subject" and not config.get("opt_start_seq"), config
                consumers.append(consumer)
                config.update(inactive_threshold=5_000_000_000, max_batch=batch)
                response = {"stream_name": "KV_SCRIPT", "name": config["name"], "config": config,
                            "num_pending": 4 if scenario == "keys-repeat" else 1, "delivered": {"consumer_seq": 0}}
            elif subject.startswith("$JS.API.CONSUMER.MSG.NEXT.KV_SCRIPT."):
                pulls += 1
                request = json.loads(payload)
                assert request["batch"] == batch
                consumer = subject.rsplit(".", 1)[1]
                assert consumer == consumers[-1] and consumer not in removed

                def delivery(seq, pending, key="key", revision=None):
                    revision = seq if revision is None else revision
                    metadata = f"$JS.ACK.KV_SCRIPT.{consumer}.1.{revision}.{seq}.1767225600000000000.{pending}"
                    return frame(f"$KV.SCRIPT.{key}", sid, bytes([revision]), metadata)

                if conflict:
                    if pulls == 1:
                        assert request.get("no_wait") is True
                        conn.sendall(delivery(1, 0, revision=41))
                    elif pulls == 2:
                        assert len(consumers) == 1 and request["expires"] > 0
                        description = "Leadership Change Rejected" if scenario == "unrelated-conflict" else "Leadership Change"
                        hdr = f"NATS/1.0 409 {description}\r\n\r\n".encode()
                        conn.sendall(f"HMSG {inbox} {sid} {len(hdr)} {len(hdr)}\r\n".encode() + hdr + b"\r\n")
                    else:
                        assert scenario == "leadership" and pulls == 3 and len(consumers) == 2 and request["expires"] > 0
                        conn.sendall(delivery(1, 0, revision=42))
                    continue

                if scenario == "keys-repeat":
                    assert request.get("no_wait") is True and pulls in (1, 2)
                    # A write to key becomes visible on the next pull while the scan is catching up.
                    conn.sendall(delivery(1, 3) + delivery(2, 2, "other") if pulls == 1 else
                                 delivery(3, 1) + delivery(4, 0, "last"))
                    continue

                if pulls == 1:
                    assert request.get("no_wait") is True
                    if scenario in ("watch", "legacy", "bad-count"):
                        end_pending = (inbox, sid)
                    # The second entry is past the creation-time snapshot boundary.
                    tail = b"" if scenario == "timeout" else delivery(2, 0)
                    conn.sendall(delivery(1, 1) + tail)
                else:
                    assert scenario in ("watch", "legacy") and pulls == 2 and not end_pending and request["expires"] > 0
                    conn.sendall(delivery(3, 0))
                continue
            elif subject.startswith("$JS.API.CONSUMER.DELETE.KV_SCRIPT."):
                consumer = subject.rsplit(".", 1)[1]
                assert consumer == consumers[-1] and consumer not in removed
                removed.append(consumer)
                response = {"success": True}
            else:
                raise AssertionError(subject)
            conn.sendall(frame(inbox, sid, json.dumps(response).encode()))
    expected_pulls = 3 if scenario == "leadership" else 2 if conflict or scenario in ("watch", "legacy", "keys-repeat") else 1
    assert removed == consumers and pulls == expected_pulls, (scenario, pulls, removed, consumers)


with socket.create_server(("127.0.0.1", int(sys.argv[1]))) as server:
    server.settimeout(5)
    print("LISTENING", flush=True)
    for scenario in ("watch", "legacy", "bad-count", "keys", "history", "timeout", "keys-repeat",
                     "leadership", "leadership-default", "unrelated-conflict"):
        conn, _ = server.accept()
        with conn:
            conn.settimeout(5)
            serve(conn, scenario)
