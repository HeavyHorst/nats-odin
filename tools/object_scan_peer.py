"""Deterministic Object Store scan delivery and CREATE/DELETE ordering."""
import base64
import json
import socket
import sys


def serve(conn):
    conn.sendall(b'INFO {"max_payload":1048576,"headers":true}\r\n')
    subs = {}
    scan = pulls = releases = 0
    consumer = None
    previous_consumer = None
    create_reply = pending = delete_reply = None
    deadline_barrier = False

    def frame(subject, sid, body, reply=""):
        reply = f" {reply}" if reply else ""
        return f"MSG {subject} {sid}{reply} {len(body)}\r\n".encode() + body + b"\r\n"

    def delivery(sid, seq, remaining, name, deleted=False, revision=None):
        subject = "$O.SCRIPT.M." + base64.urlsafe_b64encode(name.encode()).decode()
        revision = seq if revision is None else revision
        ack = f"$JS.ACK.OBJ_SCRIPT.{consumer}.1.{revision}.{seq}.1767225600000000000.{remaining}"
        body = {"name": name, "bucket": "SCRIPT", "nuid": "id", "deleted": deleted}
        return frame(subject, sid, json.dumps(body).encode(), ack)

    with conn.makefile("rb") as stream:
        for line in stream:
            command, *args = line.decode().split()
            if command == "CONNECT" or command == "UNSUB":
                continue
            if command == "SUB":
                subs[args[0]] = args[-1]
                continue
            if command == "PING":
                conn.sendall(b"PONG\r\n")
                continue
            assert command == "PUB", line
            subject, *reply, size = args
            payload = stream.read(int(size))
            assert stream.read(2) == b"\r\n"
            if subject == "object.test.before-deadline":
                assert scan == 5 and create_reply is not None and consumer is not None
                assert not deadline_barrier
                deadline_barrier = True
                continue
            if subject == "object.test.release":
                if scan == 1:
                    assert create_reply is not None
                    conn.sendall(create_reply)
                    create_reply = None
                elif scan == 4 and delete_reply is not None:
                    conn.sendall(delete_reply)
                    delete_reply = None
                elif scan == 5:
                    assert deadline_barrier and consumer is None and create_reply is not None
                    conn.sendall(create_reply)
                    create_reply = None
                elif scan == 7:
                    assert create_reply is not None and pulls == 0
                    conn.shutdown(socket.SHUT_RDWR)
                    return
                else:
                    assert scan == 4 and pending is not None and releases < 2
                    releases += 1
                    conn.sendall(delivery(pending, releases, 0, "a"))
                    pending = None
                continue

            inbox, = reply
            sid = subs.get(inbox) or subs[inbox.rsplit(".", 1)[0] + ".*"]
            if subject == "$JS.API.STREAM.INFO.OBJ_SCRIPT":
                response = {"config": {"name": "OBJ_SCRIPT", "subjects": ["$O.SCRIPT.C.>", "$O.SCRIPT.M.>"],
                                       "retention": "limits", "discard": "new", "max_msgs": -1,
                                       "max_msgs_per_subject": -1, "allow_rollup_hdrs": True}}
            elif subject.startswith("$JS.API.CONSUMER.CREATE.OBJ_SCRIPT."):
                assert consumer is None and create_reply is None and delete_reply is None and scan < 7
                replacement = scan == 6 and pulls == 2
                if not replacement:
                    scan += 1
                    pulls = 0
                config = json.loads(payload)["config"]
                consumer = config["name"]
                assert subject.rsplit(".", 1)[1] == consumer
                if replacement:
                    assert consumer != previous_consumer
                    assert config["deliver_policy"] == "by_start_sequence" and config["opt_start_seq"] == 52
                else:
                    assert config["deliver_policy"] == ("new" if scan == 4 else "last_per_subject")
                assert config["filter_subject"] == "$O.SCRIPT.M.>"
                config.update(inactive_threshold=5_000_000_000, max_batch=1 if scan in (4, 6) else 2)
                response = {"stream_name": "OBJ_SCRIPT", "name": consumer, "config": config,
                            "num_pending": {2: 4, 3: 4, 6: 1}.get(scan, 0), "delivered": {"consumer_seq": 0}}
                if scan in (1, 5, 7):
                    create_reply = frame(inbox, sid, json.dumps(response).encode())
                    continue
            elif subject == f"$JS.API.CONSUMER.MSG.NEXT.OBJ_SCRIPT.{consumer}":
                pulls += 1
                request = json.loads(payload)
                if scan in (2, 3):
                    assert request == {"batch": 2, "no_wait": True} and pulls <= 2
                    conn.sendall(delivery(sid, 1, 3, "b", True) + delivery(sid, 2, 2, "a") if pulls == 1 else
                                 delivery(sid, 3, 1, "a") + delivery(sid, 4, 0, "b"))
                elif scan == 6:
                    assert request["batch"] == 1 and pulls <= 3
                    if pulls == 1:
                        assert request.get("no_wait") is True
                        conn.sendall(delivery(sid, 1, 0, "a", revision=51))
                    elif pulls == 2:
                        assert request["expires"] > 0
                        hdr = b"NATS/1.0 409 Leadership Change\r\n\r\n"
                        conn.sendall(f"HMSG {inbox} {sid} {len(hdr)} {len(hdr)}\r\n".encode() + hdr + b"\r\n")
                    else:
                        assert previous_consumer is not None and consumer != previous_consumer and request["expires"] > 0
                        conn.sendall(delivery(sid, 1, 0, "a", revision=52))
                else:
                    assert scan == 4 and pending is None and request["batch"] == 1 and request["expires"] > 0
                    pending = sid
                continue
            elif subject == f"$JS.API.CONSUMER.DELETE.OBJ_SCRIPT.{consumer}":
                if scan == 6:
                    assert pulls == (2 if previous_consumer is None else 3)
                    if pulls == 2:
                        previous_consumer = consumer
                else:
                    assert scan <= 5 and pulls == (0, 2, 2, 2, 0)[scan - 1]
                consumer = None
                response = {"success": True}
                if scan == 4:
                    delete_reply = frame(inbox, sid, json.dumps(response).encode())
                    continue
                if scan == 5:
                    assert deadline_barrier, "DELETE arrived before the pre-deadline barrier"
                    assert create_reply is not None
                else:
                    assert create_reply is None, "DELETE arrived before CREATE was released"
            else:
                raise AssertionError(subject)
            conn.sendall(frame(inbox, sid, json.dumps(response).encode()))
    raise AssertionError("expected disconnect with CREATE still pending")


with socket.create_server(("127.0.0.1", int(sys.argv[1]))) as server:
    server.settimeout(5)
    print("LISTENING", flush=True)
    conn, _ = server.accept()
    with conn:
        conn.settimeout(5)
        serve(conn)
    conn, _ = server.accept()
    with conn, conn.makefile("rb") as stream:
        conn.settimeout(5)
        conn.sendall(b'INFO {"max_payload":1048576,"headers":true}\r\n')
        pings = 0
        for line in stream:
            command = line.split()[0]
            if command == b"PING":
                conn.sendall(b"PONG\r\n")
                pings += 1
            else:
                assert command in (b"CONNECT", b"SUB", b"UNSUB"), line
        assert pings >= 2, "client did not become ready and flush after reconnect"
