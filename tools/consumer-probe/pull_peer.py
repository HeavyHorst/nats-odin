"""Deterministic wire peer for consumer-probe's `wire` mode."""
import base64
import collections
import hashlib
import json
import socket
import sys
import time


def status_frame(inbox, sid, code, description, fields=""):
    header = f"NATS/1.0 {code} {description}\r\n{fields}\r\n".encode()
    return f"HMSG {inbox} {sid} {len(header)} {len(header)}\r\n".encode() + header + b"\r\n"


def serve(conn, session, seen):
    conn.sendall(b'INFO {"version":"2.11.9","max_payload":1048576,"headers":true}\r\n')
    subs = {}
    ordered_consumers = {}
    stale = None
    count_sid = None
    next_wait_pull = None
    rejected_at = None
    late_delete_reply = b""
    relative_floors = {"OP_LAST": 4, "OP_NEW": 8, "OP_ZERO": 0}
    with conn.makefile("rb") as stream:
        for line in stream:
            cmd, *args = line.decode().split()
            if cmd == "CONNECT":
                continue
            if cmd == "PING":
                conn.sendall(late_delete_reply + b"PONG\r\n")
                late_delete_reply = b""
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
            if args[0] in ("next.wait.a", "next.wait.b"):
                assert args[1:] == ["0"] and stream.read(2) == b"\r\n"
                assert next_wait_pull is not None
                name, consumer, sid = next_wait_pull
                key = (consumer if name == "WIRE" else name) + "_RELEASE"
                seen[key] += 1
                seq = seen[key]
                body = "ab"[seq - 1]
                assert args[0] == f"next.wait.{body}"
                ack = f"$JS.ACK.{name}.{consumer}.1.{seq}.{seq}.1.0"
                conn.sendall(f"MSG test {sid} {ack} 1\r\n{body}\r\n".encode())
                if seq == 2:
                    next_wait_pull = None
                continue
            if args == ["ordered.unread", "0"]:
                assert stream.read(2) == b"\r\n"
                assert seen["OP_ORDERED"] == 1 and seen["OP_ORDERED_PULL"] == 2
                seen["OP_UNREAD"] += 1
                continue
            if args == ["ordered.lps.unread", "0"]:
                assert stream.read(2) == b"\r\n"
                assert seen["OP_LPS_GAP"] == seen["OP_LPS_GAP_PULL"] == seen["OP_LPS_GAP_DELETE"] == 1
                seen["OP_LPS_UNREAD"] += 1
                continue
            subject, inbox, length = args
            request = json.loads(stream.read(int(length))) if int(length) else None
            assert stream.read(2) == b"\r\n"
            if subject.startswith(("$JS.API.CONSUMER.CREATE.", "$JS.API.CONSUMER.DELETE.")):
                _, _, _, action, name, consumer = subject.split(".")
                sid, = (sid for sub, sid in subs.items() if sub.endswith("*") and inbox.startswith(sub[:-1]))
                if action == "DELETE":
                    if name.startswith("OP_"):
                        assert consumer == ordered_consumers[name]
                        seen[name + "_DELETE"] += 1
                    data = b'{"success":true}'
                else:
                    seen[name] += 1
                    attempt = seen[name]
                    assert attempt <= (4 if name == "O_BYTES" else 2)
                    if name == "CAP":
                        data = b'{"error":{"code":503,"err_code":10008,"description":"temporarily unavailable"}}'
                    elif name == "OP_BAD":
                        ordered_consumers[name] = consumer
                        data = b'{"error":{"code":404,"err_code":10059,"description":"scripted stream not found"}}'
                    else:
                        config = request["config"]
                        response = {"stream_name": name, "name": consumer}
                        if name == "ORDERED":
                            assert config["opt_start_seq"] == attempt
                        elif name == "O_BYTES":
                            assert config["deliver_policy"] == "by_start_sequence"
                            assert config["opt_start_seq"] == (1 if attempt <= 2 else 5)
                        elif name.startswith("O_LPS"):
                            assert attempt == 1 or name == "O_LPS_EARLY"
                            assert config["deliver_policy"] == "last_per_subject" and config["filter_subject"] == ">"
                        elif name in ("O_LAST", "O_NEW") and attempt == 1:
                            assert config["deliver_policy"] == name[2:].lower(), config
                            assert config.get("opt_start_seq", 0) == 0, config
                            response["delivered"] = {"consumer_seq": 0, "stream_seq": 4}
                        elif name.startswith("OP_"):
                            assert config["ack_policy"] == "none"
                            assert config["mem_storage"] and config["num_replicas"] == 1 and "durable_name" not in config
                            if name.startswith("OP_LPS_"):
                                assert session == attempt == 1 and config["deliver_policy"] == "last_per_subject"
                                assert config.get("opt_start_seq", 0) == 0 and not config.get("opt_start_time"), config
                                if name == "OP_LPS_GAP":
                                    assert not config.get("filter_subject") and config["filter_subjects"] == ["test.a", "test.b"]
                                    response["config"] = config
                                else:
                                    assert config["filter_subject"] == ("test.*" if name == "OP_LPS_UNAVAILABLE" else ">")
                                    assert not config.get("filter_subjects")
                                if name in ("OP_LPS_TIMEOUT", "OP_LPS_LOST"):
                                    ordered_consumers[name] = consumer
                                    continue
                                if name == "OP_LPS_UNAVAILABLE":
                                    response = {"error": {"code": 503, "err_code": 10008, "description": "temporarily unavailable"}}
                            elif name == "OP_GAP" and attempt == 1:
                                assert config["deliver_policy"] == "all" and config.get("opt_start_seq", 0) == 0
                            elif name == "OP_GAP":
                                assert config["deliver_policy"] == "by_start_sequence" and config["opt_start_seq"] == 13
                            elif name == "OP_ORDERED":
                                assert config["deliver_policy"] == "by_start_sequence"
                                assert config["opt_start_seq"] == (2 if attempt == 1 else 7)
                                assert (seen["OP_UNREAD"], seen["OP_ORDERED_DELETE"]) == (attempt - 1, attempt - 1)
                            elif name in relative_floors:
                                floor = relative_floors[name]
                                assert config["filter_subjects"] == ["test.a", "test.b"]
                                response["config"] = config
                                if attempt == 1:
                                    assert config["deliver_policy"] == ("last" if name == "OP_LAST" else "new")
                                    assert config.get("opt_start_seq", 0) == 0
                                    response["delivered"] = {"consumer_seq": 0, "stream_seq": floor}
                                else:
                                    assert config["deliver_policy"] == "by_start_sequence"
                                    assert config["opt_start_seq"] == floor + 1
                            elif name in ("OP_NO_FLOOR", "OP_OVERFLOW", "OP_CREATE_TIMEOUT", "OP_CREATE_LOST"):
                                assert session == 1 and attempt == 1 and config.get("opt_start_seq", 0) == 0
                                assert config["deliver_policy"] == ("last" if name == "OP_CREATE_TIMEOUT" else "new")
                                if name == "OP_OVERFLOW":
                                    response["delivered"] = {"consumer_seq": 0, "stream_seq": 2**64}
                                elif name != "OP_NO_FLOOR":
                                    # Accept the CREATE but deliberately withhold its reply.
                                    ordered_consumers[name] = consumer
                                    continue
                            else:
                                assert attempt == 1 and name in ("OP_ABORT", "OP_STOP", "OP_CLOSE", "OP_NEXT_WAIT")
                                assert config["deliver_policy"] == "by_start_sequence" and config["opt_start_seq"] == 1
                        else:
                            assert name in ("O_LEAD", "O_LAST", "O_NEW") or (name in ("O_DRAIN", "O_OTHER") and attempt == 1)
                            assert config["deliver_policy"] == "by_start_sequence"
                            assert config["opt_start_seq"] == (1 if attempt == 1 else 5)
                        assert consumer != ordered_consumers.get(name)
                        ordered_consumers[name] = consumer
                        data = json.dumps(response).encode()
                frame = f"MSG {inbox} {sid} {len(data)}\r\n".encode() + data + b"\r\n"
                if action == "DELETE" and name in relative_floors and seen[name] == 2:
                    assert not late_delete_reply
                    late_delete_reply = frame
                else:
                    conn.sendall(frame)
                continue
            if (subject == "$JS.API.CONSUMER.MSG.NEXT.WIRE.NEXT_WAIT" or
                    subject.startswith("$JS.API.CONSUMER.MSG.NEXT.OP_NEXT_WAIT.")):
                name, consumer = subject.split(".")[-2:]
                key = (consumer if name == "WIRE" else name) + "_PULL"
                seen[key] += 1
                assert session == 1 and seen[key] == 1 and next_wait_pull is None
                assert request["batch"] == 3 and request["expires"] == 5_000_000_000
                assert name == "WIRE" or consumer == ordered_consumers[name]
                next_wait_pull = name, consumer, subs[inbox]
                continue
            if subject.startswith("$JS.API.CONSUMER.MSG.NEXT.ORDERED."):
                seen["ORDERED_PULL"] += 1
                attempt = seen["ORDERED_PULL"]
                assert attempt <= 2 and request["batch"] == 3 - attempt
                assert request["idle_heartbeat"] == 80_000_000
                ack = f"$JS.ACK.ORDERED.{subject.rsplit('.', 1)[1]}.1.{attempt}.1.1.0"
                conn.sendall(f"MSG test {subs[inbox]} {ack} 1\r\na\r\n".encode())
                continue
            if subject.startswith("$JS.API.CONSUMER.MSG.NEXT.OP_"):
                name, consumer = subject.split(".")[-2:]
                assert consumer == ordered_consumers[name] and not request.get("no_wait", False)
                seen[name + "_PULL"] += 1
                attempt = seen[name + "_PULL"]
                sid = subs[inbox]

                def prefetch(revision, sequence, body):
                    ack = f"$JS.ACK.{name}.{consumer}.1.{revision}.{sequence}.1.0"
                    return f"MSG test {sid} {ack} 1\r\n{body}\r\n".encode()

                if name == "OP_ORDERED":
                    assert session == 1 and attempt <= 3
                    assert seen[name] == (1 if attempt <= 2 else 2)
                    assert request["batch"] == 3
                    assert request["max_bytes"] == 3 * len(f"test$JS.ACK.{name}.{consumer}.1.2.1.1.0a")
                    if attempt == 1:
                        conn.sendall(prefetch(2, 1, "a") + prefetch(3, 2, "b") + prefetch(4, 3, "c"))
                    elif attempt == 2:
                        # Never replay these unread deliveries on the replacement.
                        conn.sendall(prefetch(5, 4, "d") + prefetch(6, 5, "e") + status_frame(inbox, sid, 409, "Consumer Deleted"))
                    else:
                        conn.sendall(prefetch(7, 1, "f") + prefetch(8, 2, "g") + prefetch(9, 3, "h"))
                elif name == "OP_GAP":
                    assert session == 1 and attempt <= 2 and attempt == seen[name]
                    assert request["batch"] == 3 - attempt
                    conn.sendall(prefetch(12, 1, "a") + prefetch(14, 3, "x") if attempt == 1 else prefetch(13, 1, "b"))
                elif name in ("OP_LPS_EARLY", "OP_LPS_GAP", "OP_LPS_HEARTBEAT"):
                    assert session == attempt == seen[name] == 1 and request["batch"] == 3
                    if name == "OP_LPS_EARLY":
                        conn.sendall(status_frame(inbox, sid, 409, "Consumer Deleted"))
                    elif name == "OP_LPS_HEARTBEAT":
                        assert request["idle_heartbeat"] == 80_000_000
                        conn.sendall(prefetch(1, 1, "a"))  # Leave the pull open without heartbeats.
                    else:
                        conn.sendall(prefetch(1, 1, "a") + prefetch(4, 2, "b") + prefetch(7, 4, "x"))
                elif name in relative_floors:
                    assert session == 1 and attempt <= 2 and attempt == seen[name] and request["batch"] == 1
                    if attempt == 1:
                        conn.sendall(status_frame(inbox, sid, 409, "Consumer Deleted"))
                    else:
                        conn.sendall(prefetch(relative_floors[name] + 1, 1, "b" if name == "OP_NEW" else "a"))
                elif name == "OP_STOP":
                    assert session == 1 and attempt == 1 and request["batch"] == 2
                    conn.sendall(prefetch(1, 1, "a") + prefetch(2, 2, "b"))
                else:
                    assert name == "OP_CLOSE" and session == 2 and attempt == 1 and request["batch"] == 1
                continue
            if subject.startswith("$JS.API.CONSUMER.MSG.NEXT.O_"):
                name, consumer = subject.split(".")[-2:]
                seen[name + "_PULL"] += 1
                attempt = seen[name + "_PULL"]
                assert session == 1 and attempt == seen[name] and consumer == ordered_consumers[name]
                sid = subs[inbox]

                def ordered_delivery(revision, sequence, body):
                    ack = f"$JS.ACK.{name}.{consumer}.1.{revision}.{sequence}.1.0"
                    return f"MSG test {sid} {ack} 1\r\n{body}\r\n".encode()

                if name == "O_BYTES":
                    assert len(consumer) == 32
                    size = len(f"test$JS.ACK.{name}.{consumer}.1.4.1.1.0a")
                    assert request["batch"] == (2 if attempt == 3 else 3)
                    assert request.get("no_wait", False) == (attempt in (1, 4))
                    if attempt == 2:
                        assert request["max_bytes"] == 2 * size - 1
                        conn.sendall(ordered_delivery(4, 1, "a") + status_frame(inbox, sid, 409, "Consumer Deleted"))
                    elif attempt == 3:
                        assert request["max_bytes"] == size - 1
                        conn.sendall(status_frame(inbox, sid, 409, "Message Size Exceeds MaxBytes",
                                                  f"Nats-Pending-Messages: 2\r\nNats-Pending-Bytes: {size - 1}\r\n"))
                    else:
                        assert request["max_bytes"] == size
                        conn.sendall(ordered_delivery(4, 1, "a") if attempt == 1 else ordered_delivery(7, 1, "b"))
                    continue

                assert request["batch"] == (1 if name == "O_LEAD" and attempt == 2 else 2)
                if name == "O_LEAD" and attempt == 2:
                    conn.sendall(ordered_delivery(7, 1, "b"))
                elif name in ("O_LAST", "O_NEW"):
                    # Inject a status frame before delivery; this is not a Raft failover.
                    if attempt == 1:
                        conn.sendall(status_frame(inbox, sid, 409, "Leadership Change"))
                    else:
                        conn.sendall(ordered_delivery(5, 1, "a") + ordered_delivery(6, 2, "b"))
                elif name == "O_LPS" or (name == "O_LPS_EARLY" and attempt == 2):
                    # a@1, old-b@2, b@3: the broker's initial selection omits old-b.
                    conn.sendall(ordered_delivery(1, 1, "a") + ordered_delivery(3, 2, "b"))
                else:
                    data = b"" if name == "O_LPS_EARLY" else ordered_delivery(1 if name.startswith("O_LPS") else 4, 1, "a")
                    description = {"O_OTHER": "Leadership Change pending", "O_LPS_DELETED": "Consumer Deleted"}.get(name, "Leadership Change")
                    conn.sendall(data + status_frame(inbox, sid, 409, description))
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
                return status_frame(inbox, sid, code, description)

            if name in ("ONESHOT", "CONTINUOUS", "HEARTBEAT", "REPORT_HB"):
                assert request["batch"] == 1 and request["idle_heartbeat"] == 80_000_000
                if name == "ONESHOT":
                    assert attempt == 1
                elif name in ("CONTINUOUS", "REPORT_HB"):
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
            elif name == "STOP_AFTER":
                assert attempt in (1, 2) and request["batch"] == 3 - attempt
                send(1, 2) if attempt == 1 else send(3)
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
            elif name in ("C_LEAD", "C_DRAIN", "C_OTHER", "F_LEAD", "M_LEAD", "M_DRAIN",
                          "C_SHUTDOWN", "C_SHUTDOWN_OTHER", "M_SHUTDOWN"):
                assert session == 1
                if attempt == 1:
                    assert request["batch"] == 2
                    if name != "F_LEAD":
                        send(1)
                    description = "Server Shutdown" if "SHUTDOWN" in name else "Leadership Change"
                    if name.endswith("_OTHER"):
                        description += " pending"
                    conn.sendall(status(409, description))
                else:
                    assert attempt == 2 and name in ("C_LEAD", "M_LEAD", "C_SHUTDOWN", "M_SHUTDOWN") and request["batch"] == 1
                    send(2)
            elif name.startswith(("C_REC_", "M_REC_")):
                scenario = name[6:]
                assert session == 1 and request["batch"] == 1
                assert request.get("idle_heartbeat") == (15_000_000 if scenario == "READY" else None)
                if scenario == "TIMEOUT":
                    assert attempt == 1
                elif scenario == "INITIAL":
                    assert attempt == 1
                    conn.sendall(status(503, "No Responders"))
                elif attempt == 1:
                    conn.sendall(status(409, "Leadership Change" if name.startswith("C") else "Server Shutdown"))
                elif scenario == "RESET":
                    assert attempt <= 3
                    conn.sendall(status(408, "Request Timeout") if attempt == 2 else status(503, "No Responders"))
                elif scenario == "LOST":
                    if attempt == 2:
                        stale, rejected_at = sid, time.monotonic()
                    else:
                        assert attempt == 3 and time.monotonic() - rejected_at >= .115
                        send(2, target=stale)
                        send(1)
                elif scenario == "READY" and attempt == 3:
                    assert time.monotonic() - rejected_at >= .010
                    send(1)
                else:
                    if attempt > 2:
                        assert scenario == "FULL" and attempt <= 4
                        assert time.monotonic() - rejected_at >= (.010 if attempt == 3 else .025)
                    rejected_at = time.monotonic()
                    conn.sendall(status(503, "No Responders"))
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


def serve_ordered_ws(conn, session, previous):
    """Keep the first socket in Await_Close long enough for a retry timer."""
    with conn.makefile("rb") as stream:
        assert stream.readline().startswith(b"GET / HTTP/1.1\r\n")
        fields = {}
        while (line := stream.readline()) != b"\r\n":
            name, value = line.split(b":", 1)
            fields[name.lower()] = value.strip()
        accept = base64.b64encode(hashlib.sha1(
            fields[b"sec-websocket-key"] + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
        conn.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                     b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")

        def send(payload, opcode=2):
            size = len(payload)
            length = bytes([size]) if size < 126 else b"\x7e" + size.to_bytes(2, "big")
            conn.sendall(bytes([0x80 | opcode]) + length + payload)

        def receive():
            header = stream.read(2)
            if not header:
                return 0, b""
            opcode, size = header
            assert size & 0x80
            size &= 0x7f
            if size in (126, 127):
                size = int.from_bytes(stream.read(2 if size == 126 else 8), "big")
            key = stream.read(4)
            return opcode & 15, bytes(b ^ key[i % 4] for i, b in enumerate(stream.read(size)))

        send(b'INFO {"version":"2.11.9","max_payload":1048576,"headers":true}\r\n')
        subs = {}
        created = pulled = False
        deletes = set()
        consumer = previous
        while True:
            opcode, commands = receive()
            if not opcode:
                assert session == 2 and created and pulled and consumer in deletes
                return consumer
            assert opcode == 2
            while commands:
                line, _, commands = commands.partition(b"\r\n")
                command, *args = line.split()
                if command == b"PING":
                    send(b"PONG\r\n")
                elif command == b"SUB":
                    subs[args[0]] = args[1]
                elif command == b"PUB":
                    subject, reply, size = args
                    body, commands = commands[:int(size)], commands[int(size) + 2:]
                    assert subject.endswith(b"." + consumer) or b".CREATE." in subject
                    target = subject.split(b".")[-1]
                    if b".MSG.NEXT." in subject:
                        assert created and not pulled
                        pulled = True
                        assert json.loads(body)["batch"] == (2 if session == 1 else 1)
                        ack = b"$JS.ACK.OP_WS." + consumer + f".1.{session}.1.1.0".encode()
                        send(b"MSG test " + subs[reply] + b" " + ack + b" 1\r\nx\r\n")
                        if session == 1:
                            send(b"-ERR 'User Authentication Expired'\r\n")
                            time.sleep(0.25)
                            send(b"\x03\xe8", opcode=8)
                            assert receive() == (8, b"\x03\xe8")
                            assert receive() == (0, b"")
                            return consumer
                    else:
                        sid, = (sid for sub, sid in subs.items() if sub.endswith(b"*") and reply.startswith(sub[:-1]))
                        if b".DELETE." in subject:
                            assert session == 2 and target not in deletes
                            deletes.add(target)
                            result = b'{"success":true}'
                        else:
                            assert b".CREATE.OP_WS." in subject and not created and target != previous
                            assert json.loads(body)["config"]["opt_start_seq"] == session
                            if session == 2:
                                assert previous in deletes
                            consumer, created = target, True
                            result = json.dumps({"stream_name": "OP_WS", "name": consumer.decode()}).encode()
                        send(b"MSG " + reply + b" " + sid + b" " + str(len(result)).encode() + b"\r\n" + result + b"\r\n")
                else:
                    assert command in (b"CONNECT", b"UNSUB"), line


if __name__ == "__main__" and sys.argv[2:] == ["ws"]:
    with socket.create_server(("127.0.0.1", int(sys.argv[1]))) as listener:
        listener.settimeout(10)
        print("READY", flush=True)
        previous = b""
        for session in (1, 2):
            conn, _ = listener.accept()
            with conn:
                conn.settimeout(5)
                previous = serve_ordered_ws(conn, session, previous)
    print("PASS: delayed WebSocket close preserves one Ordered reset for the new session")
    sys.exit(0)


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
    for prefix in ("C_REC_", "M_REC_"):
        assert 3 <= seen.pop(prefix + "FULL") <= 4
        for scenario, count in {"READY": 3, "LOST": 3, "STOP": 2, "DRAIN": 2, "INITIAL": 1, "TIMEOUT": 1, "RESET": 3}.items():
            assert seen.pop(prefix + scenario) == count
    assert seen == {"ONESHOT": 1, "CONTINUOUS": 2, "HEARTBEAT": 3, "REPORT_HB": 2, "COUNT": 2,
                    "BYTES": 2, "CAP": 2, "ORDERED": 2, "ORDERED_PULL": 2,
                    "C_LEAD": 2, "C_DRAIN": 1, "C_OTHER": 1, "F_LEAD": 1, "M_LEAD": 2, "M_DRAIN": 1,
                    "C_SHUTDOWN": 2, "C_SHUTDOWN_OTHER": 1, "M_SHUTDOWN": 2,
                    "O_LEAD": 2, "O_LEAD_PULL": 2, "O_DRAIN": 1, "O_DRAIN_PULL": 1, "O_OTHER": 1, "O_OTHER_PULL": 1,
                    "O_LAST": 2, "O_LAST_PULL": 2, "O_NEW": 2, "O_NEW_PULL": 2,
                    "O_LPS": 1, "O_LPS_PULL": 1, "O_LPS_RESET": 1, "O_LPS_RESET_PULL": 1,
                    "O_LPS_DELETED": 1, "O_LPS_DELETED_PULL": 1,
                    "O_LPS_EARLY": 2, "O_LPS_EARLY_PULL": 2,
                    "O_BYTES": 4, "O_BYTES_PULL": 4,
                    "OP_ORDERED": 2, "OP_ORDERED_PULL": 3, "OP_ORDERED_DELETE": 2, "OP_UNREAD": 1,
                    "OP_GAP": 2, "OP_GAP_PULL": 2, "OP_GAP_DELETE": 2,
                    "OP_LPS_EARLY": 1, "OP_LPS_EARLY_PULL": 1, "OP_LPS_EARLY_DELETE": 1,
                    "OP_LPS_GAP": 1, "OP_LPS_GAP_PULL": 1, "OP_LPS_GAP_DELETE": 1, "OP_LPS_UNREAD": 1,
                    "OP_LPS_HEARTBEAT": 1, "OP_LPS_HEARTBEAT_PULL": 1, "OP_LPS_HEARTBEAT_DELETE": 1,
                    "OP_LPS_UNAVAILABLE": 1, "OP_LPS_UNAVAILABLE_DELETE": 1,
                    "OP_LPS_TIMEOUT": 1, "OP_LPS_TIMEOUT_DELETE": 1, "OP_LPS_LOST": 1,
                    "OP_LAST": 2, "OP_LAST_PULL": 2, "OP_LAST_DELETE": 2,
                    "OP_NEW": 2, "OP_NEW_PULL": 2, "OP_NEW_DELETE": 2,
                    "OP_ZERO": 2, "OP_ZERO_PULL": 2, "OP_ZERO_DELETE": 2,
                    "OP_OVERFLOW": 1, "OP_OVERFLOW_DELETE": 1,
                    "OP_NO_FLOOR": 1, "OP_NO_FLOOR_DELETE": 1, "OP_CREATE_TIMEOUT": 1, "OP_CREATE_TIMEOUT_DELETE": 1,
                    "OP_CREATE_LOST": 1,
                    "OP_ABORT": 1, "OP_ABORT_DELETE": 1, "OP_STOP": 1, "OP_STOP_PULL": 1, "OP_STOP_DELETE": 1,
                    "OP_BAD": 1, "OP_BAD_DELETE": 1, "OP_CLOSE": 1, "OP_CLOSE_PULL": 1,
                    "NEXT_WAIT_PULL": 1, "NEXT_WAIT_RELEASE": 2,
                    "OP_NEXT_WAIT": 1, "OP_NEXT_WAIT_PULL": 1, "OP_NEXT_WAIT_RELEASE": 2, "OP_NEXT_WAIT_DELETE": 1,
                    "RESTART": 4, "WAIT_STOP": 1, "WAIT_DRAIN": 1,
                    "PIN": 2, "STOP": 1, "STOP_AFTER": 2, "TERMINAL": 1, "RECONNECT": 2, "CLOSE": 1, "CLOSED": 1}, seen
    print("PASS: refill credits, MaxWaiting backoff/cancellation, pin and heartbeat recovery, leadership status frames, ordered CREATE boundaries, persistent Ordered prefetch/recovery and last-per-subject termination, byte budgets, per-Next wait, callback teardown, reconnect, reset cap and shutdown")
