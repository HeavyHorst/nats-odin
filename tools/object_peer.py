"""Relay to a local broker and control Object Store reply delivery."""
import asyncio
import json
import sys


async def main(port, upstream):
    accepted = asyncio.get_running_loop().create_future()
    server = await asyncio.start_server(lambda r, w: accepted.set_result((r, w)), '127.0.0.1', port)
    print('LISTENING', flush=True)
    client, downstream = await asyncio.wait_for(accepted, 5)
    server.close()  # Stop accepting without waiting for the active connection.
    broker, upstream_writer = await asyncio.open_connection('127.0.0.1', upstream)

    async def to_broker():
        while data := await client.read(65536):
            upstream_writer.write(data)
            await upstream_writer.drain()

    sender = asyncio.create_task(to_broker())
    lookups = {}
    stale_delete = b''
    released_delete = False
    dropped_put_acks = set()
    rename_lookups = {}
    rename_lookup = b''
    released_rename = False
    dropped_rename_ack = False
    dropped_source_ack = False
    held_acks = {}
    released_acks = set()
    targets = {'OBJ_CANCEL_CHUNK': 1, 'OBJ_CANCEL_META': 2}
    consumer_create = b''
    consumer_released = False
    deliveries = 0
    try:
        while line := await asyncio.wait_for(broker.readline(), 5):
            fields = line.split()
            body = b''
            if fields[0] in (b'MSG', b'HMSG'):
                body = await broker.readexactly(int(fields[-1]) + 2)
            if fields[0] == b'MSG' and fields[1].startswith(b'object.cancel.release.'):
                suffix = fields[1].rsplit(b'.', 1)[1]
                if suffix == b'CREATE':
                    assert consumer_create and not consumer_released
                    consumer_released = True
                    downstream.write(consumer_create + line + body)
                    await downstream.drain()
                    continue
                stream = 'OBJ_CANCEL_' + suffix.decode()
                assert stream in targets and stream not in released_acks and stream in held_acks
                released_acks.add(stream)
                downstream.write(held_acks.pop(stream) + line + body)
                await downstream.drain()
                continue
            if fields[0] == b'MSG' and fields[1].startswith(b'_INBOX.') and body.startswith(b'{'):
                reply = json.loads(body)
                if (not consumer_released and reply.get('type') == 'io.nats.jetstream.api.v1.consumer_create_response'
                        and reply.get('stream_name') == 'OBJ_CANCEL_META'):
                    assert not consumer_create and reply.get('name')
                    consumer_create = line + body
                    continue
                stream = reply.get('stream')
                if isinstance(stream, str) and stream in targets and reply.get('seq') == targets[stream]:
                    assert stream not in held_acks and stream not in released_acks
                    held_acks[stream] = line + body
                    continue
                message = reply.get('message', {})
                if message.get('subject') == '$O.RENAME_CAS.M.b2xk' and not released_rename:
                    assert message['seq'] == 2 and not rename_lookup
                    request_id = int(fields[1].rsplit(b'.', 1)[1])
                    rename_lookups[request_id] = line + body
                    if len(rename_lookups) == 2:
                        rename_id, update_id = sorted(rename_lookups)
                        assert update_id == rename_id + 1
                        rename_lookup = rename_lookups[rename_id]
                        downstream.write(rename_lookups[update_id])
                        await downstream.drain()
                    continue
                if rename_lookup and reply.get('stream') == 'OBJ_RENAME_CAS' and reply.get('seq') == 3:
                    downstream.write(line + body + rename_lookup)
                    await downstream.drain()
                    rename_lookup = b''
                    released_rename = True
                    continue
                if reply.get('stream') == 'OBJ_RENAME_ACK' and reply.get('seq') == 3:
                    assert not dropped_rename_ack
                    dropped_rename_ack = True
                    continue
                if reply.get('stream') == 'OBJ_RENAME_SRC' and reply.get('seq') == 4:
                    assert not dropped_source_ack
                    dropped_source_ack = True
                    continue
                if message.get('subject') == '$O.CAS_OBJ.M.aXRlbQ==' and not released_delete:
                    assert message['seq'] == 2 and not stale_delete
                    request_id = int(fields[1].rsplit(b'.', 1)[1])
                    lookups[request_id] = line + body
                    if len(lookups) == 2:
                        put_id, delete_id = sorted(lookups)
                        assert delete_id == put_id + 1
                        downstream.write(lookups[put_id])
                        await downstream.drain()
                        stale_delete = lookups[delete_id]
                    continue
                if stale_delete and reply.get('stream') == 'OBJ_CAS_OBJ' and reply.get('seq') == 4:
                    downstream.write(line + body + stale_delete)
                    await downstream.drain()
                    stale_delete = b''
                    released_delete = True
                    continue
                if reply.get('stream') in ('OBJ_ACK_OBJ', 'OBJ_ACK_STREAM') and reply.get('seq') == 2:
                    assert reply['stream'] not in dropped_put_acks
                    dropped_put_acks.add(reply['stream'])
                    continue
            if fields[0] in (b'MSG', b'HMSG') and fields[1].startswith(b'$O.ACK_OBJ.C.'):
                deliveries += 1
                if deliveries == 2:
                    break  # Broker sent the chunk; Get still has a pending pull.
            downstream.write(line + body)
            await downstream.drain()
        assert dropped_put_acks == {'OBJ_ACK_OBJ', 'OBJ_ACK_STREAM'}
        assert released_acks == targets.keys() and not held_acks
        assert consumer_released
        assert released_delete and released_rename and dropped_rename_ack and dropped_source_ack and deliveries == 2
    finally:
        sender.cancel()
        downstream.close()
        upstream_writer.close()
        await downstream.wait_closed()
        await upstream_writer.wait_closed()


asyncio.run(main(*map(int, sys.argv[1:])))
