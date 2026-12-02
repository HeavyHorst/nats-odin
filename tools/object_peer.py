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
    dropped_ack = False
    deliveries = 0
    try:
        while line := await asyncio.wait_for(broker.readline(), 5):
            fields = line.split()
            body = b''
            if fields[0] in (b'MSG', b'HMSG'):
                body = await broker.readexactly(int(fields[-1]) + 2)
            if fields[0] == b'MSG' and fields[1].startswith(b'_INBOX.') and body.startswith(b'{'):
                reply = json.loads(body)
                message = reply.get('message', {})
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
                if reply.get('stream') == 'OBJ_ACK_OBJ' and reply.get('seq') == 2:
                    assert not dropped_ack
                    dropped_ack = True
                    continue
            if fields[0] in (b'MSG', b'HMSG') and fields[1].startswith(b'$O.ACK_OBJ.C.'):
                deliveries += 1
                if deliveries == 2:
                    break  # Broker sent the chunk; Get still has a pending pull.
            downstream.write(line + body)
            await downstream.drain()
        assert released_delete and dropped_ack and deliveries == 2, (released_delete, dropped_ack, deliveries)
    finally:
        sender.cancel()
        downstream.close()
        upstream_writer.close()
        await downstream.wait_closed()
        await upstream_writer.wait_closed()


asyncio.run(main(*map(int, sys.argv[1:])))
