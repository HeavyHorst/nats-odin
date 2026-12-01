"""Loopback TCP relay for the heartbeat integration test."""
import asyncio
from pathlib import Path
import sys

port, upstream = map(int, sys.argv[1:3])
scratch = Path(sys.argv[3])


async def relay(client, downstream):
    broker, upstream_writer = await asyncio.open_connection('127.0.0.1', upstream)
    blackhole = False

    async def to_broker():
        while data := await client.read(65536):
            if blackhole:
                print(f'DROP: {len(data)} client bytes; TCP left open', flush=True)
            else:
                upstream_writer.write(data)
                await upstream_writer.drain()

    async def to_client():
        nonlocal blackhole
        pongs = 0
        while line := await broker.readline():
            if line == b'PONG\r\n':
                pongs += 1
                if pongs == 4:  # Two handshake replies, control flush, heartbeat.
                    (scratch / 'held').touch()
                    assert await broker.readline() == b'PONG\r\n'  # Expiring flush.
                    assert await broker.readline() == b'PONG\r\n'  # Successful successor.
                    downstream.write(line)
                    await downstream.drain()
                    (scratch / 'first-pong').touch()
                    while 'HEARTBEAT_PONG:' not in (scratch / 'probe.log').read_text():
                        await asyncio.sleep(0.005)
                    downstream.write(line)
                    await downstream.drain()
                    (scratch / 'late-pong').touch()
                    while 'LATE_PONG:' not in (scratch / 'probe.log').read_text():
                        await asyncio.sleep(0.005)
                    downstream.write(line)
                    await downstream.drain()
                    blackhole = True
                    print('BLACKHOLE: forwarding disabled without sending FIN or RST', flush=True)
                    continue
            if not blackhole:
                downstream.write(line)
                await downstream.drain()

    tasks = [asyncio.create_task(to_broker()), asyncio.create_task(to_client())]
    try:
        finished, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in finished:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        downstream.close()
        upstream_writer.close()


async def main():
    server = await asyncio.start_server(relay, '127.0.0.1', port)
    print('LISTENING', flush=True)
    async with server:
        await server.serve_forever()


asyncio.run(main())
