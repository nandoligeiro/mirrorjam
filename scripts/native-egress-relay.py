"""Disposable byte-transparent TCP/Unix relays. No TLS termination or payload logs."""
import asyncio
import sys
from pathlib import Path


async def copy(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()


async def relay(reader, writer, connect, counter):
    peer = None
    try:
        if counter is not None:
            with counter.open("a") as log:
                log.write("accepted\n")
        upstream, peer = await connect()
        tasks = [
            asyncio.create_task(copy(reader, peer)),
            asyncio.create_task(copy(upstream, writer)),
        ]
        _, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    except OSError:
        pass
    finally:
        writer.close()
        if peer is not None:
            peer.close()


async def main():
    mode, directory = sys.argv[1:]
    work = Path(directory)
    if mode == "host":
        async def handler(reader, writer):
            await relay(
                reader, writer,
                lambda: asyncio.open_connection("127.0.0.1", 49094),
                None,
            )
        servers = [await asyncio.start_unix_server(handler, path=work / "relay.sock")]
    else:
        servers = []
        for port in (49094, 49095):
            async def handler(reader, writer, port=port):
                await relay(
                    reader, writer,
                    lambda: asyncio.open_unix_connection(work / "relay.sock"),
                    work / f"accepted-{port}",
                )
            servers.append(await asyncio.start_server(handler, "127.0.0.1", port))
    (work / f"{mode}.ready").touch()
    await asyncio.gather(*(server.serve_forever() for server in servers))


asyncio.run(main())
