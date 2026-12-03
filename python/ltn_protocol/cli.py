import argparse
import asyncio
import json
import sys
from pathlib import Path
from uuid import UUID, uuid4

from . import Publisher, ProtocolError, direct_channel, discover, subscribe
from .wire import DISCOVERY_PORT, TCP_PORT, now


def endpoint(value, default):
    host, separator, port = value.rpartition(":")
    return (host, int(port)) if separator else (value, default)


def identity(path):
    file = Path(path)
    try:
        with file.open("x", encoding="ascii") as stream:
            stream.write(str(uuid4()))
    except FileExistsError:
        pass
    return str(UUID(file.read_text(encoding="ascii").strip()))


async def publish(args):
    source = identity(args.identity)
    server = Publisher(source, args.name, [direct_channel(source, "rpm", "Engine speed", unit="rpm", rate=10),
                                           direct_channel(source, "mode", "Source mode", kind="text", rate=10)])
    try:
        await server.start(args.bind, args.port, args.discovery_port or None)
        print(f"listening {args.bind}:{server.port} {source}", flush=True)
        while True:
            stamp = now()
            server.publish("rpm", args.base, sampled_utc=stamp)
            server.publish("mode", "simulation", sampled_utc=stamp)
            await asyncio.sleep(.1)
    finally:
        await server.close()


async def receive(host, port, selected, expected):
    while True:
        try:
            async for sample in subscribe(host, port, selected, expected_source=expected):
                expected = sample["sourceId"]
                print(json.dumps(sample, separators=(",", ":")), flush=True)
        except (OSError, asyncio.IncompleteReadError, ProtocolError) as exc:
            print(f"{host}:{port}: {exc}", file=sys.stderr)
        await asyncio.sleep(1)


async def consume(args):
    sources = {endpoint(value, TCP_PORT): None for value in args.source}
    for value in args.discover:
        host, port = endpoint(value, DISCOVERY_PORT)
        for entry in await discover(host, port):
            if entry.get("tcpPort"):
                sources[(entry["address"], entry["tcpPort"])] = entry["sourceId"]
    if not sources:
        raise SystemExit("No TCP sources. Supply --source HOST[:PORT] or --discover ADDRESS[:PORT].")
    async with asyncio.TaskGroup() as tasks:
        for (host, port), expected in sources.items():
            tasks.create_task(receive(host, port, args.channel, expected))


def publisher_main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--name", default="Python demo")
    parser.add_argument("--identity", default="python.identity")
    parser.add_argument("--port", type=int, default=TCP_PORT)
    parser.add_argument("--discovery-port", type=int, default=DISCOVERY_PORT)
    parser.add_argument("--base", type=float, default=1200)
    asyncio.run(publish(parser.parse_args()))


def consumer_main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", action="append", default=[])
    parser.add_argument("--discover", action="append", default=[])
    parser.add_argument("--channel", action="append", default=[])
    args = parser.parse_args()
    asyncio.run(consume(args))


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in ("publish", "consume"):
        raise SystemExit("Usage: python -m ltn_protocol.cli publish|consume [arguments]")
    mode = sys.argv.pop(1)
    (publisher_main if mode == "publish" else consumer_main)()
