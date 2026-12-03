"""Async TCP publishers, concurrent subscriptions and UDP discovery."""

import asyncio
import socket
from dataclasses import dataclass, field
from ipaddress import IPv4Address
from uuid import uuid4

from . import wire


@dataclass(eq=False)
class _Peer:
    writer: asyncio.StreamWriter
    queue: asyncio.Queue
    selected: set = field(default_factory=set)
    run: str | None = None


class _DiscoveryResponder(asyncio.DatagramProtocol):
    def __init__(self, publisher, reply):
        self.publisher = publisher
        self.reply = reply

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, address):
        try:
            request = wire.loads(data, True)
            if request["type"] != "discover":
                return
            catalog = self.publisher.catalog
            response = wire.dumps(dict(type="source", requestId=request["requestId"],
                                       sourceId=catalog["sourceId"], instanceId=catalog["instanceId"],
                                       name=catalog["name"], tcpPort=self.publisher.port,
                                       webSocketPort=None), True)
            if self.reply is None:
                self.transport.sendto(response, address)
            else:
                self.reply.sendto(response, address)
        except (wire.ProtocolError, OSError):
            pass


class Publisher:
    """Call publish and replace_catalog from the event loop that started the publisher."""

    def __init__(self, source_id, name, channels=(), *, maximum_clients=16, queue_size=128):
        if maximum_clients < 1 or queue_size < 1:
            raise ValueError("queue size and client limit must be positive")
        self.maximum_clients = maximum_clients
        self.queue_size = queue_size
        self.peers = set()
        self.tasks = set()
        self.catalog = dict(type="catalog", sourceId=source_id, instanceId=str(uuid4()),
                            runId=str(uuid4()), name=name, channels=[])
        self.listener = self.discovery = None
        self.discovery_reply = None
        self.replace_catalog(channels)

    async def start(self, bind="127.0.0.1", port=wire.TCP_PORT, discovery_port=wire.DISCOVERY_PORT):
        if self.listener is not None:
            raise RuntimeError("publisher already started")
        address = IPv4Address(bind)
        if address.is_unspecified:
            raise ValueError("select a concrete IPv4 interface")
        self.listener = await asyncio.start_server(self._connected, bind, port)
        self.port = self.listener.sockets[0].getsockname()[1]
        try:
            if discovery_port is not None:
                receive_address = bind
                if not address.is_loopback:
                    receive_address = "0.0.0.0"
                    self.discovery_reply = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                    self.discovery_reply.setblocking(False)
                    self.discovery_reply.bind((bind, 0))
                self.discovery, _ = await asyncio.get_running_loop().create_datagram_endpoint(
                    lambda: _DiscoveryResponder(self, self.discovery_reply), local_addr=(receive_address, discovery_port),
                    family=socket.AF_INET, allow_broadcast=True)
        except BaseException:
            await self.close()
            raise
        return self

    def replace_catalog(self, channels):
        catalogue = dict(self.catalog, runId=str(uuid4()), channels=[dict(item) for item in channels])
        message = wire.frame(catalogue)
        self.catalog = catalogue
        self.channels = {item["id"]: item for item in catalogue["channels"]}
        self.sequences = {}
        for peer in tuple(self.peers):
            peer.selected.clear()
            peer.run = None
            self._enqueue(peer, message)

    def publish(self, channel_id, value=None, *, quality="good", sampled_utc=None):
        channel = self.channels[channel_id]
        run = self.catalog["runId"]
        sequence = self.sequences.get(channel_id, 0)
        sample = dict(channelId=channel_id, sequence=sequence, quality=quality, sampledUtc=sampled_utc,
                      numberValue=value if channel["valueType"] == "number" else None,
                      textValue=value if channel["valueType"] == "text" else None,
                      originSourceId=self.catalog["sourceId"], originRunId=run,
                      originChannelId=channel_id, relayHop=0)
        wire.require(channel["relayHop"] == 0, "publish accepts direct readings only")
        message = wire.frame(dict(type="samples", runId=run, samples=[sample]))
        self.sequences[channel_id] = sequence + 1
        for peer in tuple(self.peers):
            if peer.run == run and channel_id in peer.selected:
                self._enqueue(peer, message)

    def _enqueue(self, peer, message):
        try:
            peer.queue.put_nowait(message)
        except asyncio.QueueFull:
            peer.writer.transport.abort()

    async def _connected(self, reader, writer):
        if len(self.peers) >= self.maximum_clients:
            writer.close()
            await writer.wait_closed()
            return
        peer = _Peer(writer, asyncio.Queue(self.queue_size))
        self.peers.add(peer)
        task = asyncio.current_task()
        self.tasks.add(task)
        self._enqueue(peer, wire.frame(self.catalog))
        tasks = [asyncio.create_task(coro) for coro in (self._receive(peer, reader), self._send(peer),
                                                        self._heartbeat(peer))]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for worker in tasks:
                worker.cancel()
            self.peers.discard(peer)
            self.tasks.discard(task)
            writer.transport.abort()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _receive(self, peer, reader):
        while True:
            message = await wire.read(reader)
            if message["type"] == "heartbeat":
                continue
            wire.require(message["type"] == "subscribe", "unexpected client message")
            run = message["runId"]
            wire.require(run == self.catalog["runId"], "subscription has an obsolete run")
            selection = set(message["channelIds"])
            wire.require(selection <= self.channels.keys(), "subscription has unknown channels")
            peer.run = run
            peer.selected = selection

    async def _send(self, peer):
        while True:
            peer.writer.write(await peer.queue.get())
            async with asyncio.timeout(wire.SILENCE_TIMEOUT):
                await peer.writer.drain()

    async def _heartbeat(self, peer):
        while True:
            await asyncio.sleep(wire.HEARTBEAT_INTERVAL)
            self._enqueue(peer, wire.frame(dict(type="heartbeat", sentUtc=wire.now())))

    async def close(self):
        if self.discovery is not None:
            self.discovery.close()
            self.discovery = None
        if self.discovery_reply is not None:
            self.discovery_reply.close()
            self.discovery_reply = None
        if self.listener is not None:
            self.listener.close()
            await self.listener.wait_closed()
            self.listener = None
        tasks = tuple(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def discover(target="255.255.255.255", port=wire.DISCOVERY_PORT, *, timeout=1.0):
    """Return correlated adverts with the packet sender's address."""
    request_id = str(uuid4())
    request = wire.dumps(dict(type="discover", requestId=request_id), True)
    loop = asyncio.get_running_loop()
    sources = {}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setblocking(False)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        await loop.sock_sendto(sock, request, (target, port))
        try:
            async with asyncio.timeout(timeout):
                while True:
                    data, address = await loop.sock_recvfrom(sock, wire.MAX_DATAGRAM + 1)
                    try:
                        response = wire.loads(data, True)
                        if response["type"] == "source" and response["requestId"] == request_id:
                            sources.setdefault(response["sourceId"], dict(response, address=address[0]))
                    except wire.ProtocolError:
                        continue
        except TimeoutError:
            return list(sources.values())


async def subscribe(host, port, channels=(), *, expected_source=None, local_source=None, on_catalog=None):
    """Yield samples from one publisher. Run one iterator per endpoint concurrently."""
    async with asyncio.timeout(5):
        reader, writer = await asyncio.open_connection(host, port)
    sender = None
    lock = asyncio.Lock()

    async def send(value):
        async with lock:
            writer.write(wire.frame(value))
            async with asyncio.timeout(wire.SILENCE_TIMEOUT):
                await writer.drain()

    async def heartbeat():
        while True:
            await asyncio.sleep(wire.HEARTBEAT_INTERVAL)
            await send(dict(type="heartbeat", sentUtc=wire.now()))

    try:
        catalog = None
        selection = {}
        sequences = {}
        sender = asyncio.create_task(heartbeat())
        while True:
            message = await wire.read(reader)
            if catalog is None:
                wire.require(message["type"] == "catalog", "catalog must be first")
            kind = message["type"]
            if kind == "catalog":
                origin = message["sourceId"]
                wire.require(origin != local_source and (expected_source is None or origin == expected_source),
                             "unexpected source identity")
                if catalog:
                    wire.require(origin == catalog["sourceId"] and message["instanceId"] == catalog["instanceId"]
                                 and message["runId"] != catalog["runId"], "invalid replacement catalog")
                catalog = message
                selection = {item["id"]: item for item in catalog["channels"]
                             if not channels or item["id"] in channels}
                sequences.clear()
                await send(dict(type="subscribe", runId=catalog["runId"], channelIds=list(selection)))
                if on_catalog:
                    on_catalog(catalog)
            elif kind == "samples":
                wire.require(message["runId"] == catalog["runId"], "samples have an obsolete run")
                for item in message["samples"]:
                    channel = selection.get(item["channelId"])
                    wire.require(channel is not None, "sample for an unselected channel")
                    keys = ("originSourceId", "originChannelId", "relayHop")
                    wire.require(all(item[k] == channel[k] for k in keys), "unexpected origin")
                    if item["relayHop"] == 0:
                        wire.require(item["originRunId"] == catalog["runId"], "unexpected origin run")
                    if item["quality"] == "good":
                        wire.require((item.get("numberValue") is not None) == (channel["valueType"] == "number"),
                                     "unexpected sample value type")
                    if item["originSourceId"] == local_source:
                        continue
                    key = item["originSourceId"], item["originRunId"], item["originChannelId"]
                    previous = sequences.get(key)
                    sequence = item["sequence"]
                    if previous is not None and sequence <= previous:
                        continue
                    sequences[key] = sequence
                    yield dict(item, sourceId=catalog["sourceId"], runId=catalog["runId"],
                               receivedUtc=wire.now(), missing=0 if previous is None else sequence - previous - 1)
            else:
                wire.require(kind == "heartbeat", "unexpected server message")
    finally:
        if sender:
            sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)
        writer.transport.abort()
