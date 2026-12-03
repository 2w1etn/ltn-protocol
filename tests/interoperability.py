"""Exercise every built LTN publisher and consumer on Windows or Linux."""
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from queue import Empty, Queue
import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "python"))
from ltn_protocol import wire

JAR = ROOT / "java/target/ltn-protocol-1.0.0-examples.jar"
DOTNET = ROOT / "dotnet/Ltn.Samples/bin/Debug/net10.0/Ltn.Samples.dll"
RUST = ROOT / "rust/target/debug"
SUFFIX = ".exe" if os.name == "nt" else ""
LOOPBACK = "127.0.0.1"


def command(language, role):
    match language:
        case "dotnet":
            return ["dotnet", str(DOTNET), role]
        case "java":
            return ["java", "-jar", str(JAR), role]
        case "python":
            return [sys.executable, "-m", "ltn_protocol.cli", role]
        case "rust":
            return [str(RUST / f"ltn-{role}{SUFFIX}")]
    raise ValueError(language)


def free_port(kind):
    with socket.socket(socket.AF_INET, kind) as sock:
        sock.bind((LOOPBACK, 0))
        return sock.getsockname()[1]


class Demo:
    def __init__(self, stack, folder, language, role, options=()):
        env = dict(os.environ, PYTHONPATH=str(ROOT / "python"), PYTHONUNBUFFERED="1")
        self.process = subprocess.Popen(command(language, role) + list(options), env=env, cwd=folder,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf8")
        self.output = Queue()
        self.errors = []
        self.label = f"{language} {role}"
        stack.callback(self.close)
        for pipe, output in ((self.process.stdout, self.output.put), (self.process.stderr, self.errors.append)):
            threading.Thread(target=lambda pipe=pipe, output=output: [output(line.rstrip()) for line in pipe],
                             daemon=True).start()

    def next(self, until):
        try:
            return self.output.get(timeout=max(0, until - time.monotonic()))
        except Empty:
            raise AssertionError(f"{self.label} exited={self.process.poll()} errors={self.errors[-8:]}") from None

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(3)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(3)

    def receive(self, expected, channel):
        seen = {}
        until = time.monotonic() + 12
        while set(seen) != set(expected):
            value = json.loads(self.next(until))
            assert value["channelId"] == channel, (self.label, value)
            assert value["sourceId"] in expected, (self.label, value)
            assert value["quality"] == "good", value
            assert (value["numberValue"] if channel == "rpm" else value["textValue"]) == expected[value["sourceId"]], value
            seen[value["sourceId"]] = value
        return seen


def receive_frame(sock):
    def exact(size):
        data = bytearray()
        while len(data) < size:
            chunk = sock.recv(size - len(data))
            if not chunk:
                raise EOFError
            data.extend(chunk)
        return data
    length, = struct.unpack(">I", exact(4))
    return wire.loads(exact(length))


def verify_guard(port):
    with socket.create_connection((LOOPBACK, port), 3) as peer:
        first = receive_frame(peer)
        request = wire.frame({"type": "subscribe", "runId": first["runId"], "channelIds": ["rpm"]})
        for byte in request:
            peer.sendall(bytes([byte]))
        assert receive_frame(peer)["samples"][0]["channelId"] == "rpm"
        peer.sendall(struct.pack(">I", 262145))
        try:
            while peer.recv(4096):
                pass
        except ConnectionResetError:
            pass

    with socket.create_connection((LOOPBACK, port), 3) as peer:
        receive_frame(peer)
        invalid = b'{"type":"heartbeat","type":"heartbeat","sentUtc":"2026-01-01T00:00:00Z"}'
        peer.sendall(struct.pack(">I", len(invalid)) + invalid)
        try:
            assert peer.recv(1) == b""
        except ConnectionResetError:
            pass


def verify_silent_peer(port):
    with socket.create_connection((LOOPBACK, port), 3) as peer:
        peer.settimeout(19)
        assert receive_frame(peer)["type"] == "catalog"
        received = 0
        started = time.monotonic()
        while True:
            try:
                frame = receive_frame(peer)
            except (EOFError, ConnectionResetError):
                break
            assert frame["type"] == "heartbeat", frame
            received += 1
        assert received >= 2 and 13 <= time.monotonic() - started <= 19


def fixture_server(listener, finished):
    fixture = json.loads((ROOT / "fixtures/session.json").read_text(encoding="utf8"))
    try:
        for attempt in range(2):
            with listener.accept()[0] as peer:
                catalogue = fixture["catalog"].copy()
                if attempt:
                    catalogue.update(instanceId=str(uuid.uuid4()), runId=str(uuid.uuid4()))
                for run_index in range(2):
                    if run_index:
                        catalogue["runId"] = str(uuid.uuid4())
                    data = wire.frame(catalogue)
                    for offset in range(0, len(data), 3):
                        peer.sendall(data[offset:offset + 3])
                    request = receive_frame(peer)
                    assert request["type"] == "subscribe" and request["channelIds"] == ["rpm"], request
                    assert request["runId"] == catalogue["runId"], request
                    batch = {"type": "samples", "runId": catalogue["runId"],
                             "samples": [dict(fixture["samples"]["samples"][0], originRunId=catalogue["runId"])]}
                    peer.sendall(wire.frame(batch))
        finished.put(None)
    except Exception as error:
        finished.put(error)


def check_fixture(folder, language):
    with ExitStack() as stack:
        listener = stack.enter_context(socket.socket())
        listener.bind((LOOPBACK, 0))
        listener.listen()
        listener.settimeout(10)
        results = Queue()
        thread = threading.Thread(target=fixture_server, args=(listener, results), daemon=True)
        thread.start()
        consumer = Demo(stack, folder, language, "consume", ["--source", f"{LOOPBACK}:{listener.getsockname()[1]}",
                                                              "--channel", "rpm"])
        values = [json.loads(consumer.next(time.monotonic() + 12)) for _ in range(4)]
        assert len({value["runId"] for value in values}) == 4, values
        assert len({value["sourceId"] for value in values}) == 1, values
        failure = results.get(timeout=2)
        if failure:
            raise failure


def main():
    languages = ("dotnet", "java", "python", "rust")
    with tempfile.TemporaryDirectory(prefix="ltn-interoperability-") as folder, ExitStack() as stack:
        ports = set()
        def allocate(kind):
            while (port := free_port(kind)) in ports:
                pass
            ports.add(port)
            return port
        discovery_args = []
        expected = {}
        producers = []
        for index, language in enumerate(languages):
            tcp = allocate(socket.SOCK_STREAM)
            udp = allocate(socket.SOCK_DGRAM)
            base = 1200 + 200 * index
            options = ["--bind", LOOPBACK, "--port", str(tcp), "--discovery-port", str(udp),
                       "--identity", str(Path(folder, f"{language}.id")), "--base", str(base)]
            producer = Demo(stack, folder, language, "publish", options)
            line = producer.next(time.monotonic() + 12)
            assert line.startswith(f"listening {LOOPBACK}:{tcp} "), line
            expected[line.split()[-1]] = base
            discovery_args += ["--discover", f"{LOOPBACK}:{udp}"]
            producers.append((producer, tcp))

        clients = []
        for index, language in enumerate(languages):
            channel = "rpm" if index % 2 == 0 else "mode"
            consumer = Demo(stack, folder, language, "consume", discovery_args + ["--channel", channel])
            clients.append((consumer, channel))
        for client, channel in clients:
            client.receive(expected if channel == "rpm" else dict.fromkeys(expected, "simulation"), channel)
            print(f"PASS {client.label} discovered and subscribed to all four publishers ({channel})", flush=True)

        for producer, port in producers:
            verify_guard(port)
            print(f"PASS {producer.label} fragmented requests and malformed input isolation", flush=True)

        with ThreadPoolExecutor(max_workers=4) as workers:
            deadlines = [workers.submit(verify_silent_peer, port) for _, port in producers]
            for (producer, _), deadline in zip(producers, deadlines):
                deadline.result()
                print(f"PASS {producer.label} heartbeats and silent peer expiry", flush=True)

        producers[0][0].close()
        del expected[next(iter(expected))]
        for client, channel in clients:
            observed = set()
            deadline = time.monotonic() + 8
            while observed != set(expected):
                value = json.loads(client.next(deadline))
                if value["sourceId"] in expected:
                    observed.add(value["sourceId"])
            assert observed == set(expected)
        print("PASS all four consumers continued after one publisher stopped", flush=True)

        for language in languages:
            check_fixture(folder, language)
            print(f"PASS {language} consumer direct address, fragmentation, catalogue replacement and reconnect", flush=True)
        print("PASS 16 concurrent publisher–consumer pairs", flush=True)


if __name__ == "__main__":
    main()
