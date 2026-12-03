package org.ltnprotocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.net.*;
import java.time.Instant;
import java.util.*;
import java.util.function.Consumer;

public final class Subscriber {
    private Subscriber() {}

    public record Advertisement(UUID sourceId, UUID instanceId, String name, InetAddress address,
                                Integer tcpPort, Integer webSocketPort) {}

    public record Sample(UUID sourceId, UUID runId, ObjectNode data, Instant receivedUtc, long missing) {}

    public static List<Advertisement> discover(InetAddress target, int port) throws IOException {
        String id = UUID.randomUUID().toString();
        byte[] request = Wire.bytes(Wire.object().put("type", "discover").put("requestId", id), true);
        Map<UUID, Advertisement> sources = new LinkedHashMap<>();
        try (var socket = new DatagramSocket()) {
            socket.setBroadcast(true);
            socket.send(new DatagramPacket(request, request.length, target, port));
            long end = System.nanoTime() + 1_000_000_000L;
            while (System.nanoTime() < end) {
                socket.setSoTimeout((int)Math.max(1, (end - System.nanoTime()) / 1_000_000L));
                var buffer = new byte[Wire.MAX_DATAGRAM + 1];
                var packet = new DatagramPacket(buffer, buffer.length);
                try {
                    socket.receive(packet);
                    var response = Wire.parse(Arrays.copyOf(buffer, packet.getLength()), true);
                    if (!response.path("type").asText().equals("source") || !response.path("requestId").asText().equals(id)) continue;
                    var source = UUID.fromString(response.path("sourceId").asText());
                    sources.putIfAbsent(source, new Advertisement(source, UUID.fromString(response.path("instanceId").asText()),
                        response.path("name").asText(), packet.getAddress(), port(response, "tcpPort"), port(response, "webSocketPort")));
                } catch (SocketTimeoutException ex) { break; }
                catch (IOException ignored) {}
            }
        }
        return List.copyOf(sources.values());
    }

    private static Integer port(ObjectNode node, String name) {
        return Wire.present(node.get(name)) ? node.path(name).intValue() : null;
    }

    public static void read(String host, int port, Set<String> wanted, UUID expectedSource, UUID localSource,
                            Consumer<ObjectNode> onCatalog, Consumer<Sample> onSample) throws IOException {
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 5000);
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(Wire.SILENCE_MS);
            var in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            var out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            Thread heartbeat = Thread.startVirtualThread(() -> heartbeat(socket, out));
            try { readStream(in, out, wanted, expectedSource, localSource, onCatalog, onSample); }
            finally { heartbeat.interrupt(); }
        }
    }

    private static void readStream(DataInputStream in, DataOutputStream out, Set<String> wanted, UUID expectedSource,
                                   UUID localSource, Consumer<ObjectNode> onCatalog, Consumer<Sample> onSample) throws IOException {
        UUID source = null, instance = null, run = null;
        Map<String, JsonNode> selected = new HashMap<>();
        Map<String, Long> sequences = new HashMap<>();
        while (true) {
            var message = Wire.read(in);
            String type = message.path("type").asText();
            Wire.require(source != null || type.equals("catalog"), "catalog must be first");
            switch (type) {
                case "catalog" -> {
                    var nextSource = UUID.fromString(message.path("sourceId").asText());
                    var nextInstance = UUID.fromString(message.path("instanceId").asText());
                    var nextRun = UUID.fromString(message.path("runId").asText());
                    Wire.require(!nextSource.equals(localSource) && (expectedSource == null || nextSource.equals(expectedSource))
                        && (source == null || source.equals(nextSource) && instance.equals(nextInstance) && !run.equals(nextRun)),
                        "unexpected catalog identity");
                    source = nextSource;
                    instance = nextInstance;
                    run = nextRun;
                    selected.clear();
                    sequences.clear();
                    var selection = Wire.array();
                    for (var channel : message.path("channels")) {
                        var channelId = channel.path("id").asText();
                        if (wanted.isEmpty() || wanted.contains(channelId)) {
                            selected.put(channelId, channel);
                            selection.add(channelId);
                        }
                    }
                    var request = Wire.object().put("type", "subscribe").put("runId", run.toString());
                    request.set("channelIds", selection);
                    synchronized (out) { Wire.send(out, Wire.bytes(request, false)); }
                    onCatalog.accept(message.deepCopy());
                }
                case "samples" -> {
                    Wire.require(run.equals(UUID.fromString(message.path("runId").asText())), "obsolete sample run");
                    var received = Instant.now();
                    for (var item : message.path("samples")) {
                        var channel = selected.get(item.path("channelId").asText());
                        Wire.require(channel != null, "sample for unselected channel");
                        var origin = UUID.fromString(item.path("originSourceId").asText());
                        var originRun = UUID.fromString(item.path("originRunId").asText());
                        var originChannel = item.path("originChannelId").asText();
                        int hop = item.path("relayHop").asInt();
                        Wire.require(origin.equals(UUID.fromString(channel.path("originSourceId").asText()))
                            && originChannel.equals(channel.path("originChannelId").asText())
                            && hop == channel.path("relayHop").asInt() && (hop != 0 || originRun.equals(run)), "unexpected origin");
                        if (item.path("quality").asText().equals("good"))
                            Wire.require(Wire.present(item.get("numberValue")) == channel.path("valueType").asText().equals("number"),
                                "unexpected sample type");
                        if (origin.equals(localSource)) continue;
                        String key = origin.toString() + originRun + originChannel;
                        long sequence = item.path("sequence").asLong();
                        Long previous = sequences.get(key);
                        if (previous != null && sequence <= previous) continue;
                        sequences.put(key, sequence);
                        onSample.accept(new Sample(source, run, (ObjectNode)item, received, previous == null ? 0 : sequence - previous - 1));
                    }
                }
                case "heartbeat" -> {}
                default -> throw new IOException("unexpected server message");
            }
        }
    }

    private static void heartbeat(Socket socket, DataOutputStream out) {
        try {
            while (!socket.isClosed()) {
                Thread.sleep(5000);
                synchronized (out) { Wire.send(out, Wire.bytes(Wire.object().put("type", "heartbeat").put("sentUtc", Wire.now()), false)); }
            }
        } catch (IOException | InterruptedException ignored) {
            try { socket.close(); } catch (IOException alsoIgnored) {}
        }
    }
}
