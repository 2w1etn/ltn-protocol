package org.ltnprotocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.net.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;

public final class Publisher implements AutoCloseable {
    private final UUID source;
    private final UUID instance = UUID.randomUUID();
    private final String name;
    private final int maxClients;
    private final int queueCapacity;
    private final Set<Peer> peers = new HashSet<>();
    private final Map<String, Long> sequences = new HashMap<>();
    private Map<String, JsonNode> channels;
    private String run;
    private byte[] catalog;
    private ServerSocket listener;
    private DatagramSocket discovery;
    private DatagramSocket discoveryReply;
    private volatile boolean closed;

    public Publisher(UUID source, String name, List<ObjectNode> channels, int maxClients, int queueCapacity) throws IOException {
        if (maxClients < 1 || queueCapacity < 1) throw new IllegalArgumentException("limits must be positive");
        this.source = source;
        this.name = name;
        this.maxClients = maxClients;
        this.queueCapacity = queueCapacity;
        replaceCatalog(channels);
    }

    public synchronized void replaceCatalog(List<ObjectNode> definitions) throws IOException {
        Wire.require(!closed, "publisher closed");
        String revision = UUID.randomUUID().toString();
        var entries = Wire.array();
        var next = new HashMap<String, JsonNode>();
        for (var definition : definitions) {
            var entry = definition.deepCopy();
            entries.add(entry);
            next.put(entry.path("id").asText(), entry);
        }
        var value = Wire.object().put("type", "catalog").put("sourceId", source.toString())
            .put("instanceId", instance.toString()).put("runId", revision).put("name", name);
        value.set("channels", entries);
        catalog = Wire.bytes(value, false);
        run = revision;
        channels = next;
        sequences.clear();
        for (Peer peer : peers) {
            peer.selected = Set.of();
            peer.enqueue(catalog);
        }
    }

    public synchronized int start(InetAddress address, int tcpPort, Integer udpPort) throws IOException {
        Wire.require(address instanceof Inet4Address && !address.isAnyLocalAddress(), "select a concrete IPv4 interface");
        Wire.require(listener == null && !closed, "publisher already started or closed");
        try {
            listener = new ServerSocket();
            listener.bind(new InetSocketAddress(address, tcpPort));
            if (udpPort != null) {
                discovery = new DatagramSocket(address.isLoopbackAddress()
                    ? new InetSocketAddress(address, udpPort) : new InetSocketAddress("0.0.0.0", udpPort));
                if (!address.isLoopbackAddress()) discoveryReply = new DatagramSocket(new InetSocketAddress(address, 0));
            }
            Thread.startVirtualThread(this::accept);
            if (discovery != null) Thread.startVirtualThread(this::respond);
            return listener.getLocalPort();
        } catch (IOException ex) {
            close();
            throw ex;
        }
    }

    public synchronized void publish(String channelId, Object value, String quality, Instant timestamp) throws IOException {
        Wire.require(!closed, "publisher closed");
        var channel = channels.get(channelId);
        Wire.require(channel != null && channel.path("relayHop").asInt() == 0, "unknown direct channel");
        boolean numeric = channel.path("valueType").asText().equals("number");
        if (quality.equals("good"))
            Wire.require(numeric ? value instanceof Number : value instanceof String, "sample type differs from catalog");
        else Wire.require(value == null, "unavailable samples carry no value");
        long sequence = sequences.getOrDefault(channelId, 0L);
        var sample = Wire.object().put("channelId", channelId).put("sequence", sequence).put("quality", quality)
            .put("sampledUtc", timestamp == null ? null : timestamp.toString())
            .putNull("numberValue").putNull("textValue").put("originSourceId", source.toString())
            .put("originRunId", run).put("originChannelId", channelId).put("relayHop", 0);
        if (value != null) {
            if (numeric) sample.put("numberValue", ((Number)value).doubleValue());
            else sample.put("textValue", (String)value);
        }
        var envelope = Wire.object().put("type", "samples").put("runId", run);
        envelope.set("samples", Wire.array().add(sample));
        var payload = Wire.bytes(envelope, false);
        sequences.put(channelId, sequence + 1);
        for (Peer peer : peers) if (peer.selected.contains(channelId)) peer.enqueue(payload);
    }

    private void accept() {
        while (!closed) {
            try {
                var socket = listener.accept();
                synchronized (this) {
                    if (closed || peers.size() >= maxClients) {
                        socket.close();
                        continue;
                    }
                    socket.setTcpNoDelay(true);
                    socket.setSoTimeout(Wire.SILENCE_MS);
                    var peer = new Peer(socket);
                    peer.enqueue(catalog);
                    peers.add(peer);
                    Thread.startVirtualThread(peer::work);
                }
            } catch (IOException ex) {
                if (!closed) System.err.println("LTN listener: " + ex.getMessage());
                return;
            }
        }
    }

    private void respond() {
        var buffer = new byte[Wire.MAX_DATAGRAM + 1];
        while (!closed) {
            try {
                var packet = new DatagramPacket(buffer, buffer.length);
                discovery.receive(packet);
                var request = Wire.parse(Arrays.copyOfRange(packet.getData(), packet.getOffset(), packet.getOffset() + packet.getLength()), true);
                if (!request.path("type").asText().equals("discover")) continue;
                var response = Wire.object().put("type", "source").put("requestId", request.path("requestId").asText())
                    .put("sourceId", source.toString()).put("instanceId", instance.toString()).put("name", name)
                    .putNull("webSocketPort").put("tcpPort", listener.getLocalPort());
                var data = Wire.bytes(response, true);
                var reply = discoveryReply == null ? discovery : discoveryReply;
                reply.send(new DatagramPacket(data, data.length, packet.getSocketAddress()));
            } catch (IOException ex) {
                if (closed || discovery.isClosed()) return;
            }
        }
    }

    @Override public synchronized void close() {
        if (closed) return;
        closed = true;
        if (discovery != null) discovery.close();
        if (discoveryReply != null) discoveryReply.close();
        try { if (listener != null) listener.close(); }
        catch (IOException ignored) {}
        for (Peer peer : peers) peer.close();
    }

    private final class Peer {
        private final Socket socket;
        private final ArrayBlockingQueue<byte[]> queue = new ArrayBlockingQueue<>(queueCapacity);
        private Set<String> selected = Set.of();

        private Peer(Socket socket) { this.socket = socket; }
        private void enqueue(byte[] payload) { if (!queue.offer(payload)) close(); }
        private void close() { try { socket.close(); } catch (IOException ignored) {} }

        private void work() {
            try {
                var in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
                var out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
                Thread writer = Thread.startVirtualThread(() -> write(out));
                Thread heartbeat = Thread.startVirtualThread(this::heartbeat);
                try {
                    while (!socket.isClosed()) {
                        var value = Wire.read(in);
                        var kind = value.path("type").asText();
                        if (kind.equals("heartbeat")) continue;
                        Wire.require(kind.equals("subscribe"), "unexpected client message");
                        synchronized (Publisher.this) {
                            Wire.require(value.path("runId").asText().equals(run), "obsolete subscription");
                            var requested = new HashSet<String>();
                            for (var id : value.path("channelIds")) requested.add(id.asText());
                            Wire.require(channels.keySet().containsAll(requested), "unknown subscription channel");
                            selected = requested;
                        }
                    }
                } finally {
                    close();
                    writer.interrupt();
                    heartbeat.interrupt();
                }
            } catch (IOException ignored) {
                close();
            } finally {
                synchronized (Publisher.this) { peers.remove(this); }
            }
        }

        private void write(DataOutputStream out) {
            try { while (!socket.isClosed()) Wire.send(out, queue.take()); }
            catch (IOException | InterruptedException ignored) { close(); }
        }

        private void heartbeat() {
            try {
                while (!socket.isClosed()) {
                    Thread.sleep(5000);
                    enqueue(Wire.bytes(Wire.object().put("type", "heartbeat").put("sentUtc", Wire.now()), false));
                }
            } catch (IOException | InterruptedException ignored) { close(); }
        }
    }
}
