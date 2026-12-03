package org.ltnprotocol;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;

public final class Demo {
    private Demo() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || args.length % 2 != 1 || !Set.of("publish", "consume").contains(args[0]))
            throw new IllegalArgumentException("Usage: java -jar ltn-protocol-examples.jar publish|consume [--option value]");
        var options = new HashMap<String, List<String>>();
        for (int i = 1; i < args.length; i += 2)
            options.computeIfAbsent(args[i], ignored -> new ArrayList<>()).add(args[i + 1]);
        if (args[0].equals("publish")) publish(options);
        else consume(options);
    }

    private static String option(Map<String, List<String>> options, String name, String fallback) {
        return options.getOrDefault(name, List.of(fallback)).getLast();
    }

    private static void publish(Map<String, List<String>> options) throws Exception {
        var path = Path.of(option(options, "--identity", "java.identity"));
        try { Files.writeString(path, UUID.randomUUID().toString(), StandardOpenOption.CREATE_NEW); }
        catch (FileAlreadyExistsException ignored) {}
        var source = UUID.fromString(Files.readString(path).strip());
        var address = InetAddress.getByName(option(options, "--bind", "127.0.0.1"));
        int port = Integer.parseInt(option(options, "--port", Integer.toString(Wire.TCP_PORT)));
        int discovery = Integer.parseInt(option(options, "--discovery-port", Integer.toString(Wire.DISCOVERY_PORT)));
        double base = Double.parseDouble(option(options, "--base", "1600"));
        try (var publisher = new Publisher(source, option(options, "--name", "Java demo"),
            List.of(Wire.channel(source, "rpm", "Engine speed", "number", "rpm", 10),
                    Wire.channel(source, "mode", "Source mode", "text", null, 10)), 16, 128)) {
            int bound = publisher.start(address, port, discovery == 0 ? null : discovery);
            System.out.printf("listening %s:%d %s%n", address.getHostAddress(), bound, source);
            while (true) {
                var time = Instant.now();
                publisher.publish("rpm", base, "good", time);
                publisher.publish("mode", "simulation", "good", time);
                Thread.sleep(100);
            }
        }
    }

    private record Endpoint(String host, int port) {
        static Endpoint parse(String address, int port) {
            int index = address.lastIndexOf(':');
            return index < 0 ? new Endpoint(address, port)
                : new Endpoint(address.substring(0, index), Integer.parseInt(address.substring(index + 1)));
        }
    }

    private static void consume(Map<String, List<String>> options) throws Exception {
        var endpoints = new LinkedHashMap<Endpoint, UUID>();
        for (var value : options.getOrDefault("--source", List.of())) endpoints.put(Endpoint.parse(value, Wire.TCP_PORT), null);
        for (var value : options.getOrDefault("--discover", List.of())) {
            var endpoint = Endpoint.parse(value, Wire.DISCOVERY_PORT);
            for (var source : Subscriber.discover(InetAddress.getByName(endpoint.host()), endpoint.port()))
                if (source.tcpPort() != null)
                    endpoints.put(new Endpoint(source.address().getHostAddress(), source.tcpPort()), source.sourceId());
        }
        if (endpoints.isEmpty()) throw new IllegalArgumentException("No TCP sources. Use --source or --discover.");
        var channels = Set.copyOf(options.getOrDefault("--channel", List.of()));
        var workers = new ArrayList<Thread>();
        endpoints.forEach((endpoint, identity) -> workers.add(Thread.startVirtualThread(() -> follow(endpoint, identity, channels))));
        for (var worker : workers) worker.join();
    }

    private static void follow(Endpoint endpoint, UUID identity, Set<String> channels) {
        var expected = new java.util.concurrent.atomic.AtomicReference<>(identity);
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Subscriber.read(endpoint.host(), endpoint.port(), channels, expected.get(), null,
                    catalog -> expected.set(UUID.fromString(catalog.path("sourceId").asText())),
                    sample -> System.out.println(sample.data().deepCopy().put("sourceId", sample.sourceId().toString())
                        .put("runId", sample.runId().toString()).put("receivedUtc", sample.receivedUtc().toString())
                        .put("missing", sample.missing())));
            } catch (IOException ex) { System.err.println(endpoint + ": " + ex.getMessage()); }
            try { Thread.sleep(1000); }
            catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
        }
    }
}
