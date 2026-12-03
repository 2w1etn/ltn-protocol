package org.ltnprotocol;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.*;

public final class Wire {
    public static final int TCP_PORT = 50423;
    public static final int DISCOVERY_PORT = 50421;
    public static final int MAX_BYTES = 262144;
    public static final int MAX_DATAGRAM = 1200;
    public static final int SILENCE_MS = 15000;
    public static final long MAX_SEQUENCE = 9007199254740991L;
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
        .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
        .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(32).build())
        .build()).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private Wire() {}

    public static ObjectNode object() { return JSON.createObjectNode(); }
    public static ArrayNode array() { return JSON.createArrayNode(); }
    public static String now() { return Instant.now().toString(); }

    public static ObjectNode parse(byte[] payload, boolean discovery) throws IOException {
        require(payload.length > 0 && payload.length <= (discovery ? MAX_DATAGRAM : MAX_BYTES), "invalid message length");
        var value = JSON.readTree(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(payload)).toString());
        require(value != null && value.isObject(), "expected an object");
        validate((ObjectNode)value, discovery);
        return (ObjectNode)value;
    }

    public static byte[] bytes(ObjectNode value, boolean discovery) throws IOException {
        validate(value, discovery);
        var payload = JSON.writeValueAsBytes(value);
        require(payload.length <= (discovery ? MAX_DATAGRAM : MAX_BYTES), "message too large");
        return payload;
    }

    static ObjectNode read(DataInputStream in) throws IOException {
        int size = in.readInt();
        require(size > 0 && size <= MAX_BYTES, "invalid frame length");
        byte[] payload = new byte[size];
        in.readFully(payload);
        return parse(payload, false);
    }

    static void send(DataOutputStream out, byte[] payload) throws IOException {
        out.writeInt(payload.length);
        out.write(payload);
        out.flush();
    }

    public static ObjectNode channel(UUID sourceId, String id, String name, String type, String unit, double rate) {
        var result = object().put("id", id).put("name", name).put("valueType", type).put("unit", unit)
            .put("originSourceId", sourceId.toString()).put("originChannelId", id).put("relayHop", 0)
            .putNull("group").putNull("description").putNull("minimum").putNull("maximum");
        return rate > 0 ? result.put("nominalRateHz", rate) : result.putNull("nominalRateHz");
    }

    static void require(boolean test, String issue) throws IOException {
        if (!test) throw new IOException(issue);
    }

    static String text(JsonNode value, int limit, boolean empty) throws IOException {
        require(value != null && value.isTextual(), "expected text");
        String text = value.textValue();
        require(text.length() <= limit && (empty || !text.isBlank()) && text.chars().noneMatch(Character::isISOControl)
            && StandardCharsets.UTF_8.newEncoder().canEncode(text), "invalid text");
        return text;
    }

    static String id(JsonNode value) throws IOException {
        String id = text(value, 256, false);
        require(id.chars().allMatch(c -> c >= 32 && c <= 126), "invalid channel ID");
        return id;
    }

    static String uuid(JsonNode value) throws IOException {
        String text = text(value, 36, false);
        try {
            var id = UUID.fromString(text);
            require(id.toString().equalsIgnoreCase(text) && (id.getLeastSignificantBits() != 0 || id.getMostSignificantBits() != 0),
                "invalid UUID");
            return id.toString();
        } catch (IllegalArgumentException ex) { throw new IOException("invalid UUID", ex); }
    }

    static long integer(JsonNode value, long lower, long upper) throws IOException {
        require(value != null && value.isIntegralNumber() && value.canConvertToLong()
            && value.longValue() >= lower && value.longValue() <= upper, "invalid integer");
        return value.longValue();
    }

    static boolean present(JsonNode value) { return value != null && !value.isNull(); }

    static Double number(JsonNode value) throws IOException {
        if (!present(value)) return null;
        require(value.isNumber() && Double.isFinite(value.doubleValue()), "expected finite number");
        return value.doubleValue();
    }

    static void utc(JsonNode value) throws IOException {
        try { require(OffsetDateTime.parse(text(value, 40, false)).getOffset().equals(ZoneOffset.UTC), "expected UTC"); }
        catch (java.time.DateTimeException ex) { throw new IOException("invalid UTC timestamp", ex); }
    }

    static void fields(JsonNode value, String mandatory, String optional) throws IOException {
        require(value != null && value.isObject(), "expected object");
        Set<String> required = new HashSet<>(Arrays.asList(mandatory.split(" ")));
        Set<String> allowed = new HashSet<>(required);
        if (!optional.isEmpty()) allowed.addAll(Arrays.asList(optional.split(" ")));
        var fields = value.fieldNames();
        while (fields.hasNext()) {
            var field = fields.next();
            require(allowed.contains(field), "unknown field: " + field);
            required.remove(field);
        }
        require(required.isEmpty(), "missing fields: " + required);
    }

    static JsonNode collection(JsonNode value, int limit) throws IOException {
        require(value != null && value.isArray() && value.size() <= limit, "invalid collection");
        return value;
    }

    static void validate(ObjectNode value, boolean discovery) throws IOException {
        var type = text(value.get("type"), 32, false);
        if (discovery) {
            if (type.equals("discover")) fields(value, "type requestId", "");
            else if (type.equals("source")) {
                fields(value, "type requestId sourceId instanceId name", "tcpPort webSocketPort");
                uuid(value.get("sourceId")); uuid(value.get("instanceId")); text(value.get("name"), 256, false);
                var tcp = value.get("tcpPort");
                var web = value.get("webSocketPort");
                if (present(tcp)) integer(tcp, 1, 65535);
                if (present(web)) integer(web, 1, 65535);
                require(present(tcp) || present(web), "missing transport");
            } else throw new IOException("unknown discovery message");
            uuid(value.get("requestId"));
            return;
        }
        switch (type) {
            case "catalog" -> {
                fields(value, "type sourceId instanceId runId name channels", "");
                String source = uuid(value.get("sourceId"));
                uuid(value.get("instanceId")); uuid(value.get("runId")); text(value.get("name"), 256, false);
                Set<String> identifiers = new HashSet<>();
                for (JsonNode channel : collection(value.get("channels"), 1024)) {
                    fields(channel, "id name valueType originSourceId originChannelId relayHop",
                        "group description unit minimum maximum nominalRateHz");
                    String id = id(channel.get("id"));
                    require(identifiers.add(id), "duplicate channel");
                    text(channel.get("name"), 256, false);
                    if (present(channel.get("unit"))) text(channel.get("unit"), 32, false);
                    if (present(channel.get("group"))) text(channel.get("group"), 256, false);
                    if (present(channel.get("description"))) text(channel.get("description"), 1024, false);
                    require(Set.of("text", "number").contains(text(channel.get("valueType"), 8, false)), "invalid value type");
                    Double minimum = number(channel.get("minimum")), maximum = number(channel.get("maximum"));
                    Double rate = number(channel.get("nominalRateHz"));
                    require((minimum == null || maximum == null || minimum <= maximum) && (rate == null || rate > 0), "invalid limits");
                    String origin = uuid(channel.get("originSourceId")), originChannel = id(channel.get("originChannelId"));
                    long hop = integer(channel.get("relayHop"), 0, 1);
                    require(hop == 0 ? origin.equals(source) && id.equals(originChannel) : !origin.equals(source), "invalid origin");
                }
            }
            case "subscribe" -> {
                fields(value, "type runId channelIds", ""); uuid(value.get("runId"));
                Set<String> identifiers = new HashSet<>();
                for (JsonNode channel : collection(value.get("channelIds"), 1024))
                    require(identifiers.add(id(channel)), "duplicate selection");
            }
            case "samples" -> {
                fields(value, "type runId samples", ""); uuid(value.get("runId"));
                for (JsonNode sample : collection(value.get("samples"), 256)) {
                    fields(sample, "channelId sequence quality originSourceId originRunId originChannelId relayHop",
                        "sampledUtc numberValue textValue");
                    id(sample.get("channelId")); integer(sample.get("sequence"), 0, MAX_SEQUENCE);
                    String quality = text(sample.get("quality"), 12, false);
                    require(Set.of("good", "unavailable", "error").contains(quality), "invalid quality");
                    if (present(sample.get("sampledUtc"))) utc(sample.get("sampledUtc"));
                    Double numeric = number(sample.get("numberValue"));
                    String string = present(sample.get("textValue")) ? text(sample.get("textValue"), 1024, true) : null;
                    int count = (numeric != null ? 1 : 0) + (string != null ? 1 : 0);
                    require(count == (quality.equals("good") ? 1 : 0), "invalid sample value");
                    uuid(sample.get("originSourceId")); uuid(sample.get("originRunId")); id(sample.get("originChannelId"));
                    integer(sample.get("relayHop"), 0, 1);
                }
            }
            case "heartbeat" -> { fields(value, "type sentUtc", ""); utc(value.get("sentUtc")); }
            default -> throw new IOException("unknown stream message");
        }
    }
}
