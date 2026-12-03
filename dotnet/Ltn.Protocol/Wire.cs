using System.Globalization;
using System.Text;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Ltn.Protocol;

public static class Wire
{
    public const int TcpPort = 50423;
    public const int DiscoveryPort = 50421;
    public const int WebSocketPort = 50422;
    public const string WebSocketPath = "/ltnexus/live";
    public const int MaxBytes = 262144;
    public const int MaxDatagram = 1200;
    public const long MaxSequence = 9007199254740991L;
    public static readonly TimeSpan Heartbeat = TimeSpan.FromSeconds(5);
    public static readonly TimeSpan Silence = TimeSpan.FromSeconds(15);
    private static readonly UTF8Encoding Utf8 = new(false, true);

    public static string Now() => DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture);

    public static JObject Parse(byte[] content, bool discovery = false)
    {
        Require(content.Length > 0 && content.Length <= (discovery ? MaxDatagram : MaxBytes), "Invalid message length.");
        // Json.NET's object reader accepts JavaScript syntax. Check the JSON token grammar first.
        StrictJson.Check(Utf8.GetString(content));
        using var reader = new JsonTextReader(new StringReader(Utf8.GetString(content)))
        {
            DateParseHandling = DateParseHandling.None,
            MaxDepth = 32
        };
        var value = JObject.Load(reader, new JsonLoadSettings { DuplicatePropertyNameHandling = DuplicatePropertyNameHandling.Error });
        Require(!reader.Read(), "Unexpected trailing JSON.");
        Validate(value, discovery);
        return value;
    }

    public static byte[] Serialize(JObject message, bool discovery = false)
    {
        Validate(message, discovery);
        var bytes = Utf8.GetBytes(message.ToString(Formatting.None));
        Require(bytes.Length <= (discovery ? MaxDatagram : MaxBytes), "Message too large.");
        return bytes;
    }

    public static byte[] EncodeFrame(JObject message) => FramePayload(Serialize(message));

    public static byte[] FramePayload(byte[] payload)
    {
        Require(payload.Length > 0 && payload.Length <= MaxBytes, "Invalid frame length.");
        var frame = new byte[payload.Length + 4];
        frame[0] = (byte)(payload.Length >> 24);
        frame[1] = (byte)(payload.Length >> 16);
        frame[2] = (byte)(payload.Length >> 8);
        frame[3] = (byte)payload.Length;
        Buffer.BlockCopy(payload, 0, frame, 4, payload.Length);
        return frame;
    }

    public static async Task<byte[]> ReadPayloadAsync(Stream stream, CancellationToken cancellationToken)
    {
        var header = new byte[4];
        await ReadExactlyAsync(stream, header, cancellationToken).ConfigureAwait(false);
        var length = header[0] << 24 | header[1] << 16 | header[2] << 8 | header[3];
        Require(length > 0 && length <= MaxBytes, "Invalid frame length.");
        var payload = new byte[length];
        await ReadExactlyAsync(stream, payload, cancellationToken).ConfigureAwait(false);
        return payload;
    }

    private static async Task ReadExactlyAsync(Stream stream, byte[] buffer, CancellationToken cancellationToken)
    {
        var offset = 0;
        while (offset < buffer.Length)
        {
            var count = await stream.ReadAsync(buffer, offset, buffer.Length - offset, cancellationToken).ConfigureAwait(false);
            if (count == 0) throw new EndOfStreamException();
            offset += count;
        }
    }

    public static JObject DirectChannel(Guid sourceId, string id, string name, string valueType = "number",
        string unit = null, string group = null, string description = null, double? nominalRateHz = null) => new()
    {
        ["id"] = id, ["name"] = name, ["valueType"] = valueType,
        ["unit"] = unit, ["group"] = group, ["description"] = description,
        ["minimum"] = JValue.CreateNull(), ["maximum"] = JValue.CreateNull(), ["nominalRateHz"] = nominalRateHz,
        ["originSourceId"] = sourceId.ToString("D"), ["originChannelId"] = id, ["relayHop"] = 0
    };

    public static void Validate(JObject message, bool discovery = false)
    {
        var type = (string)message["type"];
        if (discovery)
        {
            if (type == "discover")
            {
                Fields(message, "type requestId");
            }
            else if (type == "source")
            {
                Fields(message, "type requestId sourceId instanceId name", "tcpPort webSocketPort");
                Identifier(message["sourceId"]); Identifier(message["instanceId"]); Text(message["name"], 256);
                Port(message["tcpPort"]); Port(message["webSocketPort"]);
                Require(Present(message["tcpPort"]) || Present(message["webSocketPort"]), "Missing transport.");
            }
            else throw new InvalidDataException("Unexpected discovery message.");
            Identifier(message["requestId"]);
            return;
        }

        switch (type)
        {
            case "catalog":
                Fields(message, "type sourceId instanceId runId name channels");
                var source = Identifier(message["sourceId"]);
                Identifier(message["instanceId"]); Identifier(message["runId"]); Text(message["name"], 256);
                var ids = new HashSet<string>(StringComparer.Ordinal);
                foreach (var token in Array(message["channels"], 1024))
                {
                    var channel = Object(token);
                    Fields(channel, "id name valueType originSourceId originChannelId relayHop",
                        "group description unit minimum maximum nominalRateHz");
                    var id = Channel(channel["id"]);
                    Require(ids.Add(id), "Duplicate channel ID.");
                    Text(channel["name"], 256); OptionalText(channel["group"], 256);
                    OptionalText(channel["description"], 1024); OptionalText(channel["unit"], 32);
                    Require((string)channel["valueType"] is "number" or "text", "Invalid value type.");
                    var minimum = Number(channel["minimum"]); var maximum = Number(channel["maximum"]);
                    var rate = Number(channel["nominalRateHz"]);
                    Require(!(minimum > maximum) && !(rate <= 0), "Invalid range or rate.");
                    var origin = Identifier(channel["originSourceId"]);
                    var originChannel = Channel(channel["originChannelId"]);
                    var hop = Integer(channel["relayHop"], 0, 1);
                    Require(hop == 0 ? origin == source && originChannel == id : origin != source, "Invalid channel origin.");
                }
                break;
            case "subscribe":
                Fields(message, "type runId channelIds"); Identifier(message["runId"]);
                var selection = Array(message["channelIds"], 1024).Select(Channel).ToArray();
                Require(selection.Length == selection.Distinct(StringComparer.Ordinal).Count(), "Duplicate selection.");
                break;
            case "samples":
                Fields(message, "type runId samples"); Identifier(message["runId"]);
                foreach (var token in Array(message["samples"], 256))
                {
                    var sample = Object(token);
                    Fields(sample, "channelId sequence quality originSourceId originRunId originChannelId relayHop",
                        "sampledUtc numberValue textValue");
                    Channel(sample["channelId"]); Integer(sample["sequence"], 0, MaxSequence);
                    var quality = (string)sample["quality"];
                    Require(quality is "good" or "unavailable" or "error", "Invalid quality.");
                    Number(sample["numberValue"]); OptionalText(sample["textValue"], 1024, true);
                    var count = (Present(sample["numberValue"]) ? 1 : 0) + (Present(sample["textValue"]) ? 1 : 0);
                    Require(count == (quality == "good" ? 1 : 0), "Invalid sample value.");
                    if (Present(sample["sampledUtc"])) Utc(sample["sampledUtc"]);
                    Identifier(sample["originSourceId"]); Identifier(sample["originRunId"]);
                    Channel(sample["originChannelId"]); Integer(sample["relayHop"], 0, 1);
                }
                break;
            case "heartbeat":
                Fields(message, "type sentUtc"); Utc(message["sentUtc"]);
                break;
            default:
                throw new InvalidDataException("Unexpected stream message.");
        }
    }

    private static JObject Object(JToken token) => token as JObject ?? throw new InvalidDataException("Expected object.");

    private static JArray Array(JToken token, int limit)
    {
        var values = token as JArray ?? throw new InvalidDataException("Expected array.");
        Require(values.Count <= limit, "Too many values.");
        return values;
    }

    private static void Fields(JObject value, string mandatory, string optional = "")
    {
        var required = mandatory.Split(' ');
        var allowed = new HashSet<string>(required.Concat(optional.Split(' ')).Where(name => name.Length > 0), StringComparer.Ordinal);
        Require(required.All(name => value.Property(name) != null)
            && value.Properties().All(property => allowed.Contains(property.Name)), "Unexpected or missing fields.");
    }

    private static bool Present(JToken token) => token != null && token.Type != JTokenType.Null && token is not JValue { Value: null };

    private static string Text(JToken token, int limit, bool empty = false)
    {
        Require(token?.Type == JTokenType.String && Present(token), "Expected string.");
        var text = (string)token;
        Require(text.Length <= limit && (empty || !string.IsNullOrWhiteSpace(text)) && !text.Any(char.IsControl), "Invalid text.");
        Utf8.GetByteCount(text);
        return text;
    }

    private static void OptionalText(JToken token, int limit, bool empty = false)
    {
        if (Present(token)) Text(token, limit, empty);
    }

    private static string Channel(JToken token)
    {
        var text = Text(token, 256);
        Require(text.All(c => c >= ' ' && c <= '~'), "Invalid channel ID.");
        return text;
    }

    private static Guid Identifier(JToken token)
    {
        if (Guid.TryParseExact(Text(token, 36), "D", out var id) && id != Guid.Empty) return id;
        throw new InvalidDataException("Invalid UUID.");
    }

    private static long Integer(JToken token, long min, long max)
    {
        if (token?.Type == JTokenType.Integer && long.TryParse(token.ToString(), out var number) && number >= min && number <= max)
            return number;
        throw new InvalidDataException("Invalid integer.");
    }

    private static double? Number(JToken token)
    {
        if (!Present(token)) return null;
        Require(token.Type is JTokenType.Integer or JTokenType.Float, "Expected number.");
        Require(double.TryParse(token.ToString(Formatting.None), NumberStyles.Float, CultureInfo.InvariantCulture, out var number)
                && !double.IsNaN(number) && !double.IsInfinity(number), "Expected finite number.");
        return number;
    }

    private static void Port(JToken token)
    {
        if (Present(token)) Integer(token, 1, 65535);
    }

    private static void Utc(JToken token)
    {
        var value = Text(token, 40);
        Require((value.EndsWith("Z", StringComparison.Ordinal) || value.EndsWith("+00:00", StringComparison.Ordinal))
                && DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var stamp)
                && stamp.Offset == TimeSpan.Zero, "Invalid UTC timestamp.");
    }

    internal static void Require(bool condition, string message)
    {
        if (!condition) throw new InvalidDataException(message);
    }
}
