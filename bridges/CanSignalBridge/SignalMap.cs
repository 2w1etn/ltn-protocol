using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace CanSignalBridge;

internal sealed record Signal(string Name, uint FrameId, bool Extended, int Start, int Length, string ByteOrder,
    bool Signed, double Scale, double Offset, string Unit = null, ulong? Multiplexer = null, bool IsMultiplexer = false)
{
    public string Id => $"can.{(Extended ? "ext" : "std")}.{FrameId:X}.{Name}";

    public ulong Raw(ReadOnlySpan<byte> data)
    {
        var littleEndian = ByteOrder == "intel";
        ulong raw = 0;
        var bit = Start;
        for (int index = 0; index < Length; index++)
        {
            if (bit < 0 || bit >= data.Length * 8) throw new InvalidDataException($"Frame is too short for {Name}.");
            var value = (ulong)((data[bit / 8] >> (bit % 8)) & 1);
            if (littleEndian) raw |= value << index;
            else raw = (raw << 1) | value;
            bit = littleEndian ? bit + 1 : bit % 8 == 0 ? bit + 15 : bit - 1;
        }
        return raw;
    }

    public double Decode(ReadOnlySpan<byte> data)
    {
        var bits = Raw(data);
        double raw = Signed ? (long)(bits << (64 - Length)) >> (64 - Length) : bits;
        double value = raw * Scale + Offset;
        if (!double.IsFinite(value)) throw new InvalidDataException($"Invalid scaled value for {Name}.");
        return value;
    }

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(Name) || Name.Length > 128 || Name.Any(value => value < ' ' || value > '~')
            || Length is < 1 or > 64 || Start is < 0 or > 63 || ByteOrder is not ("intel" or "motorola")
            || FrameId > (Extended ? 0x1FFFFFFF : 0x7FF) || !double.IsFinite(Scale) || !double.IsFinite(Offset)
            || Unit?.Length > 32 || Unit?.Any(char.IsControl) == true)
            throw new InvalidDataException($"Invalid CAN signal definition for {Name}.");
        _ = Raw(new byte[8]);
    }
}

internal static partial class SignalMap
{
    [GeneratedRegex(@"^BO_\s+(\d+)\s+\w+\s*:\s*(\d+)\s+")]
    private static partial Regex MessagePattern();

    [GeneratedRegex(@"^SG_\s+(\w+)(?:\s+(M|m\d+))?\s*:\s*(\d+)\|(\d+)@([01])([+-])\s+\(([^,]+),([^\)]+)\)\s+\[[^\]]*\]\s+""([^""]*)""")]
    private static partial Regex SignalPattern();

    public static Signal[] FromJson(string text)
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            UnmappedMemberHandling = System.Text.Json.Serialization.JsonUnmappedMemberHandling.Disallow
        };
        return Validate(JsonSerializer.Deserialize<Signal[]>(text, options) ?? []);
    }

    public static Signal[] FromDbc(string text)
    {
        var result = new List<Signal>();
        uint? frame = null;
        var extended = false;
        var length = 0;
        foreach (var input in text.Split('\n'))
        {
            var line = input.Trim();
            if (line.StartsWith("SG_MUL_VAL_ ", StringComparison.Ordinal) || line.StartsWith("SIG_VALTYPE_ ", StringComparison.Ordinal))
                throw new InvalidDataException("Extended multiplexing and floating-point DBC signals are outside this classical CAN example.");
            if (line.StartsWith("BO_ ", StringComparison.Ordinal))
            {
                var match = MessagePattern().Match(line);
                if (!match.Success) throw new InvalidDataException($"Could not read DBC message header: {line}");
                var identifier = uint.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture);
                extended = (identifier & 0x80000000) != 0;
                frame = identifier & 0x7FFFFFFF;
                length = int.Parse(match.Groups[2].Value, CultureInfo.InvariantCulture);
                continue;
            }
            if (frame is null || !line.StartsWith("SG_ ", StringComparison.Ordinal) || length > 8) continue;
            var signal = SignalPattern().Match(line);
            if (!signal.Success) throw new InvalidDataException($"Could not read DBC signal: {line}");
            string Group(int index) => signal.Groups[index].Value;
            var mux = Group(2);
            var definition = new Signal(Group(1), frame.Value, extended,
                int.Parse(Group(3), CultureInfo.InvariantCulture), int.Parse(Group(4), CultureInfo.InvariantCulture),
                Group(5) == "1" ? "intel" : "motorola", Group(6) == "-",
                double.Parse(Group(7), CultureInfo.InvariantCulture), double.Parse(Group(8), CultureInfo.InvariantCulture),
                string.IsNullOrWhiteSpace(Group(9)) ? null : Group(9),
                mux.StartsWith('m') ? ulong.Parse(mux.AsSpan(1), CultureInfo.InvariantCulture) : null, mux == "M");
            definition.Validate();
            _ = definition.Raw(new byte[length]);
            result.Add(definition);
        }
        return Validate(result.ToArray());
    }

    private static Signal[] Validate(Signal[] signals)
    {
        if (signals.Length == 0 || signals.Length > 1024 || signals.Select(signal => signal.Id).Distinct().Count() != signals.Length)
            throw new InvalidDataException("Supply 1 to 1024 distinct CAN signals.");
        foreach (var signal in signals) signal.Validate();
        foreach (var group in signals.GroupBy(signal => (signal.FrameId, signal.Extended)))
        {
            var selectors = group.Count(signal => signal.IsMultiplexer);
            if (selectors > 1 || (selectors == 0 && group.Any(signal => signal.Multiplexer.HasValue)))
                throw new InvalidDataException($"Frame {group.Key.FrameId:X} requires one multiplexor.");
        }
        return signals;
    }
}
