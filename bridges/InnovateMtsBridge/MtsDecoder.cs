using Ltn.Windows;

namespace InnovateMtsBridge;

/// <summary>Passive Innovate Serial Protocol 2 decoder for LM-2 and LC-style sensors and aux words.</summary>
internal sealed class MtsDecoder
{
    private readonly List<byte> pending = new(512);

    public IReadOnlyList<Measurement[]> Push(ReadOnlySpan<byte> data, AuxMapping mapping)
    {
        pending.AddRange(data.ToArray());
        var result = new List<Measurement[]>();
        while (pending.Count >= 2)
        {
            var start = 0;
            while (start + 1 < pending.Count && (Word(start) & 0xA280) != 0xA280) start++;
            if (start > 0) pending.RemoveRange(0, start);
            if (pending.Count < 2) break;
            int header = Word(0);
            int wordCount = ((header >> 1) & 0x80) | (header & 0x7F);
            var length = 2 + wordCount * 2;
            // The marker bit is reserved in payload low bytes. An early marker is a lost frame.
            var nextHeader = -1;
            if ((header & 0x1000) != 0)
                for (int i = 3; i < Math.Min(length, pending.Count); i += 2)
                    if ((pending[i] & 0x80) != 0) { nextHeader = i - 1; break; }
            if (nextHeader >= 0) { pending.RemoveRange(0, nextHeader); continue; }
            if (pending.Count < length) break;
            if ((header & 0x1000) == 0) { pending.RemoveRange(0, length); continue; }
            int[] words = Enumerable.Range(0, wordCount).Select(index => Word(2 + index * 2)).ToArray();
            var readings = Decode(words, mapping);
            if (readings is null) { pending.RemoveAt(0); continue; }
            pending.RemoveRange(0, length);
            if (readings.Length > 0) result.Add(readings);
        }
        return result;
    }

    private int Word(int index) => pending[index] << 8 | pending[index + 1];
    private static int Unscramble(int word) => (word >> 8 & 0x3F) << 7 | word & 0x7F;

    private static Measurement[] Decode(int[] words, AuxMapping mapping)
    {
        var measurements = new List<Measurement>();
        var sensor = 0;
        var auxiliary = 0;
        for (var index = 0; index < words.Length; index++)
        {
            var word = words[index];
            if ((word & 0x8000) != 0) return null; // Standalone LM-1 is outside this example.
            if ((word & 0x4000) != 0)
            {
                if ((word & 0x0200) == 0 || index + 1 >= words.Length || (words[index + 1] & 0xC080) != 0) return null;
                var code = word >> 10 & 7;
                var status = code switch
                {
                    0 => "Measuring", 1 => "Oxygen", 2 => "Free-air calibration", 3 => "Needs calibration",
                    4 => "Warming up", 5 => "Heater calibration", 6 => "Sensor error", _ => "Unknown sensor state"
                };
                var quality = code switch { 0 => "good", 3 or 6 or 7 => "error", _ => "unavailable" };
                double? lambda = code == 0 ? (Unscramble(words[index + 1]) + 500) / 1000d : null;
                var stoichiometric = ((word >> 1 & 0x80) | word & 0x7F) / 10d;
                sensor++;
                measurements.Add(new($"mts.lambda{sensor}", $"Lambda {sensor}", null, lambda, Quality: quality));
                measurements.Add(new($"mts.afr{sensor}", $"AFR {sensor}", "AFR", stoichiometric > 0 ? lambda * stoichiometric : null,
                    Quality: stoichiometric > 0 ? quality : "unavailable"));
                measurements.Add(new($"mts.status{sensor}", $"Sensor {sensor} status", null, null, status));
                index++;
            }
            else if ((word & 0x2000) == 0)
            {
                var raw = Unscramble(word);
                auxiliary++;
                measurements.Add(auxiliary == mapping.Slot
                    ? new Measurement("mts.configured-aux", mapping.Name, mapping.Unit, raw * mapping.Scale + mapping.Offset)
                    : new Measurement($"mts.aux{auxiliary}", $"Auxiliary {auxiliary}", "count", raw));
            }
            else return null;
        }
        return measurements.ToArray();
    }
}

internal sealed record AuxMapping(int Slot, string Name, string Unit, double Scale, double Offset);
