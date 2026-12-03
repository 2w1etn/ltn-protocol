using System.Runtime.CompilerServices;
using Ltn.Windows;

namespace CanSignalBridge;

internal static class Program
{
    private const string DefaultMap = """
        [
          { "name": "EngineSpeed", "frameId": 256, "extended": false, "start": 0, "length": 16,
            "byteOrder": "intel", "signed": false, "scale": 0.25, "offset": 0, "unit": "rpm" },
          { "name": "Load", "frameId": 256, "extended": false, "start": 16, "length": 8,
            "byteOrder": "intel", "signed": false, "scale": 1, "offset": 0, "unit": "%" }
        ]
        """;

    [STAThread]
    internal static int Main(string[] args)
    {
        if (args.Contains("--self-test"))
        {
            var fixture = SignalMap.FromJson(DefaultMap);
            if (fixture[0].Decode([0x20, 0x1C, 45]) != 1800 || fixture[1].Decode([0x20, 0x1C, 45]) != 45) return 1;
            var dbc = SignalMap.FromDbc("""
                BO_ 256 Bench: 8 Bench
                 SG_ Selector M : 0|8@1+ (1,0) [0|255] "" Bench
                 SG_ SignedBig m1 : 15|16@0- (0.5,1) [-20|20] "V" Bench
                """);
            if (dbc.Length != 2 || dbc[1].Multiplexer != 1 || dbc[1].Decode([1, 0xFF, 0xF8]) != -3) return 2;
            return 0;
        }

        ApplicationConfiguration.Initialize();
        var options = new FlowLayoutPanel { WrapContents = true };
        var adapter = new ComboBox { DropDownStyle = ComboBoxStyle.DropDownList, Width = 230, AccessibleName = "CAN input" };
        adapter.Items.AddRange(["Synthetic frames", "PCAN-USB · hardware listen-only", "Scanmatik SM2 · CAN acknowledges frames"]);
        adapter.SelectedIndex = 0;
        var rate = new ComboBox { DropDownStyle = ComboBoxStyle.DropDownList, Width = 90, AccessibleName = "CAN bit rate" };
        rate.Items.AddRange([125000u, 250000u, 500000u, 1000000u]);
        rate.SelectedIndex = 2;
        var channel = new NumericUpDown { Minimum = 1, Maximum = 16, Value = 1, Width = 50, AccessibleName = "PCAN USB channel" };
        var driver = new TextBox { Text = ScanmatikInput.RegisteredDriver(), Width = 175, AccessibleName = "Scanmatik driver DLL" };
        var open = new Button { Text = "Import DBC", AutoSize = true };
        var manual = new Button { Text = "Manual signals", AutoSize = true };
        var note = new Label { Text = "Synthetic map", AutoSize = true, Margin = new Padding(5, 7, 0, 0) };
        string manualMap = DefaultMap;
        Signal[] signals = SignalMap.FromJson(DefaultMap);
        open.Click += (_, _) =>
        {
            using var picker = new OpenFileDialog { Filter = "CAN database (*.dbc)|*.dbc" };
            if (picker.ShowDialog() != DialogResult.OK) return;
            try { signals = SignalMap.FromDbc(File.ReadAllText(picker.FileName)); note.Text = $"{signals.Length} DBC signals"; }
            catch (Exception ex) { MessageBox.Show(ex.Message, "Invalid DBC"); }
        };
        manual.Click += (_, _) =>
        {
            using var dialog = new Form { Text = "CAN signal definitions", Size = new Size(690, 460), StartPosition = FormStartPosition.CenterParent };
            using var edit = new TextBox { Dock = DockStyle.Fill, Multiline = true, AcceptsReturn = true, ScrollBars = ScrollBars.Both, Text = manualMap };
            using var accept = new Button { Dock = DockStyle.Bottom, Text = "Use signal definitions", Height = 36 };
            accept.Click += (_, _) =>
            {
                try
                {
                    signals = SignalMap.FromJson(edit.Text);
                    manualMap = edit.Text;
                    note.Text = $"{signals.Length} manual signals";
                    dialog.DialogResult = DialogResult.OK;
                }
                catch (Exception ex) { MessageBox.Show(dialog, ex.Message, "Invalid signal definitions"); }
            };
            dialog.Controls.Add(edit);
            dialog.Controls.Add(accept);
            dialog.ShowDialog();
        };
        options.Controls.AddRange([BridgeWindow.LabelFor("CAN input"), adapter, BridgeWindow.LabelFor("bit/s"), rate,
            BridgeWindow.LabelFor("PCAN channel"), channel, BridgeWindow.LabelFor("Scanmatik DLL"), driver, open, manual, note]);
        using var window = new BridgeWindow("CAN Signal Bridge", options,
            token => Read(adapter.SelectedIndex, (int)channel.Value, (uint)rate.SelectedItem, driver.Text.Trim(), signals, token));
        Application.Run(window);
        return 0;
    }

    private static async IAsyncEnumerable<Measurement> Read(int kind, int channel, uint rate, string driver, Signal[] signals,
        [EnumeratorCancellation] CancellationToken token)
    {
        var definitions = signals.GroupBy(signal => (signal.FrameId, signal.Extended))
            .ToDictionary(group => group.Key, group => (Signals: group.ToArray(), Mux: group.SingleOrDefault(signal => signal.IsMultiplexer)));
        using ICanInput input = kind switch { 1 => new PcanInput(channel, rate), 2 => new ScanmatikInput(driver, rate), _ => null };
        foreach (var signal in signals)
            yield return new Measurement(signal.Id, signal.Name, signal.Unit, null, Quality: "unavailable");
        while (!token.IsCancellationRequested)
        {
            var frame = input is null ? new CanFrame(256, false, [0x20, 0x1C, 45, 0, 0, 0, 0, 0]) : input.Read();
            if (frame is not null && definitions.TryGetValue((frame.Id, frame.Extended), out var mapping))
            {
                ulong? selector = null;
                try { selector = mapping.Mux?.Raw(frame.Bytes); }
                catch (InvalidDataException) { }
                foreach (var signal in mapping.Signals)
                {
                    if (signal.Multiplexer.HasValue && signal.Multiplexer != selector) continue;
                    double? value;
                    try { value = signal.Decode(frame.Bytes); }
                    catch (InvalidDataException) { value = null; }
                    yield return new Measurement(signal.Id, signal.Name, signal.Unit, value, Quality: value.HasValue ? "good" : "error");
                }
            }
            if (input is null || frame is null) await Task.Delay(input is null ? 100 : 5, token).ConfigureAwait(false);
        }
    }
}
