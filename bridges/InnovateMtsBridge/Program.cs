using System.IO.Ports;
using System.Runtime.CompilerServices;
using Ltn.Windows;

namespace InnovateMtsBridge;

internal static class Program
{
    // Synthetic Protocol 2 data: one lambda word pair (lambda 1.0, 14.7 AFR) and one aux word (200 counts).
    private static readonly byte[] Demo = [0xB2, 0x83, 0x43, 0x13, 0x03, 0x74, 0x01, 0x48];

    [STAThread]
    internal static int Main(string[] args)
    {
        if (args.Contains("--self-test"))
        {
            var decoder = new MtsDecoder();
            var mapping = new AuxMapping(1, "RPM", "rpm", 10, 0);
            if (decoder.Push(Demo.AsSpan(0, 3), mapping).Count != 0) return 1;
            var values = decoder.Push(Demo.AsSpan(3), mapping).Single();
            if (values.Length != 4 || values[0].Number != 1 || values[1].Number != 14.7 || values[3].Number != 2000) return 2;
            var warm = Demo.ToArray();
            warm[2] |= 0x10;
            return decoder.Push(warm, mapping).Single()[0].Quality == "unavailable" ? 0 : 3;
        }

        ApplicationConfiguration.Initialize();
        var options = new FlowLayoutPanel { WrapContents = true };
        var port = new ComboBox { DropDownStyle = ComboBoxStyle.DropDownList, Width = 155, AccessibleName = "Serial port" };
        var slot = new NumericUpDown { Minimum = 0, Maximum = 128, Width = 52, AccessibleName = "Mapped aux slot" };
        var name = new TextBox { Text = "Engine speed", Width = 110, AccessibleName = "Aux channel name" };
        var unit = new TextBox { Text = "rpm", Width = 65, AccessibleName = "Aux channel unit" };
        var scale = new NumericUpDown { DecimalPlaces = 4, Increment = .01m, Minimum = -100000, Maximum = 100000, Value = 1, Width = 85, AccessibleName = "Aux scale" };
        var offset = new NumericUpDown { DecimalPlaces = 4, Increment = .01m, Minimum = -100000, Maximum = 100000, Width = 85, AccessibleName = "Aux offset" };
        var refresh = new Button { Text = "Refresh ports", AutoSize = true };
        void Refresh()
        {
            port.Items.Clear();
            port.Items.Add("Synthetic input");
            port.Items.AddRange(SerialPort.GetPortNames().Order().Cast<object>().ToArray());
            port.SelectedIndex = 0;
        }
        refresh.Click += (_, _) => Refresh();
        Refresh();
        options.Controls.AddRange([BridgeWindow.LabelFor("Serial input · 19200 8N1"), port, refresh,
            BridgeWindow.LabelFor("Aux slot (0 off)"), slot, name, unit, BridgeWindow.LabelFor("Scale"), scale,
            BridgeWindow.LabelFor("Offset"), offset]);
        using var window = new BridgeWindow("Innovate MTS Bridge", options, token =>
            Read((string)port.SelectedItem, new AuxMapping((int)slot.Value, name.Text, unit.Text, (double)scale.Value, (double)offset.Value), token));
        Application.Run(window);
        return 0;
    }

    private static async IAsyncEnumerable<Measurement> Read(string input, AuxMapping mapping, [EnumeratorCancellation] CancellationToken token)
    {
        var decoder = new MtsDecoder();
        if (input == "Synthetic input")
        {
            while (!token.IsCancellationRequested)
            {
                foreach (var value in decoder.Push(Demo, mapping).Single()) yield return value;
                await Task.Delay(100, token).ConfigureAwait(false);
            }
            yield break;
        }
        using var serial = new SerialPort(input, 19200, Parity.None, 8, StopBits.One) { ReadTimeout = 250, DtrEnable = false, RtsEnable = false };
        serial.Open();
        var data = new byte[512];
        while (!token.IsCancellationRequested)
        {
            int count;
            try { count = serial.Read(data, 0, data.Length); }
            catch (TimeoutException) { continue; }
            foreach (var frame in decoder.Push(data.AsSpan(0, count), mapping))
                foreach (var value in frame) yield return value;
            await Task.Yield();
        }
    }
}
