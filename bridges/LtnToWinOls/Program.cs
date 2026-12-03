using System.Collections.Concurrent;
using System.Globalization;
using System.IO.Pipes;
using System.Net;
using System.Net.WebSockets;
using Ltn.Protocol;
using Ltn.WebSockets;
using Ltn.Windows;
using Newtonsoft.Json.Linq;

namespace LtnToWinOls;

internal static class Program
{
    [STAThread]
    internal static int Main(string[] args)
    {
        if (args.Contains("--self-test")) return TestAsync().GetAwaiter().GetResult();
        ApplicationConfiguration.Initialize();
        using var window = new ConnectWindow();
        Application.Run(window);
        return 0;
    }

    private static async Task<int> TestAsync()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var token = deadline.Token;
        var name = "LtnEvcTest-" + Guid.NewGuid().ToString("N");
        await using var server = new NamedPipeServerStream(name, PipeDirection.InOut, 1,
            PipeTransmissionMode.Message, PipeOptions.Asynchronous | PipeOptions.CurrentUserOnly, 65536, 65536);
        await using var client = new NamedPipeClientStream(".", name, PipeDirection.InOut, PipeOptions.Asynchronous);
        var accepting = server.WaitForConnectionAsync(token);
        await client.ConnectAsync(token);
        await accepting;
        var handshake = EvcConnector.HandshakeAsync(server, token);
        await EvcConnector.SendAsync(client, new { command = "Hello" }, token);
        using var hello = await EvcConnector.ReadAsync(client, token);
        await handshake;
        if (hello.RootElement.GetProperty("command").GetString() != "Hello") return 1;
        var sending = EvcConnector.SendValuesAsync(server,
            [new("fixture.rpm", "RPM", "rpm", 1900), new("fixture.load", "Load", "%", 45)], token);
        using var message = await EvcConnector.ReadAsync(client, token);
        await sending;
        return message.RootElement.GetProperty("command").GetString() == "DataValues"
            && message.RootElement.GetProperty("data")[0].GetProperty("value").GetInt32() == 1900
            && message.RootElement.GetProperty("data")[1].GetProperty("value").GetInt32() == 45 ? 0 : 2;
    }
}

internal sealed class ConnectWindow : Form
{
    private readonly ConcurrentDictionary<(Guid Source, string Id), Channel> channels = new();
    private readonly Dictionary<(Guid Source, string Id), DataGridViewRow> rows = new();
    private readonly Dictionary<Endpoint, Guid> adverts = new();
    private readonly DataGridView grid = BridgeWindow.CreateGrid("Send", "Source", "Channel", "Unit", "Latest value");
    private readonly TextBox endpoints = new() { Text = "127.0.0.1:50423", Width = 300, AccessibleName = "Source endpoints separated by commas" };
    private readonly TextBox target = new() { Text = "255.255.255.255", Width = 155, AccessibleName = "Discovery address" };
    private readonly Label status = new() { AutoSize = true, Text = "Select sources and connect." };
    private readonly Button connect = new() { Text = "Connect sources", AutoSize = true };
    private readonly Button winols = new() { Text = "Start WinOLS output", AutoSize = true, Enabled = false };
    private readonly Button discover = new() { Text = "Discover", AutoSize = true };
    private readonly System.Windows.Forms.Timer timer = new() { Interval = 150 };
    private CancellationTokenSource receiving;
    private CancellationTokenSource sending;
    private (Guid Source, string Id)[] selected = [];
    private string sourceStatus;
    private string pipeStatus;

    public ConnectWindow()
    {
        Text = "LTN to WinOLS";
        Font = new Font("Segoe UI", 10);
        StartPosition = FormStartPosition.CenterScreen;
        Size = new Size(930, 540);
        MinimumSize = new Size(710, 390);
        var controls = new FlowLayoutPanel { AutoSize = true, Dock = DockStyle.Top, Padding = new Padding(8) };
        controls.Controls.AddRange([BridgeWindow.LabelFor("Sources (comma-separated)"), endpoints,
            BridgeWindow.LabelFor("Discovery address"), target, discover, connect, winols]);
        status.Dock = DockStyle.Bottom;
        status.Padding = new Padding(8);
        Controls.Add(grid);
        Controls.Add(controls);
        Controls.Add(status);
        discover.Click += async (_, _) => await DiscoverAsync();
        connect.Click += (_, _) => ToggleSources();
        winols.Click += (_, _) => ToggleOutput();
        grid.CurrentCellDirtyStateChanged += (_, _) =>
        {
            if (grid.IsCurrentCellDirty) grid.CommitEdit(DataGridViewDataErrorContexts.Commit);
        };
        grid.CellValueChanged += (_, args) =>
        {
            if (args.RowIndex >= 0 && args.ColumnIndex == 0)
                Volatile.Write(ref selected, rows.Where(entry => entry.Value.Cells[0].Value is true).Select(entry => entry.Key).ToArray());
        };
        timer.Tick += (_, _) => RefreshReadings();
        timer.Start();
        FormClosed += (_, _) => { timer.Dispose(); receiving?.Cancel(); sending?.Cancel(); };
    }

    private async Task DiscoverAsync()
    {
        discover.Enabled = false;
        try
        {
            var sources = await Discovery.FindAsync(IPAddress.Parse(target.Text.Trim()));
            adverts.Clear();
            foreach (var source in sources)
            {
                var host = source.Address.ToString();
                if (source.TcpPort is int tcp) adverts[new Endpoint(host, tcp, null)] = source.SourceId;
                else if (source.WebSocketPort is int webSocket)
                    adverts[new Endpoint(host, webSocket, new UriBuilder("ws", host, webSocket, Wire.WebSocketPath).Uri)] = source.SourceId;
            }
            if (adverts.Count > 0) endpoints.Text = string.Join(", ", adverts.Keys);
            sourceStatus = $"Discovered {adverts.Count} sources.";
        }
        catch (Exception ex) { sourceStatus = ex.Message; }
        finally { discover.Enabled = receiving is null; }
    }

    private void ToggleSources()
    {
        if (receiving is not null)
        {
            receiving.Cancel();
            receiving = null;
            sending?.Cancel();
            sending = null;
            connect.Text = "Connect sources";
            winols.Text = "Start WinOLS output";
            endpoints.Enabled = target.Enabled = discover.Enabled = true;
            winols.Enabled = false;
            return;
        }
        try
        {
            var sources = endpoints.Text.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Select(Endpoint.Parse).Distinct().ToArray();
            if (sources.Length == 0) throw new ArgumentException("Enter a TCP host and port or a WebSocket URL.");
            channels.Clear();
            grid.Rows.Clear();
            rows.Clear();
            Volatile.Write(ref selected, []);
            var lifetime = receiving = new CancellationTokenSource();
            foreach (var source in sources)
            {
                var expected = adverts.TryGetValue(source, out var id) ? id : (Guid?)null;
                _ = Task.Run(() => SubscribeAsync(source, expected, lifetime.Token));
            }
            connect.Text = "Disconnect sources";
            endpoints.Enabled = target.Enabled = discover.Enabled = false;
            winols.Enabled = true;
            sourceStatus = $"Connecting to {sources.Length} sources…";
        }
        catch (Exception ex) { sourceStatus = ex.Message; }
    }

    private async Task SubscribeAsync(Endpoint endpoint, Guid? expected, CancellationToken token)
    {
        var own = new HashSet<(Guid Source, string Id)>();
        while (!token.IsCancellationRequested)
        {
            try
            {
                void Receive(ReceivedSample sample)
                {
                    if (token.IsCancellationRequested) return;
                    var id = (sample.SourceId, (string)sample.Sample["channelId"]);
                    if (channels.TryGetValue(id, out var entry))
                    {
                        var number = (double?)sample.Sample["numberValue"];
                        var usable = (string)sample.Sample["quality"] == "good" && number.HasValue && float.IsFinite((float)number.Value);
                        channels.TryUpdate(id, entry with { Value = usable ? (float)number.Value : null, LastSeen = sample.ReceivedUtc }, entry);
                    }
                }

                void Catalogue(JObject value)
                {
                    if (token.IsCancellationRequested) return;
                    expected = Guid.Parse((string)value["sourceId"]);
                    foreach (var key in own) channels.TryRemove(key, out _);
                    own.Clear();
                    foreach (var channel in value["channels"].OfType<JObject>().Where(channel => (string)channel["valueType"] == "number"))
                    {
                        var key = (expected.Value, (string)channel["id"]);
                        channels[key] = new Channel((string)value["name"], (string)channel["name"], (string)channel["unit"], null, default);
                        own.Add(key);
                    }
                    sourceStatus = $"Receiving {(string)value["name"]}";
                }

                if (endpoint.WebSocket is null)
                    await Subscriber.RunTcpAsync(endpoint.Host, endpoint.Port, [], Receive, token, expected, onCatalog: Catalogue)
                        .ConfigureAwait(false);
                else
                {
                    using var socket = new ClientWebSocket();
                    using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(token))
                    {
                        timeout.CancelAfter(TimeSpan.FromSeconds(5));
                        await socket.ConnectAsync(endpoint.WebSocket, timeout.Token).ConfigureAwait(false);
                    }
                    using var connection = new WebSocketEndpoint.Connection(socket);
                    await Subscriber.RunAsync(connection, [], Receive, token, expected, onCatalog: Catalogue).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (!token.IsCancellationRequested) { sourceStatus = $"{endpoint} · {ex.Message}"; }
            catch (Exception) when (token.IsCancellationRequested) { return; }
            foreach (var key in own)
                if (channels.TryGetValue(key, out var entry)) channels.TryUpdate(key, entry with { Value = null }, entry);
            try { await Task.Delay(1000, token).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
        }
    }

    private void ToggleOutput()
    {
        if (sending is not null)
        {
            sending.Cancel();
            sending = null;
            winols.Text = "Start WinOLS output";
            pipeStatus = null;
            return;
        }
        if (Volatile.Read(ref selected).Length == 0)
        {
            pipeStatus = "Tick the numeric channels to send to WinOLS.";
            return;
        }
        var lifetime = sending = new CancellationTokenSource();
        winols.Text = "Stop WinOLS output";
        _ = Task.Run(async () =>
        {
            try { await EvcConnector.RunAsync(Snapshot, text => pipeStatus = text, lifetime.Token).ConfigureAwait(false); }
            catch (Exception ex) when (!lifetime.IsCancellationRequested) { pipeStatus = ex.Message; }
            catch (Exception) when (lifetime.IsCancellationRequested) { }
        });
    }

    private EvcValue[] Snapshot()
    {
        var now = DateTimeOffset.UtcNow;
        var result = new List<EvcValue>();
        foreach (var key in Volatile.Read(ref selected))
            if (channels.TryGetValue(key, out var channel) && channel.Value.HasValue && now - channel.LastSeen <= TimeSpan.FromSeconds(2))
                result.Add(new EvcValue($"{key.Source:N}.{key.Id}", $"{channel.Source} / {channel.Name}", channel.Unit, channel.Value.Value));
        return result.ToArray();
    }

    private void RefreshReadings()
    {
        status.Text = pipeStatus ?? sourceStatus ?? "Select sources and connect.";
        var now = DateTimeOffset.UtcNow;
        foreach (var (key, channel) in channels.OrderBy(entry => entry.Value.Source).ThenBy(entry => entry.Value.Name))
        {
            if (!rows.TryGetValue(key, out var row))
            {
                row = grid.Rows[grid.Rows.Add(false, channel.Source, channel.Name, channel.Unit, "")];
                rows.Add(key, row);
            }
            row.Cells[4].Value = channel.Value.HasValue && now - channel.LastSeen <= TimeSpan.FromSeconds(2)
                ? channel.Value.Value.ToString("G6", CultureInfo.InvariantCulture) : "unavailable";
        }
        foreach (var key in rows.Keys.Where(key => !channels.ContainsKey(key)).ToArray())
        {
            grid.Rows.Remove(rows[key]);
            rows.Remove(key);
        }
    }

    private sealed record Channel(string Source, string Name, string Unit, float? Value, DateTimeOffset LastSeen);

    private sealed record Endpoint(string Host, int Port, Uri WebSocket)
    {
        public override string ToString() => WebSocket?.ToString() ?? $"{Host}:{Port}";

        public static Endpoint Parse(string value)
        {
            if (value.StartsWith("ws://", StringComparison.OrdinalIgnoreCase) || value.StartsWith("wss://", StringComparison.OrdinalIgnoreCase))
            {
                if (!Uri.TryCreate(value, UriKind.Absolute, out var uri) || uri.Host.Length == 0 || uri.UserInfo.Length != 0)
                    throw new ArgumentException("Enter a valid WebSocket URL.");
                return new Endpoint(uri.Host, uri.Port, uri);
            }
            var index = value.LastIndexOf(':');
            var host = index < 0 ? value : value[..index];
            var port = index < 0 ? Wire.TcpPort : int.Parse(value[(index + 1)..], CultureInfo.InvariantCulture);
            if (host.Length == 0 || port is < 1 or > 65535) throw new ArgumentException("Enter a valid TCP host and port.");
            return new Endpoint(host, port, null);
        }
    }
}
