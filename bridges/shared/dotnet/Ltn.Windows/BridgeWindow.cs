using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using Ltn.Protocol;

namespace Ltn.Windows;

public sealed record Measurement(string Id, string Name, string Unit, double? Number, string Text = null, string Quality = "good")
{
    public string Display => Quality != "good" ? Quality : Number?.ToString("G6", CultureInfo.InvariantCulture) ?? Text;
}

public sealed class BridgeWindow : Form
{
    private readonly Func<CancellationToken, IAsyncEnumerable<Measurement>> open;
    private readonly ConcurrentDictionary<string, (Measurement Value, DateTimeOffset At)> latest = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DataGridViewRow> rows = new(StringComparer.Ordinal);
    private readonly object gate = new();
    private readonly HashSet<string> stale = new(StringComparer.Ordinal);
    private readonly FlowLayoutPanel input;
    private readonly DataGridView grid;
    private readonly TextBox address = new() { Text = "127.0.0.1", Width = 125, AccessibleName = "Bind IPv4 address" };
    private readonly NumericUpDown port = new() { Value = Wire.TcpPort, Minimum = 1, Maximum = 65535, Width = 72, AccessibleName = "TCP port" };
    private readonly NumericUpDown discovery = new() { Value = Wire.DiscoveryPort, Minimum = 0, Maximum = 65535, Width = 72, AccessibleName = "UDP port, zero disables discovery" };
    private readonly Button connect = new() { Text = "Start preview", AutoSize = true };
    private readonly Button stream = new() { Text = "Start streaming", AutoSize = true, Enabled = false };
    private readonly Label status = new() { AutoSize = true, Text = "Choose an input and start the preview." };
    private readonly System.Windows.Forms.Timer timer = new() { Interval = 150 };
    private readonly Guid identity;
    private CancellationTokenSource acquisition;
    private Publisher publisher;
    private string[] selected = [];
    private string issue;

    public BridgeWindow(string title, FlowLayoutPanel input, Func<CancellationToken, IAsyncEnumerable<Measurement>> open)
    {
        this.input = input;
        this.open = open;
        Text = title;
        Font = new Font("Segoe UI", 10);
        MinimumSize = new Size(740, 420);
        Size = new Size(950, 580);
        StartPosition = FormStartPosition.CenterScreen;
        var file = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
            "LTN", title.Replace(' ', '-') + ".identity");
        identity = SourceIdentity.LoadOrCreate(file);
        grid = CreateGrid("Publish", "Channel", "Unit", "Latest value");
        grid.CellValueChanged += (_, args) =>
        {
            if (args.RowIndex >= 0 && args.ColumnIndex == 0) SyncSelection();
        };
        grid.CurrentCellDirtyStateChanged += (_, _) =>
        {
            if (grid.IsCurrentCellDirty) grid.CommitEdit(DataGridViewDataErrorContexts.Commit);
        };
        var output = new FlowLayoutPanel { Dock = DockStyle.Top, AutoSize = true, WrapContents = true, Padding = new Padding(8) };
        output.Controls.AddRange([LabelFor("IPv4"), address, LabelFor("TCP"), port, LabelFor("Discovery UDP (0 off)"), discovery, stream]);
        input.Dock = DockStyle.Top;
        input.AutoSize = true;
        input.Padding = new Padding(8);
        var header = new FlowLayoutPanel { Dock = DockStyle.Top, AutoSize = true, Padding = new Padding(8) };
        header.Controls.AddRange([connect, status]);
        Controls.Add(grid);
        Controls.Add(output);
        Controls.Add(input);
        Controls.Add(header);
        connect.Click += (_, _) => { if (acquisition is null) StartPreview(); else StopPreview(); };
        stream.Click += (_, _) => { if (publisher is null) StartStreaming(); else StopStreaming(); };
        timer.Tick += (_, _) => RefreshGrid();
        timer.Start();
        FormClosed += (_, _) => { timer.Dispose(); StopPreview(); };
    }

    public static Label LabelFor(string text) => new() { Text = text, AutoSize = true, Margin = new Padding(4, 7, 3, 3) };

    public static DataGridView CreateGrid(string checkbox, params string[] headings)
    {
        var table = new DataGridView
        {
            Dock = DockStyle.Fill, AllowUserToAddRows = false, AllowUserToDeleteRows = false,
            RowHeadersVisible = false, BackgroundColor = SystemColors.Window, AutoSizeColumnsMode = DataGridViewAutoSizeColumnsMode.Fill
        };
        table.Columns.Add(new DataGridViewCheckBoxColumn
        {
            HeaderText = checkbox, FillWeight = 20, MinimumWidth = 62, SortMode = DataGridViewColumnSortMode.NotSortable
        });
        foreach (var heading in headings)
            table.Columns.Add(new DataGridViewTextBoxColumn { HeaderText = heading, ReadOnly = true, SortMode = DataGridViewColumnSortMode.NotSortable });
        return table;
    }

    private void StartPreview()
    {
        Task pending;
        var source = new CancellationTokenSource();
        try
        {
            // Read the form configuration on its owning UI thread.
            var measurements = open(source.Token);
            acquisition = source;
            issue = null;
            latest.Clear();
            rows.Clear();
            grid.Rows.Clear();
            lock (gate) stale.Clear();
            SyncSelection();
            input.Enabled = false;
            connect.Text = "Stop preview";
            stream.Enabled = true;
            pending = Task.Run(async () =>
            {
                try
                {
                    await foreach (var value in measurements.WithCancellation(source.Token).ConfigureAwait(false))
                    {
                        var time = DateTimeOffset.UtcNow;
                        lock (gate)
                        {
                            if (source.IsCancellationRequested) break;
                            latest[value.Id] = (value, time);
                            stale.Remove(value.Id);
                            if (publisher is not null && Array.IndexOf(selected, value.Id) >= 0)
                                publisher.TryPublish(value.Id, value.Number, value.Text, value.Quality, time);
                        }
                    }
                }
                catch (Exception ex) when (!source.IsCancellationRequested) { issue = ex.Message; }
                catch (Exception) when (source.IsCancellationRequested) { }
            });
        }
        catch (Exception exception)
        {
            source.Dispose();
            status.Text = exception.Message;
            return;
        }
        _ = pending.ContinueWith(_ => source.Dispose(), TaskScheduler.Default);
        status.Text = "Waiting for measurements…";
    }

    private void StopPreview()
    {
        StopStreaming();
        lock (gate)
        {
            try { acquisition?.Cancel(); }
            catch (ObjectDisposedException) { }
            acquisition = null;
        }
        input.Enabled = true;
        connect.Text = "Start preview";
        stream.Enabled = false;
        status.Text = "Preview stopped.";
    }

    private void StartStreaming()
    {
        try
        {
            if (selected.Length == 0) throw new InvalidOperationException("Tick at least one channel to publish.");
            lock (gate)
            {
                var candidate = new Publisher(identity, Text, Catalogue());
                try { candidate.Start(IPAddress.Parse(address.Text.Trim()), (int)port.Value, discovery.Value == 0 ? null : (int)discovery.Value); }
                catch { candidate.Dispose(); throw; }
                publisher = candidate;
            }
            stream.Text = "Stop streaming";
            address.Enabled = port.Enabled = discovery.Enabled = false;
        }
        catch (Exception ex) { status.Text = ex.Message; }
    }

    private void StopStreaming()
    {
        lock (gate)
        {
            publisher?.Dispose();
            publisher = null;
        }
        stream.Text = "Start streaming";
        address.Enabled = port.Enabled = discovery.Enabled = true;
    }

    private IEnumerable<Newtonsoft.Json.Linq.JObject> Catalogue()
    {
        foreach (var id in selected)
        {
            var measurement = latest[id].Value;
            yield return Wire.DirectChannel(identity, id, measurement.Name,
                measurement.Text is null ? "number" : "text", measurement.Unit);
        }
    }

    private void SyncSelection()
    {
        lock (gate)
        {
            selected = rows.Where(entry => entry.Value.Cells[0].Value is true).Select(entry => entry.Key).Order().ToArray();
            publisher?.ReplaceCatalog(Catalogue());
        }
    }

    private void RefreshGrid()
    {
        if (acquisition is null) return;
        var now = DateTimeOffset.UtcNow;
        foreach (var (id, (value, at)) in latest.OrderBy(item => item.Key))
        {
            if (!rows.TryGetValue(id, out var row))
            {
                row = grid.Rows[grid.Rows.Add(false, value.Name, value.Unit, "")];
                rows.Add(id, row);
            }
            var timedOut = now - at > TimeSpan.FromSeconds(2);
            row.Cells[3].Value = timedOut ? "stale" : value.Display;
            if (timedOut)
                lock (gate)
                    if (latest.TryGetValue(id, out var current) && current.At == at && stale.Add(id)
                        && publisher is not null && Array.IndexOf(selected, id) >= 0)
                        publisher.TryPublish(id, quality: "unavailable", timestamp: now);
        }
        status.Text = issue ?? (publisher is not null ? $"Streaming {selected.Length} channels" :
            rows.Count > 0 ? $"{rows.Count} channels available. Tick those to publish." : "Waiting for measurements…");
    }
}
