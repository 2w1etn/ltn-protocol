using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Newtonsoft.Json.Linq;

namespace Ltn.Protocol;

public sealed class Publisher : IDisposable
{
    private readonly object gate = new();
    private readonly CancellationTokenSource lifetime = new();
    private readonly List<Task> listeners = new();
    private readonly HashSet<Peer> peers = new();
    private readonly Dictionary<string, long> sequences = new(StringComparer.Ordinal);
    private readonly int queueCapacity;
    private readonly int maximumClients;
    private readonly string name;
    private Dictionary<string, JObject> channels;
    private Guid run;
    private byte[] catalog;
    private TcpListener tcp;
    private UdpClient udp;
    private UdpClient udpReply;
    private int? webSocketPort;
    private bool started;
    private bool closed;

    public Guid SourceId { get; }
    public Guid InstanceId { get; } = Guid.NewGuid();
    public int? Port { get; private set; }
    public event Action<Exception> Issue;

    public Publisher(Guid sourceId, string name, IEnumerable<JObject> channels, int maximumClients = 16, int queueCapacity = 128)
    {
        if (maximumClients < 1 || queueCapacity < 1) throw new ArgumentOutOfRangeException();
        SourceId = sourceId;
        this.name = name;
        this.maximumClients = maximumClients;
        this.queueCapacity = queueCapacity;
        ReplaceCatalog(channels);
    }

    public void Start(IPAddress address, int? tcpPort = Wire.TcpPort, int? discoveryPort = Wire.DiscoveryPort, int? advertisedWebSocketPort = null)
    {
        if (address.AddressFamily != AddressFamily.InterNetwork || address.Equals(IPAddress.Any))
            throw new ArgumentException("Select a concrete IPv4 interface.", nameof(address));
        if (tcpPort == null && advertisedWebSocketPort == null)
            throw new ArgumentException("Enable at least one stream transport.");
        lock (gate)
        {
            if (closed || started) throw new InvalidOperationException("Publisher has already started or closed.");
            try
            {
                if (tcpPort.HasValue)
                {
                    tcp = new TcpListener(address, tcpPort.Value);
                    tcp.Start();
                    Port = ((IPEndPoint)tcp.LocalEndpoint).Port;
                }
                if (discoveryPort.HasValue)
                {
                    var loopback = IPAddress.IsLoopback(address);
                    udp = new UdpClient(new IPEndPoint(loopback ? address : IPAddress.Any, discoveryPort.Value));
                    if (!loopback) udpReply = new UdpClient(new IPEndPoint(address, 0));
                }
                webSocketPort = advertisedWebSocketPort;
                started = true;
                if (tcp != null) listeners.Add(Task.Run(AcceptAsync));
                if (udp != null) listeners.Add(Task.Run(DiscoverAsync));
            }
            catch
            {
                tcp?.Stop();
                udp?.Close();
                udpReply?.Close();
                throw;
            }
        }
    }

    public void ReplaceCatalog(IEnumerable<JObject> definitions)
    {
        var entries = definitions.Select(item => (JObject)item.DeepClone()).ToArray();
        var revision = Guid.NewGuid();
        var payload = Wire.Serialize(new JObject
        {
            ["type"] = "catalog", ["sourceId"] = SourceId.ToString("D"), ["instanceId"] = InstanceId.ToString("D"),
            ["runId"] = revision.ToString("D"), ["name"] = name, ["channels"] = new JArray(entries.AsEnumerable())
        });
        lock (gate)
        {
            if (closed) throw new ObjectDisposedException(nameof(Publisher));
            run = revision;
            catalog = payload;
            channels = entries.ToDictionary(item => (string)item["id"], StringComparer.Ordinal);
            sequences.Clear();
            foreach (var peer in peers)
            {
                peer.Selected.Clear();
                if (!peer.Enqueue(payload)) peer.Stop();
            }
        }
    }

    public bool TryPublish(string channelId, double? number = null, string text = null, string quality = "good", DateTimeOffset? timestamp = null)
    {
        lock (gate)
        {
            if (closed || !channels.TryGetValue(channelId, out var channel) || (int)channel["relayHop"] != 0)
                return false;
            if (quality == "good" && ((string)channel["valueType"] == "number") != number.HasValue) return false;
            sequences.TryGetValue(channelId, out var sequence);
            if (sequence > Wire.MaxSequence) return false;
            byte[] payload;
            try
            {
                var sample = new JObject
                {
                    ["channelId"] = channelId, ["sequence"] = sequence, ["quality"] = quality,
                    ["sampledUtc"] = timestamp?.UtcDateTime.ToString("O"), ["numberValue"] = number, ["textValue"] = text,
                    ["originSourceId"] = SourceId.ToString("D"), ["originRunId"] = run.ToString("D"),
                    ["originChannelId"] = channelId, ["relayHop"] = 0
                };
                payload = Wire.Serialize(new JObject { ["type"] = "samples", ["runId"] = run.ToString("D"), ["samples"] = new JArray(sample) });
            }
            catch (Exception ex) when (ex is InvalidDataException or System.Text.EncoderFallbackException)
            {
                return false;
            }
            sequences[channelId] = sequence + 1;
            foreach (var peer in peers)
                if (peer.Selected.Contains(channelId) && !peer.Enqueue(payload)) peer.Stop();
            return true;
        }
    }

    public async Task ServeAsync(IStreamConnection connection)
    {
        Peer peer;
        lock (gate)
        {
            if (closed || peers.Count >= maximumClients)
            {
                connection.Dispose();
                return;
            }
            peer = new Peer(connection, queueCapacity);
            peer.Enqueue(catalog);
            peers.Add(peer);
        }
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(lifetime.Token);
        var tasks = new[] { ReceiveAsync(peer, cancellation.Token), SendAsync(peer, cancellation.Token), HeartbeatAsync(peer, cancellation.Token) };
        try
        {
            await await Task.WhenAny(tasks).ConfigureAwait(false);
        }
        catch (Exception ex) { if (!lifetime.IsCancellationRequested && ex is not EndOfStreamException and not OperationCanceledException) ReportIssue(ex); }
        finally
        {
            cancellation.Cancel();
            peer.Stop();
            try { await Task.WhenAll(tasks).ConfigureAwait(false); }
            catch (Exception) { }
            lock (gate) peers.Remove(peer);
            peer.Dispose();
        }
    }

    private async Task ReceiveAsync(Peer peer, CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            var payload = await ConnectionTimeout.WithDeadline(peer.Connection.ReceiveAsync(token), Wire.Silence, token, peer.Stop)
                .ConfigureAwait(false);
            var message = Wire.Parse(payload);
            var kind = (string)message["type"];
            if (kind == "heartbeat") continue;
            Wire.Require(kind == "subscribe", "Unexpected client message.");
            lock (gate)
            {
                Wire.Require(Guid.Parse((string)message["runId"]) == run, "Obsolete subscription.");
                var selected = message["channelIds"].Values<string>().ToArray();
                Wire.Require(selected.All(channels.ContainsKey), "Unknown channel.");
                peer.Selected = new HashSet<string>(selected, StringComparer.Ordinal);
            }
        }
    }

    private static async Task SendAsync(Peer peer, CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            await peer.Ready.WaitAsync(token).ConfigureAwait(false);
            if (peer.Queue.TryDequeue(out var payload))
            {
                Interlocked.Decrement(ref peer.Queued);
                await ConnectionTimeout.SendAsync(peer.Connection, payload, token).ConfigureAwait(false);
            }
        }
    }

    private static async Task HeartbeatAsync(Peer peer, CancellationToken token)
    {
        var heartbeat = new JObject { ["type"] = "heartbeat" };
        while (!token.IsCancellationRequested)
        {
            await Task.Delay(Wire.Heartbeat, token).ConfigureAwait(false);
            heartbeat["sentUtc"] = Wire.Now();
            if (!peer.Enqueue(Wire.Serialize(heartbeat))) peer.Stop();
        }
    }

    private async Task AcceptAsync()
    {
        while (!lifetime.IsCancellationRequested)
        {
            try { _ = ServeAsync(new TcpStreamConnection(await tcp.AcceptTcpClientAsync().ConfigureAwait(false))); }
            catch (Exception ex)
            {
                if (!lifetime.IsCancellationRequested) ReportIssue(ex);
                return;
            }
        }
    }

    private async Task DiscoverAsync()
    {
        while (!lifetime.IsCancellationRequested)
        {
            try
            {
                var datagram = await udp.ReceiveAsync().ConfigureAwait(false);
                JObject request;
                try { request = Wire.Parse(datagram.Buffer, true); }
                catch (Exception ex) when (ex is InvalidDataException or Newtonsoft.Json.JsonException or System.Text.DecoderFallbackException) { continue; }
                if ((string)request["type"] != "discover") continue;
                var response = Wire.Serialize(new JObject
                {
                    ["type"] = "source", ["requestId"] = request["requestId"], ["sourceId"] = SourceId.ToString("D"),
                    ["instanceId"] = InstanceId.ToString("D"), ["name"] = name, ["tcpPort"] = Port, ["webSocketPort"] = webSocketPort
                }, true);
                await (udpReply ?? udp).SendAsync(response, response.Length, datagram.RemoteEndPoint).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                if (!lifetime.IsCancellationRequested) ReportIssue(ex);
                return;
            }
        }
    }

    private void ReportIssue(Exception exception)
    {
        try { Issue?.Invoke(exception); }
        catch (Exception) { }
    }

    public void Dispose()
    {
        lock (gate)
        {
            if (closed) return;
            closed = true;
            lifetime.Cancel();
            tcp?.Stop();
            udp?.Close();
            udpReply?.Close();
            foreach (var peer in peers) peer.Stop();
        }
    }

    public Task WaitForListenersAsync()
    {
        lock (gate) return Task.WhenAll(listeners);
    }

    private sealed class Peer(IStreamConnection connection, int capacity) : IDisposable
    {
        internal IStreamConnection Connection { get; } = connection;
        internal ConcurrentQueue<byte[]> Queue { get; } = new();
        internal SemaphoreSlim Ready { get; } = new(0);
        internal HashSet<string> Selected { get; set; } = new(StringComparer.Ordinal);
        internal int Queued;

        internal bool Enqueue(byte[] payload)
        {
            if (Interlocked.Increment(ref Queued) > capacity)
            {
                Interlocked.Decrement(ref Queued);
                return false;
            }
            Queue.Enqueue(payload);
            Ready.Release();
            return true;
        }

        internal void Stop() => Connection.Dispose();
        public void Dispose() => Ready.Dispose();
    }
}
