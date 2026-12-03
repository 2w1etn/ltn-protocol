using System.Net.Sockets;
using Newtonsoft.Json.Linq;

namespace Ltn.Protocol;

public sealed record ReceivedSample(Guid SourceId, Guid RunId, JObject Sample, DateTimeOffset ReceivedUtc, long Missing);

public static class Subscriber
{
    public static async Task RunTcpAsync(string host, int port, IEnumerable<string> channels, Action<ReceivedSample> received,
        CancellationToken token, Guid? expectedSource = null, Guid? localSource = null, Action<JObject> onCatalog = null)
    {
        using var socket = new TcpClient();
        async Task<bool> Connect()
        {
            await socket.ConnectAsync(host, port).ConfigureAwait(false);
            return true;
        }
        await ConnectionTimeout.WithDeadline(Connect(), TimeSpan.FromSeconds(5), token, socket.Close).ConfigureAwait(false);
        using var stream = new TcpStreamConnection(socket);
        await RunAsync(stream, channels, received, token, expectedSource, localSource, onCatalog).ConfigureAwait(false);
    }

    public static async Task RunAsync(IStreamConnection connection, IEnumerable<string> channels, Action<ReceivedSample> received,
        CancellationToken token, Guid? expectedSource = null, Guid? localSource = null, Action<JObject> onCatalog = null)
    {
        var requested = new HashSet<string>(channels, StringComparer.Ordinal);
        var selection = new Dictionary<string, JObject>(StringComparer.Ordinal);
        var seen = new Dictionary<string, long>(StringComparer.Ordinal);
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token);
        using var sends = new SemaphoreSlim(1);
        var heartbeat = HeartbeatAsync();
        Guid? source = null;
        Guid instance = Guid.Empty, run = Guid.Empty;
        try
        {
            while (!token.IsCancellationRequested)
            {
                var data = await ConnectionTimeout.WithDeadline(connection.ReceiveAsync(token), Wire.Silence, token, connection.Dispose)
                    .ConfigureAwait(false);
                var message = Wire.Parse(data);
                var kind = (string)message["type"];
                Wire.Require(source.HasValue || kind == "catalog", "The first message must be a catalog.");
                if (kind == "catalog")
                {
                    var newSource = Guid.Parse((string)message["sourceId"]);
                    var newInstance = Guid.Parse((string)message["instanceId"]);
                    var newRun = Guid.Parse((string)message["runId"]);
                    Wire.Require(newSource != localSource && (!expectedSource.HasValue || newSource == expectedSource)
                        && (!source.HasValue || (newSource == source && newInstance == instance && newRun != run)), "Unexpected catalog identity.");
                    source = newSource;
                    instance = newInstance;
                    run = newRun;
                    selection = message["channels"].OfType<JObject>().Where(channel => requested.Count == 0 || requested.Contains((string)channel["id"]))
                        .ToDictionary(channel => (string)channel["id"], StringComparer.Ordinal);
                    seen.Clear();
                    await SendAsync(new JObject
                    {
                        ["type"] = "subscribe", ["runId"] = run.ToString("D"), ["channelIds"] = new JArray(selection.Keys)
                    }).ConfigureAwait(false);
                    onCatalog?.Invoke((JObject)message.DeepClone());
                }
                else if (kind == "samples")
                {
                    Wire.Require(run == Guid.Parse((string)message["runId"]), "Samples have an obsolete run.");
                    var when = DateTimeOffset.UtcNow;
                    foreach (var sample in message["samples"].OfType<JObject>())
                    {
                        Wire.Require(selection.TryGetValue((string)sample["channelId"], out var channel), "Unexpected channel.");
                        var origin = Guid.Parse((string)sample["originSourceId"]);
                        var originRun = Guid.Parse((string)sample["originRunId"]);
                        var originChannel = (string)sample["originChannelId"];
                        var hop = (int)sample["relayHop"];
                        Wire.Require(origin == Guid.Parse((string)channel["originSourceId"])
                            && originChannel == (string)channel["originChannelId"] && hop == (int)channel["relayHop"]
                            && (hop != 0 || originRun == run), "Unexpected sample origin.");
                        if ((string)sample["quality"] == "good")
                        {
                            var hasNumber = sample["numberValue"] != null && sample["numberValue"].Type != JTokenType.Null;
                            Wire.Require(hasNumber == ((string)channel["valueType"] == "number"), "Unexpected sample value type.");
                        }
                        if (origin == localSource) continue;
                        var key = origin.ToString("N") + originRun.ToString("N") + originChannel;
                        var sequence = (long)sample["sequence"];
                        var exists = seen.TryGetValue(key, out var last);
                        if (exists && sequence <= last) continue;
                        seen[key] = sequence;
                        received(new ReceivedSample(source.Value, run, sample, when, exists ? sequence - last - 1 : 0));
                    }
                }
                else Wire.Require(kind == "heartbeat", "Unexpected server message.");
            }
        }
        finally
        {
            lifetime.Cancel();
            connection.Dispose();
            try { await heartbeat.ConfigureAwait(false); }
            catch (OperationCanceledException) { }
            catch (Exception) when (lifetime.IsCancellationRequested) { }
        }

        async Task SendAsync(JObject message)
        {
            await sends.WaitAsync(lifetime.Token).ConfigureAwait(false);
            try { await ConnectionTimeout.SendAsync(connection, Wire.Serialize(message), lifetime.Token).ConfigureAwait(false); }
            finally { sends.Release(); }
        }

        async Task HeartbeatAsync()
        {
            while (!lifetime.IsCancellationRequested)
            {
                await Task.Delay(Wire.Heartbeat, lifetime.Token).ConfigureAwait(false);
                await SendAsync(new JObject { ["type"] = "heartbeat", ["sentUtc"] = Wire.Now() }).ConfigureAwait(false);
            }
        }
    }
}
