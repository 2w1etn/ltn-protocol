using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Threading.Channels;
using Ltn.Protocol;
using Ltn.WebSockets;
using Newtonsoft.Json.Linq;

using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(8));
var token = deadline.Token;
var source = Guid.NewGuid();
using var publisher = new Publisher(source, "Backpressure fixture",
    [Wire.DirectChannel(source, "rpm", "Engine speed", unit: "rpm")], queueCapacity: 2);
publisher.Start(IPAddress.Loopback, 0, null);
var values = Channel.CreateUnbounded<double>();
var tcpRun = new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously);
var healthy = Subscriber.RunTcpAsync("127.0.0.1", publisher.Port.Value, ["rpm"],
    sample => values.Writer.TryWrite((double)sample.Sample["numberValue"]), token, source,
    onCatalog: catalog => tcpRun.TrySetResult(Guid.Parse((string)catalog["runId"])));

async Task ExpectAsync(double value)
{
    while (!token.IsCancellationRequested)
    {
        publisher.TryPublish("rpm", number: value);
        await Task.Delay(20, token);
        while (values.Reader.TryRead(out var sample))
            if (sample == value) return;
    }
    throw new TimeoutException($"Healthy subscriber did not receive {value}.");
}

await ExpectAsync(1500);
using var slow = new StalledClient();
var serving = publisher.ServeAsync(slow);
await slow.Subscribed.Task.WaitAsync(token);
for (int index = 0; index < 6; index++)
    await ExpectAsync(1600 + index);
await slow.Closed.Task.WaitAsync(token);
await serving.WaitAsync(token);
await ExpectAsync(1800);
deadline.Cancel();
try { await healthy; }
catch (Exception) when (deadline.IsCancellationRequested) { }
Console.WriteLine("PASS bounded queue disconnects a stalled client while a healthy peer continues");

using var wsDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(6));
var reservation = new TcpListener(IPAddress.Loopback, 0);
reservation.Start();
var websocketPort = ((IPEndPoint)reservation.LocalEndpoint).Port;
reservation.Stop();
await using var endpoint = new WebSocketEndpoint();
await endpoint.StartAsync(publisher, IPAddress.Loopback, websocketPort, wsDeadline.Token);
using var websocket = new ClientWebSocket();
await websocket.ConnectAsync(new Uri($"ws://127.0.0.1:{websocketPort}{Wire.WebSocketPath}"), wsDeadline.Token);
using var connection = new WebSocketEndpoint.Connection(websocket);
var wsReading = new TaskCompletionSource<ReceivedSample>(TaskCreationOptions.RunContinuationsAsynchronously);
var websocketReceiving = Subscriber.RunAsync(connection, ["rpm"], reading => wsReading.TrySetResult(reading), wsDeadline.Token, source);
while (!wsReading.Task.IsCompleted)
{
    publisher.TryPublish("rpm", number: 2100);
    await Task.Delay(20, wsDeadline.Token);
}
var reading = await wsReading.Task;
if (reading.RunId != await tcpRun.Task || (double)reading.Sample["numberValue"] != 2100)
    throw new InvalidOperationException("The WebSocket subscriber did not receive the shared TCP catalogue and sample.");
wsDeadline.Cancel();
try { await websocketReceiving; }
catch (Exception) when (wsDeadline.IsCancellationRequested) { }
Console.WriteLine("PASS WebSocket and TCP share a source, catalogue and measurement stream");

sealed class StalledClient : IStreamConnection
{
    private readonly TaskCompletionSource<string> catalog = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Subscribed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Closed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int reads;

    public async Task<byte[]> ReceiveAsync(CancellationToken token)
    {
        if (Interlocked.Increment(ref reads) == 1)
        {
            var run = await catalog.Task.WaitAsync(token);
            return Wire.Serialize(new JObject { ["type"] = "subscribe", ["runId"] = run, ["channelIds"] = new JArray("rpm") });
        }
        Subscribed.TrySetResult();
        await Closed.Task.WaitAsync(token);
        throw new EndOfStreamException();
    }

    public Task SendAsync(byte[] bytes, CancellationToken token)
    {
        var value = Wire.Parse(bytes);
        if ((string)value["type"] == "catalog")
        {
            catalog.TrySetResult((string)value["runId"]);
            return Task.CompletedTask;
        }
        return Closed.Task.WaitAsync(token);
    }

    public void Dispose() => Closed.TrySetResult();
}
