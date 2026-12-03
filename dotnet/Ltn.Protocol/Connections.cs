using System.Net;
using System.Net.Sockets;
using Newtonsoft.Json.Linq;

namespace Ltn.Protocol;

public interface IStreamConnection : IDisposable
{
    Task<byte[]> ReceiveAsync(CancellationToken token);
    Task SendAsync(byte[] payload, CancellationToken token);
}

internal sealed class TcpStreamConnection : IStreamConnection
{
    private readonly TcpClient client;
    private readonly NetworkStream stream;

    public TcpStreamConnection(TcpClient client)
    {
        this.client = client;
        client.NoDelay = true;
        stream = client.GetStream();
    }

    public Task<byte[]> ReceiveAsync(CancellationToken token) => Wire.ReadPayloadAsync(stream, token);

    public Task SendAsync(byte[] payload, CancellationToken token)
    {
        var frame = Wire.FramePayload(payload);
        return stream.WriteAsync(frame, 0, frame.Length, token);
    }

    public void Dispose() => client.Close();
}

internal static class ConnectionTimeout
{
    public static async Task<T> WithDeadline<T>(Task<T> operation, TimeSpan deadline, CancellationToken token, Action stop)
    {
        using var timer = CancellationTokenSource.CreateLinkedTokenSource(token);
        if (await Task.WhenAny(operation, Task.Delay(deadline, timer.Token)).ConfigureAwait(false) != operation)
        {
            stop();
            _ = operation.ContinueWith(task => { _ = task.Exception; }, CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            token.ThrowIfCancellationRequested();
            throw new TimeoutException("LTN peer did not respond before the deadline.");
        }
        timer.Cancel();
        return await operation.ConfigureAwait(false);
    }

    public static async Task SendAsync(IStreamConnection connection, byte[] payload, CancellationToken token)
    {
        async Task<bool> Send()
        {
            await connection.SendAsync(payload, token).ConfigureAwait(false);
            return true;
        }
        await WithDeadline(Send(), Wire.Silence, token, connection.Dispose).ConfigureAwait(false);
    }
}

public sealed record SourceAdvertisement(Guid SourceId, Guid InstanceId, string Name, IPAddress Address, int? TcpPort, int? WebSocketPort);

public static class Discovery
{
    public static async Task<IReadOnlyList<SourceAdvertisement>> FindAsync(IPAddress target, int port = Wire.DiscoveryPort,
        CancellationToken cancellationToken = default)
    {
        using var udp = new UdpClient(AddressFamily.InterNetwork) { EnableBroadcast = true };
        var requestId = Guid.NewGuid().ToString("D");
        var request = Wire.Serialize(new JObject { ["type"] = "discover", ["requestId"] = requestId }, true);
        await udp.SendAsync(request, request.Length, new IPEndPoint(target, port)).ConfigureAwait(false);
        var sources = new Dictionary<Guid, SourceAdvertisement>();
        using var window = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        window.CancelAfter(TimeSpan.FromSeconds(1));
        using var registration = window.Token.Register(udp.Close);
        while (!window.IsCancellationRequested)
        {
            try
            {
                var datagram = await udp.ReceiveAsync().ConfigureAwait(false);
                var message = Wire.Parse(datagram.Buffer, true);
                if ((string)message["type"] != "source" || (string)message["requestId"] != requestId) continue;
                var id = Guid.Parse((string)message["sourceId"]);
                if (!sources.ContainsKey(id))
                    sources.Add(id, new SourceAdvertisement(id, Guid.Parse((string)message["instanceId"]), (string)message["name"],
                        datagram.RemoteEndPoint.Address, (int?)message["tcpPort"], (int?)message["webSocketPort"]));
            }
            catch (Exception ex) when (ex is InvalidDataException or Newtonsoft.Json.JsonException or System.Text.DecoderFallbackException) { }
            catch (Exception ex) when (window.IsCancellationRequested && ex is SocketException or ObjectDisposedException) { break; }
        }
        cancellationToken.ThrowIfCancellationRequested();
        return sources.Values.ToArray();
    }
}
