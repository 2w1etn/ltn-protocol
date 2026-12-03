using System.Net;
using System.Net.WebSockets;
using Ltn.Protocol;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;

namespace Ltn.WebSockets;

public sealed class WebSocketEndpoint : IAsyncDisposable
{
    private WebApplication app;

    public async Task StartAsync(Publisher publisher, IPAddress address, int port, CancellationToken cancellationToken)
    {
        if (address.AddressFamily != System.Net.Sockets.AddressFamily.InterNetwork || address.Equals(IPAddress.Any))
            throw new ArgumentException("Select a concrete IPv4 interface.", nameof(address));
        var builder = WebApplication.CreateSlimBuilder();
        builder.WebHost.ConfigureKestrel(server => server.Listen(address, port));
        app = builder.Build();
        app.UseWebSockets();
        app.Map(Wire.WebSocketPath, async (HttpContext context) =>
        {
            if (!context.WebSockets.IsWebSocketRequest)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
            using var socket = await context.WebSockets.AcceptWebSocketAsync();
            await publisher.ServeAsync(new Connection(socket));
        });
        try { await app.StartAsync(cancellationToken); }
        catch
        {
            await DisposeAsync();
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (app is null) return;
        await app.DisposeAsync();
        app = null;
    }

    public sealed class Connection(WebSocket socket) : IStreamConnection
    {
        public async Task<byte[]> ReceiveAsync(CancellationToken token)
        {
            var buffer = new byte[8192];
            using var message = new MemoryStream();
            while (true)
            {
                var fragment = await socket.ReceiveAsync(new ArraySegment<byte>(buffer), token);
                if (fragment.MessageType == WebSocketMessageType.Close) throw new EndOfStreamException();
                if (fragment.MessageType != WebSocketMessageType.Text || message.Length + fragment.Count > Wire.MaxBytes)
                    throw new InvalidDataException("Invalid LTN WebSocket message.");
                message.Write(buffer, 0, fragment.Count);
                if (fragment.EndOfMessage) return message.ToArray();
            }
        }

        public Task SendAsync(byte[] payload, CancellationToken token) =>
            socket.SendAsync(new ArraySegment<byte>(payload), WebSocketMessageType.Text, true, token);

        public void Dispose() => socket.Dispose();
    }
}
