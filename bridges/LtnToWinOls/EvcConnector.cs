using System.Buffers.Binary;
using System.IO.Pipes;
using System.Text.Json;

namespace LtnToWinOls;

internal sealed record EvcValue(string Id, string Name, string Unit, float Value);

internal static class EvcConnector
{
    internal const string PipeName = "WinOLS_IPC_Pipe_Public";
    private const int MaxLength = 262144;

    internal static async Task RunAsync(Func<EvcValue[]> snapshot, Action<string> status, CancellationToken token)
    {
        using var pipe = new NamedPipeServerStream(PipeName, PipeDirection.InOut, 1,
            PipeTransmissionMode.Message, PipeOptions.Asynchronous | PipeOptions.CurrentUserOnly, 65536, 65536);
        while (!token.IsCancellationRequested)
        {
            status("Waiting for WinOLS · Window → Visualizer → Connect");
            await pipe.WaitForConnectionAsync(token).ConfigureAwait(false);
            using var session = CancellationTokenSource.CreateLinkedTokenSource(token);
            try
            {
                await HandshakeAsync(pipe, session.Token).WaitAsync(TimeSpan.FromSeconds(5), token).ConfigureAwait(false);
                status("WinOLS connected");
                var receive = ReceivePreferencesAsync(pipe, session.Token);
                try
                {
                    while (!session.IsCancellationRequested)
                    {
                        if (receive.IsCompleted) await receive.ConfigureAwait(false);
                        var values = snapshot();
                        if (values.Length != 0)
                            await SendValuesAsync(pipe, values, session.Token).WaitAsync(TimeSpan.FromSeconds(3), token).ConfigureAwait(false);
                        await Task.Delay(100, session.Token).ConfigureAwait(false);
                    }
                }
                finally
                {
                    session.Cancel();
                    try { await receive.ConfigureAwait(false); }
                    catch (Exception) when (session.IsCancellationRequested) { }
                }
            }
            catch (IOException) when (!token.IsCancellationRequested) { }
            catch (JsonException) when (!token.IsCancellationRequested) { }
            catch (TimeoutException) when (!token.IsCancellationRequested) { }
            finally
            {
                if (pipe.IsConnected) pipe.Disconnect();
            }
        }
    }

    internal static async Task HandshakeAsync(Stream stream, CancellationToken token)
    {
        using var hello = await ReadAsync(stream, token).ConfigureAwait(false);
        if (hello.RootElement.ValueKind != JsonValueKind.Object || !hello.RootElement.TryGetProperty("command", out var command)
            || command.ValueKind != JsonValueKind.String || command.GetString() != "Hello")
            throw new InvalidDataException("WinOLS must send Hello first.");
        await SendAsync(stream, new { command = "Hello" }, token).ConfigureAwait(false);
    }

    internal static async Task SendValuesAsync(Stream stream, IReadOnlyList<EvcValue> values, CancellationToken token)
    {
        // Bound each message even when a user selects several catalogues' worth of channels.
        foreach (var batch in values.Chunk(64))
            await SendAsync(stream, new
            {
                command = "DataValues",
                data = batch.Select(value => new { id = value.Id, name = value.Name, unit = value.Unit, value = value.Value })
            }, token).ConfigureAwait(false);
    }

    private static async Task ReceivePreferencesAsync(Stream stream, CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            using var message = await ReadAsync(stream, token).ConfigureAwait(false);
            // Preferences are optional hints. The operator chooses which channels are shared.
        }
    }

    internal static async Task<JsonDocument> ReadAsync(Stream stream, CancellationToken token)
    {
        var header = new byte[8];
        await stream.ReadExactlyAsync(header, token).ConfigureAwait(false);
        var length = BinaryPrimitives.ReadInt32LittleEndian(header);
        if (length <= 0 || length > MaxLength || BinaryPrimitives.ReadInt32LittleEndian(header.AsSpan(4)) != length)
            throw new InvalidDataException("Invalid EVC named-pipe frame.");
        var payload = new byte[length];
        await stream.ReadExactlyAsync(payload, token).ConfigureAwait(false);
        return JsonDocument.Parse(payload);
    }

    internal static async Task SendAsync<T>(Stream stream, T message, CancellationToken token)
    {
        var payload = JsonSerializer.SerializeToUtf8Bytes(message);
        if (payload.Length > MaxLength) throw new InvalidDataException("EVC message exceeds the maximum payload.");
        var length = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(length, payload.Length);
        // The EVC connector reads the two lengths and the payload as separate pipe messages.
        await stream.WriteAsync(length, token).ConfigureAwait(false);
        await stream.WriteAsync(length, token).ConfigureAwait(false);
        await stream.WriteAsync(payload, token).ConfigureAwait(false);
        await stream.FlushAsync(token).ConfigureAwait(false);
    }
}
