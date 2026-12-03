using System.Globalization;
using System.Net;
using Ltn.Protocol;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

if (args.Length == 0 || args[0] is not ("publish" or "consume") || args.Length % 2 != 1)
{
    Console.Error.WriteLine("Usage: Ltn.Samples publish|consume [--option value]");
    return 2;
}
var options = args.Skip(1).Chunk(2).ToLookup(pair => pair[0], pair => pair[1], StringComparer.Ordinal);
string Option(string name, string fallback) => options[name].LastOrDefault() ?? fallback;
using var stopping = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; stopping.Cancel(); };
try
{
    if (args[0] == "publish")
    {
        var id = SourceIdentity.LoadOrCreate(Option("--identity", "dotnet.identity"));
        var address = IPAddress.Parse(Option("--bind", "127.0.0.1"));
        var rate = double.Parse(Option("--base", "1400"), CultureInfo.InvariantCulture);
        var discovery = int.Parse(Option("--discovery-port", Wire.DiscoveryPort.ToString()));
        using var publisher = new Publisher(id, Option("--name", ".NET demo"),
            [Wire.DirectChannel(id, "rpm", "Engine speed", unit: "rpm", nominalRateHz: 10),
             Wire.DirectChannel(id, "mode", "Source mode", "text", nominalRateHz: 10)]);
        publisher.Issue += issue => Console.Error.WriteLine(issue.Message);
        publisher.Start(address, int.Parse(Option("--port", Wire.TcpPort.ToString())), discovery == 0 ? null : discovery);
        Console.WriteLine($"listening {address}:{publisher.Port} {id}");
        while (!stopping.IsCancellationRequested)
        {
            var time = DateTimeOffset.UtcNow;
            publisher.TryPublish("rpm", rate, timestamp: time);
            publisher.TryPublish("mode", text: "simulation", timestamp: time);
            await Task.Delay(100, stopping.Token);
        }
    }
    else
    {
        var endpoints = new Dictionary<(string Host, int Port), Guid?>();
        foreach (var value in options["--source"]) endpoints[Endpoint(value, Wire.TcpPort)] = null;
        foreach (var value in options["--discover"])
        {
            var (target, port) = Endpoint(value, Wire.DiscoveryPort);
            foreach (var source in await Discovery.FindAsync(IPAddress.Parse(target), port, stopping.Token))
                if (source.TcpPort is int tcpPort) endpoints[(source.Address.ToString(), tcpPort)] = source.SourceId;
        }
        if (endpoints.Count == 0)
        {
            Console.Error.WriteLine("No TCP sources. Supply --source HOST[:PORT] or --discover ADDRESS[:PORT].");
            return 2;
        }
        await Task.WhenAll(endpoints.Select(entry => ConsumeAsync(entry.Key.Host, entry.Key.Port, entry.Value)));
    }
}
catch (OperationCanceledException) when (stopping.IsCancellationRequested) { }
return 0;

static (string, int) Endpoint(string value, int defaultPort)
{
    var split = value.LastIndexOf(':');
    return split < 0 ? (value, defaultPort) : (value[..split], int.Parse(value[(split + 1)..]));
}

async Task ConsumeAsync(string host, int port, Guid? expectedSource)
{
    while (!stopping.IsCancellationRequested)
    {
        try
        {
            await Subscriber.RunTcpAsync(host, port, options["--channel"], reading =>
            {
                var sample = (JObject)reading.Sample.DeepClone();
                sample["sourceId"] = reading.SourceId.ToString("D");
                sample["runId"] = reading.RunId.ToString("D");
                sample["receivedUtc"] = reading.ReceivedUtc.ToString("O");
                sample["missing"] = reading.Missing;
                Console.WriteLine(sample.ToString(Formatting.None));
            }, stopping.Token, expectedSource, onCatalog: catalogue => expectedSource = Guid.Parse((string)catalogue["sourceId"]));
        }
        catch (Exception ex) when (!stopping.IsCancellationRequested)
        {
            Console.Error.WriteLine($"{host}:{port}: {ex.Message}");
        }
        await Task.Delay(1000, stopping.Token);
    }
}
