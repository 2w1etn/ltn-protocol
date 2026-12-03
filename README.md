# LTN Protocol

LTN is an open protocol for streaming live automotive measurements over a local network. It was created for dyno testing, where useful data comes from the vehicle, the dyno and instruments elsewhere in the test cell. Several independent devices can send data at the same time, and several applications can use those streams.

## Capturing data during a power run

A technician in the vehicle selects the channels they want to collect, such as engine speed, boost pressure or intake air temperature. The vehicle datalogger streams those channels directly to the dyno computer. During the power run, the dyno logger records the incoming measurements as they arrive alongside its own power and torque data. The technician can then review what the vehicle was doing at each stage of the pull from a single run record.

A gas analyser can stream exhaust gas measurements. Separate temperature and pressure sensors can publish readings through their own interfaces. Each source operates independently, and the dyno computer can store the selected channels together with the run.

## Sharing live data with other applications

Each application can choose the channels it needs. While the dyno logger records a run, a customer-facing display can subscribe to the live power and RPM data published by the dyno. It can show a power-run graph and an RPM gauge over the existing network connection, with no dedicated signal wire or serial link to the display.

## Demo desktop collector

The LTN project will include a standalone demo desktop application that connects to several LTN sources. It will list the available channels and units, display live readings, and record selected measurements. It will give users a way to try the workflow with the project’s sample publishers or their own compatible devices.

Created by **Damien Jorgensen**. You can use, modify, and redistribute LTN under the MIT License. Include the copyright and license notices in copies or substantial portions of the project. [License](LICENSE)

## Build locally

The .NET, Java, Python, and Rust libraries share the same [v1 wire specification](PROTOCOL.md) and [message fixtures](fixtures/session.json).

| Implementation | Build from this directory | Output |
| --- | --- | --- |
| .NET | `dotnet build LTN.slnx` | `Ltn.Protocol` for .NET 10 and .NET Framework 4.8, the .NET 10 WebSocket adapter, and console samples |
| Java 21 | `cd java`, then `.\mvnw.cmd -B package` | Library JAR and runnable examples JAR in `java/target` |
| Python 3.11+ | `python -m pip wheel ./python --wheel-dir artifacts/wheels` | Installable wheel with `ltn-publish` and `ltn-consume` entry points |
| Rust | `cargo build --locked --manifest-path rust/Cargo.toml` | Library crate and `ltn-publish` and `ltn-consume` binaries in `rust/target/debug` |

If you installed the Rust toolchain in this checkout's ignored `.toolchain` directory, use these environment values in PowerShell:

```powershell
$env:CARGO_HOME = Join-Path (Get-Location) '.toolchain\cargo'
$env:RUSTUP_HOME = Join-Path (Get-Location) '.toolchain\rustup'
& (Join-Path $env:CARGO_HOME 'bin\cargo.exe') build --locked --manifest-path rust/Cargo.toml
```

## Run publishers and consumers

All four implementations accept the same sample options. The commands in this example use the source checkout for Python and the runnable JAR for Java. Start the two publishers in separate terminals, then start a consumer.

```powershell
$env:PYTHONPATH = Join-Path (Get-Location) 'python'
python -m ltn_protocol.cli publish --port 50423 --discovery-port 50421 --identity python.identity --base 1200
```

```powershell
java -jar java/target/ltn-protocol-1.0.0-examples.jar publish --port 50433 --discovery-port 50431 --identity java.identity --base 1600
```

```powershell
dotnet run --project dotnet/Ltn.Samples -- consume --discover 127.0.0.1:50421 --discover 127.0.0.1:50431 --channel rpm
```

```powershell
.\rust\target\debug\ltn-consume.exe --source 127.0.0.1:50423 --source 127.0.0.1:50433 --channel mode
```

Use `--bind <local-ipv4>` to publish from a LAN interface. Use `--discover <ipv4-or-broadcast>[:port]` or `--source <host>[:port]` repeatedly to connect to several publishers. The default TCP port is 50423 and the default discovery port is 50421. Set the publisher's discovery port to zero for manual-only connections. Each server needs its own identity file. On one host, use distinct TCP and discovery ports. Across separate hosts, use the defaults where available. In a second consumer, select a different channel to see independent subscriptions on the same publishers.

## Use the library

| Language | Entry points |
| --- | --- |
| .NET | `Publisher`, `Subscriber.RunTcpAsync`, `Discovery.FindAsync`, and `Wire` in `Ltn.Protocol`. The optional `Ltn.WebSockets.WebSocketEndpoint` uses the same publisher. |
| Java | `org.ltnprotocol.Publisher`, `Subscriber.read`, `Subscriber.discover`, and `Wire`. |
| Python | `ltn_protocol.Publisher`, `subscribe`, `discover`, and `direct_channel`. Run publication operations on the publisher's event loop. |
| Rust | `Publisher`, `subscribe`, `discover`, and `wire::channel`. Keep the returned `Server` alive while publishing. |

Launch one subscription task per source. An application can also run a publisher in the same process. The examples subscribe directly and do not forward channels between publishers.

## Verify

Run `python tests/interoperability.py` after building the language samples. The test starts isolated loopback publishers with temporary identities, drives mixed-language consumers, and exercises direct addresses and catalogue replacement through the fixture server. Run `dotnet run --project tests/Ltn.Checks` for stalled-client isolation. See [local verification](VERIFICATION.md) for the results and physical checks still pending.

## Bridge apps

The Innovate MTS and CAN Signal apps live in the [bridges project](bridges/README.md), which has its own solution and consumes versioned LTN packages. [LTN to WinOLS](https://github.com/2w1etn/ltn-winols) is a standalone app that depends on this protocol.
