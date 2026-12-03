# Local verification — 3 December 2026

| Check | Result |
| --- | --- |
| Local builds | .NET 10 and .NET Framework 4.8 library builds, Java 21 library and examples JARs, Python 3.14 wheel, and Rust library and binaries built locally. |
| Many-to-many | All 16 language pairings passed concurrently. Each consumer received the selected channel from all four publishers and distinguished identical channel IDs by source. All four consumers continued after one publisher stopped. |
| Wire and discovery | Tested all four implementations with fragmented frames, duplicate properties, oversized frame lengths, heartbeat expiry, manual addresses, catalogue replacement, and reconnects. All four publishers answered IPv4 broadcasts from their selected LAN interface on the test PC. |
| Slow client | The .NET publisher disconnected a deliberately stalled client after its bounded queue filled. A healthy TCP peer kept receiving measurements. |
| Datalog | The local publisher passed the existing subscriber regression over TCP and WebSocket. The shared library also delivered one source and catalogue to both transports. The simulated Datalog desktop smoke exercised the LTN control, publisher startup, and recording. |
| LTDyno | The .NET Framework build passed 187 live-stream assertions, including LTDyno receiving a shared-library publisher's measurement and the shared-library subscriber receiving LTDyno's native mode value. |

Run the language checks with `python tests/interoperability.py` and the stalled-client check with `dotnet run --project tests/Ltn.Checks`. The [build and product integration instructions](README.md) describe the local test setup.

See the [bridge verification record](bridges/VERIFICATION.md) for device and WinOLS checks.
