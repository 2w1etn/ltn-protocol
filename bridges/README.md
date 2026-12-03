# LTN Bridges

Each bridge has its own folder and can use the LTN implementation that suits its device. The current Windows apps use .NET 10 and share a Windows UI project under `shared/dotnet`. [LTN.Bridges.slnx](LTN.Bridges.slnx) builds these apps separately from the protocol libraries and samples.

Created by **Damien Jorgensen**. The bridges use the MIT License. [License](LICENSE)

## Build

Pack the protocol libraries into a local feed from the LTN repository root:

```powershell
dotnet pack dotnet/Ltn.Protocol/Ltn.Protocol.csproj -c Release -o artifacts/packages
dotnet pack dotnet/Ltn.WebSockets/Ltn.WebSockets.csproj -c Release -o artifacts/packages
```

From this folder, run `dotnet build LTN.Bridges.slnx`. The .NET bridges restore the versioned packages from `../artifacts/packages` by default. To build from another checkout or feed, pass `-p:LtnPackageSource=<absolute-feed-path>`. Pass `-p:LtnProtocolVersion=<version>` to select a different version of both LTN packages.

## Apps

- **[Innovate MTS Bridge](InnovateMtsBridge).** Pick Synthetic input or the LM-2's MTS COM port, start Preview, tick channels, and start streaming. Aux slot zero preserves raw counts. Select an aux slot and supply its conversion to publish an engineering value such as RPM. The bridge receives MTS packets without sending serial commands.
- **[CAN Signal Bridge](CanSignalBridge).** Choose Synthetic frames, PCAN-USB, or Scanmatik. Import a classical CAN DBC, such as the [demo DBC](CanSignalBridge/fixtures/demo.dbc), or enter manual definitions. Preview the channels and select the signals to publish. PCAN must confirm hardware listen-only mode. Scanmatik J2534 can acknowledge CAN frames and requires the correct bit rate. For an x86 driver, run `dotnet build CanSignalBridge -r win-x86 -p:PlatformTarget=x86`.
- **[LTN to WinOLS](LtnToWinOls).** On the WinOLS PC, connect to LTN sources, tick numeric channels, and start WinOLS output. Use discovery, a TCP host and port, or a WebSocket URL. In licensed WinOLS, open **Window → Visualizer**, connect to the third-party logger, and map the chosen sources to axes. The bridge forwards fresh values and shows unavailable readings locally. [EVC OLS1018 documentation](https://evc.de/en/product/ols/visualizer.asp)

Each Windows app accepts `--self-test` and uses synthetic input or a test pipe. See the [verification record](VERIFICATION.md) for the results.
