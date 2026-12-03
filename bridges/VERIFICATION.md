# Bridge verification

The separate bridge solution restored the local LTN 1.0.0 NuGet packages and built all three apps. All three synthetic self-tests passed again after the move, and CAN Signal built for Windows x86.

| Bridge | Result |
| --- | --- |
| Innovate MTS | Synthetic packet tests passed for fragmented input, lambda, AFR, aux conversion, and warm-up quality. The LM-2 serial connection remains unverified because the device was unavailable locally. |
| CAN Signal | Synthetic tests passed for named DBC signals, multiplex metadata, manual definitions, signed values, and Intel and Motorola bit order. The x86 adapter build succeeded. PCAN-USB and Scanmatik SM2 USB remain unverified on hardware because neither device was available locally. |
| WinOLS | The named-pipe self-test passed. WinOLS 5.96 showed a connected **Third-Party Logger** and listed both live bench channels, including 2,000 rpm engine speed and 50% load. The test used the Visualizer's watched-source list. Mapping both channels onto a calibration map and observing the crosshair remain unverified. |
