# Bridge verification

The bridge solution built Innovate MTS and CAN Signal against the local LTN 1.0.0 NuGet package. Both synthetic self-tests passed, and CAN Signal also built for Windows x86.

| Bridge | Result |
| --- | --- |
| Innovate MTS | Synthetic packet tests passed for fragmented input, lambda, AFR, aux conversion, and warm-up quality. The LM-2 serial connection remains unverified because the device was unavailable locally. |
| CAN Signal | Synthetic tests passed for named DBC signals, multiplex metadata, manual definitions, signed values, and Intel and Motorola bit order. The x86 adapter build succeeded. PCAN-USB and Scanmatik SM2 USB remain unverified on hardware because neither device was available locally. |
