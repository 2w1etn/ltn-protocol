# LTN Protocol v1

LTN is live telemetry for a trusted IPv4 network. It carries catalogues, subscriptions, samples, and heartbeats. Publishers can serve several clients, clients can subscribe to several independent publishers, and a process can use both roles. Use version 1 in documentation, fixtures, and package versions. The deployed v1 messages have no wire version field.

## Transports

- **TCP 50423.** Frame each UTF-8 JSON message with one unsigned four-byte big-endian payload length. Valid lengths are 1 to 262,144 bytes. Read the entire prefix and payload. Multiple frames may be coalesced or fragmented. Close on a malformed or truncated frame.
- **WebSocket 50422.** The IPv4 endpoint is `ws://HOST:50422/ltnexus/live`. Each complete WebSocket text message carries one UTF-8 JSON document. Accept ordinary fragmentation and enforce the same size limit. Datalog offers this endpoint beside TCP.
- **UDP 50421.** Send a single `discover` JSON datagram with a fresh nonzero UUID `requestId` to a configured host or broadcast address. An enabled publisher unicasts a `source` reply with the same request ID and with `sourceId`, `instanceId`, `name`, `tcpPort`, and `webSocketPort`. An unavailable transport has a null or omitted port. At least one port must be present, in 1–65,535. Use the IPv4 address of the received datagram, and ignore replies for other request IDs. Datagram size is limited to 1,200 bytes. Manual TCP connection also works.

No authentication or TLS is negotiated. Select the intended local network interface before enabling LAN publishing.

## Session

1. The publisher sends `catalog` first. Its `sourceId` is persistent, `instanceId` represents the publisher instance, and `runId` identifies the active catalogue and sample sequence space. Each is a nonzero UUID in standard hyphenated form.
2. The client sends `subscribe` with the current `runId` and a list of unique, case-sensitive `channelIds` from that catalogue. An empty list is valid and selects nothing. The example CLIs select all advertised channels when no channel filter is supplied.
3. The publisher sends `samples` for each client's selected channels. The `runId` in each envelope matches the current catalogue. Publishing is live. A client may see gaps and should independently track freshness, quality, and sequence per source.
4. Either peer can send a `heartbeat` carrying `sentUtc`. The reference cadence is five seconds with a 15-second silent-peer timeout. A heartbeat is neither an acknowledgement nor a measurement.
5. A catalogue change sends a replacement `catalog` with a fresh `runId`. Clients replace that source's channel map and subscribe again. Reconnect and obtain a new catalogue after a disconnect. Keep other source sessions running.

Bound the work and queue for each client independently. A publisher can close a slow client while continuing to serve other clients. Queue sizes, client limits, and how long to wait for the initial subscription are application choices.

## Messages and values

The [canonical examples](fixtures/session.json) show all message shapes. Object property names and discriminators are case-sensitive. Use strict UTF-8 and JSON. Reject duplicate properties, unknown fields, invalid directions, nonfinite numbers, and payloads outside the transport limit. Emit explicit nulls for absent optional fields for deployed clients that expect each field to exist.

- `catalog` carries `sourceId`, `instanceId`, `runId`, `name`, and up to 1,024 channel definitions. Channel definitions consist of `id`, `name`, `group`, `description`, `unit`, `valueType`, `minimum`, `maximum`, `nominalRateHz`, `originSourceId`, `originChannelId`, and `relayHop`. Group, description, unit, minimum, maximum, and rate may be null. A supplied rate is positive, and minimum must be no greater than maximum. `valueType` is `number` or `text`.
- `subscribe` contains `runId` and `channelIds`. `samples` contains `runId` and up to 256 sample objects.
- Each sample contains `channelId`, `sequence`, `quality`, `sampledUtc`, `numberValue`, `textValue`, `originSourceId`, `originRunId`, `originChannelId`, and `relayHop`. A `good` sample carries exactly one finite JSON number or text value matching the channel's type. An `unavailable` or `error` sample carries null values.
- `sampledUtc` is RFC 3339 UTC or null when unavailable. `sentUtc` is RFC 3339 UTC. A client can attach a separate local receive timestamp. Arrival time is not a measurement-clock guarantee.
- Channels are identified by nonblank printable ASCII IDs up to 256 characters. Source and channel names and groups are limited to 256 UTF-16 code units, unit to 32, description and text values to 1,024. Text values may be empty. Control characters are excluded.
- A direct channel has hop zero, with the publisher's source ID and the channel ID as origin. Its samples have the current run as origin run. A hop-one relay preserves the original source, run, channel, sequence, timestamp, quality, and value while publishing in its own catalogue and run. Hop-one data cannot be relayed further. A consumer can ignore samples from its own origin. For each origin tuple, sequences are nonnegative JSON-safe integers up to 9,007,199,254,740,991. Drop duplicate or older observations and report gaps after the first observed sequence.
