"""Validation and framing for LTN Protocol v1."""

import asyncio
import json
import math
import struct
import unicodedata
from datetime import datetime, timezone
from uuid import UUID

MAX_MESSAGE = 262_144
MAX_DATAGRAM = 1_200
MAX_SEQUENCE = 9_007_199_254_740_991
TCP_PORT = 50_423
DISCOVERY_PORT = 50_421
HEARTBEAT_INTERVAL = 5
SILENCE_TIMEOUT = 15


class ProtocolError(ValueError):
    """A message does not satisfy the protocol."""


def require(condition, message):
    if not condition:
        raise ProtocolError(message)


def object_pairs(pairs):
    fields = dict(pairs)
    require(len(fields) == len(pairs), "duplicate field")
    return fields


def reject_constant(value):
    raise ProtocolError(f"Nonfinite JSON constant: {value}")


def fields(value, mandatory, optional=""):
    required = set(mandatory.split())
    permitted = required | set(optional.split())
    require(isinstance(value, dict) and required <= value.keys() <= permitted,
            "unexpected or missing fields")


def string(value, limit, *, empty=False, ascii_only=False):
    require(isinstance(value, str), "expected a string")
    try:
        size = len(value.encode("utf-16-le")) // 2
    except UnicodeError as exc:
        raise ProtocolError("invalid Unicode string") from exc
    require(size <= limit and (empty or bool(value.strip())), "invalid string length")
    require(not any(unicodedata.category(c) == "Cc" for c in value), "control character")
    if ascii_only:
        require(all(" " <= c <= "~" for c in value), "channel ID must be printable ASCII")


def channel_id(value):
    string(value, 256, ascii_only=True)


def integer(value, low, high):
    require(type(value) is int and low <= value <= high, "invalid integer")


def number(value):
    require(type(value) in (int, float), "expected a number")
    try:
        require(math.isfinite(value), "number must be finite")
    except OverflowError as exc:
        raise ProtocolError("number must be finite") from exc


def uuid(value):
    try:
        identifier = UUID(value)
        require(identifier.int != 0 and str(identifier) == value.lower(), "invalid UUID")
    except (AttributeError, TypeError, ValueError) as exc:
        raise ProtocolError("invalid UUID") from exc


def utc(value):
    try:
        stamp = datetime.fromisoformat(value)
        require(stamp.utcoffset() is not None and stamp.utcoffset().total_seconds() == 0,
                "expected UTC")
    except (TypeError, ValueError) as exc:
        raise ProtocolError("invalid UTC time") from exc


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def optional(value, key, validate, *args, **kwargs):
    if value.get(key) is not None:
        validate(value[key], *args, **kwargs)


def collection(value, size, validate):
    require(isinstance(value, list) and len(value) <= size, "invalid collection")
    for item in value:
        validate(item)


def channel(value):
    fields(value, "id name valueType originSourceId originChannelId relayHop",
           "group description unit minimum maximum nominalRateHz")
    channel_id(value["id"])
    string(value["name"], 256)
    for key, size in (("group", 256), ("description", 1024), ("unit", 32)):
        optional(value, key, string, size)
    for key in ("minimum", "maximum", "nominalRateHz"):
        optional(value, key, number)
    if value.get("minimum") is not None and value.get("maximum") is not None:
        require(value["minimum"] <= value["maximum"], "invalid range")
    if value.get("nominalRateHz") is not None:
        require(value["nominalRateHz"] > 0, "invalid nominal rate")
    require(value["valueType"] in ("number", "text"), "invalid value type")
    uuid(value["originSourceId"])
    channel_id(value["originChannelId"])
    integer(value["relayHop"], 0, 1)


def sample(value):
    fields(value, "channelId sequence quality originSourceId originRunId originChannelId relayHop",
           "sampledUtc numberValue textValue")
    channel_id(value["channelId"])
    integer(value["sequence"], 0, MAX_SEQUENCE)
    require(value["quality"] in ("good", "unavailable", "error"), "invalid quality")
    optional(value, "sampledUtc", utc)
    optional(value, "numberValue", number)
    optional(value, "textValue", string, 1024, empty=True)
    count = sum(value.get(key) is not None for key in ("numberValue", "textValue"))
    require(count == (1 if value["quality"] == "good" else 0), "invalid value for quality")
    uuid(value["originSourceId"])
    uuid(value["originRunId"])
    channel_id(value["originChannelId"])
    integer(value["relayHop"], 0, 1)


def validate(value, discovery=False):
    require(isinstance(value, dict), "expected an object")
    kind = value.get("type")
    if discovery and kind in ("discover", "source"):
        if kind == "discover":
            fields(value, "type requestId")
        else:
            fields(value, "type requestId sourceId instanceId name", "webSocketPort tcpPort")
            for key in ("sourceId", "instanceId"):
                uuid(value[key])
            string(value["name"], 256)
            for key in ("webSocketPort", "tcpPort"):
                optional(value, key, integer, 1, 65535)
            require(value.get("tcpPort") or value.get("webSocketPort"), "no transport")
        uuid(value["requestId"])
    elif not discovery and kind == "catalog":
        fields(value, "type sourceId instanceId runId name channels")
        for key in ("sourceId", "instanceId", "runId"):
            uuid(value[key])
        string(value["name"], 256)
        collection(value["channels"], 1024, channel)
        ids = {item["id"] for item in value["channels"]}
        require(len(ids) == len(value["channels"]), "duplicate channel")
        for item in value["channels"]:
            if item["relayHop"] == 0:
                require(item["originSourceId"] == value["sourceId"] and
                        item["originChannelId"] == item["id"], "invalid direct origin")
            else:
                require(item["originSourceId"] != value["sourceId"], "invalid relay origin")
    elif not discovery and kind == "subscribe":
        fields(value, "type runId channelIds")
        uuid(value["runId"])
        collection(value["channelIds"], 1024, channel_id)
        require(len(set(value["channelIds"])) == len(value["channelIds"]), "duplicate selection")
    elif not discovery and kind == "samples":
        fields(value, "type runId samples")
        uuid(value["runId"])
        collection(value["samples"], 256, sample)
    elif not discovery and kind == "heartbeat":
        fields(value, "type sentUtc")
        utc(value["sentUtc"])
    else:
        raise ProtocolError("unknown message")
    return value


def check_depth(value, depth=1):
    if isinstance(value, (dict, list)):
        require(depth <= 32, "nesting exceeds the limit")
        for entry in value.values() if isinstance(value, dict) else value:
            check_depth(entry, depth + 1)


def loads(data, discovery=False):
    limit = MAX_DATAGRAM if discovery else MAX_MESSAGE
    require(0 < len(data) <= limit, "invalid message length")
    try:
        value = json.loads(data.decode("utf-8"), object_pairs_hook=object_pairs,
                           parse_constant=reject_constant)
        check_depth(value)
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise ProtocolError("invalid JSON") from exc
    return validate(value, discovery)


def dumps(value, discovery=False):
    validate(value, discovery)
    payload = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    require(len(payload) <= (MAX_DATAGRAM if discovery else MAX_MESSAGE), "message too large")
    return payload


def frame(value):
    data = dumps(value)
    return struct.pack(">I", len(data)) + data


async def read(reader):
    async with asyncio.timeout(SILENCE_TIMEOUT):
        prefix = await reader.readexactly(4)
        length, = struct.unpack(">I", prefix)
        require(0 < length <= MAX_MESSAGE, "invalid frame length")
        return loads(await reader.readexactly(length))


def direct_channel(source_id, id, name, *, kind="number", unit=None, rate=None):
    return dict(id=id, name=name, valueType=kind, originSourceId=source_id, originChannelId=id,
                relayHop=0, group=None, description=None, unit=unit, minimum=None, maximum=None,
                nominalRateHz=rate)
