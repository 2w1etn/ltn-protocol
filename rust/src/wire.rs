use chrono::{DateTime, SecondsFormat, Utc};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Value, json};
use std::{collections::HashSet, fmt, io, time::Duration};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use uuid::Uuid;

pub const TCP_PORT: u16 = 50423;
pub const DISCOVERY_PORT: u16 = 50421;
pub const MAX_BYTES: usize = 262144;
pub const MAX_DATAGRAM: usize = 1200;
pub const MAX_SEQUENCE: u64 = 9007199254740991;
pub const HEARTBEAT: Duration = Duration::from_secs(5);
pub const SILENCE: Duration = Duration::from_secs(15);

pub fn now() -> String { Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true) }

pub fn channel(source: Uuid, id: &str, name: &str, kind: &str, unit: Option<&str>, rate: Option<f64>) -> Value {
    json!({"id": id, "name": name, "valueType": kind, "unit": unit,
           "group": null, "description": null, "minimum": null, "maximum": null, "nominalRateHz": rate,
           "originSourceId": source.to_string(), "originChannelId": id, "relayHop": 0})
}

pub fn decode(bytes: &[u8], discovery: bool) -> io::Result<Value> {
    let maximum = if discovery { MAX_DATAGRAM } else { MAX_BYTES };
    require(!bytes.is_empty() && bytes.len() <= maximum, "invalid message length")?;
    let mut parser = serde_json::Deserializer::from_slice(bytes);
    let value = Strict::deserialize(&mut parser)?.0;
    parser.end()?;
    validate(&value, discovery)?;
    Ok(value)
}

pub fn encode(value: &Value, discovery: bool) -> io::Result<Vec<u8>> {
    validate(value, discovery)?;
    let bytes = serde_json::to_vec(value)?;
    require(bytes.len() <= if discovery { MAX_DATAGRAM } else { MAX_BYTES }, "message too large")?;
    Ok(bytes)
}

pub async fn read(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Value> {
    tokio::time::timeout(SILENCE, async {
        let len = reader.read_u32().await? as usize;
        require(len > 0 && len <= MAX_BYTES, "invalid frame length")?;
        let mut bytes = vec![0; len];
        reader.read_exact(&mut bytes).await?;
        decode(&bytes, false)
    }).await.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "silent LTN peer"))?
}

pub async fn write(writer: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    tokio::time::timeout(SILENCE, async {
        writer.write_u32(bytes.len() as u32).await?;
        writer.write_all(bytes).await?;
        writer.flush().await
    }).await.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "slow LTN peer"))?
}

pub(crate) fn require(ok: bool, message: &str) -> io::Result<()> {
    if ok { Ok(()) } else { Err(io::Error::new(io::ErrorKind::InvalidData, message)) }
}

fn fields(value: &Value, required: &str, optional: &str) -> io::Result<()> {
    let object = value.as_object().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "expected object"))?;
    require(required.split_whitespace().all(|key| object.contains_key(key))
        && object.keys().all(|name| required.split_whitespace().chain(optional.split_whitespace()).any(|key| name == key)),
        "missing or unknown field")
}

fn text(value: &Value, max: usize, empty: bool) -> io::Result<&str> {
    let value = value.as_str().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "expected string"))?;
    require(value.encode_utf16().count() <= max && (empty || !value.trim().is_empty())
        && !value.chars().any(char::is_control), "invalid text")?;
    Ok(value)
}

fn channel_id(value: &Value) -> io::Result<&str> {
    let value = text(value, 256, false)?;
    require(value.bytes().all(|byte| (32..=126).contains(&byte)), "invalid channel ID")?;
    Ok(value)
}

pub(crate) fn uuid(value: &Value) -> io::Result<Uuid> {
    let input = text(value, 36, false)?;
    let uuid = Uuid::parse_str(input).map_err(io::Error::other)?;
    require(!uuid.is_nil() && uuid.hyphenated().to_string().eq_ignore_ascii_case(input), "invalid UUID")?;
    Ok(uuid)
}

fn uint(value: &Value, min: u64, max: u64) -> io::Result<u64> {
    value.as_u64().filter(|number| (min..=max).contains(number))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid integer"))
}

fn number(value: &Value) -> io::Result<Option<f64>> {
    if value.is_null() { return Ok(None); }
    value.as_f64().filter(|number| number.is_finite()).map(Some)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "expected finite number"))
}

fn utc(value: &Value) -> io::Result<()> {
    let stamp = text(value, 40, false)?;
    let stamp = DateTime::parse_from_rfc3339(stamp).map_err(io::Error::other)?;
    require(stamp.offset().local_minus_utc() == 0, "expected UTC")
}

fn list(value: &Value, maximum: usize) -> io::Result<&[Value]> {
    let entries = value.as_array().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "expected array"))?;
    require(entries.len() <= maximum, "too many entries")?;
    Ok(entries)
}

pub fn validate(value: &Value, discovery: bool) -> io::Result<()> {
    let kind = text(&value["type"], 32, false)?;
    if discovery {
        match kind {
            "discover" => fields(value, "type requestId", "")?,
            "source" => {
                fields(value, "type requestId sourceId instanceId name", "tcpPort webSocketPort")?;
                uuid(&value["sourceId"])?;
                uuid(&value["instanceId"])?;
                text(&value["name"], 256, false)?;
                let ports = [&value["tcpPort"], &value["webSocketPort"]];
                require(ports.iter().any(|port| !port.is_null()), "missing transport")?;
                for port in ports { if !port.is_null() { uint(port, 1, 65535)?; } }
            }
            _ => return require(false, "unknown discovery message"),
        }
        uuid(&value["requestId"])?;
        return Ok(());
    }

    match kind {
        "catalog" => {
            fields(value, "type sourceId instanceId runId name channels", "")?;
            let source = uuid(&value["sourceId"])?;
            uuid(&value["instanceId"])?;
            uuid(&value["runId"])?;
            text(&value["name"], 256, false)?;
            let mut ids = HashSet::new();
            for item in list(&value["channels"], 1024)? {
                fields(item, "id name valueType originSourceId originChannelId relayHop",
                    "group description unit minimum maximum nominalRateHz")?;
                let id = channel_id(&item["id"])?;
                require(ids.insert(id), "duplicate channel")?;
                text(&item["name"], 256, false)?;
                for (key, size) in [("unit", 32), ("group", 256), ("description", 1024)] {
                    if !item[key].is_null() { text(&item[key], size, false)?; }
                }
                require(matches!(item["valueType"].as_str(), Some("number" | "text")), "invalid value type")?;
                let minimum = number(&item["minimum"])?;
                let maximum = number(&item["maximum"])?;
                let rate = number(&item["nominalRateHz"])?;
                require(!minimum.zip(maximum).is_some_and(|(low, high)| low > high) && !rate.is_some_and(|rate| rate <= 0.0),
                    "invalid range or rate")?;
                let origin = uuid(&item["originSourceId"])?;
                let origin_channel = channel_id(&item["originChannelId"])?;
                let hop = uint(&item["relayHop"], 0, 1)?;
                require(if hop == 0 { origin == source && origin_channel == id } else { origin != source }, "invalid origin")?;
            }
        }
        "subscribe" => {
            fields(value, "type runId channelIds", "")?;
            uuid(&value["runId"])?;
            let mut ids = HashSet::new();
            for id in list(&value["channelIds"], 1024)? {
                require(ids.insert(channel_id(id)?), "duplicate selection")?;
            }
        }
        "samples" => {
            fields(value, "type runId samples", "")?;
            uuid(&value["runId"])?;
            for item in list(&value["samples"], 256)? {
                fields(item, "channelId sequence quality originSourceId originRunId originChannelId relayHop",
                    "sampledUtc numberValue textValue")?;
                channel_id(&item["channelId"])?;
                uint(&item["sequence"], 0, MAX_SEQUENCE)?;
                let quality = text(&item["quality"], 12, false)?;
                require(matches!(quality, "good" | "unavailable" | "error"), "invalid quality")?;
                if !item["sampledUtc"].is_null() { utc(&item["sampledUtc"])?; }
                let numeric = number(&item["numberValue"])?;
                let textual = !item["textValue"].is_null();
                if textual { text(&item["textValue"], 1024, true)?; }
                let count = usize::from(numeric.is_some()) + usize::from(textual);
                require(count == usize::from(quality == "good"), "invalid sample value")?;
                uuid(&item["originSourceId"])?;
                uuid(&item["originRunId"])?;
                channel_id(&item["originChannelId"])?;
                uint(&item["relayHop"], 0, 1)?;
            }
        }
        "heartbeat" => {
            fields(value, "type sentUtc", "")?;
            utc(&value["sentUtc"])?;
        }
        _ => return require(false, "unknown stream message"),
    }
    Ok(())
}

/// Decode through a visitor to preserve and reject duplicate object keys.
struct Strict(Value);

impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StrictVisitor;
        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = Value;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result { formatter.write_str("strict JSON") }
            fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> { Ok(value.into()) }
            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> { Ok(value.into()) }
            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> { Ok(value.into()) }
            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
                serde_json::Number::from_f64(value).map(Value::Number).ok_or_else(|| E::custom("nonfinite number"))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> { Ok(value.into()) }
            fn visit_unit<E: de::Error>(self) -> Result<Value, E> { Ok(Value::Null) }

            fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Value, A::Error> {
                let mut result = serde_json::Map::new();
                while let Some((key, Strict(value))) = entries.next_entry::<String, Strict>()? {
                    if result.insert(key, value).is_some() { return Err(de::Error::custom("duplicate field")); }
                }
                Ok(Value::Object(result))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut entries: A) -> Result<Value, A::Error> {
                let mut result = Vec::new();
                while let Some(Strict(value)) = entries.next_element::<Strict>()? { result.push(value); }
                Ok(Value::Array(result))
            }
        }
        deserializer.deserialize_any(StrictVisitor).map(Strict)
    }
}
