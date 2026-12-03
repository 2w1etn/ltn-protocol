mod common;

use ltn_protocol::{discover, subscribe, wire};
use serde_json::json;
use std::{collections::{HashMap, HashSet}, net::{Ipv4Addr, SocketAddrV4}, time::Duration};
use uuid::Uuid;

fn endpoint(value: &str, default: u16) -> Result<(String, u16), Box<dyn std::error::Error>> {
    match value.rsplit_once(':') {
        Some((host, port)) => Ok((host.to_owned(), port.parse()?)),
        None => Ok((value.to_owned(), default)),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = common::options()?;
    let mut endpoints = HashMap::new();
    for source in options.get("--source").into_iter().flatten() {
        endpoints.insert(endpoint(source, wire::TCP_PORT)?, None);
    }
    for target in options.get("--discover").into_iter().flatten() {
        let (host, port) = endpoint(target, wire::DISCOVERY_PORT)?;
        for source in discover(SocketAddrV4::new(host.parse::<Ipv4Addr>()?, port)).await? {
            if let Some(port) = source.tcp_port {
                endpoints.insert((source.address.ip().to_string(), port), Some(source.source));
            }
        }
    }
    if endpoints.is_empty() { return Err("No TCP sources. Use --source or --discover.".into()); }
    let channels: HashSet<String> = options.get("--channel").into_iter().flatten().cloned().collect();
    let mut workers = tokio::task::JoinSet::new();
    for ((host, port), mut expected) in endpoints {
        let channels = channels.clone();
        workers.spawn(async move {
            loop {
                let result = subscribe((host.as_str(), port), &channels, expected, None, |catalog| {
                    expected = catalog["sourceId"].as_str().and_then(|id| Uuid::parse_str(id).ok());
                }, |reading| {
                    let mut value = reading.sample;
                    value["sourceId"] = json!(reading.source.to_string());
                    value["runId"] = json!(reading.run.to_string());
                    value["receivedUtc"] = json!(reading.received_utc);
                    value["missing"] = json!(reading.missing);
                    println!("{value}");
                }).await;
                if let Err(error) = result { eprintln!("{host}:{port}: {error}"); }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    while let Some(result) = workers.join_next().await { result?; }
    Ok(())
}
