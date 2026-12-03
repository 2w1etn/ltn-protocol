mod common;

use ltn_protocol::{Publisher, wire};
use serde_json::json;
use std::{fs, io::{self, Write}, net::Ipv4Addr, time::Duration};
use uuid::Uuid;

fn identity(path: &str) -> io::Result<Uuid> {
    match fs::OpenOptions::new().create_new(true).write(true).open(path) {
        Ok(mut file) => {
            let id = Uuid::new_v4();
            write!(file, "{id}")?;
            Ok(id)
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists =>
            Uuid::parse_str(fs::read_to_string(path)?.trim()).map_err(io::Error::other),
        Err(error) => Err(error),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = common::options()?;
    let id = identity(common::option(&options, "--identity", "rust.identity"))?;
    let address: Ipv4Addr = common::option(&options, "--bind", "127.0.0.1").parse()?;
    let port = common::option(&options, "--port", "50423").parse()?;
    let discovery = common::option(&options, "--discovery-port", "50421").parse()?;
    let base: f64 = common::option(&options, "--base", "1800").parse()?;
    let publisher = Publisher::new(id, common::option(&options, "--name", "Rust demo"), vec![
        wire::channel(id, "rpm", "Engine speed", "number", Some("rpm"), Some(10.0)),
        wire::channel(id, "mode", "Source mode", "text", None, Some(10.0)),
    ], 16, 128)?;
    let server = publisher.start(address, port, (discovery != 0).then_some(discovery)).await?;
    println!("listening {}:{} {}", address, server.port, id);
    loop {
        let when = wire::now();
        publisher.publish("rpm", json!(base), "good", Some(&when))?;
        publisher.publish("mode", json!("simulation"), "good", Some(&when))?;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
