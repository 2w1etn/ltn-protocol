use crate::wire::{self, require, uuid};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream, UdpSocket, ToSocketAddrs},
    sync::{mpsc, watch},
    task::JoinHandle,
    time,
};
use uuid::Uuid;

struct Peer {
    outbound: mpsc::Sender<Arc<[u8]>>,
    stop: watch::Sender<bool>,
    selected: HashSet<String>,
}

struct State {
    run: Uuid,
    catalog: Arc<[u8]>,
    channels: HashMap<String, Value>,
    sequences: HashMap<String, u64>,
    peers: HashMap<Uuid, Peer>,
}

#[derive(Clone)]
pub struct Publisher {
    source: Uuid,
    instance: Uuid,
    name: Arc<str>,
    state: Arc<Mutex<State>>,
    queue: usize,
    maximum_clients: usize,
}

pub struct Server {
    pub port: u16,
    tasks: Vec<JoinHandle<()>>,
    publisher: Publisher,
}

impl Drop for Server {
    fn drop(&mut self) {
        for task in &self.tasks { task.abort(); }
        for peer in self.publisher.state.lock().unwrap().peers.values() { let _ = peer.stop.send(true); }
    }
}

impl Publisher {
    pub fn new(source: Uuid, name: &str, channels: Vec<Value>, maximum_clients: usize, queue: usize) -> io::Result<Self> {
        require(maximum_clients > 0 && queue > 0, "limits must be positive")?;
        let publisher = Self {
            source, instance: Uuid::new_v4(), name: name.into(), queue, maximum_clients,
            state: Arc::new(Mutex::new(State {
                run: Uuid::nil(), catalog: Arc::from([]), channels: HashMap::new(), sequences: HashMap::new(), peers: HashMap::new(),
            })),
        };
        publisher.replace_catalog(channels)?;
        Ok(publisher)
    }

    pub async fn start(&self, address: Ipv4Addr, port: u16, discovery_port: Option<u16>) -> io::Result<Server> {
        require(!address.is_unspecified(), "select a concrete IPv4 interface")?;
        let listener = TcpListener::bind((address, port)).await?;
        let port = listener.local_addr()?.port();
        let udp = if let Some(port) = discovery_port {
            let receive_address = if address.is_loopback() { address } else { Ipv4Addr::UNSPECIFIED };
            let receive = UdpSocket::bind((receive_address, port)).await?;
            let reply = if address.is_loopback() { None } else { Some(UdpSocket::bind((address, 0)).await?) };
            Some((receive, reply))
        } else { None };
        let publisher = self.clone();
        let mut tasks = vec![tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let publisher = publisher.clone();
                tokio::spawn(async move { let _ = publisher.attach(socket).await; });
            }
        })];
        if let Some((socket, reply)) = udp {
            let publisher = self.clone();
            tasks.push(tokio::spawn(async move { publisher.respond(socket, reply, port).await; }));
        }
        Ok(Server { port, tasks, publisher: self.clone() })
    }

    pub fn replace_catalog(&self, channels: Vec<Value>) -> io::Result<()> {
        let run = Uuid::new_v4();
        let catalog = json!({"type":"catalog", "sourceId":self.source.to_string(), "instanceId":self.instance.to_string(),
            "runId":run.to_string(), "name":self.name.as_ref(), "channels":channels});
        let payload = wire::encode(&catalog, false)?;
        let mut state = self.state.lock().unwrap();
        state.run = run;
        state.catalog = payload.into();
        state.channels = channels.into_iter().map(|item| (item["id"].as_str().unwrap().to_owned(), item)).collect();
        state.sequences.clear();
        let catalog = state.catalog.clone();
        for peer in state.peers.values_mut() {
            peer.selected.clear();
            enqueue(peer, &catalog);
        }
        Ok(())
    }

    pub fn publish(&self, channel: &str, value: Value, quality: &str, utc: Option<&str>) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let definition = state.channels.get(channel).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "unknown channel"))?;
        require(definition["relayHop"] == 0, "publish accepts direct readings only")?;
        let numeric = definition["valueType"] == "number";
        require(if quality == "good" { if numeric { value.is_number() } else { value.is_string() } } else { value.is_null() },
            "sample type differs from catalog or quality")?;
        let run = state.run.to_string();
        let next = state.sequences.entry(channel.to_owned()).or_insert(0);
        let (number, text) = if numeric { (value, Value::Null) } else { (Value::Null, value) };
        let message = json!({"type":"samples","runId":run,"samples":[{
            "channelId":channel,"sequence":*next,"quality":quality,"sampledUtc":utc,"numberValue":number,"textValue":text,
            "originSourceId":self.source.to_string(),"originRunId":run,"originChannelId":channel,"relayHop":0
        }]});
        let payload: Arc<[u8]> = wire::encode(&message, false)?.into();
        *next += 1;
        for peer in state.peers.values().filter(|peer| peer.selected.contains(channel)) { enqueue(peer, &payload); }
        Ok(())
    }

    async fn attach(&self, socket: TcpStream) -> io::Result<()> {
        socket.set_nodelay(true)?;
        let (outbound, mut receive) = mpsc::channel(self.queue);
        let (stop, mut stopped) = watch::channel(false);
        let id = Uuid::new_v4();
        {
            let mut state = self.state.lock().unwrap();
            require(state.peers.len() < self.maximum_clients, "publisher busy")?;
            let peer = Peer { outbound, stop, selected: HashSet::new() };
            enqueue(&peer, &state.catalog);
            state.peers.insert(id, peer);
        }
        let (mut reader, mut writer) = socket.into_split();
        let read = async {
            loop {
                let message = wire::read(&mut reader).await?;
                if message["type"] == "heartbeat" { continue; }
                require(message["type"] == "subscribe", "unexpected client message")?;
                let mut state = self.state.lock().unwrap();
                require(uuid(&message["runId"])? == state.run, "obsolete subscription")?;
                let selected: HashSet<String> = message["channelIds"].as_array().unwrap().iter()
                    .map(|value| value.as_str().unwrap().to_owned()).collect();
                require(selected.iter().all(|key| state.channels.contains_key(key)), "unknown channel")?;
                state.peers.get_mut(&id).unwrap().selected = selected;
            }
        };
        let write = async {
            let mut heartbeats = time::interval_at(time::Instant::now() + wire::HEARTBEAT, wire::HEARTBEAT);
            loop {
                tokio::select! {
                    Some(message) = receive.recv() => wire::write(&mut writer, &message).await?,
                    _ = heartbeats.tick() => {
                        let message = wire::encode(&json!({"type":"heartbeat","sentUtc":wire::now()}), false)?;
                        wire::write(&mut writer, &message).await?;
                    }
                }
            }
        };
        let result = tokio::select! { result = read => result, result = write => result, _ = stopped.changed() => Ok(()) };
        self.state.lock().unwrap().peers.remove(&id);
        result
    }

    async fn respond(&self, socket: UdpSocket, reply: Option<UdpSocket>, port: u16) {
        let mut buffer = [0u8; wire::MAX_DATAGRAM + 1];
        while let Ok((size, address)) = socket.recv_from(&mut buffer).await {
            let Ok(message) = wire::decode(&buffer[..size], true) else { continue };
            if message["type"] != "discover" { continue; }
            let response = json!({"type":"source", "requestId":message["requestId"], "sourceId":self.source.to_string(),
                "instanceId":self.instance.to_string(), "name":self.name.as_ref(), "tcpPort":port, "webSocketPort":null});
            if let Ok(data) = wire::encode(&response, true) {
                let _ = reply.as_ref().unwrap_or(&socket).send_to(&data, address).await;
            }
        }
    }
}

fn enqueue(peer: &Peer, payload: &Arc<[u8]>) {
    if peer.outbound.try_send(payload.clone()).is_err() { let _ = peer.stop.send(true); }
}

#[derive(Debug)]
pub struct Advertisement {
    pub source: Uuid,
    pub instance: Uuid,
    pub name: String,
    pub address: SocketAddr,
    pub tcp_port: Option<u16>,
    pub websocket_port: Option<u16>,
}

pub async fn discover(target: SocketAddrV4) -> io::Result<Vec<Advertisement>> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
    socket.set_broadcast(true)?;
    let request_id = Uuid::new_v4().to_string();
    let request = wire::encode(&json!({"type":"discover","requestId":request_id}), true)?;
    socket.send_to(&request, target).await?;
    let mut buffer = [0u8; wire::MAX_DATAGRAM + 1];
    let mut results = HashMap::new();
    let deadline = time::Instant::now() + Duration::from_secs(1);
    while let Ok(packet) = time::timeout_at(deadline, socket.recv_from(&mut buffer)).await {
        let (size, address) = packet?;
        let Ok(response) = wire::decode(&buffer[..size], true) else { continue };
        if response["type"] != "source" || response["requestId"] != request_id { continue; }
        let source = uuid(&response["sourceId"])?;
        results.entry(source).or_insert(Advertisement {
            source, instance: uuid(&response["instanceId"])?, name: response["name"].as_str().unwrap().to_owned(), address,
            tcp_port: response["tcpPort"].as_u64().map(|port| port as u16),
            websocket_port: response["webSocketPort"].as_u64().map(|port| port as u16),
        });
    }
    Ok(results.into_values().collect())
}

#[derive(Debug)]
pub struct Reading {
    pub source: Uuid,
    pub run: Uuid,
    pub sample: Value,
    pub received_utc: String,
    pub missing: u64,
}

pub async fn subscribe(
    endpoint: impl ToSocketAddrs,
    wanted: &HashSet<String>,
    expected_source: Option<Uuid>,
    local_source: Option<Uuid>,
    mut catalog: impl FnMut(&Value),
    mut sample: impl FnMut(Reading),
) -> io::Result<()> {
    let stream = time::timeout(Duration::from_secs(5), TcpStream::connect(endpoint)).await??;
    stream.set_nodelay(true)?;
    let (mut reader, mut writer) = stream.into_split();
    let mut outbound = time::interval_at(time::Instant::now() + wire::HEARTBEAT, wire::HEARTBEAT);
    let (send, mut receive) = mpsc::channel(32);
    let read = async {
        let mut identity: Option<(Uuid, Uuid, Uuid)> = None;
        let mut channels = HashMap::new();
        let mut sequences = HashMap::new();
        loop {
            let message = wire::read(&mut reader).await?;
            let kind = message["type"].as_str().unwrap();
            require(identity.is_some() || kind == "catalog", "catalog must be first")?;
            match kind {
                "catalog" => {
                    let source = uuid(&message["sourceId"])?;
                    let instance = uuid(&message["instanceId"])?;
                    let run = uuid(&message["runId"])?;
                    require(Some(source) != local_source && expected_source.is_none_or(|id| id == source)
                        && identity.is_none_or(|(s, i, r)| s == source && i == instance && r != run), "unexpected catalog identity")?;
                    identity = Some((source, instance, run));
                    channels.clear();
                    sequences.clear();
                    for entry in message["channels"].as_array().unwrap() {
                        let id = entry["id"].as_str().unwrap();
                        if wanted.is_empty() || wanted.contains(id) { channels.insert(id.to_owned(), entry.clone()); }
                    }
                    let request = wire::encode(&json!({"type":"subscribe","runId":run.to_string(),
                        "channelIds":channels.keys().collect::<Vec<_>>()}), false)?;
                    send.send(request).await.map_err(io::Error::other)?;
                    catalog(&message);
                }
                "samples" => {
                    let (source, _, run) = identity.unwrap();
                    require(uuid(&message["runId"])? == run, "obsolete sample run")?;
                    let receive_time = wire::now();
                    for entry in message["samples"].as_array().unwrap() {
                        let id = entry["channelId"].as_str().unwrap();
                        let channel = channels.get(id).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "unselected channel"))?;
                        let origin = uuid(&entry["originSourceId"])?;
                        let origin_run = uuid(&entry["originRunId"])?;
                        let origin_channel = entry["originChannelId"].as_str().unwrap();
                        require(origin == uuid(&channel["originSourceId"])? && entry["originChannelId"] == channel["originChannelId"]
                            && entry["relayHop"] == channel["relayHop"] && (entry["relayHop"] != 0 || origin_run == run), "unexpected origin")?;
                        if entry["quality"] == "good" {
                            require(entry["numberValue"].is_number() == (channel["valueType"] == "number"), "unexpected sample type")?;
                        }
                        if Some(origin) == local_source { continue; }
                        let key = (origin, origin_run, origin_channel.to_owned());
                        let sequence = entry["sequence"].as_u64().unwrap();
                        let previous = sequences.get(&key).copied();
                        if previous.is_some_and(|value| sequence <= value) { continue; }
                        sequences.insert(key, sequence);
                        sample(Reading { source, run, sample: entry.clone(), received_utc: receive_time.clone(),
                            missing: previous.map_or(0, |value| sequence - value - 1) });
                    }
                }
                "heartbeat" => {}
                _ => require(false, "unexpected server message")?,
            }
        }
    };
    let write = async {
        loop {
            tokio::select! {
                Some(bytes) = receive.recv() => wire::write(&mut writer, &bytes).await?,
                _ = outbound.tick() => {
                    let bytes = wire::encode(&json!({"type":"heartbeat","sentUtc":wire::now()}), false)?;
                    wire::write(&mut writer, &bytes).await?;
                }
            }
        }
    };
    tokio::select! { result = read => result, result = write => result }
}
