use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum NetMessage {
    Join { name: String },
    Shot {
        base_angle: f32,
        angle_offsets: Vec<f32>,
        power: f32,
        damage: f32,
        owner_idx: usize,
        origin_x: f32,
        origin_y: f32,
        facing: f32,
    },
    /// Server assigns a player index for a named client
    Assign { name: String, owner_idx: usize },
    /// Broadcast current room players names in order (host first)
    RoomInfo { players: Vec<String> },
    EndTurn { next_idx: usize },
    StateSync { payload: String },
}

#[derive(Debug)]
pub enum ServerEvent {
    ClientConnected(usize),
    ClientDisconnected(usize),
    ClientMessage { client_id: usize, msg: NetMessage },
}

/// Start a simple TCP server that accepts one client and forwards incoming JSON lines
/// to the returned receiver. Use the returned sender to broadcast messages to the client.
pub fn start_server(addr: &str) -> (Sender<NetMessage>, Receiver<ServerEvent>) {
    // broadcast_tx: send NetMessage to be forwarded to all connected clients
    // event_rx: receive server-side events (client joins, messages from clients)
    let (broadcast_tx, broadcast_rx) = mpsc::channel::<NetMessage>();
    let (event_tx, event_rx) = mpsc::channel::<ServerEvent>();

    let addr = addr.to_string();
    thread::spawn(move || {
        let listener = TcpListener::bind(&addr).expect("Failed to bind server");
        println!("server listening on {}", addr);

        // store per-client outgoing senders in a shared map so broadcaster can forward
        use std::sync::{Arc, Mutex};
        let client_senders: Arc<Mutex<std::collections::HashMap<usize, Sender<NetMessage>>>> =
            Arc::new(Mutex::new(std::collections::HashMap::new()));
        let client_senders_for_bcast = client_senders.clone();

        // Thread to forward broadcast messages to all clients
        let _bcast_thread = thread::spawn(move || {
            while let Ok(msg) = broadcast_rx.recv() {
                let guards = client_senders_for_bcast.lock();
                if let Ok(map) = guards {
                    for (_id, tx) in map.iter() {
                        // ignore send errors (client may have disconnected)
                        let _ = tx.send(msg.clone());
                    }
                }
            }
        });

        // main accept loop
        let mut next_client_id: usize = 1;
        for stream_res in listener.incoming() {
            match stream_res {
                Ok(stream) => {
                    let client_id = next_client_id;
                    next_client_id += 1;

                    // channel for sending messages to this client
                    let (tx_to_client, rx_for_client) = mpsc::channel::<NetMessage>();
                    {
                        let mut map = client_senders.lock().unwrap();
                        map.insert(client_id, tx_to_client.clone());
                    }

                    // notify main thread that client connected
                    let _ = event_tx.send(ServerEvent::ClientConnected(client_id));

                    // spawn handler threads
                    let event_tx_clone = event_tx.clone();
                    // reader thread
                    let mut reader = BufReader::new(stream.try_clone().expect("clone failed"));
                    thread::spawn(move || {
                        let mut line = String::new();
                        loop {
                            line.clear();
                            match reader.read_line(&mut line) {
                                Ok(0) => {
                                    let _ = event_tx_clone.send(ServerEvent::ClientDisconnected(client_id));
                                    break;
                                }
                                Ok(_) => {
                                    if let Ok(msg) = serde_json::from_str::<NetMessage>(line.trim()) {
                                        let _ = event_tx_clone.send(ServerEvent::ClientMessage { client_id, msg });
                                    }
                                }
                                Err(e) => {
                                    eprintln!("read error (client {}): {}", client_id, e);
                                    let _ = event_tx_clone.send(ServerEvent::ClientDisconnected(client_id));
                                    break;
                                }
                            }
                        }
                    });

                    // writer thread: forward messages from rx_for_client (targeted messages)
                    let rx_for_client_clone = rx_for_client;
                    thread::spawn(move || {
                        let mut w = stream;
                        loop {
                            match rx_for_client_clone.recv() {
                                Ok(msg) => {
                                    if let Ok(s) = serde_json::to_string(&msg) {
                                        if let Err(e) = writeln!(w, "{}", s) {
                                            eprintln!("write error (client {}): {}", client_id, e);
                                            break;
                                        }
                                    }
                                }
                                Err(_) => break,
                            }
                        }
                    });
                }
                Err(e) => {
                    eprintln!("accept error: {}", e);
                }
            }
        }
    });

    (broadcast_tx, event_rx)
}

fn handle_stream_server(stream: TcpStream, tx_in: Sender<NetMessage>, rx_out: Receiver<NetMessage>) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone failed"));

    // spawn a thread to read incoming
    let rtx = tx_in.clone();
    thread::spawn(move || {
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => {
                    if let Ok(msg) = serde_json::from_str::<NetMessage>(line.trim()) {
                        let _ = rtx.send(msg);
                    }
                }
                Err(e) => {
                    eprintln!("read error: {}", e);
                    break;
                }
            }
        }
    });

    // write outgoing
    let mut w = stream;
    thread::spawn(move || {
        while let Ok(msg) = rx_out.recv() {
            if let Ok(s) = serde_json::to_string(&msg) {
                if let Err(e) = writeln!(w, "{}", s) {
                    eprintln!("write error: {}", e);
                    break;
                }
            }
        }
    });
}

/// Start a simple TCP client that connects to server and provides sender/receiver.
pub fn start_client(addr: &str) -> (Sender<NetMessage>, Receiver<NetMessage>) {
    let (tx_out, rx_out) = mpsc::channel::<NetMessage>();
    let (tx_in, rx_in) = mpsc::channel::<NetMessage>();

    let addr = addr.to_string();
    let tx_out_clone = tx_out.clone();
    thread::spawn(move || {
        // Try to connect with retries to allow user to start host first.
        loop {
            match TcpStream::connect(&addr) {
                Ok(stream) => {
                    println!("Connected to server {}", addr);
                    // once connected, send a Join message with name (if provided via env)
                    let name = std::env::var("NET_NAME").unwrap_or_else(|_| "Player".to_string());
                    // send Join via tx_out_clone so writer thread will forward it
                    let _ = tx_out_clone.send(NetMessage::Join { name: name.clone() });
                    handle_stream_client(stream, tx_in, rx_out);
                    break;
                }
                Err(e) => {
                    eprintln!("client connect error: {}. retrying in 1s...", e);
                    std::thread::sleep(std::time::Duration::from_secs(1));
                    continue;
                }
            }
        }
    });

    (tx_out, rx_in)
}

fn handle_stream_client(stream: TcpStream, tx_in: Sender<NetMessage>, rx_out: Receiver<NetMessage>) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone failed"));

    // read thread
    let rtx = tx_in.clone();
    thread::spawn(move || {
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => {
                    if let Ok(msg) = serde_json::from_str::<NetMessage>(line.trim()) {
                        let _ = rtx.send(msg);
                    }
                }
                Err(e) => {
                    eprintln!("read error: {}", e);
                    break;
                }
            }
        }
    });

    // write thread
    let mut w = stream;
    thread::spawn(move || {
        while let Ok(msg) = rx_out.recv() {
            if let Ok(s) = serde_json::to_string(&msg) {
                if let Err(e) = writeln!(w, "{}", s) {
                    eprintln!("write error: {}", e);
                    break;
                }
            }
        }
    });
}
