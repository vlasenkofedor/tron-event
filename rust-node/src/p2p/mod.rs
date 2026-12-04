pub mod handlers;
pub mod status_worker;
pub mod tx_processor;
pub mod utils;

use crate::config::Config;
use crate::error::Result;
use crate::net::{P2pMessage, TronCodec};
use crate::protocol;
use crate::state::NodeState;
use handlers::PeerState;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::{
    tcp::{OwnedReadHalf, OwnedWriteHalf},
    TcpListener, TcpStream,
};
use tokio::sync::Mutex;
use tracing::{info, warn};
use utils::ip_to_bytes;

pub async fn accept_connections(cfg: &Config, state: Arc<NodeState>) {
    let bind_addr = "0.0.0.0:18888".to_string();
    let listener = match TcpListener::bind(&bind_addr).await {
        Ok(l) => {
            info!("P2P listener started on {}", bind_addr);
            l
        }
        Err(e) => {
            tracing::error!("Failed to bind P2P listener on {}: {}", bind_addr, e);
            return;
        }
    };
    loop {
        match listener.accept().await {
            Ok((stream, peer_addr)) => {
                let addr_str = peer_addr.to_string();
                if state.active_peers.contains_key(&addr_str) {
                    continue;
                }
                state.active_peers.insert(addr_str.clone(), ());
                let cfg_arc = Arc::new(cfg.clone());
                let state_clone = state.clone();
                tokio::spawn(async move {
                    info!("[{}] Inbound connection accepted", addr_str);
                    let mut tx_rx = state_clone.tx_broadcast.subscribe();
                    match run_inbound_connection(
                        addr_str.clone(),
                        stream,
                        cfg_arc,
                        state_clone.clone(),
                        &mut tx_rx,
                    )
                    .await
                    {
                        Ok(_) => {}
                        Err(e) => tracing::error!("[{}] Inbound connection error: {}", addr_str, e),
                    }
                    state_clone.active_peers.remove(&addr_str);
                });
            }
            Err(e) => tracing::error!("Accept error: {}", e),
        }
    }
}

async fn run_inbound_connection(
    peer_addr: String,
    stream: TcpStream,
    cfg: Arc<Config>,
    state: Arc<NodeState>,
    tx_rx: &mut tokio::sync::broadcast::Receiver<protocol::protocol::Transaction>,
) -> Result<()> {
    let (reader, writer) = stream.into_split();
    let writer_shared = Arc::new(Mutex::new(writer));
    let mut peer_state = PeerState {
        compression_enabled: false,
        sync_sent: false,
        tron_hello_recvd: false,
        req_blocks: lru::LruCache::new(std::num::NonZeroUsize::new(20000).unwrap()),
        pending_inventory: std::collections::VecDeque::new(),
        pending_blocks: 0,
        last_block_recv_time: 0,
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let mut reader = reader;

    tokio::time::timeout(tokio::time::Duration::from_secs(20), async {
        while !peer_state.tron_hello_recvd {
            let res =
                TronCodec::read_message(&mut reader, peer_state.compression_enabled, &peer_addr)
                    .await?;
            match res {
                P2pMessage::Libp2pHello(h) => {
                    info!(
                        "[{}] Inbound: Received LibP2P Hello (v={}, net={})",
                        peer_addr, h.version, h.network_id
                    );
                    let libp2p_hello = protocol::p2p::HelloMessage {
                        from: Some(protocol::protocol::Endpoint {
                            address: ip_to_bytes(&cfg.external_ip),
                            port: 18888,
                            node_id: cfg.node_id.clone(),
                            address_ipv6: vec![],
                        }),
                        network_id: 11111,
                        code: 0,
                        timestamp: now,
                        version: 1,
                    };
                    TronCodec::write_message(
                        &mut *writer_shared.lock().await,
                        &P2pMessage::Libp2pHello(libp2p_hello),
                        false,
                        &peer_addr,
                    )
                    .await?;

                    let (cur_num, cur_hash_hex) = state.last_block();
                    let cur_hash = hex::decode(&cur_hash_hex).unwrap_or_default();
                    let tron_hello = protocol::protocol::HelloMessage {
                        from: Some(protocol::protocol::Endpoint {
                            address: ip_to_bytes(&cfg.external_ip),
                            port: 18888,
                            node_id: hex::decode(&cfg.node_id).unwrap_or_default(),
                            ..Default::default()
                        }),
                        version: cfg.p2p_version,
                        timestamp: now,
                        genesis_block_id: Some(protocol::protocol::hello_message::BlockId {
                            hash: hex::decode(crate::state::GENESIS_HASH).unwrap(),
                            number: 0,
                        }),
                        solid_block_id: Some(protocol::protocol::hello_message::BlockId {
                            hash: cur_hash.clone(),
                            number: cur_num as i64,
                        }),
                        head_block_id: Some(protocol::protocol::hello_message::BlockId {
                            hash: cur_hash,
                            number: cur_num as i64,
                        }),
                        address: vec![],
                        code_version: b"4.8.1".to_vec(),
                        node_type: 1,
                        ..Default::default()
                    };
                    TronCodec::write_message(
                        &mut *writer_shared.lock().await,
                        &P2pMessage::TronHello(tron_hello),
                        false,
                        &peer_addr,
                    )
                    .await?;
                }
                P2pMessage::Libp2pDisconnect(_) | P2pMessage::TronDisconnect(_) => {
                    return Err(crate::error::NodeError::Network(
                        "Peer disconnected during handshake".to_string(),
                    ))
                }
                other => {
                    handlers::handle_message(
                        other,
                        &peer_addr,
                        &writer_shared,
                        &state,
                        &mut peer_state,
                    )
                    .await?;
                }
            }
        }
        Ok::<(), crate::error::NodeError>(())
    })
    .await
    .map_err(|_| crate::error::NodeError::Network("Inbound handshake timed out".to_string()))??;

    run_p2p_loop(
        peer_addr,
        reader,
        writer_shared,
        state,
        &mut peer_state,
        tx_rx,
    )
    .await
}

pub async fn connect_to_node(cfg: &Config, addr: &str, state: Arc<NodeState>) -> Result<()> {
    if state.active_peers.contains_key(addr) {
        return Ok(());
    }
    state.active_peers.insert(addr.to_string(), ());
    let cfg_arc = Arc::new(cfg.clone());
    let state_clone = state.clone();
    let addr_str = addr.to_string();
    let res = tokio::spawn(async move {
        let stream = match TcpStream::connect(&addr_str).await {
            Ok(s) => s,
            Err(e) => {
                return Err(crate::error::NodeError::Network(format!(
                    "Connection failed to {}: {}",
                    addr_str, e
                )));
            }
        };
        info!("[{}] Connected, starting handshake", addr_str);
        let mut tx_rx = state_clone.tx_broadcast.subscribe();
        run_connection(
            addr_str.clone(),
            stream,
            cfg_arc,
            state_clone.clone(),
            &mut tx_rx,
        )
        .await
    })
    .await;
    state.active_peers.remove(addr);
    match res {
        Ok(r) => r,
        Err(e) => Err(crate::error::NodeError::Network(format!(
            "Task panic: {}",
            e
        ))),
    }
}

async fn run_connection(
    peer_addr: String,
    stream: TcpStream,
    cfg: Arc<Config>,
    state: Arc<NodeState>,
    tx_rx: &mut tokio::sync::broadcast::Receiver<protocol::protocol::Transaction>,
) -> Result<()> {
    let (reader, writer) = stream.into_split();
    let writer_shared = Arc::new(Mutex::new(writer));
    let mut peer_state = PeerState {
        compression_enabled: false,
        sync_sent: false,
        tron_hello_recvd: false,
        req_blocks: lru::LruCache::new(std::num::NonZeroUsize::new(20000).unwrap()),
        pending_inventory: std::collections::VecDeque::new(),
        pending_blocks: 0,
        last_block_recv_time: 0,
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let libp2p_hello = protocol::p2p::HelloMessage {
        from: Some(protocol::protocol::Endpoint {
            address: ip_to_bytes(&cfg.external_ip),
            port: 18888,
            node_id: cfg.node_id.clone(),
            address_ipv6: vec![],
        }),
        network_id: 11111,
        code: 0,
        timestamp: now,
        version: 1,
    };
    TronCodec::write_message(
        &mut *writer_shared.lock().await,
        &P2pMessage::Libp2pHello(libp2p_hello),
        false,
        &peer_addr,
    )
    .await?;
    let mut reader = reader;
    tokio::time::timeout(tokio::time::Duration::from_secs(20), async {
        while !peer_state.tron_hello_recvd {
            let res =
                TronCodec::read_message(&mut reader, peer_state.compression_enabled, &peer_addr)
                    .await?;
            match res {
                P2pMessage::Libp2pHello(h) => {
                    info!(
                        "[{}] Handshake: Received LibP2P Hello (v={}, net={})",
                        peer_addr, h.version, h.network_id
                    );
                    let (cur_num, cur_hash_hex) = state.last_block();
                    let cur_hash = hex::decode(&cur_hash_hex).unwrap_or_default();
                    let tron_hello = protocol::protocol::HelloMessage {
                        from: Some(protocol::protocol::Endpoint {
                            address: ip_to_bytes(&cfg.external_ip),
                            port: 18888,
                            node_id: hex::decode(&cfg.node_id).unwrap_or_default(),
                            ..Default::default()
                        }),
                        version: cfg.p2p_version,
                        timestamp: now,
                        genesis_block_id: Some(protocol::protocol::hello_message::BlockId {
                            hash: hex::decode(crate::state::GENESIS_HASH).unwrap(),
                            number: 0,
                        }),
                        solid_block_id: Some(protocol::protocol::hello_message::BlockId {
                            hash: cur_hash.clone(),
                            number: cur_num as i64,
                        }),
                        head_block_id: Some(protocol::protocol::hello_message::BlockId {
                            hash: cur_hash,
                            number: cur_num as i64,
                        }),
                        address: vec![],
                        code_version: b"4.8.1".to_vec(),
                        node_type: 1,
                        ..Default::default()
                    };
                    TronCodec::write_message(
                        &mut *writer_shared.lock().await,
                        &P2pMessage::TronHello(tron_hello),
                        false,
                        &peer_addr,
                    )
                    .await?;
                }
                P2pMessage::Libp2pDisconnect(_) | P2pMessage::TronDisconnect(_) => {
                    return Err(crate::error::NodeError::Network(
                        "Peer disconnected during handshake".to_string(),
                    ))
                }
                other => {
                    handlers::handle_message(
                        other,
                        &peer_addr,
                        &writer_shared,
                        &state,
                        &mut peer_state,
                    )
                    .await?;
                }
            }
        }
        Ok::<(), crate::error::NodeError>(())
    })
    .await
    .map_err(|_| crate::error::NodeError::Network("Handshake timed out".to_string()))??;
    run_p2p_loop(
        peer_addr,
        reader,
        writer_shared,
        state,
        &mut peer_state,
        tx_rx,
    )
    .await
}

async fn run_p2p_loop(
    peer_addr: String,
    mut reader: OwnedReadHalf,
    writer_shared: Arc<Mutex<OwnedWriteHalf>>,
    state: Arc<NodeState>,
    peer_state: &mut PeerState,
    tx_rx: &mut tokio::sync::broadcast::Receiver<protocol::protocol::Transaction>,
) -> Result<()> {
    let mut ping_task: Option<tokio::task::JoinHandle<()>> = None;
    let mut watchdog_interval = tokio::time::interval(tokio::time::Duration::from_secs(15));
    let mut sync_cmd_rx = state.sync_commands.subscribe();

    let res = loop {
        tokio::select! {
            _ = watchdog_interval.tick() => {
                let gaps = state.pending_gaps.lock().unwrap().len();
                if gaps > 0 {
                    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
                    let last_move = state.last_seq_head_move_time.load(Ordering::SeqCst);
                    if now.saturating_sub(last_move) > 45000 { // 45s threshold
                        warn!("[{}] RECYCLE: SeqHead stalled for 45s with {} gaps. Dropping peer to recycle connection.", peer_addr, gaps);
                        break Err(crate::error::NodeError::Network("Sync stall recycler".to_string()));
                    }
                }
            }
            Ok(sync_req) = sync_cmd_rx.recv() => {
                 let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
                 if peer_state.pending_blocks > 0 && now.saturating_sub(peer_state.last_block_recv_time) > 5000 {
                     warn!("[{}] Inventory fetch stalled. Resetting pending_blocks to allow new SyncBlockChain.", peer_addr);
                     peer_state.pending_blocks = 0;
                     peer_state.pending_inventory.clear();
                 }
                 if peer_state.pending_inventory.is_empty() && peer_state.pending_blocks == 0 {
                     let _ = TronCodec::write_message(&mut *writer_shared.lock().await, &P2pMessage::TronSyncBlockChain(sync_req), peer_state.compression_enabled, &peer_addr).await;
                 }
            }
            Ok(tx) = tx_rx.recv() => {
                let _ = TronCodec::write_message(&mut *writer_shared.lock().await, &P2pMessage::TronTrx(tx), peer_state.compression_enabled, &peer_addr).await;
            }
            res = TronCodec::read_message(&mut reader, peer_state.compression_enabled, &peer_addr) => {
                let msg = match res { Ok(m) => m, Err(e) => break Err(e), };
                match msg {
                    P2pMessage::TronPing(data) => {
                        let _ = TronCodec::write_message(&mut *writer_shared.lock().await, &P2pMessage::TronPong(data), peer_state.compression_enabled, &peer_addr).await;
                    }
                    other => {
                        handlers::handle_message(other, &peer_addr, &writer_shared, &state, peer_state).await?;
                        if ping_task.is_none() {
                            let w_pin = writer_shared.clone();
                            let p_addr = peer_addr.clone();
                            ping_task = Some(tokio::spawn(async move {
                                loop {
                                    tokio::time::sleep(tokio::time::Duration::from_secs(30)).await;
                                    let _ = TronCodec::write_message(&mut *w_pin.lock().await, &P2pMessage::TronPing(vec![0xC0]), false, &p_addr).await;
                                }
                            }));
                        }
                    }
                }
            }
        }
    };
    if let Some(t) = ping_task {
        t.abort();
    }
    res
}
