use lru::LruCache;
use prost::Message;
use rust_node::api::api_proto::node_api_client::NodeApiClient;
use rust_node::api::api_proto::subscription_action::Action;
use rust_node::api::api_proto::SubscriptionAction;
use rust_node::api::start_api_server;
use rust_node::config::Config;
use rust_node::net::{P2pMessage, TronCodec};
use rust_node::p2p::connect_to_node;
use rust_node::p2p::handlers::{handle_message, PeerState};
use rust_node::p2p::tx_processor::process_transaction;
use rust_node::p2p::utils::compute_block_id;
use rust_node::protocol::{p2p, protocol};
use rust_node::state::NodeState;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;

async fn tcp_pair() -> (
    Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    tokio::net::tcp::OwnedReadHalf,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = TcpStream::connect(addr).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let (_client_read, client_write) = client.into_split();
    let (server_read, _server_write) = server.into_split();
    (Arc::new(Mutex::new(client_write)), server_read)
}

fn new_peer_state() -> PeerState {
    PeerState {
        compression_enabled: false,
        sync_sent: false,
        tron_hello_recvd: false,
        req_blocks: LruCache::new(NonZeroUsize::new(128).unwrap()),
        pending_inventory: VecDeque::new(),
        pending_blocks: 0,
        last_block_recv_time: 0,
    }
}

#[tokio::test]
async fn grpc_subscribe_dynamic_add_remove_and_cleanup() {
    // Reserve an ephemeral port
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);

    let state = Arc::new(NodeState::load());
    let server_state = state.clone();
    let addr_str = addr.to_string();

    let server_handle = tokio::spawn(async move {
        let _ = start_api_server(server_state, addr_str).await;
    });

    // Wait briefly until gRPC server accepts connections
    let endpoint = format!("http://{}", addr);
    let mut client = loop {
        match NodeApiClient::connect(endpoint.clone()).await {
            Ok(c) => break c,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };

    let (action_tx, action_rx) = mpsc::channel::<SubscriptionAction>(8);
    let response = client
        .subscribe(ReceiverStream::new(action_rx))
        .await
        .expect("subscribe rpc");
    let mut event_stream = response.into_inner();

    // Send 0x-prefixed 40-char EVM-style hex address to verify normalization in ApiService
    let owner = {
        let mut v = vec![0x41u8];
        v.extend_from_slice(&[0xab; 20]);
        v
    };
    let to = {
        let mut v = vec![0x41u8];
        v.extend_from_slice(&[0xcd; 20]);
        v
    };
    let owner_evm_upper = format!("0x{}", hex::encode(&owner[1..]).to_uppercase());

    action_tx
        .send(SubscriptionAction {
            action: Action::Add as i32,
            addresses: vec![owner_evm_upper.clone()],
        })
        .await
        .unwrap();

    // Allow server task to register subscription
    tokio::time::sleep(Duration::from_millis(30)).await;

    let contract = protocol::TransferContract {
        owner_address: owner.clone(),
        to_address: to.clone(),
        amount: 42_000,
    };
    let tx = protocol::Transaction {
        raw_data: Some(protocol::transaction::Raw {
            timestamp: 1_700_000_000_000,
            contract: vec![protocol::transaction::Contract {
                r#type: 1,
                parameter: Some(prost_types::Any {
                    type_url: String::new(),
                    value: contract.encode_to_vec(),
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    };

    process_transaction(&tx, "broadcast", &state, None);

    let received = timeout(Duration::from_secs(2), event_stream.message())
        .await
        .expect("event timeout")
        .expect("stream ok")
        .expect("event present");

    let parsed: serde_json::Value = serde_json::from_str(&received.transaction_json).unwrap();
    assert_eq!(parsed["type"], "TRX_TRANSFER");
    assert_eq!(parsed["details"]["amount"], 42_000);

    // Unsubscribe and verify no event is delivered
    action_tx
        .send(SubscriptionAction {
            action: Action::Remove as i32,
            addresses: vec![owner_evm_upper],
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;

    process_transaction(&tx, "broadcast", &state, None);
    let no_msg = timeout(Duration::from_millis(120), event_stream.message()).await;
    assert!(no_msg.is_err(), "Expected no message after unsubscribe");

    // Close client stream -> triggers cleanup_session
    drop(action_tx);
    drop(event_stream);
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(state.subscribers.is_empty());

    server_handle.abort();
}

#[tokio::test]
async fn p2p_handlers_hello_ping_inventory_and_disconnect() {
    let state = Arc::new(NodeState::load());
    let (writer, mut reader) = tcp_pair().await;
    let mut peer_state = new_peer_state();

    // 1. TronHello -> sends TronSyncBlockChain
    let hello = protocol::HelloMessage {
        version: 11111,
        ..Default::default()
    };
    handle_message(
        P2pMessage::TronHello(hello),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap();
    assert!(peer_state.tron_hello_recvd);
    assert!(peer_state.sync_sent);

    let reply = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap();
    assert!(matches!(reply, P2pMessage::TronSyncBlockChain(_)));

    // 2. TronPing -> sends TronPong with identical payload
    handle_message(
        P2pMessage::TronPing(vec![9, 8, 7]),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap();
    let pong = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap();
    match pong {
        P2pMessage::TronPong(d) => assert_eq!(d, vec![9, 8, 7]),
        other => panic!("Expected TronPong, got {}", other.name()),
    }

    // 3. TronInventory (type 0) -> increments stats_inventory_tx and requests FetchInvData
    let inv = protocol::Inventory {
        r#type: 0,
        ids: vec![vec![0xaa; 32], vec![0xbb; 32]],
    };
    handle_message(
        P2pMessage::TronInventory(inv),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap();
    assert_eq!(
        state
            .stats_inventory_tx
            .load(std::sync::atomic::Ordering::Relaxed),
        2
    );
    let fetch = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap();
    assert!(matches!(fetch, P2pMessage::TronFetchInvData(_)));

    // 4. Disconnect messages return Network error
    let err = handle_message(
        P2pMessage::TronDisconnect(protocol::DisconnectMessage { reason: 1 }),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("Peer disconnected"));
}

#[tokio::test]
async fn p2p_handler_block_processes_confirmed_transactions() {
    let state = Arc::new(NodeState::load());
    let (writer, _reader) = tcp_pair().await;
    let mut peer_state = new_peer_state();

    let owner = {
        let mut v = vec![0x41u8];
        v.extend_from_slice(&[0xef; 20]);
        v
    };
    let to = {
        let mut v = vec![0x41u8];
        v.extend_from_slice(&[0xfe; 20]);
        v
    };
    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
    state.add_subscriber(state.next_session_id(), hex::encode(&owner), sub_tx);

    let (tip_num, tip_hash_hex) = state.last_block();
    let parent_hash = hex::decode(&tip_hash_hex).unwrap();

    let raw_header = protocol::block_header::Raw {
        number: (tip_num + 1) as i64,
        parent_hash,
        timestamp: 1_700_000_000_000,
        ..Default::default()
    };
    let _expected_id = compute_block_id(raw_header.number, &raw_header);

    let contract = protocol::TransferContract {
        owner_address: owner,
        to_address: to,
        amount: 777_000,
    };
    let tx = protocol::Transaction {
        raw_data: Some(protocol::transaction::Raw {
            timestamp: 1_700_000_000_000,
            contract: vec![protocol::transaction::Contract {
                r#type: 1,
                parameter: Some(prost_types::Any {
                    type_url: String::new(),
                    value: contract.encode_to_vec(),
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    };

    // Regression test: tx already seen in mempool (TronTrx) must still emit MINED
    // when it later arrives in a P2P block (TronBlock).
    handle_message(
        P2pMessage::TronTrx(tx.clone()),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap();

    let ev_mempool = timeout(Duration::from_secs(2), sub_rx.recv())
        .await
        .expect("mempool tx event timeout")
        .expect("mempool tx event");
    let parsed_mempool: serde_json::Value =
        serde_json::from_str(&ev_mempool.transaction_json).unwrap();
    assert_eq!(parsed_mempool["status"], "PENDING_MEMPOOL");

    let block = protocol::Block {
        block_header: Some(protocol::BlockHeader {
            raw_data: Some(raw_header),
            ..Default::default()
        }),
        transactions: vec![tx],
    };

    handle_message(
        P2pMessage::TronBlock(block),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap();

    let ev = timeout(Duration::from_secs(2), sub_rx.recv())
        .await
        .expect("mined tx event timeout")
        .expect("mined tx event");
    let parsed: serde_json::Value = serde_json::from_str(&ev.transaction_json).unwrap();
    assert_eq!(parsed["status"], "MINED");
    assert_eq!(parsed["details"]["amount"], 777_000);
}

#[tokio::test]
async fn p2p_handler_chain_inventory_batches_and_trxs_inventory() {
    let state = Arc::new(NodeState::load());
    let (writer, mut reader) = tcp_pair().await;
    let mut peer_state = new_peer_state();

    // 1. ChainInventory with 120 unique block hashes -> fetches first batch of 100, queues 20
    let ids: Vec<protocol::chain_inventory::BlockId> = (0..120u32)
        .map(|i| {
            let mut h = vec![0u8; 32];
            h[0..4].copy_from_slice(&i.to_be_bytes());
            protocol::chain_inventory::BlockId {
                hash: h,
                number: i as i64,
            }
        })
        .collect();
    handle_message(
        P2pMessage::TronBlockChainInventory(protocol::ChainInventory { ids, remain_num: 0 }),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap();

    assert_eq!(peer_state.pending_blocks, 100);
    assert_eq!(peer_state.pending_inventory.len(), 20);
    let fetch_msg = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap();
    match fetch_msg {
        P2pMessage::TronFetchInvData(inv) => {
            assert_eq!(inv.r#type, 1); // BLOCK
            assert_eq!(inv.ids.len(), 100);
        }
        other => panic!("Expected TronFetchInvData, got {}", other.name()),
    }

    // 2. TronSyncBlockChain -> replies with TronBlockChainInventory
    handle_message(
        P2pMessage::TronSyncBlockChain(protocol::BlockInventory::default()),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap();
    let sync_reply = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap();
    assert!(matches!(sync_reply, P2pMessage::TronBlockChainInventory(_)));

    // 3. TronTrxsInventory -> requests FetchInvData with type 0 (TRX)
    let trxs_inv = protocol::BlockInventory {
        ids: vec![protocol::block_inventory::BlockId {
            hash: vec![0x55; 32],
            number: 0,
        }],
        r#type: 0,
    };
    handle_message(
        P2pMessage::TronTrxsInventory(trxs_inv),
        "127.0.0.1:18888",
        &writer,
        &state,
        &mut peer_state,
    )
    .await
    .unwrap();
    let fetch_tx = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap();
    match fetch_tx {
        P2pMessage::TronFetchInvData(inv) => {
            assert_eq!(inv.r#type, 0); // TRX
            assert_eq!(inv.ids.len(), 1);
        }
        other => panic!("Expected TronFetchInvData(TRX), got {}", other.name()),
    }
}

#[tokio::test]
async fn p2p_full_outbound_handshake_and_snappy_tx_delivery() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_addr = listener.local_addr().unwrap().to_string();

    let state = Arc::new(NodeState::load());
    let owner = {
        let mut v = vec![0x41u8];
        v.extend_from_slice(&[0x33; 20]);
        v
    };
    let recipient_20 = [0x44u8; 20];
    let mut recipient_21 = vec![0x41u8];
    recipient_21.extend_from_slice(&recipient_20);

    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
    state.add_subscriber(state.next_session_id(), hex::encode(&recipient_21), sub_tx);

    // Build Snappy-compressed USDT Transfer transaction to send after handshake
    let mut calldata = hex::decode("a9059cbb").unwrap();
    calldata.extend_from_slice(&[0u8; 12]);
    calldata.extend_from_slice(&recipient_20);
    let mut amount_be = [0u8; 32];
    amount_be[24..32].copy_from_slice(&25_000_000u64.to_be_bytes());
    calldata.extend_from_slice(&amount_be);

    let usdt_contract = hex::decode("41a614f803b6fd780986a42c78ec9c7f77e6ded13c").unwrap();
    let usdt_call = protocol::TriggerSmartContract {
        owner_address: owner,
        contract_address: usdt_contract,
        data: calldata,
        ..Default::default()
    };
    let tx = protocol::Transaction {
        raw_data: Some(protocol::transaction::Raw {
            timestamp: 1_700_000_030_000,
            contract: vec![protocol::transaction::Contract {
                r#type: 31,
                parameter: Some(prost_types::Any {
                    type_url: String::new(),
                    value: usdt_call.encode_to_vec(),
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    };

    // Mock Tron peer server
    let mock_peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut r, mut w) = stream.into_split();

        // 1. Expect Libp2pHello, reply Libp2pHello
        let m1 = TronCodec::read_message(&mut r, false, "mock")
            .await
            .unwrap();
        assert!(matches!(m1, P2pMessage::Libp2pHello(_)));
        TronCodec::write_message(
            &mut w,
            &P2pMessage::Libp2pHello(p2p::HelloMessage {
                network_id: 11111,
                version: 1,
                ..Default::default()
            }),
            false,
            "mock",
        )
        .await
        .unwrap();

        // 2. Expect TronHello, reply TronHello
        let m2 = TronCodec::read_message(&mut r, false, "mock")
            .await
            .unwrap();
        assert!(matches!(m2, P2pMessage::TronHello(_)));
        TronCodec::write_message(
            &mut w,
            &P2pMessage::TronHello(protocol::HelloMessage {
                version: 11111,
                ..Default::default()
            }),
            true,
            "mock",
        )
        .await
        .unwrap();

        // 3. Expect TronSyncBlockChain
        let m3 = TronCodec::read_message(&mut r, false, "mock")
            .await
            .unwrap();
        assert!(matches!(m3, P2pMessage::TronSyncBlockChain(_)));

        // 4. Push Snappy-compressed USDT TronTrx, then disconnect cleanly
        TronCodec::write_message(&mut w, &P2pMessage::TronTrx(tx), true, "mock")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        TronCodec::write_message(
            &mut w,
            &P2pMessage::TronDisconnect(protocol::DisconnectMessage { reason: 0 }),
            false,
            "mock",
        )
        .await
        .unwrap();
    });

    let cfg = Config {
        network: "mainnet".to_string(),
        p2p_version: 11111,
        seed_nodes: vec![server_addr.clone()],
        node_id: vec![0x11; 64],
        external_ip: "127.0.0.1".to_string(),
        node_grpc_url: "127.0.0.1:50051".to_string(),
        grpc_listen_addr: "127.0.0.1:50051".to_string(),
    };

    let conn_res = timeout(
        Duration::from_secs(5),
        connect_to_node(&cfg, &server_addr, state.clone()),
    )
    .await
    .expect("handshake/loop timeout");
    assert!(conn_res.is_err()); // Expected clean Peer disconnected error

    mock_peer.await.unwrap();

    let ev = timeout(Duration::from_secs(2), sub_rx.recv())
        .await
        .expect("subscriber event timeout")
        .expect("subscriber event");
    let parsed: serde_json::Value = serde_json::from_str(&ev.transaction_json).unwrap();
    assert_eq!(parsed["type"], "TRC20_TRANSFER");
    assert_eq!(parsed["status"], "PENDING_MEMPOOL");
    assert_eq!(parsed["details"]["symbol"], "USDT");
    assert_eq!(parsed["details"]["amount"], "25000000");
}
