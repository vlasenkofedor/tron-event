use prost::Message;
use rust_node::config::{Config, DEFAULT_BLOCK_HASH, DEFAULT_BLOCK_NUM};
use rust_node::p2p::utils::{
    bytes_to_base58, compute_block_id, ip_to_bytes, protocol_transaction_id,
};
use rust_node::protocol::protocol;
use rust_node::seed_nodes::SEED_NODES;
use std::sync::Mutex;

static ENV_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn ip_to_bytes_uses_ascii() {
    assert_eq!(ip_to_bytes("127.0.0.1"), b"127.0.0.1");
    assert_eq!(ip_to_bytes(""), b"");
}

#[test]
fn bytes_to_base58_known_tron_addresses() {
    assert_eq!(bytes_to_base58(&[]), "");

    // USDT TRC20 contract on Tron Mainnet:
    // hex: 41a614f803b6fd780986a42c78ec9c7f77e6ded13c
    // base58: TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t
    let usdt_21 = hex::decode("41a614f803b6fd780986a42c78ec9c7f77e6ded13c").unwrap();
    assert_eq!(
        bytes_to_base58(&usdt_21),
        "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
    );

    // 20-byte EVM-style address automatically gets 0x41 prefix
    let usdt_20 = &usdt_21[1..];
    assert_eq!(
        bytes_to_base58(usdt_20),
        "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
    );

    // 25-byte raw (21 bytes + 4-byte checksum) encodes directly
    let decoded_25 = bs58::decode("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
        .into_vec()
        .unwrap();
    assert_eq!(decoded_25.len(), 25);
    assert_eq!(
        bytes_to_base58(&decoded_25),
        "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
    );
}

#[test]
fn compute_block_id_embeds_big_endian_number_in_first_8_bytes() {
    let raw = protocol::block_header::Raw {
        timestamp: 1_700_000_000_000,
        number: 81_728_607,
        parent_hash: vec![0xaa; 32],
        ..Default::default()
    };

    let block_id = compute_block_id(raw.number, &raw);
    assert_eq!(block_id.len(), 32);
    assert_eq!(&block_id[0..8], &raw.number.to_be_bytes());

    // Deterministic
    assert_eq!(block_id, compute_block_id(raw.number, &raw));
}

#[test]
fn protocol_transaction_id_hashes_raw_data_or_returns_zero() {
    let empty_tx = protocol::Transaction::default();
    assert_eq!(protocol_transaction_id(&empty_tx), vec![0u8; 32]);

    let raw = protocol::transaction::Raw {
        timestamp: 1_700_000_000_000,
        ref_block_bytes: vec![0x12, 0x34],
        ..Default::default()
    };
    let tx = protocol::Transaction {
        raw_data: Some(raw.clone()),
        ..Default::default()
    };

    let txid = protocol_transaction_id(&tx);
    assert_eq!(txid.len(), 32);

    use sha2::{Digest, Sha256};
    let expected = Sha256::digest(raw.encode_to_vec()).to_vec();
    assert_eq!(txid, expected);
}

#[test]
fn seed_nodes_list_is_non_empty_and_valid_host_port() {
    assert!(!SEED_NODES.is_empty());
    for entry in SEED_NODES {
        let parts: Vec<&str> = entry.split(':').collect();
        assert_eq!(parts.len(), 2, "Invalid seed node entry: {}", entry);
        let port: u16 = parts[1].parse().expect("valid port");
        assert!(port > 0);
    }
}

#[test]
fn config_load_respects_env_overrides_and_defaults() {
    let _guard = ENV_LOCK.lock().unwrap();

    let keys = [
        "NETWORK",
        "P2P_VERSION",
        "SEED_NODES",
        "NODE_ID",
        "EXTERNAL_IP",
        "NODE_GRPC_URL",
        "GRPC_LISTEN_ADDR",
    ];
    let saved: Vec<(&str, Option<String>)> =
        keys.iter().map(|k| (*k, std::env::var(k).ok())).collect();

    for k in &keys {
        std::env::remove_var(k);
    }

    let default_cfg = Config::load_from::<[&str; 0], _>([]);
    assert!(!default_cfg.network.is_empty());
    assert!(default_cfg.p2p_version > 0);
    assert!(!default_cfg.seed_nodes.is_empty());
    assert_eq!(default_cfg.node_id.len(), 64);
    assert!(!default_cfg.external_ip.is_empty());
    assert!(!default_cfg.grpc_listen_addr.is_empty());
    const {
        assert!(DEFAULT_BLOCK_NUM > 0);
        assert!(DEFAULT_BLOCK_HASH.len() == 64);
    }

    // Override
    std::env::set_var("NETWORK", "nile");
    std::env::set_var("P2P_VERSION", "2024");
    std::env::set_var("SEED_NODES", "1.2.3.4:18888, 5.6.7.8:18888");
    std::env::set_var("NODE_ID", "aa".repeat(64));
    std::env::set_var("EXTERNAL_IP", "10.0.0.2");
    std::env::set_var("NODE_GRPC_URL", "127.0.0.1:50052");
    std::env::set_var("GRPC_LISTEN_ADDR", "127.0.0.1:50059");

    let custom_cfg = Config::load_from(["--solid-depth", "25"]);
    assert_eq!(custom_cfg.network, "nile");
    assert_eq!(custom_cfg.p2p_version, 2024);
    assert_eq!(
        custom_cfg.seed_nodes,
        vec!["1.2.3.4:18888".to_string(), "5.6.7.8:18888".to_string()]
    );
    assert_eq!(custom_cfg.node_id, vec![0xaa; 64]);
    assert_eq!(custom_cfg.external_ip, "10.0.0.2");
    assert_eq!(
        custom_cfg.node_grpc_url.as_deref(),
        Some("127.0.0.1:50052")
    );
    assert_eq!(custom_cfg.grpc_listen_addr, "127.0.0.1:50059");
    assert_eq!(custom_cfg.solid_depth, 25);

    // Restore
    for (k, v) in saved {
        match v {
            Some(val) => std::env::set_var(k, val),
            None => std::env::remove_var(k),
        }
    }
}
