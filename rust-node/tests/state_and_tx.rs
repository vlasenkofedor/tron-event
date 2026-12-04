use prost::Message;
use rust_node::api::api_proto::TransactionEvent;
use rust_node::config::{DEFAULT_BLOCK_HASH, DEFAULT_BLOCK_NUM};
use rust_node::p2p::status_worker::{classify_solid_contract_info, classify_solid_native_tx};
use rust_node::p2p::tx_processor::{
    has_trc20_transfer_log, is_native_tx_successful, is_smart_contract_info_successful,
    process_transaction, process_transaction_info,
};
use rust_node::p2p::utils::{bytes_to_base58, protocol_transaction_id};
use rust_node::protocol::protocol;
use rust_node::state::{BlockUpdateResult, NodeState, TransactionStatus};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::mpsc;

static STATE_LOCK: Mutex<()> = Mutex::new(());

fn fresh_state() -> NodeState {
    let _ = std::fs::remove_file("height.txt");
    NodeState::load()
}

fn make_tx(contract_type: i32, payload: Vec<u8>, timestamp: i64) -> protocol::Transaction {
    protocol::Transaction {
        raw_data: Some(protocol::transaction::Raw {
            timestamp,
            contract: vec![protocol::transaction::Contract {
                r#type: contract_type,
                parameter: Some(prost_types::Any {
                    type_url: String::new(),
                    value: payload,
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn addr_21(byte: u8) -> Vec<u8> {
    let mut v = vec![0x41u8];
    v.extend_from_slice(&[byte; 20]);
    v
}

#[test]
fn node_state_block_updates_gaps_and_history_limit() {
    let _guard = STATE_LOCK.lock().unwrap();
    let state = fresh_state();

    let (num, hash) = state.last_block();
    assert_eq!(num, DEFAULT_BLOCK_NUM);
    assert_eq!(hash, DEFAULT_BLOCK_HASH);
    assert!(state.get_gap_locators().is_none());

    // 1. Sequential block update
    let tip_hash_bytes = hex::decode(DEFAULT_BLOCK_HASH).unwrap();
    let block1_hash = vec![0x11u8; 32];
    match state.update_block(DEFAULT_BLOCK_NUM + 1, &block1_hash, &tip_hash_bytes) {
        BlockUpdateResult::Success => {}
        _ => panic!("Expected Success on sequential block"),
    }
    assert_eq!(state.last_block().0, DEFAULT_BLOCK_NUM + 1);

    // 2. Duplicate tip
    match state.update_block(DEFAULT_BLOCK_NUM + 1, &block1_hash, &tip_hash_bytes) {
        BlockUpdateResult::Duplicate => {}
        _ => panic!("Expected Duplicate on same tip"),
    }

    // 3. Gap detection
    let block_gap_hash = vec![0x22u8; 32];
    match state.update_block(DEFAULT_BLOCK_NUM + 5, &block_gap_hash, &[0x99u8; 32]) {
        BlockUpdateResult::GapDetected {
            missing_count,
            last_good_hash,
        } => {
            assert_eq!(missing_count, 3);
            assert_eq!(last_good_hash, hex::encode(&block1_hash));
        }
        _ => panic!("Expected GapDetected"),
    }
    assert!(state.get_gap_locators().is_some());

    // 4. Fill remaining sequential blocks > CHAIN_HISTORY_LIMIT (100)
    let mut prev_hash = block1_hash;
    for offset in 2..=110u64 {
        let next_hash = vec![(offset % 250) as u8; 32];
        match state.update_block(DEFAULT_BLOCK_NUM + offset, &next_hash, &prev_hash) {
            BlockUpdateResult::Success => {}
            _ => panic!("Expected Success at offset {}", offset),
        }
        prev_hash = next_hash;
    }
    assert_eq!(state.last_block().0, DEFAULT_BLOCK_NUM + 110);

    let locators = state.get_locators(10);
    assert_eq!(locators[0].0, 0);
    assert!(locators.windows(2).all(|w| w[0].0 < w[1].0));
}

#[test]
fn node_state_tx_dedup_subscribers_and_pruning() {
    let _guard = STATE_LOCK.lock().unwrap();
    let state = fresh_state();

    // Non-32-byte txid always treated as new
    assert!(state.is_new_tx(&[1, 2, 3]));

    // 32-byte txid deduplication
    let txid = [0x42u8; 32];
    assert!(state.is_new_tx(&txid));
    assert!(!state.is_new_tx(&txid));

    // Subscribers lifecycle
    let s1 = state.next_session_id();
    let s2 = state.next_session_id();
    let (tx1, mut rx1) = mpsc::unbounded_channel::<TransactionEvent>();
    let (tx2, rx2) = mpsc::unbounded_channel::<TransactionEvent>();

    state.add_subscriber(s1, "addr_a".to_string(), tx1);
    state.add_subscriber(s2, "addr_a".to_string(), tx2);

    // Drop rx2 to verify closed-channel pruning
    drop(rx2);

    let ev = TransactionEvent {
        transaction_json: r#"{"test":true}"#.to_string(),
    };
    assert!(state.notify_subscribers(&["addr_a"], ev));
    assert_eq!(rx1.try_recv().unwrap().transaction_json, r#"{"test":true}"#);

    // Closed channel for s2 should have been pruned
    assert_eq!(state.subscribers.get("addr_a").unwrap().len(), 1);

    state.remove_subscriber(s1, "addr_a");
    assert!(state.subscribers.get("addr_a").unwrap().is_empty());

    // Verify burst of 5000 events is delivered without dropping or unsubscribing
    let s_burst = state.next_session_id();
    let (tx_burst, mut rx_burst) = mpsc::unbounded_channel::<TransactionEvent>();
    state.add_subscriber(s_burst, "addr_burst".to_string(), tx_burst);

    for i in 0..5000u32 {
        let ev = TransactionEvent {
            transaction_json: format!(r#"{{"seq":{}}}"#, i),
        };
        assert!(state.notify_subscribers(&["addr_burst"], ev));
    }
    assert_eq!(state.subscribers.get("addr_burst").unwrap().len(), 1);
    for i in 0..5000u32 {
        let msg = rx_burst.try_recv().expect("event must not be dropped");
        assert_eq!(msg.transaction_json, format!(r#"{{"seq":{}}}"#, i));
    }
    state.cleanup_session(s_burst);

    state.cleanup_session(s1);
    assert!(state.subscribers.is_empty());
}

#[test]
fn tx_processor_handles_trx_transfer_and_mempool_to_mined_transition() {
    let _guard = STATE_LOCK.lock().unwrap();
    let state = fresh_state();

    let from = addr_21(0x10);
    let to = addr_21(0x20);
    let from_hex = hex::encode(&from);

    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
    state.add_subscriber(state.next_session_id(), from_hex.clone(), sub_tx);

    let contract = protocol::TransferContract {
        owner_address: from.clone(),
        to_address: to.clone(),
        amount: 5_000_000,
    };
    let tx = make_tx(1, contract.encode_to_vec(), 1_700_000_000_000);
    let tx_id = hex::encode(protocol_transaction_id(&tx));

    // 1. Mempool
    process_transaction(&tx, "broadcast", &state, None);
    let ev1: serde_json::Value =
        serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
    assert_eq!(ev1["txid"], tx_id);
    assert_eq!(ev1["type"], "TRX_TRANSFER");
    assert_eq!(ev1["status"], "PENDING_MEMPOOL");
    assert_eq!(ev1["details"]["from"], bytes_to_base58(&from));
    assert_eq!(ev1["details"]["to"], bytes_to_base58(&to));
    assert_eq!(ev1["details"]["amount"], 5_000_000);
    assert_eq!(
        state.tracked_txs.get(&tx_id).unwrap().status,
        TransactionStatus::Mempool
    );

    // 2. Confirmed in block -> transitions to Mined
    process_transaction(&tx, "confirmed", &state, Some(81_728_700));
    let ev2: serde_json::Value =
        serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
    assert_eq!(ev2["status"], "MINED");

    {
        let tracked = state.tracked_txs.get(&tx_id).unwrap();
        assert_eq!(tracked.status, TransactionStatus::Mined);
        assert_eq!(tracked.block_num, Some(81_728_700));
    }

    // 3. Prune with zero max_age removes entry
    std::thread::sleep(Duration::from_millis(5));
    state.prune_tracked_txs(Duration::from_millis(1));
    assert!(!state.tracked_txs.contains_key(&tx_id));
}

#[test]
fn tx_processor_handles_trc20_usdt_and_generic_trc20() {
    let _guard = STATE_LOCK.lock().unwrap();
    let state = fresh_state();

    let owner = addr_21(0x31);
    let recipient_20 = [0x44u8; 20];
    let mut recipient_21 = vec![0x41u8];
    recipient_21.extend_from_slice(&recipient_20);

    // Subscribe by base58 recipient address
    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
    state.add_subscriber(
        state.next_session_id(),
        bytes_to_base58(&recipient_21),
        sub_tx,
    );

    // Build ABI calldata: a9059cbb + 12 zero bytes + 20-byte recipient + 32-byte amount (100_000_000)
    let mut calldata = hex::decode("a9059cbb").unwrap();
    calldata.extend_from_slice(&[0u8; 12]);
    calldata.extend_from_slice(&recipient_20);
    let mut amount_be = [0u8; 32];
    amount_be[24..32].copy_from_slice(&100_000_000u64.to_be_bytes());
    calldata.extend_from_slice(&amount_be);

    // 1. USDT contract
    let usdt_contract = hex::decode("41a614f803b6fd780986a42c78ec9c7f77e6ded13c").unwrap();
    let usdt_call = protocol::TriggerSmartContract {
        owner_address: owner.clone(),
        contract_address: usdt_contract,
        data: calldata.clone(),
        ..Default::default()
    };
    let tx_usdt = make_tx(31, usdt_call.encode_to_vec(), 1_700_000_000_001);
    process_transaction(&tx_usdt, "broadcast", &state, None);

    let ev_usdt: serde_json::Value =
        serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
    assert_eq!(ev_usdt["type"], "TRC20_TRANSFER");
    assert_eq!(ev_usdt["details"]["symbol"], "USDT");
    assert_eq!(ev_usdt["details"]["amount"], "100000000");
    assert_eq!(
        state.stats_usdt.load(std::sync::atomic::Ordering::Relaxed),
        1
    );

    // 2. Generic TRC20 contract
    let other_contract = addr_21(0x55);
    let other_call = protocol::TriggerSmartContract {
        owner_address: owner,
        contract_address: other_contract,
        data: calldata,
        ..Default::default()
    };
    let tx_other = make_tx(31, other_call.encode_to_vec(), 1_700_000_000_002);
    process_transaction(&tx_other, "broadcast", &state, None);

    let ev_other: serde_json::Value =
        serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
    assert_eq!(ev_other["details"]["symbol"], "TRC20");
    assert_eq!(
        state.stats_usdt.load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[test]
fn tx_processor_handles_all_staking_and_resource_contracts() {
    let _guard = STATE_LOCK.lock().unwrap();
    let state = fresh_state();

    let owner = addr_21(0x70);
    let receiver = addr_21(0x71);
    let owner_hex = hex::encode(&owner);

    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
    state.add_subscriber(state.next_session_id(), owner_hex, sub_tx);

    let cases: Vec<(i32, Vec<u8>, &str)> = vec![
        (
            11,
            protocol::FreezeBalanceContract {
                owner_address: owner.clone(),
                receiver_address: receiver.clone(),
                ..Default::default()
            }
            .encode_to_vec(),
            "FREEZE_V1",
        ),
        (
            12,
            protocol::UnfreezeBalanceContract {
                owner_address: owner.clone(),
                ..Default::default()
            }
            .encode_to_vec(),
            "UNFREEZE_V1",
        ),
        (
            54,
            protocol::FreezeBalanceV2Contract {
                owner_address: owner.clone(),
                ..Default::default()
            }
            .encode_to_vec(),
            "FREEZE_V2",
        ),
        (
            55,
            protocol::UnfreezeBalanceV2Contract {
                owner_address: owner.clone(),
                ..Default::default()
            }
            .encode_to_vec(),
            "UNFREEZE_V2",
        ),
        (
            57,
            protocol::DelegateResourceContract {
                owner_address: owner.clone(),
                receiver_address: receiver.clone(),
                resource: 1, // ENERGY
                balance: 1_000_000,
                ..Default::default()
            }
            .encode_to_vec(),
            "DELEGATE_RESOURCE",
        ),
        (
            58,
            protocol::UnDelegateResourceContract {
                owner_address: owner.clone(),
                receiver_address: receiver,
                resource: 0, // BANDWIDTH
                balance: 500_000,
            }
            .encode_to_vec(),
            "UNDELEGATE_RESOURCE",
        ),
        (
            56,
            protocol::WithdrawExpireUnfreezeContract {
                owner_address: owner.clone(),
            }
            .encode_to_vec(),
            "WITHDRAW_EXPIRE_UNFREEZE",
        ),
        (
            59,
            protocol::CancelAllUnfreezeV2Contract {
                owner_address: owner,
            }
            .encode_to_vec(),
            "CANCEL_ALL_UNFREEZE_V2",
        ),
    ];

    for (idx, (ctype, payload, expected_type)) in cases.into_iter().enumerate() {
        let tx = make_tx(ctype, payload, 1_700_000_001_000 + idx as i64);
        process_transaction(&tx, "broadcast", &state, None);
        let ev: serde_json::Value =
            serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
        assert_eq!(ev["type"], expected_type);
        if expected_type == "DELEGATE_RESOURCE" {
            assert_eq!(ev["details"]["resource"], "ENERGY");
            assert_eq!(ev["details"]["amount"], 1_000_000);
        } else if expected_type == "UNDELEGATE_RESOURCE" {
            assert_eq!(ev["details"]["resource"], "BANDWIDTH");
            assert_eq!(ev["details"]["amount"], 500_000);
        }
    }
}

#[test]
fn node_state_reorg_switches_to_alternative_branch() {
    let _guard = STATE_LOCK.lock().unwrap();
    let state = fresh_state();

    let tip_hash = hex::decode(DEFAULT_BLOCK_HASH).unwrap();
    let b1_a = vec![0x11u8; 32];
    let b2_a = vec![0x12u8; 32];
    let b2_b = vec![0x22u8; 32];

    assert!(matches!(
        state.update_block(DEFAULT_BLOCK_NUM + 1, &b1_a, &tip_hash),
        BlockUpdateResult::Success
    ));
    assert!(matches!(
        state.update_block(DEFAULT_BLOCK_NUM + 2, &b2_a, &b1_a),
        BlockUpdateResult::Success
    ));
    assert_eq!(
        state.last_block(),
        (DEFAULT_BLOCK_NUM + 2, hex::encode(&b2_a))
    );

    // Competing block at same height with common ancestor b1_a triggers re-org
    assert!(matches!(
        state.update_block(DEFAULT_BLOCK_NUM + 2, &b2_b, &b1_a),
        BlockUpdateResult::Success
    ));
    assert_eq!(
        state.last_block(),
        (DEFAULT_BLOCK_NUM + 2, hex::encode(&b2_b))
    );
}

#[test]
fn tx_processor_handles_trc10_transfer_from_u256_and_skips_reverted() {
    let _guard = STATE_LOCK.lock().unwrap();
    let state = fresh_state();

    let spender = addr_21(0x80);
    let from_20 = [0x81u8; 20];
    let to_20 = [0x82u8; 20];
    let mut from_21 = vec![0x41u8];
    from_21.extend_from_slice(&from_20);
    let mut to_21 = vec![0x41u8];
    to_21.extend_from_slice(&to_20);

    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
    state.add_subscriber(state.next_session_id(), hex::encode(&to_21), sub_tx);

    // 1. TRC10 TransferAssetContract (type 2)
    let trc10 = protocol::TransferAssetContract {
        asset_name: b"1002000".to_vec(),
        owner_address: from_21.clone(),
        to_address: to_21.clone(),
        amount: 999,
    };
    let tx_trc10 = make_tx(2, trc10.encode_to_vec(), 1_700_000_010_000);
    process_transaction(&tx_trc10, "confirmed", &state, Some(81_728_800));
    let ev_trc10: serde_json::Value =
        serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
    assert_eq!(ev_trc10["type"], "TRC10_TRANSFER");
    assert_eq!(ev_trc10["details"]["asset_name"], "1002000");
    assert_eq!(ev_trc10["details"]["amount"], 999);

    // 2. TRC20 transferFrom (0x23b872dd) with amount > u64::MAX (2^64 = 18446744073709551616)
    let mut calldata = hex::decode("23b872dd").unwrap();
    calldata.extend_from_slice(&[0u8; 12]);
    calldata.extend_from_slice(&from_20);
    calldata.extend_from_slice(&[0u8; 12]);
    calldata.extend_from_slice(&to_20);
    let mut amount_u256 = [0u8; 32];
    amount_u256[23] = 1; // 2^64
    calldata.extend_from_slice(&amount_u256);

    let smart = protocol::TriggerSmartContract {
        owner_address: spender,
        contract_address: addr_21(0x83),
        data: calldata,
        ..Default::default()
    };
    let tx_tf = make_tx(31, smart.encode_to_vec(), 1_700_000_010_001);
    process_transaction(&tx_tf, "broadcast", &state, None);
    let ev_tf: serde_json::Value =
        serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
    assert_eq!(ev_tf["type"], "TRC20_TRANSFER");
    assert_eq!(ev_tf["details"]["amount"], "18446744073709551616");
    assert_eq!(ev_tf["details"]["from"], bytes_to_base58(&from_21));
    assert_eq!(ev_tf["details"]["to"], bytes_to_base58(&to_21));

    // 3. Reverted confirmed transaction must be skipped
    let mut reverted_tx = make_tx(
        1,
        protocol::TransferContract {
            owner_address: from_21,
            to_address: to_21,
            amount: 123,
        }
        .encode_to_vec(),
        1_700_000_010_002,
    );
    reverted_tx.ret.push(protocol::transaction::Result {
        ret: 0,
        contract_ret: 2, // REVERT
        ..Default::default()
    });
    process_transaction(&reverted_tx, "confirmed", &state, Some(81_728_801));
    assert!(
        sub_rx.try_recv().is_err(),
        "Reverted tx should not emit event"
    );
}

#[test]
fn smart_contract_call_and_internal_transfers_from_transaction_info() {
    let _guard = STATE_LOCK.lock().unwrap();
    let state = fresh_state();

    let caller = addr_21(0x90);
    let contract = addr_21(0x91);
    let recipient_20 = [0x92u8; 20];
    let mut recipient_21 = vec![0x41u8];
    recipient_21.extend_from_slice(&recipient_20);

    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
    let sid = state.next_session_id();
    state.add_subscriber(sid, hex::encode(&contract), sub_tx.clone());
    state.add_subscriber(sid, hex::encode(&recipient_21), sub_tx);

    // 1. Payable TriggerSmartContract (direct TRX sent into contract via fallback/custom method)
    let payable = protocol::TriggerSmartContract {
        owner_address: caller.clone(),
        contract_address: contract.clone(),
        call_value: 2_500_000,
        data: vec![],
        ..Default::default()
    };
    let tx_payable = make_tx(31, payable.encode_to_vec(), 1_700_000_020_000);
    process_transaction(&tx_payable, "broadcast", &state, None);
    let ev_call: serde_json::Value =
        serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
    assert_eq!(ev_call["type"], "SMART_CONTRACT_CALL");
    assert_eq!(ev_call["details"]["call_value"], 2_500_000);

    // 2. TransactionInfo with TRC20 Transfer log + internal TRX & TRC10 transfers + rejected internal tx
    let transfer_topic =
        hex::decode("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef").unwrap();
    let mut from_topic = vec![0u8; 12];
    from_topic.extend_from_slice(&caller[1..]);
    let mut to_topic = vec![0u8; 12];
    to_topic.extend_from_slice(&recipient_20);
    let mut log_data = [0u8; 32];
    log_data[24..32].copy_from_slice(&50_000_000u64.to_be_bytes());

    let usdt_20 = hex::decode("a614f803b6fd780986a42c78ec9c7f77e6ded13c").unwrap();
    let info = protocol::TransactionInfo {
        id: vec![0xaa; 32],
        block_number: 81_728_900,
        block_time_stamp: 1_700_000_020_500,
        result: 0, // SUCESS
        log: vec![protocol::transaction_info::Log {
            address: usdt_20,
            topics: vec![transfer_topic, from_topic, to_topic],
            data: log_data.to_vec(),
        }],
        internal_transactions: vec![
            protocol::InternalTransaction {
                caller_address: contract.clone(),
                transfer_to_address: recipient_21.clone(),
                call_value_info: vec![
                    protocol::internal_transaction::CallValueInfo {
                        call_value: 3_000_000,
                        token_id: String::new(),
                    },
                    protocol::internal_transaction::CallValueInfo {
                        call_value: 750,
                        token_id: "1002000".to_string(),
                    },
                ],
                rejected: false,
                ..Default::default()
            },
            protocol::InternalTransaction {
                caller_address: contract,
                transfer_to_address: recipient_21,
                call_value_info: vec![protocol::internal_transaction::CallValueInfo {
                    call_value: 9_999_999,
                    token_id: String::new(),
                }],
                rejected: true, // Must be skipped
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    process_transaction_info(&info, &state, TransactionStatus::Solid);

    let ev_log: serde_json::Value =
        serde_json::from_str(&sub_rx.try_recv().unwrap().transaction_json).unwrap();
    assert_eq!(ev_log["type"], "INTERNAL_TRC20_TRANSFER");
    assert_eq!(ev_log["status"], "SOLID");
    assert_eq!(ev_log["details"]["symbol"], "USDT");
    assert_eq!(ev_log["details"]["amount"], "50000000");

    // Both `contract` and `recipient_21` are subscribed on the same session, so each internal tx
    // notifies both addresses (we verify types and amounts and that rejected tx is absent).
    let mut received_types = Vec::new();
    while let Ok(ev) = sub_rx.try_recv() {
        let v: serde_json::Value = serde_json::from_str(&ev.transaction_json).unwrap();
        assert_ne!(
            v["details"]["amount"], 9_999_999,
            "Rejected internal tx must be skipped"
        );
        received_types.push(v["type"].as_str().unwrap().to_string());
    }
    assert!(received_types.contains(&"INTERNAL_TRX_TRANSFER".to_string()));
    assert!(received_types.contains(&"INTERNAL_TRC10_TRANSFER".to_string()));

    // 3. Failed TransactionInfo (result == 1) must be ignored completely
    let mut failed_info = info.clone();
    failed_info.result = 1;
    process_transaction_info(&failed_info, &state, TransactionStatus::Solid);
    assert!(sub_rx.try_recv().is_err());

    // 4. Out-of-energy receipt (receipt.result == 10) must also be ignored
    let mut ooe_info = info;
    ooe_info.receipt = Some(protocol::ResourceReceipt {
        result: 10, // OUT_OF_ENERGY
        ..Default::default()
    });
    process_transaction_info(&ooe_info, &state, TransactionStatus::Solid);
    assert!(sub_rx.try_recv().is_err());
}

#[test]
fn solidity_finality_classification_for_native_and_trc20_transactions() {
    // 1. Native TRX / TRC-10 via WalletSolidity::GetTransactionById
    let empty_tx = protocol::Transaction::default();
    assert_eq!(
        classify_solid_native_tx(&empty_tx),
        TransactionStatus::Orphaned
    );
    assert!(!is_native_tx_successful(&empty_tx));

    let mut ok_native = protocol::Transaction {
        raw_data: Some(protocol::transaction::Raw::default()),
        ret: vec![protocol::transaction::Result {
            ret: 0,          // SUCESS
            contract_ret: 1, // SUCCESS
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(is_native_tx_successful(&ok_native));
    assert_eq!(
        classify_solid_native_tx(&ok_native),
        TransactionStatus::Solid
    );

    // REVERT or DEFAULT (0) must NOT be accepted as SOLID
    ok_native.ret[0].contract_ret = 2; // REVERT
    assert!(!is_native_tx_successful(&ok_native));
    assert_eq!(
        classify_solid_native_tx(&ok_native),
        TransactionStatus::Failed
    );

    ok_native.ret[0].contract_ret = 0; // DEFAULT (not explicit SUCCESS)
    assert!(!is_native_tx_successful(&ok_native));
    assert_eq!(
        classify_solid_native_tx(&ok_native),
        TransactionStatus::Failed
    );

    // 2. Smart contract / TRC-20 via WalletSolidity::GetTransactionInfoById
    let empty_info = protocol::TransactionInfo::default();
    assert_eq!(
        classify_solid_contract_info(&empty_info, true),
        TransactionStatus::Orphaned
    );

    let transfer_topic =
        hex::decode("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef").unwrap();
    let valid_log = protocol::transaction_info::Log {
        address: vec![0xaa; 20],
        topics: vec![transfer_topic, vec![0x11; 32], vec![0x22; 32]],
        data: vec![0x01; 32],
    };

    let mut trc20_info = protocol::TransactionInfo {
        block_number: 81_729_000,
        result: 0, // SUCESS
        receipt: Some(protocol::ResourceReceipt {
            result: 1, // SUCCESS
            ..Default::default()
        }),
        log: vec![valid_log],
        ..Default::default()
    };
    assert!(has_trc20_transfer_log(&trc20_info));
    assert!(is_smart_contract_info_successful(&trc20_info, true));
    assert_eq!(
        classify_solid_contract_info(&trc20_info, true),
        TransactionStatus::Solid
    );

    // Missing Transfer log for TRC20_TRANSFER -> FAILED (even if receipt.result == SUCCESS)
    trc20_info.log.clear();
    assert!(!has_trc20_transfer_log(&trc20_info));
    assert!(!is_smart_contract_info_successful(&trc20_info, true));
    assert_eq!(
        classify_solid_contract_info(&trc20_info, true),
        TransactionStatus::Failed
    );
    // Generic SMART_CONTRACT_CALL without requiring Transfer log -> SOLID
    assert_eq!(
        classify_solid_contract_info(&trc20_info, false),
        TransactionStatus::Solid
    );

    // OUT_OF_ENERGY in receipt -> FAILED
    trc20_info.receipt = Some(protocol::ResourceReceipt {
        result: 10, // OUT_OF_ENERGY
        ..Default::default()
    });
    assert_eq!(
        classify_solid_contract_info(&trc20_info, false),
        TransactionStatus::Failed
    );
}
