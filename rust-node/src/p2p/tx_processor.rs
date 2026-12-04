use crate::p2p::utils::{bytes_to_base58, protocol_transaction_id};
use crate::protocol;
use crate::state::{NodeState, TrackedTx, TransactionStatus};
use prost::Message;
use std::fs::OpenOptions;
use std::io::Write;

/// Main entry point for processing an individual transaction.
///
/// This function identifies the transaction type, parses its parameters, and broadcasts
/// events to subscribers if matches are found. It also handles initial state assignment
/// (Mempool vs Mined).
pub fn process_transaction(
    tx: &protocol::protocol::Transaction,
    state_label: &str,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    let tx_id_bytes = protocol_transaction_id(tx);
    let tx_id = hex::encode(&tx_id_bytes);

    if let Some(raw) = &tx.raw_data {
        let timestamp = raw.timestamp;
        tracing::debug!(
            "[PARSER] Started processing tx: {} (label={})",
            tx_id,
            state_label
        );

        // Determine transaction state for tracking
        let is_mined = state_label == "confirmed";

        // Skip confirmed transactions that failed execution (REVERT, OUT_OF_ENERGY, etc.)
        if is_mined && tx.ret.iter().any(|r| r.ret == 1 || r.contract_ret > 1) {
            tracing::debug!("[PARSER] Skipping failed confirmed tx: {}", tx_id);
            return;
        }

        let current_status = if is_mined {
            TransactionStatus::Mined
        } else {
            TransactionStatus::Mempool
        };

        for contract in &raw.contract {
            let parameter = match contract.parameter.as_ref() {
                Some(p) => p,
                None => {
                    tracing::debug!("Transaction {} has no contract parameter", tx_id);
                    continue;
                }
            };

            // Route based on contract type
            match contract.r#type {
                1 => handle_trx_transfer(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                2 => handle_trc10_transfer(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                31 => handle_smart_contract(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                // Freeze/Unfreeze V1
                11 => handle_resource_v1(
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    true,
                    block_num,
                ),
                12 => handle_resource_v1(
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    false,
                    block_num,
                ),
                // Freeze/Unfreeze V2
                54 => handle_freeze_v2(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                55 => handle_unfreeze_v2(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                // Delegate
                57 => handle_delegate(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                58 => handle_undelegate(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                // Miscellaneous V2 Stake
                56 => handle_withdraw_expire_unfreeze(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                59 => handle_cancel_all_unfreeze_v2(
                    tx,
                    &tx_id,
                    parameter,
                    timestamp,
                    current_status,
                    node_state,
                    block_num,
                ),
                _ => {
                    tracing::debug!(
                        "[PARSER] Skipping unsupported contract type={}",
                        contract.r#type
                    );
                }
            }
        }
    }
}

/// Specific handler for standard TRX (SUN) transfers.
fn handle_trx_transfer(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) = protocol::protocol::TransferContract::decode(&parameter.value as &[u8]) {
        let from_hex = hex::encode(&c.owner_address);
        let to_hex = hex::encode(&c.to_address);
        let from_b58 = bytes_to_base58(&c.owner_address);
        let to_b58 = bytes_to_base58(&c.to_address);

        let details = serde_json::json!({
            "from": from_b58,
            "to": to_b58,
            "amount": c.amount
        });

        let event_json = build_event_json(tx_id, "TRX_TRANSFER", timestamp, status, Some(details));
        let enriched_details = event_json["details"].clone();
        broadcast_event(
            &[
                from_hex.as_str(),
                to_hex.as_str(),
                from_b58.as_str(),
                to_b58.as_str(),
            ],
            event_json,
            node_state,
            tx_id,
            status,
            block_num,
            "TRX_TRANSFER",
            enriched_details,
        );
    }
}

/// Specific handler for TRC10 (`TransferAssetContract`) transfers.
fn handle_trc10_transfer(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) = protocol::protocol::TransferAssetContract::decode(&parameter.value as &[u8]) {
        let from_hex = hex::encode(&c.owner_address);
        let to_hex = hex::encode(&c.to_address);
        let from_b58 = bytes_to_base58(&c.owner_address);
        let to_b58 = bytes_to_base58(&c.to_address);
        let asset_name = String::from_utf8_lossy(&c.asset_name).to_string();

        let details = serde_json::json!({
            "from": from_b58,
            "to": to_b58,
            "asset_name": asset_name,
            "amount": c.amount
        });

        let event_json =
            build_event_json(tx_id, "TRC10_TRANSFER", timestamp, status, Some(details));
        let enriched_details = event_json["details"].clone();
        broadcast_event(
            &[
                from_hex.as_str(),
                to_hex.as_str(),
                from_b58.as_str(),
                to_b58.as_str(),
            ],
            event_json,
            node_state,
            tx_id,
            status,
            block_num,
            "TRC10_TRANSFER",
            enriched_details,
        );
    }
}

/// Convert a big-endian unsigned integer (up to 256-bit) to its exact decimal string.
fn u256_be_to_decimal(bytes: &[u8]) -> String {
    let mut digits = vec![0u8];
    for &byte in bytes {
        let mut carry = byte as u32;
        for d in &mut digits {
            let val = (*d as u32) * 256 + carry;
            *d = (val % 10) as u8;
            carry = val / 10;
        }
        while carry > 0 {
            digits.push((carry % 10) as u8);
            carry /= 10;
        }
    }
    while digits.len() > 1 && *digits.last().unwrap() == 0 {
        digits.pop();
    }
    digits
        .into_iter()
        .rev()
        .map(|d| (b'0' + d) as char)
        .collect()
}

const USDT_CONTRACT_HEX: &str = "41a614f803b6fd780986a42c78ec9c7f77e6ded13c";
// keccak256("Transfer(address,address,uint256)")
const TRC20_TRANSFER_TOPIC: [u8; 32] = [
    0xdd, 0xf2, 0x52, 0xad, 0x1b, 0xe2, 0xc8, 0x9b, 0x69, 0xc2, 0xb0, 0x68, 0xfc, 0x37, 0x8d, 0xaa,
    0x95, 0x2b, 0xa7, 0xf1, 0x63, 0xc4, 0xa1, 0x16, 0x28, 0xf5, 0x5a, 0x4d, 0xf5, 0x23, 0xb3, 0xef,
];

fn normalize_tron_addr_bytes(raw: &[u8]) -> Vec<u8> {
    if raw.len() == 20 {
        let mut out = Vec::with_capacity(21);
        out.push(0x41);
        out.extend_from_slice(raw);
        out
    } else if raw.len() == 32 {
        let mut out = Vec::with_capacity(21);
        out.push(0x41);
        out.extend_from_slice(&raw[12..32]);
        out
    } else {
        raw.to_vec()
    }
}

/// Verify that a finalized native transaction (TRX / TRC-10 / staking) succeeded:
/// `raw_data` must be present and `ret[0]` must report `ret == SUCESS (0)` and
/// `contractRet == SUCCESS (1)`.
pub fn is_native_tx_successful(tx: &protocol::protocol::Transaction) -> bool {
    tx.raw_data.is_some()
        && tx
            .ret
            .first()
            .is_some_and(|r| r.ret == 0 && r.contract_ret == 1)
}

/// Check whether a `TransactionInfo` contains at least one valid TRC-20
/// `Transfer(address,address,uint256)` event log (`0xddf252ad...`).
pub fn has_trc20_transfer_log(info: &protocol::protocol::TransactionInfo) -> bool {
    info.log.iter().any(|log| {
        log.topics.len() == 3
            && log.topics[0].as_slice() == TRC20_TRANSFER_TOPIC
            && log.topics[1].len() >= 20
            && log.topics[2].len() >= 20
            && log.data.len() >= 32
    })
}

/// Verify that a finalized smart-contract `TransactionInfo` succeeded:
/// - `block_number > 0`
/// - `result == SUCESS (0)`
/// - `receipt.result == contractResult::SUCCESS (1)`
/// - If `require_transfer_log` is true (e.g., TRC-20 transfer), at least one
///   `Transfer(address,address,uint256)` log must be present.
pub fn is_smart_contract_info_successful(
    info: &protocol::protocol::TransactionInfo,
    require_transfer_log: bool,
) -> bool {
    if info.block_number <= 0 || info.result != 0 {
        return false;
    }
    let receipt_ok = info.receipt.as_ref().is_some_and(|r| r.result == 1);
    if !receipt_ok {
        return false;
    }
    if require_transfer_log && !has_trc20_transfer_log(info) {
        return false;
    }
    true
}

/// Process a confirmed/finalized `TransactionInfo` (from `WalletSolidity::GetTransactionInfoByBlockNum`)
/// to emit internal TRX/TRC10 transfers and TRC20 `Transfer` event logs executed inside smart contracts
/// (DEX routers, multisend contracts, proxy wallets, etc.).
pub fn process_transaction_info(
    info: &protocol::protocol::TransactionInfo,
    node_state: &NodeState,
    status: TransactionStatus,
) {
    // Only emit events for successful transactions (code::SUCESS = 0)
    // and successful contract execution when receipt is present (contractResult::SUCCESS = 1 or DEFAULT = 0).
    if info.result != 0 {
        return;
    }
    if let Some(receipt) = info.receipt.as_ref() {
        if receipt.result != 0 && receipt.result != 1 {
            return;
        }
    }

    let tx_id = hex::encode(&info.id);
    let block_num = Some(info.block_number as u64);
    let timestamp = info.block_time_stamp;

    // 1. TVM event logs: TRC20 Transfer(address indexed from, address indexed to, uint256 value)
    // Require receipt.result == SUCCESS (1) when receipt is present.
    let trc20_receipt_ok = info.receipt.as_ref().is_none_or(|r| r.result == 1);
    if trc20_receipt_ok {
        for (log_idx, log) in info.log.iter().enumerate() {
            if log.topics.len() == 3
                && log.topics[0].as_slice() == TRC20_TRANSFER_TOPIC
                && log.topics[1].len() >= 20
                && log.topics[2].len() >= 20
                && log.data.len() >= 32
            {
                let contract_bytes = normalize_tron_addr_bytes(&log.address);
                let from_bytes =
                    normalize_tron_addr_bytes(&log.topics[1][log.topics[1].len() - 20..]);
                let to_bytes =
                    normalize_tron_addr_bytes(&log.topics[2][log.topics[2].len() - 20..]);

                let contract_hex = hex::encode(&contract_bytes);
                let from_hex = hex::encode(&from_bytes);
                let to_hex = hex::encode(&to_bytes);

                let contract_b58 = bytes_to_base58(&contract_bytes);
                let from_b58 = bytes_to_base58(&from_bytes);
                let to_b58 = bytes_to_base58(&to_bytes);

                let amount_str = u256_be_to_decimal(&log.data[0..32]);
                let symbol = if contract_hex == USDT_CONTRACT_HEX {
                    "USDT"
                } else {
                    "TRC20"
                };

                let details = serde_json::json!({
                    "from": from_b58,
                    "to": to_b58,
                    "contract_address": contract_b58,
                    "amount": amount_str,
                    "symbol": symbol,
                    "log_index": log_idx,
                    "block_number": info.block_number
                });

                let event_json = build_event_json(
                    &tx_id,
                    "INTERNAL_TRC20_TRANSFER",
                    timestamp,
                    status,
                    Some(details),
                );
                let enriched_details = event_json["details"].clone();
                broadcast_event(
                    &[
                        from_hex.as_str(),
                        to_hex.as_str(),
                        contract_hex.as_str(),
                        from_b58.as_str(),
                        to_b58.as_str(),
                        contract_b58.as_str(),
                    ],
                    event_json,
                    node_state,
                    &tx_id,
                    status,
                    block_num,
                    "INTERNAL_TRC20_TRANSFER",
                    enriched_details,
                );
            }
        }
    }

    // 2. TVM internal transactions: TRX and TRC10 transfers executed by smart contracts
    for (idx, itx) in info.internal_transactions.iter().enumerate() {
        if itx.rejected {
            continue;
        }
        let from_bytes = normalize_tron_addr_bytes(&itx.caller_address);
        let to_bytes = normalize_tron_addr_bytes(&itx.transfer_to_address);
        let from_hex = hex::encode(&from_bytes);
        let to_hex = hex::encode(&to_bytes);
        let from_b58 = bytes_to_base58(&from_bytes);
        let to_b58 = bytes_to_base58(&to_bytes);

        for cv in &itx.call_value_info {
            if cv.call_value <= 0 {
                continue;
            }
            let (tx_type, details) = if cv.token_id.is_empty() {
                (
                    "INTERNAL_TRX_TRANSFER",
                    serde_json::json!({
                        "from": from_b58,
                        "to": to_b58,
                        "amount": cv.call_value,
                        "internal_index": idx,
                        "block_number": info.block_number
                    }),
                )
            } else {
                (
                    "INTERNAL_TRC10_TRANSFER",
                    serde_json::json!({
                        "from": from_b58,
                        "to": to_b58,
                        "token_id": cv.token_id,
                        "amount": cv.call_value,
                        "internal_index": idx,
                        "block_number": info.block_number
                    }),
                )
            };

            let event_json = build_event_json(&tx_id, tx_type, timestamp, status, Some(details));
            let enriched_details = event_json["details"].clone();
            broadcast_event(
                &[
                    from_hex.as_str(),
                    to_hex.as_str(),
                    from_b58.as_str(),
                    to_b58.as_str(),
                ],
                event_json,
                node_state,
                &tx_id,
                status,
                block_num,
                tx_type,
                enriched_details,
            );
        }
    }
}

/// Specific handler for TriggerSmartContract calls (TRC20 transfer, transferFrom, and generic calls).
fn handle_smart_contract(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) = protocol::protocol::TriggerSmartContract::decode(&parameter.value as &[u8]) {
        let contract_hex = hex::encode(&c.contract_address);
        let contract_b58 = bytes_to_base58(&c.contract_address);
        let owner_hex = hex::encode(&c.owner_address);
        let owner_b58 = bytes_to_base58(&c.owner_address);
        let symbol = if contract_hex == USDT_CONTRACT_HEX {
            "USDT"
        } else {
            "TRC20"
        };
        let selector = if c.data.len() >= 4 {
            Some(&c.data[0..4])
        } else {
            None
        };

        if selector == Some(&[0xa9, 0x05, 0x9c, 0xbb][..]) && c.data.len() >= 68 {
            // transfer(address to, uint256 value)
            if contract_hex == USDT_CONTRACT_HEX {
                node_state
                    .stats_usdt
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }

            let mut to_vec = vec![0x41u8];
            to_vec.extend_from_slice(&c.data[16..36]);
            let to_hex = hex::encode(&to_vec);
            let to_b58 = bytes_to_base58(&to_vec);
            let amount_str = u256_be_to_decimal(&c.data[36..68]);

            let details = serde_json::json!({
                "from": owner_b58,
                "to": to_b58,
                "contract_address": contract_b58,
                "amount": amount_str,
                "symbol": symbol
            });

            let event_json =
                build_event_json(tx_id, "TRC20_TRANSFER", timestamp, status, Some(details));
            let enriched_details = event_json["details"].clone();
            broadcast_event(
                &[
                    owner_hex.as_str(),
                    to_hex.as_str(),
                    contract_hex.as_str(),
                    owner_b58.as_str(),
                    to_b58.as_str(),
                    contract_b58.as_str(),
                ],
                event_json,
                node_state,
                tx_id,
                status,
                block_num,
                "TRC20_TRANSFER",
                enriched_details,
            );
        } else if selector == Some(&[0x23, 0xb8, 0x72, 0xdd][..]) && c.data.len() >= 100 {
            // transferFrom(address from, address to, uint256 value)
            if contract_hex == USDT_CONTRACT_HEX {
                node_state
                    .stats_usdt
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }

            let mut from_vec = vec![0x41u8];
            from_vec.extend_from_slice(&c.data[16..36]);
            let from_hex = hex::encode(&from_vec);
            let from_b58 = bytes_to_base58(&from_vec);

            let mut to_vec = vec![0x41u8];
            to_vec.extend_from_slice(&c.data[48..68]);
            let to_hex = hex::encode(&to_vec);
            let to_b58 = bytes_to_base58(&to_vec);
            let amount_str = u256_be_to_decimal(&c.data[68..100]);

            let details = serde_json::json!({
                "from": from_b58,
                "to": to_b58,
                "spender": owner_b58,
                "contract_address": contract_b58,
                "amount": amount_str,
                "symbol": symbol
            });

            let event_json =
                build_event_json(tx_id, "TRC20_TRANSFER", timestamp, status, Some(details));
            let enriched_details = event_json["details"].clone();
            broadcast_event(
                &[
                    from_hex.as_str(),
                    to_hex.as_str(),
                    owner_hex.as_str(),
                    contract_hex.as_str(),
                    from_b58.as_str(),
                    to_b58.as_str(),
                    owner_b58.as_str(),
                    contract_b58.as_str(),
                ],
                event_json,
                node_state,
                tx_id,
                status,
                block_num,
                "TRC20_TRANSFER",
                enriched_details,
            );
        } else if c.call_value > 0 || c.call_token_value > 0 {
            // Direct TRX or TRC10 value transfer into a smart contract (fallback/payable call)
            let method_selector = selector.map(hex::encode).unwrap_or_default();
            let details = serde_json::json!({
                "from": owner_b58,
                "to": contract_b58,
                "contract_address": contract_b58,
                "call_value": c.call_value,
                "call_token_value": c.call_token_value,
                "token_id": c.token_id,
                "method_selector": method_selector
            });
            let event_json = build_event_json(
                tx_id,
                "SMART_CONTRACT_CALL",
                timestamp,
                status,
                Some(details),
            );
            let enriched_details = event_json["details"].clone();
            broadcast_event(
                &[
                    owner_hex.as_str(),
                    contract_hex.as_str(),
                    owner_b58.as_str(),
                    contract_b58.as_str(),
                ],
                event_json,
                node_state,
                tx_id,
                status,
                block_num,
                "SMART_CONTRACT_CALL",
                enriched_details,
            );
        }
    }
}

/// Specific handler for Resource V1 (Freeze/Unfreeze) operations.
fn handle_resource_v1(
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    is_freeze: bool,
    block_num: Option<u64>,
) {
    let tx_type = if is_freeze {
        "FREEZE_V1"
    } else {
        "UNFREEZE_V1"
    };
    if is_freeze {
        if let Ok(c) = protocol::protocol::FreezeBalanceContract::decode(&parameter.value as &[u8])
        {
            let from_b58 = bytes_to_base58(&c.owner_address);
            let to_b58 = bytes_to_base58(&c.receiver_address);
            let details = serde_json::json!({ "owner": from_b58, "receiver": to_b58 });
            let event = build_event_json(tx_id, tx_type, timestamp, status, Some(details));
            let enriched_details = event["details"].clone();
            broadcast_event(
                &[
                    hex::encode(&c.owner_address).as_str(),
                    hex::encode(&c.receiver_address).as_str(),
                    from_b58.as_str(),
                    to_b58.as_str(),
                ],
                event,
                node_state,
                tx_id,
                status,
                block_num,
                tx_type,
                enriched_details,
            );
        }
    } else {
        if let Ok(c) =
            protocol::protocol::UnfreezeBalanceContract::decode(&parameter.value as &[u8])
        {
            let from_b58 = bytes_to_base58(&c.owner_address);
            let details = serde_json::json!({ "owner": from_b58 });
            let event = build_event_json(tx_id, tx_type, timestamp, status, Some(details));
            let enriched_details = event["details"].clone();
            broadcast_event(
                &[hex::encode(&c.owner_address).as_str(), from_b58.as_str()],
                event,
                node_state,
                tx_id,
                status,
                block_num,
                tx_type,
                enriched_details,
            );
        }
    }
}

fn handle_freeze_v2(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) = protocol::protocol::FreezeBalanceV2Contract::decode(&parameter.value as &[u8]) {
        let from_b58 = bytes_to_base58(&c.owner_address);
        let details = serde_json::json!({ "owner": from_b58 });
        let event = build_event_json(tx_id, "FREEZE_V2", timestamp, status, Some(details));
        let enriched_details = event["details"].clone();
        broadcast_event(
            &[hex::encode(&c.owner_address).as_str(), from_b58.as_str()],
            event,
            node_state,
            tx_id,
            status,
            block_num,
            "FREEZE_V2",
            enriched_details,
        );
    }
}

fn handle_unfreeze_v2(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) = protocol::protocol::UnfreezeBalanceV2Contract::decode(&parameter.value as &[u8])
    {
        let from_b58 = bytes_to_base58(&c.owner_address);
        let details = serde_json::json!({ "owner": from_b58 });
        let event = build_event_json(tx_id, "UNFREEZE_V2", timestamp, status, Some(details));
        let enriched_details = event["details"].clone();
        broadcast_event(
            &[hex::encode(&c.owner_address).as_str(), from_b58.as_str()],
            event,
            node_state,
            tx_id,
            status,
            block_num,
            "UNFREEZE_V2",
            enriched_details,
        );
    }
}

fn resource_code_to_str(code: i32) -> &'static str {
    match code {
        0 => "BANDWIDTH",
        1 => "ENERGY",
        2 => "TRON_POWER",
        _ => "UNKNOWN",
    }
}

fn handle_delegate(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) = protocol::protocol::DelegateResourceContract::decode(&parameter.value as &[u8]) {
        let from_b58 = bytes_to_base58(&c.owner_address);
        let to_b58 = bytes_to_base58(&c.receiver_address);
        let resource_str = resource_code_to_str(c.resource);
        let details = serde_json::json!({ "owner": from_b58, "receiver": to_b58, "resource": resource_str, "amount": c.balance });
        let event = build_event_json(tx_id, "DELEGATE_RESOURCE", timestamp, status, Some(details));
        let enriched_details = event["details"].clone();
        broadcast_event(
            &[
                hex::encode(&c.owner_address).as_str(),
                hex::encode(&c.receiver_address).as_str(),
                from_b58.as_str(),
                to_b58.as_str(),
            ],
            event,
            node_state,
            tx_id,
            status,
            block_num,
            "DELEGATE_RESOURCE",
            enriched_details,
        );
    }
}

fn handle_undelegate(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) = protocol::protocol::UnDelegateResourceContract::decode(&parameter.value as &[u8])
    {
        let from_b58 = bytes_to_base58(&c.owner_address);
        let to_b58 = bytes_to_base58(&c.receiver_address);
        let resource_str = resource_code_to_str(c.resource);
        let details = serde_json::json!({ "owner": from_b58, "receiver": to_b58, "resource": resource_str, "amount": c.balance });
        let event = build_event_json(
            tx_id,
            "UNDELEGATE_RESOURCE",
            timestamp,
            status,
            Some(details),
        );
        let enriched_details = event["details"].clone();
        broadcast_event(
            &[
                hex::encode(&c.owner_address).as_str(),
                hex::encode(&c.receiver_address).as_str(),
                from_b58.as_str(),
                to_b58.as_str(),
            ],
            event,
            node_state,
            tx_id,
            status,
            block_num,
            "UNDELEGATE_RESOURCE",
            enriched_details,
        );
    }
}

fn handle_withdraw_expire_unfreeze(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) =
        protocol::protocol::WithdrawExpireUnfreezeContract::decode(&parameter.value as &[u8])
    {
        let from_b58 = bytes_to_base58(&c.owner_address);
        let details = serde_json::json!({ "owner": from_b58 });
        let event = build_event_json(
            tx_id,
            "WITHDRAW_EXPIRE_UNFREEZE",
            timestamp,
            status,
            Some(details),
        );
        let enriched_details = event["details"].clone();
        broadcast_event(
            &[hex::encode(&c.owner_address).as_str(), from_b58.as_str()],
            event,
            node_state,
            tx_id,
            status,
            block_num,
            "WITHDRAW_EXPIRE_UNFREEZE",
            enriched_details,
        );
    }
}

fn handle_cancel_all_unfreeze_v2(
    _tx: &protocol::protocol::Transaction,
    tx_id: &str,
    parameter: &prost_types::Any,
    timestamp: i64,
    status: TransactionStatus,
    node_state: &NodeState,
    block_num: Option<u64>,
) {
    if let Ok(c) =
        protocol::protocol::CancelAllUnfreezeV2Contract::decode(&parameter.value as &[u8])
    {
        let from_b58 = bytes_to_base58(&c.owner_address);
        let details = serde_json::json!({ "owner": from_b58 });
        let event = build_event_json(
            tx_id,
            "CANCEL_ALL_UNFREEZE_V2",
            timestamp,
            status,
            Some(details),
        );
        let enriched_details = event["details"].clone();
        broadcast_event(
            &[hex::encode(&c.owner_address).as_str(), from_b58.as_str()],
            event,
            node_state,
            tx_id,
            status,
            block_num,
            "CANCEL_ALL_UNFREEZE_V2",
            enriched_details,
        );
    }
}

fn build_event_json(
    tx_id: &str,
    tx_type: &str,
    timestamp: i64,
    status: TransactionStatus,
    details: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut result = serde_json::json!({
        "txid": tx_id,
        "type": tx_type,
        "status": status.as_str(),
    });

    if let Some(mut d) = details {
        if let Some(obj) = d.as_object_mut() {
            obj.insert("timestamp".to_string(), serde_json::json!(timestamp));
        }
        result
            .as_object_mut()
            .unwrap()
            .insert("details".to_string(), d);
    }

    result
}

#[allow(clippy::too_many_arguments)]
fn broadcast_event(
    addrs: &[&str],
    json: serde_json::Value,
    node_state: &NodeState,
    tx_id: &str,
    status: TransactionStatus,
    block_num: Option<u64>,
    tx_type: &str,
    details: serde_json::Value,
) {
    let json_str = json.to_string();
    log_to_file(&json_str);

    let event = crate::api::api_proto::TransactionEvent {
        transaction_json: json_str,
    };

    let notified = node_state.notify_subscribers(addrs, event);

    if notified {
        let mut needs_insert = false;
        if let Some(mut tracked) = node_state.tracked_txs.get_mut(tx_id) {
            if tracked.status == TransactionStatus::Mempool && status == TransactionStatus::Mined {
                tracked.status = status;
                tracked.block_num = block_num;
                tracked.details = details.clone();
            } else if tracked.block_num.is_none() && block_num.is_some() {
                tracked.block_num = block_num;
                tracked.details = details.clone();
            }
        } else {
            needs_insert = true;
        }

        if needs_insert {
            node_state.tracked_txs.insert(
                tx_id.to_string(),
                TrackedTx {
                    hash: hex::decode(tx_id).unwrap_or_default(),
                    status,
                    first_seen: std::time::Instant::now(),
                    block_num,
                    tx_type: tx_type.to_string(),
                    notify_addresses: addrs.iter().map(|s| s.to_string()).collect(),
                    details,
                },
            );
        }
    }
}

fn log_to_file(line: &str) {
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .open("transactions.log")
    {
        let _ = writeln!(file, "{}", line);
    }
}
