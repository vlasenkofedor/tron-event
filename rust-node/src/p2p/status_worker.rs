use crate::p2p::tx_processor::{
    is_native_tx_successful, is_smart_contract_info_successful, process_transaction_info,
};
use crate::protocol::protocol::wallet_client::WalletClient;
use crate::protocol::protocol::wallet_solidity_client::WalletSolidityClient;
use crate::protocol::protocol::{
    BlockInventory, BytesMessage, EmptyMessage, NumberMessage, Transaction, TransactionInfo,
};
use crate::state::{NodeState, TrackedTx, TransactionStatus};
use futures::stream::{self, StreamExt};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout, Duration};
use tracing::{error, info, warn};

/// Classify a finalized native transaction (TRX / TRC-10 / staking) returned by
/// `WalletSolidity::GetTransactionById` once `tx.block_num <= solidified_num`.
pub fn classify_solid_native_tx(tx: &Transaction) -> TransactionStatus {
    if tx.raw_data.is_none() {
        TransactionStatus::Orphaned
    } else if is_native_tx_successful(tx) {
        TransactionStatus::Solid
    } else {
        TransactionStatus::Failed
    }
}

/// Classify a finalized smart-contract transaction returned by
/// `WalletSolidity::GetTransactionInfoById` once `tx.block_num <= solidified_num`.
pub fn classify_solid_contract_info(
    info: &TransactionInfo,
    require_transfer_log: bool,
) -> TransactionStatus {
    if info.block_number <= 0 {
        TransactionStatus::Orphaned
    } else if is_smart_contract_info_successful(info, require_transfer_log) {
        TransactionStatus::Solid
    } else {
        TransactionStatus::Failed
    }
}

fn is_contract_tx_type(tx_type: &str) -> bool {
    matches!(
        tx_type,
        "TRC20_TRANSFER"
            | "SMART_CONTRACT_CALL"
            | "INTERNAL_TRC20_TRANSFER"
            | "INTERNAL_TRX_TRANSFER"
            | "INTERNAL_TRC10_TRANSFER"
    )
}

/// Start the background status worker.
///
/// Runs three concurrent tasks:
/// 1. Heartbeat logging (chain head, peer count, tracking stats)
/// 2. Gap filler & periodic block-window poller
/// 3. Finality worker:
///    - When `node_grpc_url` is configured (`Some`), verifies finality strictly
///      via `WalletSolidity` (`GetNowBlock`, `GetTransactionById`,
///      `GetTransactionInfoById`) and scans finalized blocks with
///      `GetTransactionInfoByBlockNum` for smart-contract internal transfers.
///    - When `node_grpc_url` is `None`, derives `SOLID` locally once the chain
///      has built `solid_depth` blocks on top of the transaction.
pub async fn start_status_worker(
    state: Arc<NodeState>,
    solid_depth: u64,
    node_grpc_url: Option<String>,
) {
    match &node_grpc_url {
        Some(url) => info!(
            "Starting Status Worker (WalletSolidity mode: {}, fallback solid depth: {})",
            url, solid_depth
        ),
        None => info!(
            "Starting Status Worker (local chain only, solid depth: {})",
            solid_depth
        ),
    }

    // Task 1: Heartbeat logging (Now with Peer Count)
    let state_h = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        loop {
            interval.tick().await;
            let (seq_head, _) = state_h.last_block();
            let _gossip_head = state_h.head_gossip_num.load(Ordering::SeqCst);
            let tracking = state_h.tracked_txs.len();
            let _gaps = state_h.pending_gaps.lock().len();
            let peers = state_h.active_peers.len();
            let notified = state_h.stats_notified.load(Ordering::Relaxed);
            let notify_calls = state_h.stats_notify_calls.load(Ordering::Relaxed);
            let subscribers = state_h.subscribers.len();

            info!(
                "[HEARTBEAT] Sync Status: OK, Head: {}, Peers: {}, Tracking: {}, Subs: {}, Notified: {}/{}",
                seq_head, peers, tracking, subscribers, notified, notify_calls
            );
        }
    });

    // Task 2: Advanced Gap Sync Worker (Broadcasts with Logarithmic locators)
    let state_g = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(3000));
        let mut last_poll = std::time::Instant::now() - Duration::from_secs(60);
        loop {
            interval.tick().await;
            let gaps_count = { state_g.pending_gaps.lock().len() };

            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let last = state_g.last_sync_request_time.load(Ordering::SeqCst);

            // Minimum interval between two sync broadcasts (3s).
            if now.saturating_sub(last) < 3000 {
                continue;
            }

            if gaps_count > 0 {
                if let Some(locators) = state_g.get_gap_locators() {
                    let ids = locators
                        .into_iter()
                        .map(|(num, hash_hex)| {
                            crate::protocol::protocol::block_inventory::BlockId {
                                hash: hex::decode(hash_hex).unwrap_or_default(),
                                number: num as i64,
                            }
                        })
                        .collect();

                    let sync_req = BlockInventory { ids, r#type: 0 };
                    state_g.last_sync_request_time.store(now, Ordering::SeqCst);
                    info!(
                        "[GAP_FILLER] Broadcasting Sync with Logarithmic Locators (Gaps: {})",
                        gaps_count
                    );
                    let _ = state_g.sync_commands.send(sync_req);
                }
            } else if last_poll.elapsed() >= Duration::from_secs(3) {
                let locators = state_g.get_locators(10);
                let ids = locators
                    .into_iter()
                    .map(|(num, hash_hex)| crate::protocol::protocol::block_inventory::BlockId {
                        hash: hex::decode(hash_hex).unwrap_or_default(),
                        number: num as i64,
                    })
                    .collect();

                let sync_req = BlockInventory { ids, r#type: 0 };
                state_g.last_sync_request_time.store(now, Ordering::SeqCst);
                last_poll = std::time::Instant::now();
                let _ = state_g.sync_commands.send(sync_req);
            }
        }
    });

    // Task 3: Finality & internal smart-contract transfer loop
    if let Some(grpc_url) = node_grpc_url {
        let state_s = state.clone();
        tokio::spawn(async move {
            run_solidity_finality_loop(state_s, grpc_url).await;
        });
    } else {
        let state_c = state.clone();
        tokio::spawn(async move {
            loop {
                let (head, _) = state_c.last_block();
                let solid_num = solid_threshold(head, solid_depth);

                let ready: Vec<(String, TrackedTx)> = state_c
                    .tracked_txs
                    .iter()
                    .filter(|entry| is_solid(entry.value().block_num, solid_num))
                    .map(|entry| (entry.key().clone(), entry.value().clone()))
                    .collect();

                for (txid, mut tracked) in ready {
                    tracked.status = TransactionStatus::Solid;
                    state_c.tracked_txs.remove(&txid);
                    broadcast_status_update(&txid, &tracked, &state_c);
                }

                sleep(Duration::from_secs(5)).await;
            }
        });
    }
}

async fn run_solidity_finality_loop(state: Arc<NodeState>, grpc_url: String) {
    let endpoint = format!("http://{}", grpc_url);
    let mut clients: Option<(
        WalletClient<tonic::transport::Channel>,
        WalletSolidityClient<tonic::transport::Channel>,
    )> = None;
    let mut last_scanned_solid_block: u64 = 0;

    loop {
        if clients.is_none() {
            match tonic::transport::Endpoint::from_shared(endpoint.clone())
                .map_err(|e| e.to_string())
            {
                Ok(ep) => match ep.connect().await {
                    Ok(channel) => {
                        info!("Connected to Tron gRPC & WalletSolidity ({})", grpc_url);
                        clients = Some((
                            WalletClient::new(channel.clone()),
                            WalletSolidityClient::new(channel),
                        ));
                    }
                    Err(e) => {
                        error!(
                            "Failed to connect to Tron gRPC ({}): {} — retrying in 5s",
                            grpc_url, e
                        );
                        sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                },
                Err(e) => {
                    error!("Invalid Tron gRPC endpoint ({}): {}", grpc_url, e);
                    sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }
        }

        let (wallet_client, solidity_client) = clients.as_mut().unwrap();

        // 1. Fetch true finalized height from WalletSolidity::GetNowBlock
        let solidified_num: Option<u64> = match timeout(
            Duration::from_secs(3),
            solidity_client.get_now_block(EmptyMessage {}),
        )
        .await
        {
            Ok(Ok(resp)) => resp
                .into_inner()
                .block_header
                .and_then(|h| h.raw_data)
                .map(|r| r.number as u64),
            Ok(Err(status)) => {
                warn!("WalletSolidity::get_now_block error: {} — reconnecting", status);
                clients = None;
                sleep(Duration::from_secs(5)).await;
                continue;
            }
            Err(_) => None,
        };

        // 2. Scan newly solidified blocks for smart-contract internal TRX/TRC10 transfers
        // and TRC20 Transfer event logs directly from finalized state.
        if let Some(solid_num) = solidified_num {
            if last_scanned_solid_block == 0 {
                last_scanned_solid_block = solid_num;
            } else if !state.subscribers.is_empty() && solid_num > last_scanned_solid_block {
                let start_block = if solid_num - last_scanned_solid_block > 50 {
                    solid_num - 50
                } else {
                    last_scanned_solid_block + 1
                };
                for bn in start_block..=solid_num {
                    let req = NumberMessage { num: bn as i64 };
                    match timeout(
                        Duration::from_secs(3),
                        solidity_client.get_transaction_info_by_block_num(req),
                    )
                    .await
                    {
                        Ok(Ok(resp)) => {
                            for info in &resp.into_inner().transaction_info {
                                process_transaction_info(info, &state, TransactionStatus::Solid);
                            }
                            last_scanned_solid_block = bn;
                        }
                        Ok(Err(e)) => {
                            error!(
                                "WalletSolidity::get_transaction_info_by_block_num({}) error: {}",
                                bn, e
                            );
                            break;
                        }
                        Err(_) => break,
                    }
                }
            } else if solid_num > last_scanned_solid_block {
                last_scanned_solid_block = solid_num;
            }
        }

        // 3. Advance tracked transactions:
        //    - Mempool -> Mined via Wallet::GetTransactionInfoById
        //    - Mined -> Solid/Failed/Orphaned strictly via WalletSolidity once block_num <= solid_num
        let tracked_list: Vec<(String, TrackedTx)> = state
            .tracked_txs
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect();

        if !tracked_list.is_empty() {
            let wallet_clone = wallet_client.clone();
            let solidity_clone = solidity_client.clone();
            let results = stream::iter(tracked_list)
                .map(|(txid, mut tracked)| {
                    let mut wallet_inner = wallet_clone.clone();
                    let mut solidity_inner = solidity_clone.clone();
                    async move {
                        let mut update: Option<TrackedTx> = None;
                        let mut remove = false;

                        if let Some(bn) = tracked.block_num {
                            if let Some(solid_num) = solidified_num {
                                if bn <= solid_num {
                                    let req = BytesMessage {
                                        value: tracked.hash.clone(),
                                    };
                                    let verified_status = if is_contract_tx_type(&tracked.tx_type) {
                                        match timeout(
                                            Duration::from_secs(3),
                                            solidity_inner.get_transaction_info_by_id(req),
                                        )
                                        .await
                                        {
                                            Ok(Ok(resp)) => Some(classify_solid_contract_info(
                                                &resp.into_inner(),
                                                tracked.tx_type == "TRC20_TRANSFER",
                                            )),
                                            _ => None,
                                        }
                                    } else {
                                        match timeout(
                                            Duration::from_secs(3),
                                            solidity_inner.get_transaction_by_id(req),
                                        )
                                        .await
                                        {
                                            Ok(Ok(resp)) => {
                                                Some(classify_solid_native_tx(&resp.into_inner()))
                                            }
                                            _ => None,
                                        }
                                    };

                                    if let Some(final_status) = verified_status {
                                        tracked.status = final_status;
                                        update = Some(tracked.clone());
                                        remove = true;
                                    }
                                }
                            }
                        } else {
                            let req = BytesMessage {
                                value: tracked.hash.clone(),
                            };
                            if let Ok(Ok(resp)) = timeout(
                                Duration::from_secs(3),
                                wallet_inner.get_transaction_info_by_id(req),
                            )
                            .await
                            {
                                let info = resp.into_inner();
                                if info.block_number > 0 {
                                    tracked.status = TransactionStatus::Mined;
                                    tracked.block_num = Some(info.block_number as u64);
                                    update = Some(tracked.clone());
                                }
                            } else if tracked.first_seen.elapsed() > Duration::from_secs(600) {
                                remove = true;
                            }
                        }
                        (txid, update, remove)
                    }
                })
                .buffer_unordered(20)
                .collect::<Vec<(String, Option<TrackedTx>, bool)>>()
                .await;

            for (txid, update, remove) in results {
                if let Some(t) = update {
                    state.tracked_txs.insert(txid.clone(), t.clone());
                    broadcast_status_update(&txid, &t, &state);
                }
                if remove {
                    state.tracked_txs.remove(&txid);
                }
            }
        }
        sleep(Duration::from_secs(5)).await;
    }
}

/// Highest block number whose transactions are considered final at `head`.
///
/// Saturates at zero while the chain is shorter than `depth`, so the node can
/// start syncing at genesis without underflowing.
#[must_use]
fn solid_threshold(head: u64, depth: u64) -> u64 {
    head.saturating_sub(depth)
}

/// Whether a transaction is final at the given finality threshold.
///
/// Transactions without a block number (still in the mempool) are never final.
#[must_use]
fn is_solid(block_num: Option<u64>, solid_num: u64) -> bool {
    block_num.is_some_and(|block_num| block_num <= solid_num)
}

fn broadcast_status_update(txid: &str, tracked: &crate::state::TrackedTx, state: &NodeState) {
    let event_json = serde_json::json!({
        "txid": txid,
        "type": tracked.tx_type,
        "status": tracked.status.as_str(),
        "update_type": "STATUS_CHANGE",
        "details": tracked.details
    });
    let event = crate::api::api_proto::TransactionEvent {
        transaction_json: event_json.to_string(),
    };
    let addrs_ref: Vec<&str> = tracked
        .notify_addresses
        .iter()
        .map(|s| s.as_str())
        .collect();
    state.notify_subscribers(&addrs_ref, event);
}

#[cfg(test)]
mod tests {
    use super::{is_solid, solid_threshold};

    #[test]
    fn solid_threshold_uses_configured_depth() {
        assert_eq!(solid_threshold(1_000, 20), 980);
        assert_eq!(solid_threshold(1_000, 19), 981);
        assert_eq!(solid_threshold(1_000, 1), 999);
    }

    #[test]
    fn solid_threshold_saturates_near_genesis() {
        assert_eq!(solid_threshold(0, 20), 0);
        assert_eq!(solid_threshold(5, 20), 0);
        assert_eq!(solid_threshold(20, 20), 0);
        assert_eq!(solid_threshold(21, 20), 1);
    }

    #[test]
    fn is_solid_at_or_below_threshold() {
        assert!(is_solid(Some(980), 980));
        assert!(is_solid(Some(900), 980));
    }

    #[test]
    fn is_solid_rejects_above_threshold() {
        assert!(!is_solid(Some(981), 980));
    }

    #[test]
    fn is_solid_rejects_mempool_transactions() {
        assert!(!is_solid(None, 980));
    }
}
