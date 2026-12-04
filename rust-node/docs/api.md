# Tron Node API Documentation

This document describes the gRPC API, address normalization, event types, and finality lifecycle for the Tron Transaction Monitoring Node.

## Overview

The node monitors the Tron P2P network in real-time for low-latency mempool/block ingestion and verifies finality and internal smart-contract transfers via Tron's **Solidity API** (`WalletSolidity`), pushing JSON events to subscribers over a gRPC bidirectional stream backed by an **unbounded per-session channel** (no burst drops).

## gRPC Service

**Service**: `api.NodeApi`  
**Method**: `Subscribe` (Bidirectional Stream)

### Request (`SubscriptionAction`)
```protobuf
message SubscriptionAction {
  enum Action {
    ADD = 0;
    REMOVE = 1;
  }
  Action action = 1;
  repeated string addresses = 2; // Base58 (T...), 42-char hex (41...), 40-char hex, or 0x-prefixed hex
}
```

#### Address Normalization
- `T...` (Base58): preserved as-is.
- `41...` (42 hex chars): normalized to lowercase.
- `0x...` (42 chars) or 40 hex chars (EVM format): `0x` stripped, `41` prefix added, normalized to lowercase.

### Response (`TransactionEvent`)
```protobuf
message TransactionEvent {
  string transaction_json = 1;
}
```

## JSON Event Schema

### 1. Transaction Detection Events
Sent immediately when a transaction is detected in P2P mempool (`PENDING_MEMPOOL`), included in a P2P block (`MINED`), or extracted from a finalized block via `WalletSolidity::GetTransactionInfoByBlockNum` (`SOLID`).

**Common Fields**:
- `txid`: Full transaction hash (hex).
- `type`: Event type (see table below).
- `status`: `PENDING_MEMPOOL`, `MINED`, or `SOLID`.
- `details`: Type-specific payload including `timestamp` (Unix ms).

| Event `type` | Source | Description |
| :--- | :--- | :--- |
| `TRX_TRANSFER` | P2P (`TransferContract`) | Native TRX transfer (`from`, `to`, `amount` in SUN) |
| `TRC10_TRANSFER` | P2P (`TransferAssetContract`) | Native TRC-10 transfer (`from`, `to`, `asset_name`, `amount`) |
| `TRC20_TRANSFER` | P2P (`TriggerSmartContract`) | Direct `transfer` (`0xa9059cbb`) and `transferFrom` (`0x23b872dd`) with exact `uint256` decimal `amount` |
| `SMART_CONTRACT_CALL` | P2P (`TriggerSmartContract`) | Payable smart-contract call with `call_value > 0` or `call_token_value > 0` |
| `INTERNAL_TRC20_TRANSFER` | `WalletSolidity` (`info.log`) | Finalized TRC-20 `Transfer` event log executed inside any smart contract (DEX, multisend, proxy) |
| `INTERNAL_TRX_TRANSFER` | `WalletSolidity` (`internal_transactions`) | Finalized internal TRX transfer executed by a smart contract |
| `INTERNAL_TRC10_TRANSFER` | `WalletSolidity` (`internal_transactions`) | Finalized internal TRC-10 transfer executed by a smart contract |
| `FREEZE_V1` / `UNFREEZE_V1` / `FREEZE_V2` / `UNFREEZE_V2` / `DELEGATE_RESOURCE` / `UNDELEGATE_RESOURCE` / `WITHDRAW_EXPIRE_UNFREEZE` / `CANCEL_ALL_UNFREEZE_V2` | P2P | Staking & resource delegation contracts |

### 2. Status Change (`STATUS_CHANGE`)
Sent when a tracked transaction transitions to a new lifecycle state.

**Fields**:
- `txid`: Transaction hash.
- `type`: Original transaction type.
- `status`: `MINED`, `SOLID`, `FAILED`, or `ORPHANED`.
- `update_type`: Always `"STATUS_CHANGE"`.
- `details`: Transaction metadata.

## Lifecycle States

| Status | Terminal? | Description |
| :--- | :---: | :--- |
| `PENDING_MEMPOOL` | No | Transaction seen in P2P gossip before block inclusion. |
| `MINED` | No | Transaction included in a block (not yet irreversible). |
| `SOLID` | **Yes** | Verified via `WalletSolidity` (`block_num <= solidified_num`, `contractRet == SUCCESS` for TRX/TRC-10, `receipt.result == SUCCESS` + `Transfer` log for TRC-20). Safe to credit. |
| `FAILED` | **Yes** | Included in a finalized block, but execution failed (`REVERT`, `OUT_OF_ENERGY`, or missing `Transfer` log). Do **not** credit. |
| `ORPHANED` | **Yes** | Block height reached finality in `WalletSolidity`, but the transaction does not exist on the canonical chain (dropped by re-org). Do **not** credit. |

> [!IMPORTANT]
> Only credit user balances after receiving `SOLID`. See [Fork Detection & Solidity Finality](fork_detection.md) for the exact verification algorithm.
