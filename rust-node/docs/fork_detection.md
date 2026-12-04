# Fork Detection, Re-org Protection & Solidity API Finality

This document explains how the Tron Event Node handles blockchain reorganizations (forks) and guarantees cryptographic finality (`SOLID` status) without false positives.

## The Re-org Problem

In a DPoS network like Tron, 27 Super Representatives (SRs) produce blocks in rounds (one block every 3 seconds). Occasionally, two blocks are produced at the same height or a validator misses its slot, causing a temporary split (micro-fork of 1–2 blocks).

If a transaction is seen in a block that is later orphaned (discarded in favor of the canonical chain), it must **never** be promoted to `SOLID`.

## Why `currentBlock - txBlock >= 19` Is Unsafe

A naive block-depth check (`currentBlock - txBlock >= 19` or `20`) can falsely mark an unfinalized transaction as `SOLID`:

1. **SR Round Shuffling (Duplicate Signers)**: At the end of a 27-block round (or during the 6-hour maintenance period), the SR schedule is reshuffled. The same SR can produce a block at the end of Round N and again at the start of Round N+1. As a result, 19 consecutive blocks may contain only **18 unique SR signatures**, requiring 20–22+ blocks for true finality.
2. **Missed Slots & Micro-Forks**: Missing 3-second slots and 1–2 block re-orgs make static height offsets unreliable.
3. **Orphaned Block Height Collision**: Even comparing `tx.blockNumber <= solidBlock.number` alone is unsafe if `tx.blockNumber` came from P2P gossip or `/wallet/*`, because an orphaned transaction at height `H` would still satisfy `H <= solidBlock.number` once the canonical chain passes `H`.

## Chain-Aware P2P Tracking (`NodeState`)

The node maintains a rolling history of the last 100 block headers (`number`, `hash`, `parent_hash`) in memory and persists them to `height.txt`:

1. **Extension**: If `num == tip.number + 1` and `parent_hash == tip.hash`, the block is appended.
2. **Re-org / Rollback**: If `parent_hash` matches an earlier block in the rolling history and `num >= tip.number`, the node truncates orphaned blocks back to the common ancestor and switches to the canonical branch (logged as `[CHAIN] Re-org detected`).
3. **Gap Detection**: If `num > tip.number + 1`, missing heights are recorded in `pending_gaps` and fetched via logarithmic block locators (`SyncBlockChain`).

## Hybrid Solidity API Verification (`WalletSolidity`)

Instead of relying on static block depth, `status_worker` uses `WalletSolidityClient` (`/walletsolidity/*`), where `java-tron` internally tracks **19 unique SR confirmations**:

1. **Track True Solidified Height**: Periodically call `WalletSolidity::GetNowBlock` to obtain `solidified_num`.
2. **Avoid Redundant RPC Calls**: Tracked `MINED` transactions are not queried against `WalletSolidity` while `tx.block_num > solidified_num`.
3. **Final Verification Once `tx.block_num <= solidified_num`**:
   - **Native transfers (`TRX_TRANSFER`, `TRC10_TRANSFER`, staking)**:
     - Calls `WalletSolidity::GetTransactionById`.
     - Empty response (`raw_data == None`) → **`ORPHANED`** (dropped by re-org).
     - `ret[0].ret == SUCESS (0)` and `ret[0].contractRet == SUCCESS (1)` → **`SOLID`**.
     - Any other execution status → **`FAILED`**.
   - **Smart contracts & TRC-20 (`TRC20_TRANSFER`, `SMART_CONTRACT_CALL`)**:
     - Calls `WalletSolidity::GetTransactionInfoById`.
     - Empty response (`block_number <= 0`) → **`ORPHANED`**.
     - Requires `result == SUCESS (0)` **and** `receipt.result == SUCCESS (1)` (rejects `REVERT`, `OUT_OF_ENERGY`, etc.).
     - For `TRC20_TRANSFER`, additionally requires a valid `Transfer(address,address,uint256)` event log (`0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef`) in `info.log`.
     - If any check fails → **`FAILED`**.
4. **Finalized Smart-Contract Internal Transfers**:
   - As `solidified_num` advances, `status_worker` scans `WalletSolidity::GetTransactionInfoByBlockNum` to emit `INTERNAL_TRC20_TRANSFER`, `INTERNAL_TRX_TRANSFER`, and `INTERNAL_TRC10_TRANSFER` directly from finalized state (`SOLID`), filtering out failed receipts and rejected internal calls.

## Persistence (`height.txt`)

```text
block_number:block_hash:parent_hash
...
```

This preserves fork-detection context across node restarts.
