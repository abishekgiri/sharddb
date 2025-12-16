# sharddb Overview & Contract

This document defines the correctness criteria, API, and failure model for `sharddb`.

## 1. API Specification

### Basic Key-Value Operations

*   `PUT(key, value)`
    *   **Behavior**: Assigns `value` to `key`. Overwrites existing value if present.
    *   **Response**: `OK` or `Error` (e.g., timeout, unavailable).
    *   **Guarantee**: Linearizable. Once acknowledged, the write is visible to all subsequent reads.

*   `GET(key)`
    *   **Behavior**: Retrieves the current value for `key`.
    *   **Response**: `Value` (if found), `NotFound` (if not exists), or `Error`.
    *   **Guarantee**: Linearizable. Returns the last successfully completed `PUT` or `COMMIT`ted value.
    *   **Implementation Note**: All reads must be served by the Raft leader to guarantee linearizability. Follower reads are either rejected or forwarded.

### Transactional Operations (Cross-Shard)

Transactions allow multiple keys across different shards to be read and written atomically.

*   `txn = BEGIN_TXN()`
    *   Starts a new transaction, returning a unique transaction ID (`txn_id`).
*   `TXN_PUT(txn, key, value)`
    *   Buffers a write for `key` within the transaction. Not visible to other clients until commit.
*   `TXN_GET(txn, key)`
    *   Reads `key` with snapshot isolation (or linearizable read depending on implementation choice, target is consistent view).
*   `COMMIT(txn)`
    *   Attempts to atomically apply all buffered writes.
    *   **Response**: `COMMITTED` (all updates applied) or `ABORTED` (none applied).
*   `ABORT(txn)`
    *   Cancels the transaction. No updates applied.

## 2. Guarantees

*   **Linearizability**: For single-key operations (`GET`, `PUT`), the system behaves as if there is a single global copy of the data, and each operation maps to a specific point in time between its invocation and response.
*   **Atomic Commit**: For multi-key transactions, either **all** keys are updated, or **none** are. There are no partial updates, even if keys reside on different shards.
*   **Isolation**: Transactions observe a consistent state. Uncommitted writes are not visible to other transactions.

## 3. Failure Model

The system must maintain correctness (safety) under the following failures:

*   **Node Crash/Restart**: A node process may crash (e.g., `kill -9`) and restart later. It must recover its state from persistent storage.
*   **Message Delay/Duplication**: Network messages may be dropped, delayed arbitrarily, or delivered multiple times.
*   **Leader Changes**: Raft leaders may fail or step down. The system must adapt to new leaders without violating linearizability (e.g., no split-brain writes).
*   **Partitions (Future/Optional)**: Network partitions where subsets of nodes cannot communicate. The system should favor consistency over availability (CP system).

## 4. Architecture Implementation (High Level)

*   **Sharding**: Keys are partitioned into $N$ shards using `hash(key) % N`.
*   **Replication**: Each shard is a Raft group of 3 replicas.
*   **Routing**: A `Router` service (client-side or standalone) directs requests to the correct shard leader.
*   **Coordination**: Cross-shard transactions are managed by a Coordinator using Two-Phase Commit (2PC).

## 5. Success Criteria ("Done")
A user knows exactly what "correct" means:
- If I write X, then read X, I must see X.
- If I commit a txn writing X and Y, and the coordinator crashes, eventually I check and see either (X and Y) or (neither). ONE OF THEM cannot happen.
