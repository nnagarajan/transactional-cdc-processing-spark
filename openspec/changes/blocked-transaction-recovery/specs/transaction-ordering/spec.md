# Spec Delta

## MODIFIED Requirements

### Requirement: Emission in marker order
The system SHALL emit transactions to `order_stream` in the order their markers appear on the transaction metadata topic. A transaction SHALL NOT be emitted while any transaction whose marker appears earlier is still unemitted, unless an operator skipped that earlier transaction (spec `blocked-transaction-recovery`).

#### Scenario: Later transaction completes first
- **WHEN** the marker for T1 precedes the marker for T2, and T2's data events all arrive before T1's
- **THEN** T2 is not emitted until T1 is complete, and T1's records are committed to `order_stream` no later than T2's

#### Scenario: Several transactions complete in the same batch
- **WHEN** T1, T2 and T3 (in marker order) all become complete in the same micro-batch
- **THEN** all three are emitted in that batch

#### Scenario: Data arrives before its marker
- **WHEN** data events for T2 arrive before T2's marker, and T1 (marker earlier) is complete
- **THEN** T1 is emitted, and T2 remains buffered until its marker arrives and it is complete

#### Scenario: Earlier transaction skipped by an operator
- **WHEN** T1 is incomplete, T2 and T3 behind it are complete, and an operator's request to skip T1 is accepted
- **THEN** T2 and then T3 are emitted, and T1 is never emitted

### Requirement: Never skip an incomplete transaction
The system SHALL NOT emit an incomplete transaction. It SHALL NOT discard one in order to unblock later ones unless an operator's skip request for exactly that transaction is accepted (spec `blocked-transaction-recovery`). Output SHALL resume only when the head-of-line transaction becomes complete or such a request is accepted.

#### Scenario: Head transaction missing an event indefinitely
- **WHEN** the earliest unemitted transaction never receives one of its declared events, and no skip request for it is accepted
- **THEN** no later transaction is emitted, and all later transactions remain buffered

#### Scenario: Abend does not skip
- **WHEN** stage 1 abends on a blocked transaction and is restarted without a skip request
- **THEN** that transaction is still at the head, and still blocks later ones

### Requirement: State survives restart
Buffered transactions, the emission queue, and the records of emitted and skipped transactions SHALL be restored from the checkpoint on restart, so that ordering and duplicate detection hold across restarts.

#### Scenario: Restart while a transaction is blocked
- **WHEN** the application restarts while T1 is incomplete and T2 is complete behind it
- **THEN** after restart, T2 is still not emitted before T1, and replayed events for previously emitted transactions are dropped

#### Scenario: Restart after a skip
- **WHEN** x1:500 was skipped, the application restarts, and another event of x1:500 arrives
- **THEN** the event is recognized as belonging to a skipped transaction, and x1:500 is not queued again
