# transaction-buffering Specification

## Purpose

Buffers CDC data events per source transaction and decides exactly when a transaction has received every event its metadata marker declares, so that only complete transactions are emitted.

## Requirements

### Requirement: Transaction identity
The system SHALL identify a source transaction by the pair of its `xid` and `csn`. Two transactions that share a `csn` but differ in `xid` SHALL be buffered and emitted as separate transactions.

#### Scenario: Two transactions committed at the same CSN
- **WHEN** markers and data events arrive for `xid=A, csn=500` and `xid=B, csn=500`
- **THEN** each transaction is buffered separately, completes against its own marker's counts, and is emitted with its own `xid`

### Requirement: Completion against marker counts
A transaction SHALL be complete only when its marker has been received and, for each table tracked by the job's model, the number of distinct buffered data events equals the count the marker declares for that table. A table SHALL match a marker's data collection by its unqualified table name. Counts the marker declares for tables the job does not track SHALL be ignored.

#### Scenario: All declared events received
- **WHEN** the orders job's marker declares 2 ORDERS, 2 ORDER_DETAILS and 2 ORDER_LINE_ITEMS events and exactly those 6 distinct events have been buffered
- **THEN** the transaction is complete

#### Scenario: Data events received but no marker
- **WHEN** data events for a transaction have been buffered but its marker has not arrived
- **THEN** the transaction is not complete

#### Scenario: Marker received, events missing
- **WHEN** the marker declares 2 ORDER_LINE_ITEMS events and only 1 has been buffered
- **THEN** the transaction is not complete

#### Scenario: Marker declares no events for the tracked tables
- **WHEN** a marker declares zero events for every table the job tracks
- **THEN** the transaction is complete immediately and produces no output records

#### Scenario: Marker covers tables of another job
- **WHEN** the orders job receives a marker declaring 1 ORDERS event and 3 CUSTOMERS events, and CUSTOMERS belongs to a different job
- **THEN** the orders job's transaction is complete once its 1 ORDERS event has been buffered

#### Scenario: Model with a single table
- **WHEN** a job tracks only `APPUSER.CUSTOMERS` and the marker declares 2 CUSTOMERS events
- **THEN** the transaction is complete once 2 distinct CUSTOMERS events have been buffered

### Requirement: Deletes are excluded at the source
Delete operations SHALL be filtered out at the GoldenGate Extract, before the trail, so that neither the data topics nor the marker counts contain them and the two always agree. Deletes SHALL NOT be filtered at only one of the publishing replicats.

#### Scenario: Shipped extract configuration
- **WHEN** `gg-configs/extract/ext04.prm` is inspected
- **THEN** it contains `IGNOREDELETES` before its `TABLE` statements

#### Scenario: Transaction with an update and a delete on line items
- **WHEN** a source transaction updates one line item and deletes another
- **THEN** its marker declares 1 ORDER_LINE_ITEMS event, the transaction completes once the update arrives, and the output contains only the updated line item

### Requirement: Stray delete events are counted but not output
A delete event that reaches the pipeline anyway (for example, one already in the trail before Extract filtering was enabled) SHALL be buffered and counted toward completion like any other event, and SHALL NOT produce an entity record in the output.

#### Scenario: Delete event already in the trail
- **WHEN** a transaction's marker declares 2 ORDER_LINE_ITEMS events and the pipeline receives one update and one delete for it
- **THEN** the transaction completes only after both arrive, and the output contains only the updated line item

### Requirement: Duplicate data events are ignored
A data event whose `pos` equals the `pos` of an event already buffered for the same transaction SHALL be ignored and SHALL NOT count toward completion.

#### Scenario: Producer re-sends an event
- **WHEN** line item event `pos=100` arrives twice for a transaction whose marker declares 3 ORDER_LINE_ITEMS events, followed by `pos=101`
- **THEN** the buffered count is 2, the transaction is not complete, and it completes only when a third distinct event arrives

#### Scenario: Two distinct changes to the same row
- **WHEN** a transaction contains two updates to the same line item with different `pos` values
- **THEN** both events are buffered and both count toward completion

### Requirement: Duplicate markers are ignored
A marker for a transaction that already has a marker, either buffered or already emitted, SHALL be ignored.

#### Scenario: Marker re-sent while the transaction is buffered
- **WHEN** a second marker for `xid:csn` arrives while that transaction is still waiting for data events
- **THEN** the second marker has no effect on the transaction's expected counts or its position in emission order

#### Scenario: Marker re-sent after emission
- **WHEN** a marker arrives for a transaction that has already been emitted
- **THEN** the marker is ignored, no new buffered transaction is created, and nothing is emitted

### Requirement: Events for emitted transactions are dropped
A data event belonging to a transaction that has already been emitted SHALL be dropped without creating buffered state.

#### Scenario: Replayed data event after emission
- **WHEN** a data event arrives whose `xid:csn` was emitted in an earlier batch
- **THEN** it is dropped and no buffered state is created for it

### Requirement: Buffering cost is linear in transaction size
Accepting a data event SHALL take a bounded amount of state work that does not depend on how many events its transaction has already buffered. Each accepted event SHALL be written to state once, and SHALL be read once when its transaction is emitted or its buffer is removed. Deciding whether a transaction is complete SHALL NOT require reading its buffered events. Detecting a duplicate `pos` SHALL NOT require reading the transaction's other buffered events.

#### Scenario: Bulk transaction of 55,000 events
- **WHEN** a transaction's marker declares 55,000 events and all 55,000 distinct events arrive
- **THEN** the transaction is emitted complete, the state writes per accepted event stay at the same constant as for a 5-event transaction, and each event is written to state exactly once

#### Scenario: Duplicate in a large transaction
- **WHEN** 50,000 events of a transaction are buffered and an event arrives with a `pos` already buffered for the same table
- **THEN** the event is ignored as a duplicate without reading any buffered event

#### Scenario: Completeness check on a large blocked head
- **WHEN** the head-of-line transaction has 50,000 of 55,000 declared events buffered and a step re-checks it
- **THEN** it is found incomplete without reading any buffered event, and the blocked-alert progress reports the per-table received and declared counts

#### Scenario: Buffered order is kept
- **WHEN** a transaction's events are buffered in the order A, B, C for one table and the transaction is emitted
- **THEN** the emitted transaction lists that table's events in the order A, B, C, as before this change
