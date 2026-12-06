# Spec Delta

## Purpose

Lets operators follow each source transaction through both stages of a job from the logs, and see what an incomplete transaction is still waiting for.

## ADDED Requirements

### Requirement: The job config sets the log level
Both stages SHALL set their log level from `spark.log-level` in the job's config, which a system property of the same name SHALL override. A job config that doesn't set it SHALL use the shared default, `WARN`. The orders job's config SHALL set `INFO`. The level SHALL apply to the application and to Spark, in the driver's JVM. On a cluster, the executors' own logging configuration SHALL control their level.

#### Scenario: Orders job
- **WHEN** either stage runs with `jobs/orders.conf` and a `local[...]` master
- **THEN** every progress message in this spec is logged to the console, along with Spark's INFO messages

#### Scenario: Level changed in the job config
- **WHEN** a job config sets `spark.log-level = "WARN"` and the stage runs with a `local[...]` master
- **THEN** no progress messages are logged once the session's level is set, and warnings and errors still are

#### Scenario: System property
- **WHEN** a stage runs with `jobs/orders.conf` and `-Dspark.log-level=WARN`
- **THEN** its level is `WARN`

#### Scenario: Job config without a level
- **WHEN** a job config doesn't set `spark.log-level`
- **THEN** its level is `WARN`

### Requirement: Invalid log level fails at startup
A stage SHALL fail before it starts its query if `spark.log-level` isn't a level Spark accepts, with an error that gives the value. Stage 1 SHALL do so before it publishes a skip request.

#### Scenario: Misspelled level
- **WHEN** stage 1 is started with `spark.log-level = "DEBGU"` in its job config and a skip argument
- **THEN** it fails with an error that gives `DEBGU`, and nothing is published to the control topic

### Requirement: Transaction arrival is logged
Stage 1 SHALL log one INFO message, with the transaction's `xid` and `csn`, when it accepts the first event or marker of a transaction that isn't buffered. The message SHALL say which of the two arrived. For a marker, it SHALL include the number of events declared per tracked table. Input that is dropped SHALL NOT be logged as an arrival.

#### Scenario: Event arrives first
- **WHEN** an ORDERS event for `A:500` is accepted, followed by a second event and the marker
- **THEN** exactly one arrival is logged for `A:500`, and it says that an event arrived

#### Scenario: Marker arrives first
- **WHEN** a marker for `A:500` that declares 1 ORDERS and 3 ORDER_LINE_ITEMS events is accepted before any of its events
- **THEN** one arrival is logged for `A:500` with those counts

#### Scenario: Replayed input
- **WHEN** an event arrives for a transaction that was already emitted
- **THEN** no arrival is logged

### Requirement: Transaction completion is logged
Stage 1 SHALL log one INFO message, with the transaction's `xid`, `csn` and per-table counts, when a transaction becomes complete, whether an event or its marker completes it. Completion SHALL be logged even if the transaction can't be emitted yet.

#### Scenario: Last event completes the transaction
- **WHEN** the marker for `A:500` declares 2 events, and the second is accepted
- **THEN** one completion is logged for `A:500`

#### Scenario: Marker completes the transaction
- **WHEN** every event of `A:500` is already buffered, and its marker is accepted
- **THEN** one completion is logged for `A:500`

#### Scenario: Complete behind an incomplete head
- **WHEN** `B:600` becomes complete while `A:500`, which is ahead of it, is incomplete
- **THEN** the completion of `B:600` is logged, and its emission is logged only once `A:500` no longer blocks it

#### Scenario: More events than declared
- **WHEN** a transaction has more events for a table than its marker declares
- **THEN** no completion is logged, and progress messages add no errors to those already logged for such a transaction

### Requirement: Transaction emission is logged
Stage 1 SHALL log one INFO message per emitted transaction, with its `xid`, `csn` and per-table counts, in emission order.

#### Scenario: Several transactions released together
- **WHEN** `A:500` completes, which also releases `B:600` and `C:700`
- **THEN** their emissions are logged in the order `A:500`, `B:600`, `C:700`

### Requirement: Buffer progress is logged
For each event added to a transaction's buffer, stage 1 SHALL log one INFO message with the `xid`, `csn`, table, `pos` and buffered event count. If the marker has arrived, the message SHALL include the events remaining per tracked table and in total; otherwise it SHALL say that the remaining count is unknown. When a marker arrives for a transaction that already has events, stage 1 SHALL log one INFO message with what remains.

#### Scenario: Remaining events after the marker
- **WHEN** the marker for `A:500` declares 1 ORDERS and 3 ORDER_LINE_ITEMS events, and the ORDERS event and 1 ORDER_LINE_ITEMS event have been added
- **THEN** the message for the second event reports 2 events buffered and 2 remaining, both for ORDER_LINE_ITEMS

#### Scenario: Event before the marker
- **WHEN** an event is added for a transaction whose marker hasn't arrived
- **THEN** its message reports the number of buffered events and says that the remaining count is unknown until the marker arrives

#### Scenario: Marker after some events
- **WHEN** 2 events of `A:500` are buffered, and its marker, which declares 5 events, is accepted
- **THEN** one INFO message reports 3 events remaining in total, with the remaining count per table

#### Scenario: Duplicate event
- **WHEN** an event that is already buffered arrives again
- **THEN** no message says that it was added to the buffer

#### Scenario: Excess events
- **WHEN** an event takes a table above the count its marker declares
- **THEN** its message reports the excess for that table, and no remaining count is negative

### Requirement: Waiting head is logged
After each step that leaves an incomplete transaction at the head of the queue, including steps with no new input, stage 1 SHALL log one INFO message. It SHALL include the head's `xid` and `csn`, the events remaining per tracked table and in total, and the number of transactions queued behind it. The existing blocked-transaction alert SHALL NOT change.

#### Scenario: Waiting with no new input
- **WHEN** `A:500` is the incomplete head with 1 ORDER_LINE_ITEMS event remaining, 4 transactions are queued behind it, and a timer step runs
- **THEN** an INFO message reports `A:500`, the remaining event and the 4 queued transactions

#### Scenario: Nothing queued
- **WHEN** a step leaves nothing in the queue
- **THEN** no waiting message is logged

### Requirement: Transactions without this job's events
Stage 1 SHALL log the arrival, completion and emission of a transaction at INFO even when its marker declares no events for the job's tracked tables.

#### Scenario: Another job's transaction
- **WHEN** the orders job receives a marker that declares only CUSTOMERS events, and its level is `INFO`
- **THEN** the job processes the marker as before, and logs its arrival, completion and emission with zero counts

### Requirement: Stage 1 batch summary
After all of a micro-batch's writes succeed, stage 1's driver SHALL log one INFO message if the batch emitted transactions or had drop records. It SHALL include the batch id, the number of transactions and their events, the lowest and highest CSN emitted, and the number of drop records. The message SHALL say that the batch was processed, not that its rows are new, because a rerun's writes can be ignored.

#### Scenario: Batch with transactions
- **WHEN** batch 12 emits 3 transactions with 9 events in total, at CSNs 500 to 700, and its writes succeed
- **THEN** one message reports batch 12, 3 transactions, 9 events, CSNs 500 to 700, and 0 drop records

#### Scenario: Write fails
- **WHEN** a batch's write to a table fails
- **THEN** no summary is logged for that attempt

#### Scenario: Idle batch
- **WHEN** a batch emits no transactions and has no drop records
- **THEN** no summary is logged

### Requirement: Stage 2 transaction progress
For each `xid` and `csn` in a micro-batch, stage 2 SHALL log one INFO message before the merge and one after it succeeds. Each SHALL include the batch id and the transaction's number of rows in that batch. Messages SHALL be in numeric CSN order, then `xid` order. They describe only that batch, because a transaction's rows can be split across batches.

#### Scenario: Batch merged
- **WHEN** batch 7 holds 2 rows of `A:500` and 1 row of `B:1000`
- **THEN** the arrivals of `A:500` (2 rows) and `B:1000` (1 row) are logged before the merge, and a merged message for each is logged after it, in that order

#### Scenario: Merge fails
- **WHEN** the merge of a batch fails
- **THEN** its arrivals have been logged, no merged message is logged, and the failure is raised as before

#### Scenario: Transaction split across batches
- **WHEN** a transaction's rows are read in two batches
- **THEN** each batch logs that transaction with the number of its rows in that batch

### Requirement: Stage 2 batch summary and limit
After a successful merge, stage 2 SHALL log one INFO message with the batch id and the numbers of rows and transactions. It SHALL list at most 10,000 transactions per batch, those with the lowest CSNs. If a batch has more, stage 2 SHALL say that the list is incomplete, and give the exact number of rows and "more than 10,000" as the number of transactions. An empty batch SHALL log no progress.

#### Scenario: Ordinary batch
- **WHEN** a batch of 3 rows from 2 transactions is merged
- **THEN** one summary reports 3 rows and 2 transactions

#### Scenario: Large backlog
- **WHEN** a batch holds 25,000 rows from 12,000 transactions
- **THEN** the 10,000 transactions with the lowest CSNs are listed, a message says that the list is incomplete, every row is merged, and the summary reports 25,000 rows and more than 10,000 transactions

### Requirement: Logging does not affect processing
Progress logging SHALL NOT change the output, the state or which transactions are emitted or skipped, and SHALL NOT add state reads or writes. At levels that hide a message, the stages SHALL NOT run any Spark job to build it.

#### Scenario: Same result at every level
- **WHEN** the same input is processed at `WARN` and at `INFO`
- **THEN** the output and the final state are identical, and so is the number of state operations

#### Scenario: No extra jobs when hidden
- **WHEN** either stage processes a batch at `WARN`
- **THEN** no Spark job runs only to build a progress message

### Requirement: Progress messages contain no row data
Progress messages SHALL NOT contain column values or before or after images of source rows. They SHALL be limited to transaction identifiers, table names, trail positions, batch ids, counts and event or marker labels.

#### Scenario: Event with customer data
- **WHEN** an event whose after image holds a customer name is added to the buffer at `INFO`
- **THEN** its message identifies the event by transaction, table and `pos`, and doesn't contain the name
