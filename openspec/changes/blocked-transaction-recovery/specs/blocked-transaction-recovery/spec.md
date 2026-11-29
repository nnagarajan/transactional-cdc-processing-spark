# Spec Delta

## Purpose

Defines what happens when a transaction that can't complete blocks stage 1: when the job stops so that someone has to act, how an operator requests that the transaction be skipped, and what is guaranteed about output and state after a skip.

## ADDED Requirements

### Requirement: Stage 1 abends when the head makes no progress
Stage 1 SHALL stop and exit with a failure when the same head-of-line transaction has stayed incomplete, with unchanged received counts, for the time set by `job.ordering.abend-after`. The default SHALL be 30 minutes. A value of `off` SHALL disable the abend and leave the blocking alert unchanged.

#### Scenario: Missing event
- **WHEN** the head has 2 of 3 declared line items, no more arrive, its topics have no unread messages, and 30 minutes pass
- **THEN** stage 1 stops, and its process exits with a failure

#### Scenario: Large transaction still arriving
- **WHEN** the head has been incomplete for 45 minutes but received another event 5 minutes ago
- **THEN** stage 1 keeps running

#### Scenario: A different head
- **WHEN** head T1 is emitted after 25 minutes, and T2 becomes the incomplete head
- **THEN** T2 gets its own full 30 minutes

#### Scenario: Abend disabled
- **WHEN** `job.ordering.abend-after` is `off` and the head has been blocked for 2 hours
- **THEN** stage 1 keeps running, and the blocking alert is still logged

#### Scenario: Nothing queued
- **WHEN** data events are buffered but no marker is queued
- **THEN** stage 1 does not abend, because no transaction is at the head

### Requirement: Abend time counts only in the current run
The time toward an abend SHALL start from zero each time stage 1 starts, whatever blocked time its saved state holds.

#### Scenario: Restart without a fix
- **WHEN** stage 1 abends, and is restarted without a fix or a skip request
- **THEN** it runs for at least another full `abend-after` period before abending again

#### Scenario: Missing event republished
- **WHEN** stage 1 abends, the missing event is republished, and stage 1 is restarted
- **THEN** it reads the event and emits the transaction without abending

### Requirement: Kafka backlog pauses the abend time
Time SHALL NOT count toward an abend while the topic of any table with fewer events than declared has unread messages, or while its backlog can't be determined. An undetermined backlog SHALL be logged as a warning. When any table has more events than declared, backlog SHALL be ignored, because more events can't complete the transaction.

#### Scenario: Missing event may still be unread
- **WHEN** the head is missing a line item, and the line-items topic has unread messages for 2 hours
- **THEN** those 2 hours don't count toward the abend

#### Scenario: Backlog on an unrelated topic
- **WHEN** the head is missing only a line item, and only the orders topic has unread messages
- **THEN** time still counts toward the abend

#### Scenario: More events than declared
- **WHEN** the head has 2 ORDERS events, its marker declares 1, and the orders topic has unread messages
- **THEN** time counts toward the abend, and the error says that waiting can't complete the transaction

### Requirement: An abend never prevents recovery
Stage 1 SHALL abend by stopping the query from outside batch processing, never by failing a batch. A restart on the same checkpoint SHALL be able to read input that arrived after the abend, and SHALL NOT lose or duplicate output because of it.

#### Scenario: Restart after an abend
- **WHEN** stage 1 abends and is restarted on the same checkpoint
- **THEN** it finishes any interrupted batch and then reads new input

#### Scenario: Next batch already running
- **WHEN** the abend stops the query while another batch is running
- **THEN** after a restart, that batch's output is in each table exactly once

### Requirement: The abend error tells operators what to do
The abend error SHALL name the job, the blocking transaction's `xid:csn`, how long it counted toward the abend, its received and declared counts per tracked table, and the number of transactions queued behind it. It SHALL include the exact restart argument that would skip the transaction.

#### Scenario: Error for a missing line item
- **WHEN** the orders job abends on `x1:500`, which has 2 of 3 line items and 212 transactions queued behind it
- **THEN** the error includes `orders`, `x1:500`, `ORDER_LINE_ITEMS: 2/3`, 212, and `-Djob.ordering.skip-transaction=x1:500`

### Requirement: The abend time is validated at startup
Stage 1 SHALL refuse to start when `job.ordering.abend-after` is neither `off` nor a positive duration, or is shorter than `job.ordering.blocked-alert-threshold`.

#### Scenario: Shorter than the alert threshold
- **WHEN** the alert threshold is 10 minutes and `abend-after` is 5 minutes
- **THEN** stage 1 fails before any query starts, naming both settings

### Requirement: Operators request a skip with a startup argument
The system property `job.ordering.skip-transaction=<xid:csn>` SHALL request that stage 1 skip exactly that transaction, and `job.ordering.skip-reason` SHALL optionally give a reason. Stage 1 SHALL publish the request to the job's control topic, and confirm that it was stored, before the query starts. If publishing fails, stage 1 SHALL NOT start.

#### Scenario: Request published
- **WHEN** the orders job starts with `-Djob.ordering.skip-transaction=x1:500` and `-Djob.ordering.skip-reason=INC-42`
- **THEN** a request for job `orders`, xid `x1`, csn `500` and reason `INC-42` is on its control topic before the query starts

#### Scenario: Control topic unavailable
- **WHEN** the request can't be published
- **THEN** stage 1 fails before the query starts, naming the topic

### Requirement: Invalid skip arguments are refused
Stage 1 SHALL refuse to start, without publishing anything, when:
- the skip argument isn't a single `xid:csn` with a numeric csn
- a skip reason is given without a skip argument
- either setting appears in the job config or shared defaults, where every restart would repeat the request
- dropped-event recording is disabled

#### Scenario: SCN without an xid
- **WHEN** stage 1 starts with `-Djob.ordering.skip-transaction=500`
- **THEN** it fails before the query starts, stating that `xid:csn` is required, and publishes nothing

#### Scenario: Argument in the job config
- **WHEN** `jobs/orders.conf` sets `job.ordering.skip-transaction`
- **THEN** stage 1 fails before the query starts, stating that it must be given with `-D`

#### Scenario: Recording disabled
- **WHEN** stage 1 starts with a skip argument and `job.output.dropped-events.enabled = false`
- **THEN** it fails before the query starts, and publishes nothing

### Requirement: A skip applies only to a blocked, incomplete head
After a step's data and markers have been processed and every transaction that can be emitted has been, a request SHALL be accepted only if its transaction is the incomplete head, nothing was emitted in that step, and the head has been blocked for at least the request's minimum blocked time. That minimum SHALL be the alert threshold in effect when the request was published, and SHALL be stored in the request.

#### Scenario: Stuck head is skipped
- **WHEN** x1:500 is the incomplete head, has been blocked for 40 minutes, and a request for x1:500 with a 10-minute minimum is read
- **THEN** x1:500 is skipped

#### Scenario: Missing event arrives with the request
- **WHEN** one batch holds the last missing event of x1:500 and a request to skip x1:500
- **THEN** x1:500 is emitted, and the request is rejected

#### Scenario: Another transaction at the same CSN
- **WHEN** x1:500 and x2:500 are both queued and incomplete, x1:500 is the head, and a request for x1:500 is accepted
- **THEN** only x1:500 is skipped, and x2:500 becomes the head

#### Scenario: Not the head
- **WHEN** x1:500 is the head and a request for x2:600 is read
- **THEN** nothing is skipped, and the request is rejected

#### Scenario: Not blocked for long enough
- **WHEN** the requested transaction has been the incomplete head for 2 minutes, and the request's minimum is 10 minutes
- **THEN** nothing is skipped, and the request is rejected

#### Scenario: New checkpoint
- **WHEN** the first batch on a new checkpoint reads a request left over from before a rebuild
- **THEN** nothing is skipped, and the request is rejected

### Requirement: Each skip request is used once
A request SHALL be either accepted or rejected when it is processed, and SHALL NOT be kept for later. At most one transaction SHALL be skipped per step. Each rejection SHALL be logged with the requested transaction and the reason.

#### Scenario: Rejected request is not kept
- **WHEN** a request for x2:600 is rejected because x1:500 is the head, and x2:600 later becomes a blocked head
- **THEN** x2:600 is not skipped without a new request

#### Scenario: Argument left in place
- **WHEN** x1:500 was skipped, and stage 1 restarts with the same argument
- **THEN** the new request is rejected because x1:500 was already skipped, and processing continues

#### Scenario: Two requests in one batch
- **WHEN** a batch holds requests for head x1:500 and for x2:600, which is incomplete and queued next
- **THEN** x1:500 is skipped, and the request for x2:600 is rejected

### Requirement: Jobs act only on their own requests
A job SHALL ignore requests that name another job. An invalid request SHALL be rejected and logged without failing the query. A message that isn't valid JSON, or a request with no xid or csn that doesn't name another job, SHALL also be recorded as an unusable Kafka message.

#### Scenario: Shared control topic
- **WHEN** the orders and customers jobs share a control topic, and a request for customers is read
- **THEN** the orders job ignores it

#### Scenario: Negative minimum blocked time
- **WHEN** a request for the head has a negative minimum blocked time
- **THEN** nothing is skipped, the rejection is logged, and the query keeps running

#### Scenario: Malformed message
- **WHEN** the control topic holds text that isn't valid JSON
- **THEN** it is recorded with reason `UNPARSEABLE`, nothing is skipped, and the query keeps running

### Requirement: A rerun makes the same skip decision
A rerun of a batch SHALL process the same skip requests, with the same batch time, as its first run. Changing or removing the startup argument or the alert threshold between the two runs SHALL NOT change the skip decision, and SHALL NOT lose or duplicate output.

#### Scenario: Skip argument added after a crash
- **WHEN** a batch emits A, stays blocked at B, and crashes after the stream table write, and stage 1 restarts with an argument to skip B
- **THEN** the rerun makes no skip, a later batch processes the request, and C and D behind B are written exactly once

#### Scenario: Skip argument removed after a crash
- **WHEN** a batch skips B, emits C and D, and crashes after the stream table write, and stage 1 restarts without the argument
- **THEN** the rerun skips B again, C and D are written exactly once, and B's audit rows are written exactly once

### Requirement: Emission continues in order after a skip
When a transaction is skipped, the system SHALL remove it from the queue and buffer in that step, then emit the complete transactions behind it in marker order until the next incomplete one. A skip SHALL restart the blocked time and SHALL NOT change the last emitted CSN. Nothing from the skipped transaction SHALL be written to the stream table.

#### Scenario: Complete transactions behind the skip
- **WHEN** B is skipped, C and D behind it are complete, and E is not
- **THEN** C and then D are emitted in that step, and E becomes the blocked head with its blocked time starting from zero

#### Scenario: Last emitted CSN
- **WHEN** the last emitted CSN is 400, x1:500 is skipped, and nothing behind it is complete
- **THEN** the last emitted CSN is still 400

#### Scenario: No partial output
- **WHEN** x1:500 is skipped with 4 of its 5 events buffered
- **THEN** none of those 4 events appear in the stream table
