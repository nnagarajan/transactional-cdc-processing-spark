# Spec Delta

## ADDED Requirements

### Requirement: Skipped transactions are recorded in full
When a transaction is skipped, the same batch SHALL write one `MARKER` row and one `DATA_EVENT` row per buffered event, all with reason `SKIPPED_BY_OPERATOR`. The marker row SHALL hold the declared counts, the received count for each tracked table, and the operator's reason if one was given. Each event row SHALL hold its table, operation, `pos`, and full before and after images. Every row SHALL carry its Kafka source.

#### Scenario: Incomplete transaction skipped
- **WHEN** x1:500 declares 1 order, 1 detail and 3 line items, 1, 1 and 2 have been buffered, and it is skipped with reason `INC-42`
- **THEN** one `MARKER` row has the declared and received counts and `INC-42`, and four `DATA_EVENT` rows have the buffered events' images

#### Scenario: Kafka source of buffered events
- **WHEN** a skipped event was read from partition 0, offset 371 of the line-items topic in an earlier batch, before a restart
- **THEN** its row has that topic, partition 0 and offset 371

### Requirement: Late input for a skipped transaction is recorded in full
Each tracked-table event or marker dropped because its transaction was skipped SHALL produce its own row with reason `LATE_FOR_SKIPPED_TRANSACTION`, whatever the replay detail setting. Event rows SHALL hold full before and after images.

#### Scenario: Summary mode
- **WHEN** replay detail is `summary`, x1:500 was skipped, and two of its events arrive
- **THEN** two rows are written, each with its event's `pos`, images and Kafka source

#### Scenario: Copy of an event recorded at the skip
- **WHEN** an event recorded when its transaction was skipped is sent again
- **THEN** it is recorded with reason `LATE_FOR_SKIPPED_TRANSACTION`, and its table and `pos` match the row written at the skip

### Requirement: Skips are never written without recording
When a batch contains a skipped transaction and recording is disabled, the batch SHALL fail before anything is written, with an error telling the operator to enable recording. Once recording is enabled again, a rerun of the batch SHALL succeed.

#### Scenario: Recording disabled before a rerun
- **WHEN** a batch skips x1:500 and crashes before writing anything, and stage 1 restarts with recording disabled
- **THEN** the rerun fails without writing to the stream table, and succeeds after a restart with recording enabled

#### Scenario: Request already on the control topic
- **WHEN** stage 1 runs with recording disabled and accepts a skip request that was already on the control topic
- **THEN** the batch fails before anything is written

## MODIFIED Requirements

### Requirement: Recording can be disabled
With recording disabled, the system SHALL write nothing to the dropped-events table and SHALL NOT require it to exist. Drops SHALL still be logged as before. Skipping a transaction requires recording: see "Skips are never written without recording".

#### Scenario: Disabled
- **WHEN** recording is disabled, the dropped-events table does not exist, and no transaction is skipped
- **THEN** the pipeline starts, emits to `order_stream`, and logs drops as before
