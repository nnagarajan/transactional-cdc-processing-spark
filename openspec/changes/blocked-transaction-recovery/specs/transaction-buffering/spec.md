# Spec Delta

## ADDED Requirements

### Requirement: Input for skipped transactions is dropped
A tracked-table event or a marker for a transaction an operator skipped SHALL be dropped without creating buffered state or queueing the transaction again. The system SHALL recognize skipped transactions for as long as the checkpoint exists, and SHALL check for them before checking for replays.

#### Scenario: Missing event arrives after the skip
- **WHEN** x1:500 was skipped, and its missing event arrives
- **THEN** the event is dropped as late for a skipped transaction, and nothing is buffered

#### Scenario: Marker sent again after the skip
- **WHEN** x1:500 was skipped, and its marker arrives again
- **THEN** the marker is dropped, and x1:500 is not queued again

#### Scenario: Late event below the last emitted CSN
- **WHEN** x1:500 was skipped, the last emitted CSN is now 900, and an event of x1:500 arrives
- **THEN** it is dropped as late for a skipped transaction, not as a replay

#### Scenario: Event for an untracked table
- **WHEN** x1:500 was skipped, and one of its events for a table the job doesn't track arrives
- **THEN** it is not treated as late for a skipped transaction
