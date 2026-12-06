# Spec Delta

## MODIFIED Requirements

### Requirement: Queued transactions are never removed
The removal of unemittable buffers SHALL NOT remove a transaction whose marker has been accepted, whether it is complete or not. Without being emitted, a queued transaction SHALL be removed only when an operator's request to skip it is accepted (spec `blocked-transaction-recovery`). Emission order and the rule that an incomplete head is never skipped automatically SHALL be unchanged.

#### Scenario: Incomplete head with a lower CSN buffer present
- **WHEN** the head-of-line transaction at CSN 700 is incomplete, and an unmarked buffer at CSN 300 exists, with 500 as the last emitted CSN
- **THEN** the buffer at CSN 300 is removed, and the head at CSN 700 stays queued and still blocks later transactions

#### Scenario: Skipped transaction's state is removed
- **WHEN** a queued transaction holding 4 buffered events is skipped by an operator
- **THEN** its queue entry, summary, events and positions are all removed from state, and only the record that it was skipped remains
