# Spec Delta

## ADDED Requirements

### Requirement: The control topic always starts at earliest
On a new checkpoint, the control topic source SHALL start at `earliest`, whatever the shared default position is, so that a request published just before the query starts is read. Configuring a starting position for it SHALL be refused. On an existing checkpoint it SHALL resume from the checkpointed offsets.

#### Scenario: Shared default is latest
- **WHEN** stage 1 starts on a new checkpoint with a shared default position of `latest`
- **THEN** the control topic is read from its earliest offset

#### Scenario: Position configured for the control topic
- **WHEN** `job.kafka.starting-offsets.control-commands` is set
- **THEN** the job fails before any query starts, naming that key

### Requirement: The control topic is checked at startup
Before publishing a request or starting the query, stage 1 SHALL check that the control topic exists and has exactly one partition, and SHALL refuse to start, naming the topic, if not. The check SHALL NOT create the topic. Stage 2 SHALL NOT connect to the control topic.

#### Scenario: Missing topic
- **WHEN** the control topic's name is mistyped, and the broker creates topics automatically
- **THEN** stage 1 fails before the query starts, naming the topic, and the topic is not created

#### Scenario: More than one partition
- **WHEN** the control topic has 3 partitions
- **THEN** stage 1 fails before the query starts, naming the topic and its partition count

## MODIFIED Requirements

### Requirement: Per-topic starting position
On a new checkpoint, each of a job's Kafka sources except the control topic SHALL start at its own configured position if one is set, and otherwise at the shared default position. These sources are one per entity in the model, plus the transaction metadata source. Positions SHALL be keyed by entity name, or by `transaction-metadata`. A position SHALL be `earliest`, `latest`, or an explicit offset for each partition of that topic.

#### Scenario: Explicit offsets for the data topics
- **WHEN** the orders job's three entity topics are configured with explicit partition offsets and the metadata topic has no override, with the default `earliest`
- **THEN** each entity topic's first batch starts at its configured offsets, and the metadata topic starts at its earliest offset

#### Scenario: No overrides
- **WHEN** no per-topic position is configured
- **THEN** every source except the control topic starts at the shared default position

#### Scenario: Existing checkpoint
- **WHEN** the pipeline restarts on an existing checkpoint with different configured positions
- **THEN** every source resumes from the checkpointed offsets, and the configured positions are ignored

#### Scenario: Position for an unknown entity
- **WHEN** a starting position is configured under a key that is neither an entity of the job nor `transaction-metadata`
- **THEN** the job fails before any query starts, naming that key
