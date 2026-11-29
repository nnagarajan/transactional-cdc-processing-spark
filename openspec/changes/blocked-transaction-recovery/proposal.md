# Proposal

## Why

When the head-of-line transaction never completes, for example because an event was lost, stage 1 logs an error and waits forever while every later transaction queues behind it. Nothing stops the job so that someone has to act, and operations has no supported way to give up on that transaction and move on. The only way out today is to repair the source data or rebuild the pipeline.

## What Changes

- **Abend when stuck.** Stage 1 stops and exits with a failure when the same head transaction has made no progress for `job.ordering.abend-after` (default 30 minutes, `off` to disable).
  - Time counts only in the current run, and only while the topics of the head's incomplete tables have no unread messages.
  - The query is stopped between batches and never by failing a batch, so a restart can always read new input.
  - The error names the transaction, its counts, the number of transactions queued behind it, and the restart argument that skips it.
- **Operator skip.** Restarting stage 1 with `-Djob.ordering.skip-transaction=<xid:csn>` requests that one transaction be skipped. `-Djob.ordering.skip-reason=<text>` optionally records why.
  - Stage 1 publishes the request to a Kafka control topic, which is one of its streaming inputs. A rerun of a batch therefore always sees the same requests.
  - A request is used once. It applies only if the transaction is still the incomplete head after the batch's data has been processed, and has been blocked for at least the alert threshold. Otherwise it is rejected and logged.
  - The system still never skips a transaction without an operator's request.
- **Audit of skipped transactions.** A skipped transaction's marker and every buffered event go to `dropped_events` as `SKIPPED_BY_OPERATOR`. Events and markers that arrive for it later go there as `LATE_FOR_SKIPPED_TRANSACTION`, never summarized. Skipping requires `dropped_events` to be enabled.
- **BREAKING**: every job config must set `job.kafka.control-topic`. It has no shared default. `check`, `ddl` and both stages reject a config without it.
- **BREAKING**: stage 1 needs a new checkpoint, because it gains a Kafka source and its saved state changes. This change can't rescue a job that is already stuck on an earlier version's checkpoint.
- **BREAKING**: `dropped_events` gains the column `operatorReason`. Existing tables must be altered or recreated before stage 1 starts.

Out of scope:
- detecting a marker outage (`rep3` down), where nothing is queued and so nothing is blocked
- making `rep3` and `kc` cover the same tables
- recovering events that never arrived, or replaying skipped events into the stream table
- sending a skip request to a running job without a restart

## Capabilities

### New Capabilities

- `blocked-transaction-recovery`: when stage 1 stops because of a blocked transaction, how an operator requests a skip, when a request is accepted or rejected, and what happens to output and state afterward

### Modified Capabilities

- `transaction-ordering`: emission order and the never-skip rule allow for a transaction an operator skipped, and the record of skipped transactions survives restarts
- `transaction-buffering`: events and markers for a skipped transaction are dropped without creating buffered state
- `buffer-retention`: a queued transaction may be removed only by an accepted operator skip
- `dropped-event-audit`: skipped transactions and their late input are recorded in full, and a batch containing a skip is never written while recording is disabled
- `stream-startup`: adds the control topic source, which always starts at `earliest` on a new checkpoint, and checks the topic at startup
- `cdc-model-config`: every job config must name its control topic

## Impact

- **Code:** `TransactionSequencer`, `SequencerStore`, `TransactionOrderingProcessor`, `TransactionSummary`, `DataChangeEvent`, `SequencerOutput`, `DroppedEvent`, `CdcRows`, `CdcJsonParsing`, `CdcOutputSink`, `KafkaSourceOptions`, `JobConfig`, `ModelResolver`, `JobModel` and `TransactionalCdcProcessingApp`, plus new classes for the abend decision and for checking and publishing to the control topic. Stage 2 changes only in that its config must name the topic; it never connects to it.
- **Configuration:** `jobs/orders.conf` and the test job configs need `job.kafka.control-topic`. `cdc-defaults.conf` gains `job.ordering.abend-after`.
- **Tables:** `dropped_events` gets new DDL and a migration script. Stream and current tables are unchanged.
- **Kafka:** each environment needs the control topics, with exactly one partition and write access limited to operations and the account that runs stage 1. One topic per job is recommended. Anyone who can write to a topic, or start stage 1 with its account, can request a skip.
- **Operations:**
  - Automatic restarts must be off for this failure, or the job will keep restarting and abending.
  - After a skip, the whole transaction is missing from that job's stream table, and its current table can be out of date until the affected rows are corrected at the source.
  - Other jobs may still emit their part of the same transaction.
- **Documentation and tooling:** `README.md`, `CLAUDE.md`, `docs/` (including `ADDING-A-JOB.md`), `db/README.md`, `gg-configs/README.md` and the `/create-cdc-job` skill.
