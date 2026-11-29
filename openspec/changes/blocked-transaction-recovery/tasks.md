# Tasks

## 1. Confirm Spark behavior (stop and revise design.md if 1.1 or 1.2 fails)

- [x] 1.1 Add a `transformWithState` test on Spark 4.1.1 that records, in `onQueryProgress(N)`, whether the checkpoint's commit log already holds batch N. Then call `query.stop()` both between batches and during `foreachBatch`, and restart on the same checkpoint. Verify: the test shows that batch N is committed before its progress is reported, and that after both kinds of stop the query finishes any interrupted batch and reads new input.
- [x] 1.2 Add a test that fails a batch after its Delta write, waits, and restarts. It compares the operator's `getCurrentProcessingTimeInMs` in the first run and the rerun. Verify: the test passes, showing that the rerun uses the same batch time and input offsets.
- [x] 1.3 Check the `endOffset` and `latestOffset` JSON that Spark's Kafka source reports, for a source that has caught up and one that is capped. This needs a running broker: ask before creating scratch topics on the local stack, and remove them afterward. Save the JSON samples as test resources. Verify: the samples are checked in, and design.md section 2 matches them.

## 2. Job configuration

- [x] 2.1 Parse `job.kafka.control-topic` and the metadata topic in `JobConfig`. Validate the control topic in `ModelResolver` (missing, blank, or also an entity or metadata topic), reject an entity named `control-commands`, and add `controlTopic` to `JobModel`. Don't add a shared default. Set the topic in `jobs/orders.conf` (`dev.cdc_control.orders`) and every test job config. Verify: `ModelResolverTest` covers each error and that they are reported together; `CdcModelToolTest` shows that `check` and `ddl` both fail without the topic; `AppConfigTest` covers a `-D` override; and `scripts/cdc-model.sh check jobs/orders.conf` passes.
- [x] 2.2 Add `job.ordering.abend-after = 30 minutes` to `cdc-defaults.conf`, and a settings parser that accepts `off` or a positive duration no shorter than the alert threshold. Verify: unit tests cover the default, `off`, zero, negative and malformed values, and a value below the threshold, where the error names both settings.
- [x] 2.3 Update `docs/ADDING-A-JOB.md` (examples and settings reference), the `/create-cdc-job` skill (question, config template and topic checks) and the configuration tables in `README.md`, `docs/IMPLEMENTATION.md` and `CLAUDE.md`. Verify: the customers example, saved as a scratch file, passes `scripts/cdc-model.sh check`, and fails once its control topic is removed.

## 3. State and audit records

- [x] 3.1 Add the Kafka source fields to `DataChangeEvent` and the marker source fields to `TransactionSummary`, and set both when input is accepted. Verify: encoder tests show that the fields survive a round trip, including nulls; a restart test in `TransactionOrderingProcessorIntegrationTest` shows that they survive in state; and `GoldenOutputTest` passes without re-recording.
- [x] 3.2 Add the `skipped` map to `TransactionOrderingProcessor`, and `isSkipped` and `putSkipped` to `SequencerStore` and `InMemorySequencerStore`. Verify: `InMemorySequencerStoreTest` covers both, and an integration test reads a skipped entry after a restart.
- [x] 3.3 Add the reasons `SKIPPED_BY_OPERATOR` and `LATE_FOR_SKIPPED_TRANSACTION`, their `DroppedEvent` constructors and `operatorReason`. Update the `dropped_events` DDL, add `db/alter_dropped_events_add_operator_reason.sql`, and add `operatorReason` to the required columns. Verify: `SequencerOutputEncodingTest` covers the new field, and `CdcOutputSinkTest` shows that a table without the column is refused, while one made with the new DDL or migrated with the script is accepted.
- [x] 3.4 Make `CdcOutputSink` fail, before any write, when a batch contains `SKIPPED_BY_OPERATOR` rows and recording is disabled. Verify: `CdcOutputSinkTest` shows that neither table changes, the error says to enable recording, and the same batch id then succeeds with recording enabled.
- [x] 3.5 Update `db/README.md` with the new column, reasons and migration script, and `docs/STATE-STORE-DEBUG.md` and `docs/PIPELINE_DIAGRAMS.md` with the new state. Verify: the documented state names and fields match `TransactionOrderingProcessor.init` and the bean classes, and the documented reasons match `DroppedEvent.Reason`.

## 4. Skip requests in the sequencer

- [x] 4.1 Add `ControlInput`, the request parser, `CdcJsonParsing.parseControlRequests` and the `CdcRows` conversion, without adding union columns. Verify: tests cover a valid request, a request for another job, invalid JSON (`UNPARSEABLE`), a missing xid or csn (`MISSING_IDS`), a missing job name, an unknown command, a non-numeric csn, and a missing or negative `minBlockedMs`. None of them may throw.
- [x] 4.2 Process requests in `TransactionSequencer` with the step order and acceptance rules in design.md section 4. Verify: `TransactionSequencerTest` covers every scenario in these `blocked-transaction-recovery` requirements: "A skip applies only to a blocked, incomplete head", "Each skip request is used once", and "Emission continues in order after a skip". It also checks that a skip removes all of the transaction's queue, summary, event and position entries, and that the audit rows have the counts, images, Kafka sources and operator's reason.
- [x] 4.3 Check `skipped` before replays for tracked-table events and for markers. Verify: `TransactionSequencerTest` covers every scenario in "Input for skipped transactions is dropped" and "Late input for a skipped transaction is recorded in full", including summary mode and a cursor that has passed the skipped CSN.
- [x] 4.4 Add skip tests for a 55,000-event transaction. Verify: each buffered event is read and removed once, no entries are left behind, and accepting an event takes a constant number of state operations, including the one `skipped` lookup.
- [x] 4.5 Update the ordering rules in the `TransactionSequencer` Scaladoc, `CLAUDE.md`, `README.md`, `docs/IMPLEMENTATION.md`, `docs/PIPELINE_DIAGRAMS.md` and `docs/STRIPE-CDC-COMPARISON.md`, and the per-event cost in `docs/PERFORMANCE-ESTIMATES.md`. Verify: searching these files for `never skip` and `never skipped` finds no text that rules out operator skips.

## 5. Control topic and startup

- [x] 5.1 Add the control source to `KafkaSourceOptions.forJob` under the key `control-commands`. It always starts at `earliest` and uses the usual per-batch limit. Verify: `KafkaSourceOptionsTest` covers a shared default of `latest`, and `ModelResolverTest` shows that `starting-offsets.control-commands` is rejected.
- [x] 5.2 Add the control topic client behind an interface. It checks that the topic exists and has exactly one partition without creating it, and publishes with `acks=all` and idempotence, waiting for confirmation. Verify: unit tests with a fake client cover a missing topic, a wrong partition count, an unreachable broker, and a publish timeout, whose error says that the request may have been stored.
- [x] 5.3 Add the skip argument parser. It reads only system properties, splits at the last `:`, and checks the job config and shared defaults separately for either setting. Verify: unit tests cover every scenario in "Invalid skip arguments are refused", a reason without a skip argument, a list of transactions, and a config value overridden by a system property.
- [x] 5.4 Connect the source, checks and publishing to `TransactionalCdcProcessingApp` in the startup order in design.md section 7. Put the startup steps in a class that can be tested without running the app. Verify: a test with fakes checks the order, that nothing is published after a failed check, and that the published request contains the job, xid, csn, reason and alert threshold. Review `ScdType1MergeApp` to confirm that it doesn't use the control topic client.
- [x] 5.5 Document creating the topic, its access control and retention, the fixed starting position, and the new checkpoint needed after a rename, in `README.md` and `gg-configs/README.md`. Add this change's migration and rollback steps to `gg-configs/README.md`. Verify: the steps match design.md's Migration Plan, and the documented property names match the code.

## 6. Abend

- [x] 6.1 Add the `STATUS` output kind, and emit one status row per sequencer step. Keep these rows out of both Delta writes. Verify: encoder and sequencer tests cover clear, short and overfilled heads, and `CdcOutputSinkTest` shows that status rows are never written.
- [x] 6.2 Add `AbendMonitor` and the Kafka offset parser, using the samples from 1.3. Verify: unit tests with a fake clock cover every scenario in "Stage 1 abends when the head makes no progress", "Abend time counts only in the current run" and "Kafka backlog pauses the abend time". They also cover missing or malformed offsets, several partitions, and a status whose batch has not been reported as committed.
- [x] 6.3 Connect the status handoff, progress listener and polling loop to stage 1. On an abend, stop the query, then Spark, then throw `BlockedTransactionException` with the required details. Verify: unit tests check the message for short and overfilled heads. Integration tests check that the query stops both between batches and during one, that a restart reads a republished event and emits the transaction, and that errors from the query itself still propagate.
- [x] 6.4 Run the packaged app's shutdown path through `spark-submit` with a small test main class that uses the same stop-and-throw code. Verify: the process ends on its own with a non-zero exit code and prints the error.
- [x] 6.5 Write the operator runbook, `docs/BLOCKED-TRANSACTIONS.md`, and link to it from `README.md` and `CLAUDE.md`. Cover:
  - reading the error, and choosing between republishing and skipping
  - the skip argument, how to confirm a skip, and the reasons for rejection
  - removing the argument after use, and turning off automatic restarts
  - finding the audit rows, and matching late copies to their originals
  - comparing with Oracle and correcting data at the source, without adding skipped rows to the stream table
  - checking other jobs that track the same tables
  - the fact that a marker outage with nothing queued doesn't cause an abend

  Verify: every property, reason and column in the runbook matches the code, and its queries run on local Delta tables made with the shipped DDL.

## 7. Integration checks

- [x] 7.1 Add crash tests with a real checkpoint and local Delta tables. Crash after the stream table write, and again after the `dropped_events` write, for both a batch that skips B and one that blocks at B. After each crash, restart with and without a skip argument, and with a changed alert threshold. Publish the argument's request to the test control source at restart, as stage 1 would. Verify: in every combination, the rerun makes the same decision, each stream and audit row is written exactly once, transactions are in commit order, and state matches the tables.
- [x] 7.2 Run `./mvnw clean package` with no stage running from this project's `target/`. Verify: all tests pass, and `GoldenOutputTest` passes without re-recording.
- [ ] 7.3 With the user's approval, test on the local stack using a scratch job with its own Kafka topics (including metadata and control topics), Delta tables and checkpoints, so the orders job isn't affected. Publish test events and markers directly to the scratch topics, with one declared event missing. Set short alert and abend times. Verify:
  - stage 1 abends with a non-zero exit code and the documented error
  - after the missing event is republished, a restart emits the transaction
  - for a second stuck transaction, a restart with the skip argument records it in `dropped_events` and emits the transactions behind it in order
  - an event that arrives later is recorded as `LATE_FOR_SKIPPED_TRANSACTION`
  - a restart with the same argument is rejected and keeps running

  Remove the scratch resources afterward.
- [ ] 7.4 With the user's approval, and after the user has migrated and restarted the orders job, run `./mvnw -Pe2e verify -Dit.test=CorrectnessOrderingIT`. Verify: the suite passes, and neither new reason appears in `dropped_events` for that run.
