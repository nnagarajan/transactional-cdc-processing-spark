# Tasks

The working tree holds uncommitted work from `blocked-transaction-recovery`, including changes to files edited here. Build on it, and don't revert or reformat it.

## 1. Application log level

- [ ] 1.1 Add the `LogCapture` test helper (design D7). Verify with a small test: it captures an event with its level and message, and closing it removes the appender and restores the previous level, even if the test body throws.
- [ ] 1.2 Add `job.log-level = "INFO"` to `cdc-defaults.conf`, and add `AppLogging` with `parse` and `apply` (D1). Verify with `AppLoggingTest`:
  - The default is `INFO`.
  - All eight levels work in upper and lower case.
  - `DEBGU` fails, and the error names `job.log-level` and the value.
  - `apply` changes the package's level but not the root level.
- [ ] 1.3 Parse the level in `StageOneSettings` for stage 1, and before the session is created in `ScdType1MergeApp`. In both apps, apply it right after `setLogLevel`. Verify:
  - A test shows that `StageOneSettings` rejects a bad level when a skip argument is given, before anything can be published.
  - `AppConfigTest` shows that `-Djob.log-level` overrides the job file and the default.
- [ ] 1.4 Pass the level through `orderTransactions` to `TransactionOrderingProcessor`, and apply it in `init` (D2). Verify in `TransactionOrderingProcessorIntegrationTest`: with `INFO`, a run captures the sequencer's INFO lines although the package was at `WARN`; with no level, the package's level doesn't change.
- [ ] 1.5 Document `job.log-level` in the settings tables of `docs/IMPLEMENTATION.md` and `docs/ADDING-A-JOB.md`. Cover how it differs from `spark.log-level`, and that it overrides this package's level in a custom `log4j2.properties`. Verify that the default and the allowed values match `cdc-defaults.conf` and `AppLogging`.

## 2. Stage 1 transaction messages

- [ ] 2.1 Add `matches` and `remaining` to `TransactionCompletion`, and use `matches` in `isComplete` (D4). Verify with unit tests:
  - They cover a missing marker, partial, complete and zero counts, and one table over its count while another still needs events. Remaining counts are never negative.
  - Neither new function logs anything.
  - The existing `TransactionStateTest` and `TransactionSummaryTest` pass unchanged.
- [ ] 2.2 Log arrival and completion in `acceptData` and `acceptMarker`, at INFO (D3, D4). Verify in `TransactionSequencerTest`:
  - Arrival is logged once, whether an event or the marker comes first. A marker's arrival includes the declared counts.
  - Completion is logged once, whether an event or the marker causes it, and also behind an incomplete head.
  - Dropped input (replays, duplicates, unknown tables, skipped transactions) logs no arrival.
  - A transaction with too many events logs no completion and no extra errors.
  - A marker that declares only another job's tables logs its arrival and completion at INFO, with zero counts.
- [ ] 2.3 Add the INFO lines for buffered events, for markers that arrive after events, and for the waiting head (D3). Verify in `TransactionSequencerTest`:
  - They match the spec's scenarios for remaining, unknown and excess counts, and for a marker that arrives after events.
  - A duplicate event logs no buffered line.
  - A timer step logs the waiting head with the number of transactions behind it, and an empty queue logs nothing. The blocked-transaction alert tests pass unchanged.
- [ ] 2.4 Keep the existing INFO emission line in `TransactionOrderingProcessor` for every transaction, in emission order. Verify with a new integration test, with three transactions released together and one transaction that has no events for this job.
- [ ] 2.5 Verify with tests that logging doesn't affect processing:
  - The same input at `WARN` and at `INFO` gives identical results, final state and `InMemorySequencerStore` operation counts. Include a blocked head, duplicates and a timer step.
  - With a distinctive value in the before and after images, no progress message contains it.
- [ ] 2.6 Add a "Following a Transaction in the Logs" section to the Monitoring section of `docs/IMPLEMENTATION.md`, with example lines. Cover:
  - Each stage 1 message, and the difference between complete and emitted
  - How much output to expect (one line per buffered event), log rotation, and using `-Djob.log-level=WARN` for bulk loads, performance tests and backlogs
  - Repeated lines after a retry
  - Where the lines appear with a `local[...]` master and on a cluster

  Link to the section from "Read the Error" in `docs/BLOCKED-TRANSACTIONS.md`. Verify that the example lines match messages captured by the tests, and that the link works.

## 3. Stage 1 batch summary

- [ ] 3.1 Log the batch summary in `CdcOutputSink.writeBatch` after both writes, while the batch is cached, and only if INFO is enabled (D5). Verify in `CdcOutputSinkTest`:
  - The counts and CSN range are right, including for CSNs with different numbers of digits (`900` and `1000`).
  - A batch with only drop records logs a summary, with no CSN range. A batch with only a status row logs none.
  - A failed write logs no summary.
  - At `WARN`, the sink starts no aggregation job for the summary. Compare Spark job counts using a listener.
  - The existing tests for status callbacks and rerun batches pass unchanged.
- [ ] 3.2 Add the batch summary to the section from 2.6, including why it says "Processed" for a rerun batch. Verify that the example matches a captured message.

## 4. Stage 2 progress

- [ ] 4.1 Add `MergeProgressLogger` with a limit that tests can change (D6). Verify with `MergeProgressLoggerTest`:
  - The order is arrivals, merge, merged lines, then the summary, with transactions in numeric CSN order and then `xid` order.
  - If the merge fails, the arrivals are logged, no merged line or summary is, and the same exception is thrown.
  - Exactly at the limit, every transaction is listed. One over the limit, the list is marked incomplete, the row count is exact, and the merge gets every row.
  - If one transaction's rows are in two batches, each batch logs its own number of rows.
  - An empty batch logs nothing. At `WARN`, the logger starts no Spark job and still runs the merge.
- [ ] 4.2 Use it in `ScdType1MergeApp` in place of the `Processing batch` line and its `count()`, and remove `Merged a batch into …` from `CurrentStateMerger`. Verify that `ScdType1MergerTest` passes unchanged, and that searching `src/main` finds neither old message.
- [ ] 4.3 Add stage 2's messages to the section from 2.6. Say that stage 2 has no buffer, that a transaction can be split across batches, and that each batch lists at most 10,000 transactions. Update the component descriptions in `CLAUDE.md`, and link to the section from `README.md`. Verify that the links work, and that the limit matches the code.

## 5. Integration checks

- [ ] 5.1 Run `./mvnw clean package`. Verify that all tests pass, including `GoldenOutputTest` without re-recording its files and the `blocked-transaction-recovery` tests. Run `openspec validate add-progress-logging --strict` and verify that it passes.
- [ ] 5.2 With the user's approval, run both stages with `spark-submit` and a `local[2]` master. Use a scratch job with its own Kafka topics (including metadata and control topics), Delta tables and checkpoints, so the orders job isn't affected. Verify on the console:
  - At the default level, a transaction can be followed from arrival to completion, emission and stage 1's batch summary, then arrival and merge in stage 2. No Spark INFO lines appear.
  - Also at the default level, a transaction with one event held back shows what remains and then the waiting head. Once the event is sent, the transaction completes and is emitted.
  - At `WARN`, no progress lines appear after the session has started.
