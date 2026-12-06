# Tasks

This change builds on `blocked-transaction-recovery` (commit `3fa6781`), which changed several of the same files. Don't revert or reformat that work.

## 1. Log level from the job config

- [x] 1.1 Add the `LogCapture` test helper (design D7). Verify with a small test: it captures an event with its level and message, and closing it removes the appender and restores the previous level, even if the test body throws.
- [x] 1.2 Set `spark.log-level = "INFO"` in `jobs/orders.conf` (D1). Verify:
  - `AppConfigTest` shows that the orders job uses `INFO`, a job config without the setting uses `WARN`, and a job file's value overrides the default. `-Dspark.log-level` overrides them all.
  - A test shows that Spark's `setLogLevel` rejects `DEBGU` with an error that gives the value. Check in the code that stage 1 calls it before `StageOneStartup.run`.
- [x] 1.3 Add `spark.log-level = "INFO"` to the example job config in `docs/ADDING-A-JOB.md` and to the `create-cdc-job` skill's template. Document the setting in the settings tables of `docs/IMPLEMENTATION.md` and `docs/ADDING-A-JOB.md`: the shared default, `-Dspark.log-level`, that it applies to Spark too, and that it doesn't set the level of a cluster's executors. Verify that the values match `reference.conf` and `jobs/orders.conf`.

## 2. Stage 1 transaction messages

- [x] 2.1 Add `matches` and `remaining` to `TransactionCompletion`, and use `matches` in `isComplete` (D4). Verify with unit tests:
  - They cover a missing marker, partial, complete and zero counts, and one table over its count while another still needs events. Remaining counts are never negative.
  - Neither new function logs anything.
  - The existing `TransactionStateTest` and `TransactionSummaryTest` pass unchanged.
- [x] 2.2 Log arrival and completion in `acceptData` and `acceptMarker`, at INFO (D3, D4). Verify in `TransactionSequencerTest`:
  - Arrival is logged once, whether an event or the marker comes first. A marker's arrival includes the declared counts.
  - Completion is logged once, whether an event or the marker causes it, and also behind an incomplete head.
  - Dropped input (replays, duplicates, unknown tables, skipped transactions) logs no arrival.
  - A transaction with too many events logs no completion and no extra errors.
  - A marker that declares only another job's tables logs its arrival and completion at INFO, with zero counts.
- [x] 2.3 Add the INFO lines for buffered events, for markers that arrive after events, and for the waiting head (D3). Verify in `TransactionSequencerTest`:
  - They match the spec's scenarios for remaining, unknown and excess counts, and for a marker that arrives after events.
  - A duplicate event logs no buffered line.
  - A timer step logs the waiting head with the number of transactions behind it, and an empty queue logs nothing. The blocked-transaction alert tests pass unchanged.
- [x] 2.4 Keep the existing INFO emission line in `TransactionOrderingProcessor` for every transaction, in emission order. Verify with a new integration test, with three transactions released together and one transaction that has no events for this job.
- [x] 2.5 Verify with tests that logging doesn't affect processing:
  - The same input at `WARN` and at `INFO` gives identical results, final state and `InMemorySequencerStore` operation counts. Include a blocked head, duplicates and a timer step.
  - With a distinctive value in the before and after images, no progress message contains it.
- [x] 2.6 Add a "Following a Transaction in the Logs" section to the Monitoring section of `docs/IMPLEMENTATION.md`, with example lines. Cover:
  - Each stage 1 message, and the difference between complete and emitted
  - How much output to expect (one line per buffered event), log rotation, and setting `spark.log-level` to `WARN` for bulk loads, performance tests and backlogs
  - How to filter out Spark's INFO messages
  - Repeated lines after a retry
  - Where the lines appear with a `local[...]` master and on a cluster

  Link to the section from "Read the Error" in `docs/BLOCKED-TRANSACTIONS.md`. Verify that the example lines match messages captured by the tests, and that the link works.

## 3. Stage 1 batch summary

- [x] 3.1 Log the batch summary in `CdcOutputSink.writeBatch` after both writes, while the batch is cached, and only if INFO is enabled (D5). Verify in `CdcOutputSinkTest`:
  - The counts and CSN range are right, including for CSNs with different numbers of digits (`900` and `1000`).
  - A batch with only drop records logs a summary, with no CSN range. A batch with only a status row logs none.
  - A failed write logs no summary.
  - At `WARN`, the sink starts no aggregation job for the summary. Compare Spark job counts using a listener.
  - The existing tests for status callbacks and rerun batches pass unchanged.
- [x] 3.2 Add the batch summary to the section from 2.6, including why it says "Processed" for a rerun batch. Verify that the example matches a captured message.

## 4. Stage 2 progress

- [x] 4.1 Add `MergeProgressLogger` with a limit that tests can change (D6). Verify with `MergeProgressLoggerTest`:
  - The order is arrivals, merge, merged lines, then the summary, with transactions in numeric CSN order and then `xid` order.
  - If the merge fails, the arrivals are logged, no merged line or summary is, and the same exception is thrown.
  - Exactly at the limit, every transaction is listed. One over the limit, the list is marked incomplete, the row count is exact, and the merge gets every row.
  - If one transaction's rows are in two batches, each batch logs its own number of rows.
  - An empty batch logs nothing. At `WARN`, the logger starts no Spark job and still runs the merge.
- [x] 4.2 Use it in `ScdType1MergeApp` in place of the `Processing batch` line and its `count()`, and remove `Merged a batch into …` from `CurrentStateMerger`. Verify that `ScdType1MergerTest` passes unchanged, and that searching `src/main` finds neither old message.
- [x] 4.3 Add stage 2's messages to the section from 2.6. Say that stage 2 has no buffer, that a transaction can be split across batches, and that each batch lists at most 10,000 transactions. Update the component descriptions in `CLAUDE.md`, and link to the section from `README.md`. Verify that the links work, and that the limit matches the code.

## 5. Integration checks

- [x] 5.1 Run `./mvnw clean package`. Verify that all tests pass, including `GoldenOutputTest` without re-recording its files and the `blocked-transaction-recovery` tests. Run `openspec validate add-progress-logging --strict` and verify that it passes.
- [ ] 5.2 With the user's approval, run both stages with `spark-submit` and a `local[2]` master. Use a scratch job with its own Kafka topics (including metadata and control topics), Delta tables and checkpoints, so the orders job isn't affected. Verify on the console:
  - With `spark.log-level = "INFO"` in the job config, a transaction can be followed from arrival to completion, emission and stage 1's batch summary, then arrival and merge in stage 2.
  - Also at `INFO`, a transaction with one event held back shows what remains and then the waiting head. Once the event is sent, the transaction completes and is emitted.
  - With `spark.log-level = "WARN"` in the job config, no progress lines appear after the level is set.
