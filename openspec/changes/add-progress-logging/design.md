# Design

## Context

See proposal.md for the motivation. These facts shape the approach:

- **Both apps hide their own INFO lines.** They call `spark.sparkContext.setLogLevel(spark.log-level)`, which sets the root logger to `WARN`. No logger is configured for this project's package, so its classes inherit that level.
- **When the package level is set matters.** I checked this by running a small class with `spark-submit` on Spark 4.1.1, using Spark's default Log4j profile:

  | Step | Package level | Root level |
  |---|---|---|
  | Before the session, after setting the package to `INFO` | `INFO` | `INFO` |
  | Session created, then `setLogLevel("WARN")` | `WARN` (the package setting was lost) | `WARN` |
  | Package set to `INFO`, then `DEBUG` | `INFO`, then `DEBUG`, and those lines are printed | `WARN` |
  | `setLogLevel("WARN")` again | `DEBUG` (kept) | `WARN` |

  Startup lines logged before `setLogLevel` are already printed.
- **The sequencer runs in an executor task.** With a `local[...]` master, that is the driver's JVM. On a cluster it's a separate JVM, which doesn't get the driver's `-D` options or a level set on the driver.
- **`TransactionCompletion.isComplete` logs an ERROR for a transaction with too many events.** Today it's called only for the queue head. Calling it for each event would repeat that error.
- **In a step, `TransactionSequencer.process` handles events before markers.** Within one batch, the marker is therefore often what completes a transaction.
- **`foreachBatch` caches stage 1's batch.** Reading it outside the cache would run the stateful operator again.
- **Stage 2 has no buffer.** Each stream row is one transaction and root key, and the Delta source can split a transaction's rows across batches.

## Goals / Non-Goals

**Goals:**
- Show progress by default on the documented `local[2]` setup, without Spark's INFO output.
- Build messages only from values the step already has, so the per-event path stays constant-time.

**Non-Goals:**
- Metrics, dashboards or structured (JSON) logs.
- Collecting executor logs on the driver.
- A `log4j2.properties` file, or changing `SeedJob`'s log level.
- Tracking a transaction across stage 2 batches.

## Decisions

### D1: Set the package's level in code, after the session exists

A new helper, `AppLogging`, has two functions:
- `parse(config)` reads `job.log-level`. It uses `Level.getLevel` on the trimmed, upper-cased value and fails if that returns null. `Level.toLevel` isn't suitable, because it silently turns an unknown name into `DEBUG`. The helper also rejects any level other than the eight in the spec, because Log4j allows custom levels.
- `apply(level)` calls `Configurator.setLevel("com.technext.demos.txbuffering", level)`.

Both apps parse the level before they create a session, then apply it right after `setLogLevel`. Stage 1 parses it in `StageOneSettings`, so a bad value fails before a skip request is published. The default is in `cdc-defaults.conf`.

Alternatives considered:
- **Set `spark.log-level = INFO`.** Spark's own output would bury the progress lines, and they'd be hard to follow.
- **Ship a `log4j2.properties` file.** Every launch command would need it, on the driver and the executors, and it could replace the cluster's own logging setup. It also couldn't be set with `-Djob.log-level`.

### D2: Pass the level to the stateful operator

`orderTransactions` and `TransactionOrderingProcessor` take an optional level name, `None` by default, so tests and other callers leave log levels alone. The processor applies it in `init`, which runs in the JVM where the sequencer runs. Stage 1 always passes the level. It isn't stored in state or used in any decision.

Without this, `job.log-level` would have no effect on the sequencer on a cluster. For example, `-Djob.log-level=WARN` wouldn't quiet it.

### D3: Log lifecycle and buffer messages where they happen

| Message | Level | Where |
|---|---|---|
| Arrived (event or marker) | INFO | `acceptData` / `acceptMarker`, when no summary exists for the transaction |
| Buffered an event, with what remains | INFO | `acceptData`, after `recordEvent` |
| Marker added to a transaction that has events | INFO | `acceptMarker`, when a summary exists |
| Complete | INFO | Either method, when its input completes the transaction |
| Emitting (existing message) | INFO | `TransactionOrderingProcessor.step` |
| Waiting on the head | INFO | End of `process`, from the `HeadStatus` it already builds |

Every progress message is INFO, as the user asked, so nothing has to be turned on to see what a transaction still needs. Existing messages keep their levels.

Arrival is logged only after all the drop checks. The messages look like this:

```
INFO  Transaction A:500 arrived (event); its marker hasn't arrived yet
INFO  Transaction A:500 arrived (marker). Expecting ORDERS: 1, ORDER_DETAILS: 0, ORDER_LINE_ITEMS: 3
INFO  Buffered ORDER_LINE_ITEMS pos=102 for A:500: 2 event(s) buffered, 2 remaining (ORDER_LINE_ITEMS: 2)
INFO  Buffered ORDERS pos=101 for A:500: 1 event(s) buffered, remaining unknown until its marker arrives
INFO  Marker arrived for A:500: 2 event(s) buffered, 3 remaining (ORDER_LINE_ITEMS: 3)
INFO  Transaction A:500 is complete: 4 event(s). Progress: ORDERS: 1/1, ORDER_DETAILS: 0/0, ORDER_LINE_ITEMS: 3/3
INFO  Emitting transaction A:500. Progress: ORDERS: 1/1, ORDER_DETAILS: 0/0, ORDER_LINE_ITEMS: 3/3
INFO  Waiting on A:500: 1 remaining (ORDER_LINE_ITEMS: 1); 4 transaction(s) queued behind it
```

A message with nothing remaining says `0 remaining`. The list of remaining events names only the tables that still need some.

`TransactionSequencer` already extends `Logging`. Its logging calls are macros that build the message only when the level is enabled. Any value computed outside a call needs its own level check.

No message reads state. Accepting input already loads the summary, and the waiting message uses the step's `HeadStatus`.

*Alternative considered:* return progress records to the driver and log them there. That would put every line on the driver's console on a cluster. It would also add a row per event to the operator's output, and delay each line until the batch is written. The driver's batch summary (D5) covers clusters instead.

### D4: Check completion without side effects

`TransactionCompletion` gets two functions that don't log:
- `matches(hasMarker, expected, received, tracked)` returns whether the marker has arrived and every count is equal.
- `remaining(expected, received, tracked)` returns, per table, `max(0, expected - received)` and any excess. A table over its count is shown as `excess ORDERS: 1`, so excess events never reduce the total remaining for other tables.

`isComplete` keeps its result and its ERROR, and uses `matches` for the comparison. Only emission calls `isComplete`.

Completion is logged once. Each accepted event increases a tracked table's count, and a second marker is dropped as a duplicate. Once the counts match, another accepted event can only make them differ for good. Nothing needs to be stored to prevent repeats.

**Transactions without this job's events** are logged like any other, with zero counts. They need no special case.

### D5: Summarize each stage 1 batch on the driver, after its writes

After both writes, and while the batch is still cached, `CdcOutputSink.writeBatch` logs one line:

```
INFO  Processed batch 12: 3 transaction(s), 9 event(s), CSN 500 to 700; 0 drop record(s)
```

- It's built with one aggregation over the cached rows: the transaction count, the sum of `size(events)`, the lowest and highest CSN as `DECIMAL(38,0)`, and the number of drop rows.
- The aggregation runs only if INFO is enabled. No summary is logged if both counts are zero.
- The drop record count is the number of rows the sequencer produced. It's the same when recording is turned off.
- It says "Processed" rather than "Wrote" because Delta ignores the writes of a batch that was already committed.
- It's logged before the status callback, and doesn't change when or how that callback runs.

If the summary's aggregation fails, the batch fails, like any other failed Spark action. The rerun is safe because both writes are idempotent. Catching the error could hide a lost cache or executor.

### D6: Log stage 2 around the merge, with a limit

A new class, `MergeProgressLogger`, wraps the merge: `run(batch, batchId)(merge)`. `ScdType1MergeApp` calls it from `foreachBatch`. This replaces the current `Processing batch` line, whose `batchDF.count()` is an extra scan. Keeping it out of the `App` object makes it testable.

1. If INFO is disabled, it only runs the merge.
2. Otherwise it groups the rows by `(xid, csn)`, counts them, and sorts by numeric CSN and then `xid`. It collects at most 10,001 results. This uses one scan, like the `count()` it replaces.
3. If the result is empty, it calls the merge, which already returns early for an empty batch, and logs nothing.
4. It logs the arrivals, runs the merge, then logs the merged lines and the summary. If the merge throws, the exception passes through and nothing after it is logged.
5. With more than 10,000 transactions, it lists the first 10,000 and says the list is incomplete. One extra `count()` gives the exact number of rows. Otherwise, the number of rows is the sum of the collected counts. Counting the transactions exactly would need another shuffle, so the summary says "more than 10,000".

```
INFO  Batch 7: transaction A:500 arrived (2 row(s))
INFO  Batch 7: transaction A:500 merged into argus1.orders_current (2 row(s))
INFO  Batch 7: merged 3 row(s) from 2 transaction(s) into argus1.orders_current
```

`CurrentStateMerger`'s `Merged a batch into …` line is removed, because the summary replaces it.

The limit protects the driver. The first batch on a new checkpoint can hold the whole stream table, and logging mustn't be able to run the driver out of memory. It's a constant, with a constructor parameter so tests can use a small limit.

*Alternative considered:* cache the batch to avoid scanning it twice. That would add memory or disk use to every merge, for no fewer scans than today.

### D7: Test with captured log events

A test helper, `LogCapture`, attaches a Log4j Core appender to this project's package logger. When closed, it removes the appender and restores the previous level. Tests check the level and key parts of a message, not its full text.

Surefire can run tests in one JVM, so tests that change the package level must always restore it.

## Risks / Trade-offs

- **[More log output by default]** Stage 1 writes about three lines per transaction, one per buffered event, and one per step that leaves an incomplete transaction at the head. Stage 2 writes two per transaction. Each job also logs other jobs' transactions. → `job.log-level=WARN` turns all of it off, and the docs cover log rotation.
- **[Large transactions and backlogs are slower]** A million-event transaction writes a million lines by default, all from the single sequencer task, and slow log output holds it up. → The docs recommend `WARN` for bulk loads, performance tests and catching up on a backlog. The number of state operations stays the same.
- **[Lines repeat or describe work that isn't committed]** A task retry or batch rerun repeats stage 1's per-transaction lines, which are logged before the writes. → The batch summary is logged only after the writes succeed. The docs explain the difference, and that the tables are the record of what was written.
- **[On a cluster, stage 1's per-transaction lines aren't on the driver's console]** → The driver logs the batch summaries. The docs say where to find the executor logs.
- **[`job.log-level` overrides a level set for this package in a custom `log4j2.properties`]** → This is documented. Appenders, and levels set for more specific loggers, are unaffected.
- **[Jobs that share a JVM share the package level]** The last one to set it wins. → Each job normally runs in its own application. This affects only logging.
- **[Files shared with `blocked-transaction-recovery`]** → Build on the current working tree, make small edits, and run that change's tests too.

## Migration Plan

Deploy the new jar and restart each stage on its existing checkpoint. The state layout, operator output and table schemas don't change. To reduce output, set `-Djob.log-level=WARN`. To roll back, deploy the previous jar on the same checkpoints; it ignores `job.log-level`.
