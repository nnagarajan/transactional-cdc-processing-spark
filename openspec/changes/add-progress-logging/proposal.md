# Proposal

## Why

Once either stage has started, its console shows nothing while transactions flow normally, so an operator can't tell a healthy pipeline from an idle or waiting one. There are two causes. Both apps set the root log level to `spark.log-level` (default `WARN`), which hides their own INFO lines, including the existing `Emitting transaction` line. Most steps in a transaction's life aren't logged at all.

## What Changes

- **Separate log level for the application.** A new setting, `job.log-level` (default `INFO`), controls this project's own log lines. `spark.log-level` still controls Spark and its libraries, and stays at `WARN`. An invalid level fails startup.
- **Every progress message is INFO,** so it all shows by default, with nothing to turn on.
- **Stage 1, per transaction:**
  - One line when a transaction first arrives, whether its first input is an event or its marker.
  - One line when it has all its events.
  - One line when it is emitted. Completed and emitted are separate, because a complete transaction can still wait behind an incomplete one.
  - One summary per micro-batch, after its writes succeed.
- **Stage 1, buffer progress:**
  - One line per event added to a transaction's buffer, with the events still needed per table and in total. Before the marker arrives, the remaining count is shown as unknown.
  - One line when a marker arrives for a transaction that already has events, with what remains.
  - One line per step while an incomplete transaction is at the head of the queue, with what it still needs and how many transactions wait behind it.
- **Stage 2:** for each `xid:csn` in a micro-batch, one line when it arrives and one after the merge succeeds, plus a batch summary. Stage 2 doesn't buffer, so it has no remaining count. At most 10,000 transactions are listed per batch.
- **Other jobs' transactions.** Jobs share the metadata topic, so each job also logs the arrival, completion and emission of transactions that have no events for its tables. Their counts are all zero.
- The application's existing DEBUG lines, for example for duplicate events, stay at DEBUG.
- Log lines never contain row values.

Output tables, state layout, checkpoints, and which transactions are emitted don't change.

## Capabilities

### New Capabilities

- `progress-logging`: what each stage logs about a transaction's progress, at which level, and how that level is set.

### Modified Capabilities

None. The blocked-transaction alert, the removal log and the logging of dropped input keep their current requirements.

## Impact

- **Code:**
  - Both apps, and the checks on stage 1's settings
  - `TransactionSequencer`, `TransactionCompletion` and `TransactionOrderingProcessor`
  - `CdcOutputSink` and `CurrentStateMerger`
  - Two small new helpers: one for the log level, one for stage 2's batch log
- **Configuration:** `job.log-level` in `cdc-defaults.conf`. Existing job configs need no change.
- **Dependencies:** none added. Log4j Core already comes with Spark.
- **Operations:** in stage 1, the console shows about three lines per transaction, one per buffered event, and one per step that leaves an incomplete transaction at the head. In stage 2, it shows two per transaction. Large transactions therefore produce a lot of output. Set `-Djob.log-level=WARN` to go back to a quiet console. On a cluster, stage 1's per-transaction lines go to the executor's log, while its batch summaries go to the driver's console. With a `local[...]` master, everything is on one console.
- **Overlap:** `blocked-transaction-recovery` is in progress, and its uncommitted changes touch several of the same files. This change builds on that working tree and doesn't change its behavior.
