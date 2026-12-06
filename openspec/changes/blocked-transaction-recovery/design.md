# Design

## Context

See proposal.md for motivation and `specs/` for the required behavior. These facts about the current code shape the design:

- **One sequencer.** `TransactionSequencer` runs as a single task under one key. `Cursor.blockedSinceMs` is saved state, so it keeps its value across restarts. `BlockedAlert` is only logged on the executor, so the driver never sees it.
- **Failed batches are rerun with the same offsets.** Throwing from the operator or from `foreachBatch` leaves the batch uncommitted. A restart reruns it with the same input and fails again, so it never reaches a republished event.
- **Delta writes are idempotent by batch id.** `CdcOutputSink` uses `txnVersion = batchId`. If a rerun makes a different decision from a first run that already wrote to Delta, the second write is ignored and state no longer matches the tables. The result is lost or duplicated transactions.
- **Buffered input has no Kafka source.** `DataChangeEvent` and `TransactionSummary` don't store the topic, partition or offset that the audit rows need.
- **Replay summaries drop images.** With `replay-detail = summary`, rows with a replay reason are folded together without their images.
- **Both stages validate the same config.** Both stages and `CdcModelTool` use `ModelResolver`. `-D` settings override the job config, which overrides the shared defaults.

## Goals / Non-Goals

**Goals:**
- Every decision that changes saved state or output comes from checkpointed input, so reruns are deterministic.
- The abend decision has no effect on saved state.
- The sequencing rules stay testable without Spark, through `SequencerStore`.

**Non-Goals:**
- Upgrading existing checkpoints. Stage 1 starts on a new one.
- A command-line tool for sending requests. The request format would allow one later.
- Exactly-once publishing. Duplicate requests are safe because a request for an already skipped transaction is rejected.

## Decisions

### 1. Stop from the driver, not from a batch

```
 sequencer step --> STATUS row --> foreachBatch holds it under its batch id
                                              |
                    batch commits --> onQueryProgress(batch id, source offsets)
                                              |
                                        AbendMonitor
                                              |
                    main thread polls --> query.stop() --> spark.stop() --> throw
```

- `SequencerOutput` gains a `STATUS` kind. Every step emits one status row: either clear, or the head's `xid:csn`, its received and declared counts in tracked order, and the number of transactions queued behind it. The sink doesn't write status rows. If a batch runs both an input step and a timer step, either row is valid, because a timer step has no input and so can't change the head or its counts.
- `foreachBatch` passes the status to the driver under its batch id, after the table writes succeed. `AbendMonitor` uses it only when a `StreamingQueryListener` reports progress for that batch. Task 1.1 confirms that progress is reported after the batch commits.
- The main thread replaces `awaitTermination()` with a loop around `awaitTermination(1000)`. When the monitor decides to abend, the main thread stops the query, stops Spark, and throws `BlockedTransactionException`. Errors from the query itself still propagate as they do today.
- Throwing from `main` makes `spark-submit` exit non-zero and fails a Databricks run. Stopping Spark first keeps its threads from holding the process open.

`query.stop()` may interrupt the next batch. That batch is rerun after the restart, which is safe because the abend isn't part of the batch's input or result.

*Alternatives:* throwing in the operator or in `foreachBatch` causes the restart loop described above. `System.exit` skips an orderly shutdown and is discouraged on Databricks.

### 2. Abend time

`AbendMonitor` is plain Scala code with an injected monotonic clock. It tracks the current head, its received counts and the time counted so far:

- A clear status, a different head or changed counts resets the time to zero.
- Time between two consecutive progress reports counts only if the head and counts are unchanged and neither report shows a relevant backlog. Otherwise, the time already counted is kept.
- A table is *short* when it has fewer events than declared, and *overfilled* when it has more. The relevant topics are those of the short tables. If any table is overfilled, backlog is ignored.
- A topic has a backlog when its source's `endOffset` is behind its `latestOffset` in any partition. Sources are matched by the topic name in the offset JSON, not by position or description. If either value is missing or can't be parsed, the backlog is unknown: no time counts, and a warning is logged once per head.
- A new monitor is created at each start, so `blockedSinceMs` never counts toward an abend.

Comparing a batch's end offset with the latest offset seen when the batch was planned works on busy topics. The two differ only when the batch was capped or otherwise behind, not whenever new messages arrive.

`job.ordering.abend-after` is `30 minutes` in `cdc-defaults.conf`. It can't be shorter than the alert threshold. Otherwise, a job could abend before a request, whose minimum blocked time is that threshold, could be accepted.

*Alternatives:* using `blockedSinceMs` would abend right after a restart, before a fix could be read. Resetting the time on every backlog could prevent an abend indefinitely on a topic that is sometimes capped. An event found in the backlog changes the counts, so pausing is enough.

### 3. Skip requests are streaming input

Passing the argument straight to the operator would make reruns depend on how the process was started:

| First run of batch N (stream table written, then crash) | Rerun of batch N | Result without this design |
|---|---|---|
| no skip: emits A, blocks at B | skips B, emits C and D | Delta ignores the second write, so C and D are lost |
| skips B, emits C and D | no skip: blocks at B | C and D stay queued and are later written again |

Instead, stage 1 publishes a JSON request to the control topic, which it also reads as a Kafka source:

```json
{"command":"skip-transaction","job":"orders","xid":"x1","csn":"500","reason":"INC-42","minBlockedMs":600000}
```

Spark saves the topic's offsets with each batch, so a rerun reads the same requests. `minBlockedMs` is stored in the request, so a later change to the alert threshold can't change a rerun's decision. The blocked time is measured with the batch's processing time, which a rerun must reuse. Task 1.2 confirms that it does. If it doesn't, implementation stops until this decision is revised.

`parseControlRequests` keeps the union's columns: `event_type = #CONTROL` (a data event's type is its table name, and no unquoted Oracle name starts with `#`), the source columns, and the request JSON in `raw_value`. `CdcRows` turns each row into a `ControlInput`, which is parsed in plain code so that a bad request can't fail the query:
- A message that isn't valid JSON becomes a `RAW_DROP` row with reason `UNPARSEABLE`. A request that names this job or no job, but lacks an xid or csn, becomes one with reason `MISSING_IDS`. These rows use the existing audit path, and the rejection is also logged.
- A valid request that names another job is ignored.
- Other problems are rejected and logged. Examples are no job name, an unknown command, a non-numeric csn, or a missing or negative `minBlockedMs`.

*Alternatives:* a Kafka topic was chosen over a folder of request files, which would need shared storage with its own access control, cleanup and retention. A Delta table of requests would add a catalog dependency to the sequencer's input.

### 4. Rules for accepting a request

In each step, the sequencer:

1. applies data events, unusable messages and markers as it does today
2. runs `emitReady`
3. processes control requests in `(partition, offset)` order
4. if a request was accepted, runs `emitReady` again
5. runs the purge and the blocked check

A request is accepted only when all of these hold:
- nothing was emitted in step 2, and no request has been accepted in this step
- its `xid:csn` is the head of the queue, which step 2 left incomplete
- `blockedSinceMs >= 0` and `now - blockedSinceMs >= minBlockedMs`

Otherwise it is rejected, with a specific reason: already skipped, already emitted, not the head (naming the current head), not blocked for long enough, or another transaction already skipped in this step. "Already emitted" can be confirmed only at or below the cursor. Any other transaction that isn't the head is reported as "not the head".

An accepted skip:
- removes the transaction through `removeTransaction`, which stays the only way buffered entries leave state and which returns the events for the audit rows
- removes its queue entry and advances `nextSeqToEmit`
- adds its key to `skipped`
- resets `blockedSinceMs` to `-1`, and the next step starts timing the new head

A skip never calls `recordEmitted`, so `lastEmittedCsn` still means "emitted". If step 4 emits later transactions, the cursor advances and the purge runs as it does today.

The sequencer never throws because of a control request, even one read from an unexpected partition. A throw would recreate the restart loop.

*Alternative:* matching on CSN alone could discard another transaction with the same CSN that is still arriving. Keeping rejected requests for later could skip a healthy transaction, for example while a rebuild catches up.

### 5. State

| State | Change |
|---|---|
| `skipped` (new) | `MapState[String, Long]`: `xid:csn` → processing time of the skip. Never removed |
| `events` | `DataChangeEvent` gains its source topic, partition and offset |
| `transactions` | `TransactionSummary` gains its marker's source topic, partition, offset and index |

`SequencerStore` gains `isSkipped` and `putSkipped`. For tracked-table events and for markers, the sequencer checks `skipped` before it checks for replays. Otherwise, once the cursor passes the skipped CSN, late events would look like replays and summary mode would remove their images. For events of untracked tables, the skipped check doesn't apply, and existing checks are unchanged.

`skipped` grows by one small entry per operator action. Removing old entries would turn their late events back into replays, or even queue the transaction again, so entries are kept for the life of the checkpoint.

The source fields also appear in `EmittedTransaction.events`. `StreamShaper` selects the columns it needs, so its output must not change. `GoldenOutputTest` checks this.

### 6. Audit rows

| Input | `itemKind` | `reason` |
|---|---|---|
| Marker of a skipped transaction | `MARKER` | `SKIPPED_BY_OPERATOR` |
| Each of its buffered events | `DATA_EVENT` | `SKIPPED_BY_OPERATOR` |
| Event or marker that arrives later | `DATA_EVENT` or `MARKER` | `LATE_FOR_SKIPPED_TRANSACTION` |

- The marker row stores received counts in `bufferedCounts` and the operator's reason in a new nullable column, `operatorReason`. Neither new reason is a replay reason, so these rows are never summarized.
- Positions aren't kept after a skip. A resent copy is recorded as late, and can be matched to its original by `xid`, `csn`, `tableName` and `pos`.
- Before any write, the sink checks for `SKIPPED_BY_OPERATOR` rows while recording is disabled, and fails the batch if there are any. The batch can't succeed until recording is enabled again. The alternative is losing the skipped data without any record. Rejecting the request in the sequencer instead would make the decision depend on a setting that could change before a rerun.
- `DroppedEventsRequiredColumns` gains `operatorReason`, so stage 1 refuses to start on an old table. `db/alter_dropped_events_add_operator_reason.sql` adds the column.

### 7. Configuration, arguments and startup

- `JobConfig` parses `job.kafka.control-topic` and the metadata topic. `ModelResolver` adds the missing, blank and reused-topic errors to its list, and `JobModel` gains `controlTopic`. Stage 2 and `CdcModelTool` validate it too, so a config is either valid everywhere or nowhere. `cdc-defaults.conf` doesn't set it, because a default would hide a missing value.
- The control source's key is `control-commands`. The existing check for unknown `starting-offsets` keys already rejects it, so `KafkaSourceOptions` always uses `earliest` for this source. The per-batch offset limit still applies. An entity named `control-commands` is rejected, because it would make that key valid.
- Stage 1 reads the skip argument and reason from system properties only. To detect them in the job config or defaults, it checks those layers without system properties. Looking only at the merged config would miss a value that a system property overrides.
- The csn is the part of the argument after the last `:`. The separator is the same as in state keys, and xids may contain dots.

Stage 1 starts in this order: validate config and arguments, check the tables, check the control topic, publish any request, start the query. A failed check therefore never leaves a request on the topic.

The topic check calls `describeTopics` on Kafka's `AdminClient`, which doesn't create topics. Publishing uses `acks=all` and idempotence, and waits for confirmation. If publishing times out, the request may still have been stored. The error must say so. A request stored this way may be read at the next start, but the acceptance rules still apply. Both clients use `kafka-clients`, which `spark-sql-kafka` already brings in, and the same `job.kafka.bootstrap-servers` as the sources. Both sit behind a small interface so that startup can be tested without a broker.

### 8. Access control

Control messages aren't signed, so Kafka access control decides who can request a skip. Write access belongs only to operations and the account that runs stage 1. With one topic per job, access can be granted per job, and no job reads requests meant for another. Requests still name their job, in case a topic is shared.

## Risks / Trade-offs

- **[Progress might be reported before a batch commits, or a rerun might use a new batch time]** → Tasks 1.1 and 1.2 test both on Spark 4.1.1 before any production code. If either fails, work stops and the design is revised.
- **[An automatic restart keeps abending]** → The runbook says to turn off automatic restarts for this failure. Each restart still gets a full `abend-after` period to read a fix.
- **[A skip argument left in place sends a new request on every restart]** → A request for an already skipped transaction is rejected. A fresh request still has to meet every acceptance rule. One risk remains: after a rebuild, which clears `skipped`, an old argument could skip the same transaction if it is stuck again. The runbook says to remove the argument after use.
- **[A skip loses changes]** → The audit rows hold what arrived, not the missing event. The runbook tells operators to compare the affected rows with Oracle and correct them at the source. It warns against adding skipped rows to the stream table, which would break commit order.
- **[Jobs disagree after a skip]** → A skip applies to one job. The runbook lists checking the other jobs that track the transaction's tables.
- **[A large skipped transaction produces many audit rows]** → This costs about as much as emitting it: each event is read once and held in memory once.
- **[Unknown backlog prevents an abend]** → A warning is logged, and the blocking alert still works.
- **[Control topic renamed or recreated]** → Spark's saved offsets include the topic name, so either one needs a new checkpoint. This is documented with the setting.
- **[Buffered events take more space]** → Each gains a topic name and two numbers. The number of state operations per event doesn't change, apart from one `skipped` lookup.

## Migration Plan

1. Create a control topic for each job, with one partition and restricted write access. Keep messages longer than the longest time a job may be down.
2. Add `job.kafka.control-topic` to every job config, and run `scripts/cdc-model.sh check` on each.
3. Stop stage 1. Run `db/alter_dropped_events_add_operator_reason.sql`, or recreate `dropped_events` if its rows aren't needed.
4. Turn off automatic restarts for stage 1.
5. Deploy the new version and start stage 1 on a new checkpoint, following "Migrating an existing deployment" in `gg-configs/README.md`. Reading from `earliest` into tables that already hold data would write it again, so empty them first. On a development stack, `scripts/reset-pipeline.sh` empties the tables and deletes both checkpoints.
6. Stage 2 needs the updated config. It can keep its checkpoint unless the stream table was emptied or recreated.

**Rollback:** stop both stages and restore the previous version, config and tables to a matching point. An old stage 1 checkpoint is safe only if it and the stream table are from the same point. Otherwise, empty the tables and rebuild on new checkpoints. The previous version ignores the added `dropped_events` column and the control topic.
