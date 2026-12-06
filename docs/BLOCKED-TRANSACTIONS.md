# Blocked Transactions: Operator Runbook

Stage 1 (`TransactionalCdcProcessingApp`) emits transactions strictly in commit order. If the
transaction at the head of the queue can't complete, nothing behind it is emitted. This page covers
what stage 1 does then, and how to recover.

| When | What happens |
|---|---|
| The head has been blocked for `job.ordering.blocked-alert-threshold` (default 10 minutes) | Stage 1 logs `Transaction <xid:csn> has blocked emission for ...` and keeps running |
| The head has made no progress for `job.ordering.abend-after` (default 30 minutes; `off` disables it) | Stage 1 stops with `BlockedTransactionException` and a non-zero exit code |

**Turn off automatic restarts for this failure.** Otherwise the job keeps restarting and stopping
without anyone looking at it. Stage 2 (`ScdType1MergeApp`) can keep running.

## When Stage 1 Stops

The time counts from zero each time stage 1 starts, whatever happened before. It:
- **starts again from zero** when another event of the head is accepted, or another transaction
  becomes the head
- **pauses** while the topic of a table that is missing events has unread messages, or when stage 1
  can't tell whether it has. In that case it logs `Can't tell whether ... has unread messages`.

There is no maximum: if the time keeps pausing or starting again, stage 1 never stops. Use the
alert to find out early. If a table has *more* events than the marker declares, unread messages are
ignored, because no event can complete the transaction.

**A marker outage doesn't cause an alert or a stop.** Without a marker, nothing is queued, so
nothing is blocked. If `rep3` stops, data events are only buffered. If a single marker is lost, its
events are removed once a later transaction is emitted, and recorded in `dropped_events` with
reason `NO_MARKER_BELOW_CURSOR`. Monitor `rep3` separately.

## 1. Read the Error

```
Stage 1 of job orders stopped: transaction 1342848513.8.14.5716:346346501 made no progress for
30m 4s (job.ordering.abend-after), with 212 transaction(s) queued behind it.
Received/declared: ORDERS: 1/1, ORDER_DETAILS: 1/1, ORDER_LINE_ITEMS: 2/3
```

- **Received is below declared** (`ORDER_LINE_ITEMS: 2/3`): that table is missing events.
- **Received is above declared** (`Waiting can't complete it`): the marker and the data disagree.
  Find out why first, because it can affect other transactions too. For example, compare the tables
  and filters of `kc` and `rep3`.

At log level `INFO`, stage 1 also logs each event it buffers and what each transaction still needs:
see [Following a Transaction in the Logs](IMPLEMENTATION.md#following-a-transaction-in-the-logs).
To see what stage 1 has buffered, use the queries in [STATE-STORE-DEBUG.md](STATE-STORE-DEBUG.md).

## 2. Recover the Missing Event (Preferred)

Check that the event is missing from its topic and not just late, for example because `kc` has
stopped or is lagging. Then get it published again with its original `xid`, `csn`, `pos` and table,
and restart stage 1 **without** a skip argument. Stage 1 reads the event, emits the transaction, and
continues in commit order. Nothing is lost.

If you reposition `kc` to publish it again, other events are published again too. Stage 1 drops
them as replays or duplicates, and records them in `dropped_events`.

## 3. Skip the Transaction

Skip a transaction only if its missing events can't be recovered. **Its changes are left out of
this job's output entirely**, including the events that did arrive.

1. Check that dropped-event recording is on (`job.output.dropped-events.enabled = true`). A skip
   requires it.
2. Restart stage 1 with the argument from the error. The reason is optional, and is recorded:
   ```
   -Djob.ordering.skip-transaction=1342848513.8.14.5716:346346501
   -Djob.ordering.skip-reason=INC-42
   ```
   Give both as `-D` options (with `spark-submit`, in `--driver-java-options`; quote a reason that
   contains spaces). Stage 1 refuses to start if either is in the job config or shared defaults. It
   takes exactly one `xid:csn`: a CSN alone isn't enough, because several transactions can share one.
3. Confirm the skip in the log, or with the query below:
   ```
   Skipped transaction 1342848513.8.14.5716:346346501 at an operator's request (INC-42). Progress: ...
   ```
4. **Remove both arguments before the next restart.** Otherwise every start publishes the request
   again. It's rejected for a transaction that's already skipped. A new checkpoint doesn't know
   about earlier skips, though, so an old argument could skip the same transaction if it's blocked
   again.

If another transaction blocks the queue next, investigate it and decide separately.

### If the Request Is Rejected

Each request is used once and never kept for later. The log says
`Rejecting the request at <topic>:<partition>:<offset> to skip <xid:csn>:` and why:

| Reason in the log | What it means |
|---|---|
| `it was already skipped` | Nothing to do. Remove the argument |
| `it was already emitted, or is below the last emitted CSN` | It may have completed, for example because the missing event arrived. Check the stream table |
| `it is not the blocked head; ...` | Wrong `xid:csn`, or another transaction is the head. The log names the head |
| `it only just became the blocked head` | A transaction was emitted in the same step or just before it. Wait, then request again if it's still blocked |
| `it has been blocked for ...ms, less than the required ...ms` | It must first be blocked for the alert threshold that was set when the request was published. Wait, then request again |
| `<xid:csn> was already skipped in this step` | Only one transaction can be skipped at a time |

To request it again, restart stage 1 with the argument. After a stop caused by `abend-after`, the
transaction has normally been blocked for long enough: the blocked time is part of the saved state,
and `abend-after` can't be shorter than the alert threshold. On a new checkpoint, it starts again
from zero.

If stage 1 refuses to start:

| Error | What to do |
|---|---|
| `Control topic ... does not exist`, or `has ... partitions` | Create `job.kafka.control-topic` with exactly one partition |
| `Timed out publishing the request` | The request may still have been stored. Check the topic, or restart with the argument: a second request for the same transaction is safe |
| `Batch ... skips a transaction, but dropped-event recording is disabled` | Turn recording back on and restart. The batch is rerun; nothing was written or lost |

## 4. Check What Was Skipped

Every input of the transaction that arrived is in `dropped_events`:

| Reason | Rows |
|---|---|
| `SKIPPED_BY_OPERATOR` | One `MARKER` row, with the declared counts (`dataCollections`), the received counts (`bufferedCounts`) and the reason (`operatorReason`). One `DATA_EVENT` row per buffered event, with its full before and after images |
| `LATE_FOR_SKIPPED_TRANSACTION` | One row per event of a tracked table, or marker, that arrived after the skip. These are never summarized |

```sql
-- Skipped transactions: what was declared, what arrived, and why each was skipped
SELECT droppedTs, jobName, xid, csn, operatorReason, dataCollections, bufferedCounts
FROM mymanaged.argus1.dropped_events
WHERE reason = 'SKIPPED_BY_OPERATOR' AND itemKind = 'MARKER'
ORDER BY droppedTs DESC;
```

```sql
-- All input of one skipped transaction, including what arrived late
SELECT reason, itemKind, tableName, opType, pos, before, after, kafkaTopic, kafkaPartition, kafkaOffset
FROM mymanaged.argus1.dropped_events
WHERE jobName = 'orders' AND xid = '1342848513.8.14.5716' AND csn = '346346501'
  AND reason IN ('SKIPPED_BY_OPERATOR', 'LATE_FOR_SKIPPED_TRANSACTION')
ORDER BY tableName, pos, droppedTs;
```

A late row can be the missing event, or another copy of one that was recorded at the skip. This
returns only late events that weren't recorded at the skip:

```sql
SELECT l.jobName, l.xid, l.csn, l.tableName, l.pos, l.after
FROM mymanaged.argus1.dropped_events l
LEFT ANTI JOIN mymanaged.argus1.dropped_events s
  ON s.reason = 'SKIPPED_BY_OPERATOR' AND s.itemKind = 'DATA_EVENT'
 AND s.jobName = l.jobName AND s.xid = l.xid AND s.csn = l.csn
 AND s.tableName = l.tableName AND s.pos = l.pos
WHERE l.reason = 'LATE_FOR_SKIPPED_TRANSACTION' AND l.itemKind = 'DATA_EVENT';
```

An event that never arrived isn't in `dropped_events`. The counts show which table is short, but
not which row.

## 5. Correct the Data

1. List the affected root keys (for the orders job, `ORDER_ID`) from the images of the rows above.
   An event that never arrived may belong to a key that isn't listed, so check the source
   transaction in Oracle if you can.
2. Compare those keys in Oracle with the current table. Rows may be out of date or missing.
3. Correct them **at the source**, so that the fix goes through GoldenGate like any other change. A
   later change with the full row brings the current table up to date, but the stream table's
   history still lacks the skipped change. If the entity has a version column, a row with a lower
   version than the one in the current table isn't applied.
4. **Don't insert skipped rows into the stream table by hand.** That breaks its commit order, which
   stage 2 and other consumers rely on.
5. **Check every other job that tracks the transaction's tables.** A skip applies to one job, so
   others may have emitted their part of the transaction, or may be blocked on it too.

## Who Can Request a Skip

Requests aren't signed. **Anyone who can write to a job's control topic, or start stage 1 with its
account, can request a skip.** Limit write access to operators and that account, and use one control
topic per job. See [gg-configs/README.md](../gg-configs/README.md#control-topic).
