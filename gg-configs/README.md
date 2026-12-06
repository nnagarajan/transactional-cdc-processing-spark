## Extract Scipts

```sh
dblogin useridalias c##ggadmin       
register extract ext04 database container (ORCLPDB);
add extract ext04, integrated translog, begin now;
ALTER EXTTRAIL /opt/oracle/gg/gg_home/dirdat/e4, EXTRACT EXT04, MEGABYTES 100

add trandata orclpdb.appuser.ORDERS
add trandata orclpdb.appuser.ORDER_DETAILS
add trandata orclpdb.appuser.ORDER_LINE_ITEMS
```


## Replicat Scripts

```sh
delete replicat kc
add replicat KC,exttrail /opt/oracle/gg/gg_home/dirdat/e4
alter replicat KC extseqno 14 extrba 110968
```


## Troubleshooting

A
SEND REPLICAT REP2 GETLAG                                                                                
SEND REPLICAT REP2 GETLOGEND

SEND EXTRACT EXT04 GETLAG
SEND EXTRACT EXT04 LOGEND
```

## Transaction Metadata Topic Contract

The Spark pipeline emits transactions in the order their markers appear on
`dev.transaction_metadata_json`. That order is only the commit order if:

- The topic has **exactly one partition**. The app fails the query if it reads a
  marker from any other partition.
- `rep3` publishes synchronously with idempotent, fully acknowledged writes:
  - `gg.handler.kafkahandler.blockingSend=true` in `rep3.props`
  - `acks=all` and `enable.idempotence=true` in `kp.properties`
- Deletes are filtered **only at the Extract**: `ext04.prm` sets `IGNOREDELETES`, and `rep3`
  does not. Deletes never reach the trail, so the `kc` data topics and the `rep3` marker
  counts always see the same operations. Filtering at only one replicat would make
  marker counts disagree with the data, and transactions would complete too early or never.
- `rep3` uses the formatter from [`gg-formatter/`](../gg-formatter/README.md), which emits
  **exactly one marker per source transaction**, even when `GROUPTRANSOPS` groups several
  source transactions into one delivery. A grouped delivery becomes one Kafka message holding a
  JSON array of markers. Deploy that build to `customlib/`; the earlier formatter merged grouped
  transactions into one marker with wrong counts.

Create the topic:

```sh
kafka-topics --bootstrap-server localhost:9092 --create \
  --topic dev.transaction_metadata_json --partitions 1 --replication-factor 1
```

### Control topic

Each job reads operator requests, such as skipping a blocked transaction, from its control topic
(`job.kafka.control-topic`, required in every job config). GoldenGate doesn't use it. Create one
per job, with **exactly one partition**; stage 1 checks this when it starts, and never creates the
topic. Stage 2 doesn't connect to it:

```sh
kafka-topics --bootstrap-server localhost:9092 --create \
  --topic dev.cdc_control.orders --partitions 1 --replication-factor 1
```

- **Access:** requests aren't signed, so anyone who can write to the topic can request a skip. Allow
  only operators and the account that runs stage 1 to write to it. Anyone who can start stage 1 with
  that account can request a skip too.
- **Retention:** keep messages longer than a job may be down. Stage 1 fails with a data-loss error
  if messages it hasn't read yet have expired (`kafka.fail-on-data-loss`).
- **Starting position:** on a new checkpoint, stage 1 always reads the topic from `earliest`,
  whatever `kafka.starting-offsets` is, so it can't miss a request published just before it starts.
  `job.kafka.starting-offsets.control-commands` is rejected. Old requests are read again, but each
  still has to pass every check, so one is rejected unless its transaction is blocked at that point.
- **Renaming or recreating it:** Spark's saved offsets include the topic name, so start stage 1 on
  a new checkpoint after either one.

### Go-live: first start with markers

Use this when the data topics already hold history and the metadata topic is switched on for the
first time. It takes one cut point in the trail, shared by `kc` and `rep3`, so that:

- every marker `rep3` publishes refers to a transaction whose data events come after the offsets
  the pipeline starts from, and
- no data event after those offsets lacks a marker.

If either half is wrong, a marker can refer to data the pipeline skipped, and that transaction
blocks all output until the pipeline is restarted on a new checkpoint.

`kc` stops at a transaction boundary, so its checkpoint is the cut point. `kc` pauses for as long
as steps 2 to 5 take, usually seconds. Extract `ext04` keeps running.

1. Create the metadata topic with one partition (see above). If it exists and holds test markers,
   delete and recreate it. Make sure `rep3` is stopped:
   ```sh
   ggsci> STOP REPLICAT rep3
   ```
2. Stop `kc` and wait until `INFO REPLICAT kc` reports `STOPPED`:
   ```sh
   ggsci> STOP REPLICAT kc
   ggsci> INFO REPLICAT kc
   ```
3. Record `kc`'s trail position: the `Sequence #` and `RBA` under **Current Checkpoint (position
   of last record read in the data source)**:
   ```sh
   ggsci> INFO REPLICAT kc, SHOWCH
   ```
4. Record the end offset of every partition of the three data topics. Run it twice, a few seconds
   apart, and check that nothing changed. If an offset moved, `kc` was still writing: wait and
   repeat.
   ```sh
   for t in dev.appuser.orders.json dev.appuser.order_details.json dev.appuser.order_line_items.json; do
     kafka-get-offsets --bootstrap-server localhost:9092 --topic $t --time -1
   done
   # prints topic:partition:offset, for example dev.appuser.orders.json:0:113
   ```
5. Position `rep3` at `kc`'s trail position, then start both:
   ```sh
   ggsci> ALTER REPLICAT rep3 EXTSEQNO <sequence> EXTRBA <rba>
   ggsci> START REPLICAT kc
   ggsci> START REPLICAT rep3
   ```
6. Set the pipeline's starting offsets to the recorded end offsets (partition to offset), and
   leave the metadata topic at `earliest`. The offsets are keyed by entity name, as the job config
   names its entities. In `jobs/orders.conf`:
   ```hocon
   job.kafka.starting-offsets {
     orders = """{"0":113}"""
     orderDetails = """{"0":109}"""
     lineItems = """{"0":372}"""
     transaction-metadata = "earliest"
   }
   ```
   The app logs each source's starting position at startup, and refuses to start if a value is
   invalid or a key names no entity of the job.
7. Start `TransactionalCdcProcessingApp` with `-Dconfig.file=jobs/orders.conf`, on a **new**
   checkpoint (`job.output.stream.checkpoint`, by default `/tmp/spark-checkpoints/orders/stream`).
   Starting offsets apply only to a new checkpoint; on an existing one, Spark resumes from its own
   offsets.
8. Verify: after the next source transaction commits, its row appears in `order_stream`, and the
   app logs no `has blocked emission` error. In the state store (see `docs/STATE-STORE-DEBUG.md`),
   the `transactions` state variable holds only in-flight transactions.

After the first start the offsets block is ignored. It can stay, or be removed.

#### Fallback: start from `earliest`

If a clean cut point isn't possible, start the data topics from `earliest` (the default) after
step 5, with `rep3` positioned at or after `kc`. Then:

- The pipeline reads the retained history in batches of at most
  `job.kafka.max-offsets-per-trigger` offsets per source (default 50,000).
- History without markers is buffered, and removed once the first transaction after the cut point
  is emitted. The app logs `Removed <n> buffered transaction(s) without a marker below CSN <csn>`,
  at most 100,000 per batch.
- `rep3` must still start at a transaction boundary. A `rep3` started in the middle of a
  transaction (`BEGIN NOW`, or a hand-picked RBA) publishes a marker with partial counts, which
  blocks forever.

The cost is a slower first start, and state that holds the history until the purge clears it.

### Migrating an existing deployment

1. Stop `TransactionalCdcProcessingApp` and `ScdType1MergeApp`.
2. Stop Extract `ext04`, add `IGNOREDELETES`, and restart it (this affects trail records
   written from then on). Stop replicat `rep3` and apply its config changes above.
3. Delete and recreate `dev.transaction_metadata_json` with 1 partition:
   ```sh
   kafka-topics --bootstrap-server localhost:9092 --delete --topic dev.transaction_metadata_json
   kafka-topics --bootstrap-server localhost:9092 --create \
     --topic dev.transaction_metadata_json --partitions 1 --replication-factor 1
   ```
4. Reposition `rep3` to the same trail position as `kc` (or the trail start) so
   markers cover every data event that will be replayed, then start it:
   ```sh
   alter replicat rep3 extseqno <seqno> extrba <rba>
   start replicat rep3
   ```
5. Deploy the new app with a **new checkpoint** (`job.output.stream.checkpoint`) and
   `startingOffsets=earliest`. Optionally truncate `order_stream` and
   `orders_current` first; otherwise the replay adds duplicate history rows to
   `order_stream` (harmless for `orders_current`).
6. Start `ScdType1MergeApp`, with a new checkpoint if `order_stream` was truncated.

Rollback: redeploy the previous jar with its original checkpoint. The replicat config changes
are compatible with the old app.

### Migrating to per-event buffering state

The release that stores each buffered event separately (OpenSpec change
`fix-large-transaction-buffering`) uses a different state layout for
`TransactionalCdcProcessingApp`. It can't use a checkpoint written by an earlier release, and
doesn't detect one, so always start it on a new checkpoint. Only stage 1 is affected.
`ScdType1MergeApp` keeps its checkpoint and can keep running.

The steps below start stage 1 on a new checkpoint without writing any `order_stream` row
twice, except for the few transactions in the marker message it restarts from.

1. Stop `TransactionalCdcProcessingApp`. Leave GoldenGate and `ScdType1MergeApp` running.
2. Note `C`, the highest CSN already written:
   ```sql
   SELECT MAX(CAST(csn AS DECIMAL(38,0))) FROM argus1.order_stream;
   ```
3. Find the offset of the first metadata message holding a marker with CSN `C` or higher. A
   message holds one marker, or an array of them when `GROUPTRANSOPS` grouped several:
   ```sh
   kafka-console-consumer --bootstrap-server localhost:9092 \
     --topic dev.transaction_metadata_json --from-beginning --timeout-ms 20000 \
     --property print.offset=true | grep -n '"csn"' | less
   ```
   Starting at `C` rather than above it never skips a transaction, even one that shares CSN `C`
   with a transaction already written. The transaction at `C`, and any other transaction in that
   message, is written to `order_stream` again. That's harmless for `orders_current`, whose merge
   is version-aware.
4. Choose the data topics' starting offsets:
   - **`earliest`** (simplest). Data of transactions already written gets no marker. It's buffered,
     then removed once the first transaction is emitted, and recorded in `dropped_events` with
     reason `NO_MARKER_BELOW_CURSOR`. The cost is reading the whole retained history.
   - **Offsets from a time before the oldest in-flight transaction**, for example 30 minutes
     before step 1. Check that no transaction was blocked for longer than that (the app logs
     `has blocked emission` for those):
     ```sh
     for t in dev.appuser.orders.json dev.appuser.order_details.json dev.appuser.order_line_items.json; do
       kafka-get-offsets --bootstrap-server localhost:9092 --topic $t --time <epoch-millis>
     done
     ```
5. Set the starting offsets and a **new** checkpoint location, then start the new release. In
   `transactional-cdc-processing.conf` (the keys of that release; since configurable job models,
   see the next section):
   ```hocon
   job.kafka.starting-offsets {
     transaction-metadata = """{"0":<offset from step 3>}"""
     orders = "earliest"            # or the JSON map from step 4
     order-details = "earliest"
     order-line-items = "earliest"
   }
   job.output.checkpoint-location = "/path/to/new/checkpoint"
   ```
6. Verify: new transactions appear in `order_stream`, and no `has blocked emission` error is
   logged once the history has been read. In the state store (see `docs/STATE-STORE-DEBUG.md`),
   `seq_txs` holds only in-flight transactions.

Fallback: start every topic from `earliest` on a new checkpoint, as in "Migrating an existing
deployment" above. `order_stream` then gets duplicate history rows unless it is truncated first.

Rollback: redeploy the previous release on its original checkpoint, which this migration leaves
untouched. Transactions the new release already emitted are written to `order_stream` again,
which is harmless for `orders_current`.

### Migrating to configurable job models

The release with configurable job models (OpenSpec change `configurable-cdc-models`) reads both
stages' settings from one job config, `jobs/<job>.conf`, and counts events per tracked table of
the job's model. Two things change for a running orders deployment:

- **Stage 1 state.** `TransactionalCdcProcessingApp` keeps a different summary per buffered
  transaction. It can't use a checkpoint of an earlier release and doesn't detect one, so stage 1
  needs a new checkpoint.
- **`dropped_events`.** Rows now carry `jobName`, and purged-buffer rows carry per-table counts in
  `bufferedCounts`. The app refuses to start until the table has both columns.

`order_stream` and `orders_current` are unchanged: `jobs/orders.conf` reproduces their schemas,
and each stage checks its table's schema before starting.

1. Stop `TransactionalCdcProcessingApp` and `ScdType1MergeApp`. Leave GoldenGate running.
2. Add the new `dropped_events` columns: run `db/alter_dropped_events_add_job.sql`, with
   `{{CATALOG_SCHEMA}}` replaced by the catalog schema (`mymanaged.argus1`).
3. Optional: check that the orders job still describes the existing tables. The startup check does
   this anyway; with the tool, `scripts/cdc-model.sh ddl jobs/orders.conf` must leave
   `db/orders_stream.deltalake.sql` and `db/orders_current.deltalake.sql` unchanged (`git diff`).
4. Choose stage 1's starting offsets as in steps 2 to 4 of "Migrating to per-event buffering state"
   above, and set them with the entity-keyed names, in `jobs/orders.conf` or with `-D`:
   ```hocon
   job.kafka.starting-offsets {
     transaction-metadata = """{"0":<offset of the first marker with CSN C or higher>}"""
     orders = "earliest"            # or a JSON map of partition to offset
     orderDetails = "earliest"
     lineItems = "earliest"
   }
   ```
5. Start `TransactionalCdcProcessingApp` with `-Dconfig.file=jobs/orders.conf` (or no
   `config.file`: the orders job is bundled in the jar). Its checkpoint defaults to
   `/tmp/spark-checkpoints/orders/stream`, which is new; set `job.output.stream.checkpoint` for
   another path.
6. Start `ScdType1MergeApp` with the same job config. To keep its progress, point it at its old
   checkpoint: `-Djob.output.current.checkpoint=/tmp/spark-checkpoints-scd` (or wherever it was).
   Use a new checkpoint (the default, `/tmp/spark-checkpoints/orders/current`) if `order_stream`
   was truncated.
7. Verify: new transactions appear in `order_stream` and `orders_current`, and new
   `dropped_events` rows have `jobName = orders`.

Rollback: redeploy the previous release with its original checkpoints, which this migration
leaves untouched. The added `dropped_events` columns are ignored by the old code.

### Migrating to blocked-transaction recovery

This release (OpenSpec change `blocked-transaction-recovery`) can stop stage 1 when a transaction
blocks it, and lets an operator skip that transaction. See
[docs/BLOCKED-TRANSACTIONS.md](../docs/BLOCKED-TRANSACTIONS.md). For a running deployment:

- **Stage 1 checkpoint:** there is one more Kafka source, and the saved state changes, so stage 1
  needs a new checkpoint. This release can't rescue a job that is already stuck on an old one.
- **Job configs:** every job must set `job.kafka.control-topic`. Both stages refuse to start without it.
- **`dropped_events`:** it needs the new column `operatorReason`. Stage 1 refuses to start without it.

1. Create each job's [control topic](#control-topic), with one partition and limited write access.
2. Set `job.kafka.control-topic` in every job config, and run
   `scripts/cdc-model.sh check jobs/<job>.conf` on each one.
3. Stop stage 1. Run `db/alter_dropped_events_add_operator_reason.sql`, with `{{CATALOG_SCHEMA}}`
   replaced, or recreate `dropped_events` if you don't need its rows.
4. Turn off automatic restarts for stage 1.
5. Deploy the release, and start stage 1 on a new checkpoint. Choose its starting offsets as in
   "Migrating an existing deployment". **Reading from `earliest` into tables that already hold data
   writes it again, so empty them first.** On a development stack, stop both stages, then
   `scripts/reset-pipeline.sh` empties the tables and deletes both checkpoints.
6. Restart stage 2 with the updated job config. It can keep its checkpoint unless the stream table
   was emptied or recreated.

Rollback: stop both stages, and restore the previous release, job configs and tables to a matching
point. Use an old stage 1 checkpoint only if it and the stream table are from the same point.
Otherwise, empty the tables and rebuild them on new checkpoints. The previous release ignores
`operatorReason` and the control topic.
