# Transactional CDC Processing (Spark)

Spark Structured Streaming implementation for transactionally consistent CDC event processing. This implementation demonstrates joining multiple CDC streams (orders, order_details, order_line_items) with transaction-level consistency using Oracle GoldenGate CDC format.

## Features

- **Transaction-Aware Buffering**: Buffers CDC events until all events in a transaction arrive
- **Event Count Terminal Logic**: Uses transaction metadata event counts to determine completion
- **RocksDB State Management**: Persistent state storage for durability and scalability
- **Delta Lake Output**: Writes denormalized records to Delta Lake tables with ACID guarantees

## Architecture

The application processes 4 Kafka topics:
1. `dev.appuser.orders.json` - Order records
2. `dev.appuser.order_details.json` - Order shipping/fulfillment details
3. `dev.appuser.order_line_items.json` - Order line items
4. `dev.transaction_metadata_json` - Transaction metadata with event counts

Events are buffered per transaction (xid:csn) in RocksDB state and emitted as denormalized records when all expected events arrive, strictly in source commit order: the order of the markers on the single-partition metadata topic.

## Building

```bash
mvn clean package
```

Or using Maven wrapper:

```bash
./mvnw clean package
```

## Running

Both apps run one job, described by `jobs/<job>.conf` and passed with `-Dconfig.file`. Without it
they run the bundled orders job ([jobs/orders.conf](jobs/orders.conf)). To define another job, see
[docs/ADDING-A-JOB.md](docs/ADDING-A-JOB.md).

```bash
spark-submit \
  --class com.technext.demos.txbuffering.TransactionalCdcProcessingApp \
  --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,io.delta:delta-spark_4.1_2.13:4.2.0,io.unitycatalog:unitycatalog-spark_4.1_2.13:0.5.0,com.typesafe:config:1.4.3,org.apache.logging.log4j:log4j-api-scala_2.13:13.1.0 \
  --driver-java-options "-Dconfig.file=jobs/orders.conf" \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.catalog.mymanaged=io.unitycatalog.spark.UCSingleCatalog \
  --conf spark.sql.catalog.mymanaged.uri=http://localhost:7071 \
  --conf spark.sql.catalog.mymanaged.auth.type=static \
  --conf spark.sql.catalog.mymanaged.auth.token=dummy \
  --conf spark.sql.defaultCatalog=mymanaged \
  target/transactional-cdc-processing-spark-1.0.0-SNAPSHOT.jar
```

Run `ScdType1MergeApp` the same way with `--class com.technext.demos.txbuffering.ScdType1MergeApp`.
Any setting can be overridden with `-D` in `--driver-java-options`, for example
`-Djob.kafka.bootstrap-servers=host:9092`.

The tables must exist first: `db/orders_stream.deltalake.sql` and `db/orders_current.deltalake.sql`
are written from the job config by `scripts/cdc-model.sh ddl jobs/orders.conf` and run by `SeedJob`.

Settings for blocked transactions and operator requests:

| Setting | Default | Purpose |
|---|---|---|
| `job.kafka.control-topic` | none (required) | Topic of operator requests to stage 1; every job config sets its own |
| `job.ordering.blocked-alert-threshold` | 10 minutes | Log an error when the head transaction has been blocked this long |
| `job.ordering.abend-after` | 30 minutes | Stop stage 1 when the head transaction has made no progress for this long, or `off`. Can't be shorter than the alert threshold |

## Input Topics

### CDC Event Format (orders, order_details, order_line_items)

```json
{
  "table": "APPUSER.ORDERS",
  "op_type": "U",
  "op_ts": "2025-07-07 23:33:54.000000",
  "current_ts": "2025-07-07 23:36:00.631000",
  "pos": "00000000110009047521",
  "csn": "334516829",
  "xid": "1342848513.2.24.5354",
  "before": { ... },
  "after": { ... }
}
```

### Transaction Metadata Format

```json
{
  "xid": "1342848513.2.24.5354",
  "csn": "334516829",
  "tx_ts": "2025-07-07 23:33:54.000000",
  "event_count": 6,
  "data_collections": [
    {"data_collection": "ORDERS", "event_count": 2},
    {"data_collection": "ORDER_DETAILS", "event_count": 2},
    {"data_collection": "ORDER_LINE_ITEMS", "event_count": 2}
  ]
}
```

## Output

The application writes to a Delta Lake table (`order_stream`) with nested arrays for all entities, each containing before images for change tracking:

```json
{
  "xid": "1342848513.2.24.5354",
  "csn": "334516829",
  "dwhProcessedTs": "2026-02-17T18:10:23.456Z",
  "orderId": 248.0,
  "orders": [
    {
      "orderId": 248.0,
      "orderRef": "ORD-20260217-001",
      "version": 2.0,
      "orderDate": "2026-02-17",
      "orderTs": "2026-02-17 10:15:30",
      "orderStatus": "CONFIRMED",
      "orderType": "STANDARD",
      "totalAmount": 25250.0,
      "currency": "USD",
      "customerId": "CUST-001",
      "shippingAddressId": "ADDR-001",
      "before": { "orderStatus": "PENDING", "version": 1.0, ... }
    }
  ],
  "orderDetails": [
    {
      "orderId": 248.0,
      "shippingMethod": "EXPRESS",
      "trackingNumber": "TRK-00000248",
      "version": 1.0,
      "before": { ... }
    }
  ],
  "lineItems": [
    {
      "lineItemId": 1.0,
      "orderId": 248.0,
      "productId": "PROD-100",
      "itemQty": 600.0,
      "version": 1.0,
      "before": { ... }
    }
  ]
}
```

**Schema Features:**
- **Top-Level Identifiers**: `orderId`, `xid`, `csn`, `dwhProcessedTs` at the top level
- **Nested Orders Array**: Order attributes stored as `ARRAY<STRUCT<...>>` with `before` inside each element
- **Before Images**: Each entity (orders, order details, line items) includes a `before` field showing previous values
- **Version Tracking**: `version` fields track record versions for all entities independently
- **Change Detection**: Before images enable CDC change type detection (INSERT vs UPDATE)

## How It Works

1. **Ingestion**: All 4 topics are read as Kafka streams
2. **Parsing**: JSON events are parsed into structured format
3. **Sequencing**: All events go to one stateful sequencer (`transformWithState` on a single key). It sees every in-flight transaction.
4. **Buffering**: CDC events are buffered per transaction (`xid:csn`) in RocksDB state, deduplicated on GoldenGate `pos`
5. **Completion Detection**: The transaction's marker gives the exact per-table event count. Deletes are filtered at the GoldenGate Extract, so they appear in neither the data nor the counts.
6. **Ordering**: Markers are queued in metadata-topic offset order (commit order). Transactions are emitted from the head of the queue while the head is complete; an incomplete head blocks everything behind it, and is skipped only if an operator requests it.
7. **Joining**: When emitted, events are joined by ORDER_ID
8. **Emission**: Denormalized records are written to Delta Lake. Each commit contains only transactions later than every earlier commit.

Replays are dropped: markers and events for transactions already emitted (CSN below the last emitted CSN, or equal with an already-emitted xid) never create new state.

### Source Ordering Contract

Ordering holds only if `dev.transaction_metadata_json` has **exactly one partition** and the
`rep3` replicat publishes synchronously with idempotent, `acks=all` writes. Deletes are filtered
only at the Extract (`IGNOREDELETES` in `ext04.prm`), never at a single replicat. The app fails the query if it reads a marker from any other partition.
See [gg-configs/README.md](gg-configs/README.md) for setup and migration.

### Blocked Transactions

If the head transaction stays incomplete longer than `job.ordering.blocked-alert-threshold`
(default 10 minutes), the app logs an error with its `xid:csn`, its per-table progress and the
number of transactions queued behind it. The check also runs without new input, on a timer every
`job.ordering.check-interval`.

If the head then makes no progress for `job.ordering.abend-after` (default 30 minutes), the app
stops with a non-zero exit code. The time counts from each start, and pauses while the topics of
the tables that are missing events have unread messages. Turn off automatic restarts for this
failure. To recover, either republish the missing events and restart, or skip the transaction:

```
-Djob.ordering.skip-transaction=<xid:csn>     # printed in the error
-Djob.ordering.skip-reason=<text>             # optional
```

A skipped transaction is left out of the output entirely, and everything received for it goes to
`dropped_events`. The request goes through the job's control topic (`job.kafka.control-topic`), which
must already exist with exactly one partition and **limited write access**. It always starts at
`earliest`, and renaming it needs a new checkpoint. See the operator runbook,
[docs/BLOCKED-TRANSACTIONS.md](docs/BLOCKED-TRANSACTIONS.md), and the
[control topic setup](gg-configs/README.md#control-topic).

### Progress Logs

With `spark.log-level = "INFO"` in the job config, as in `jobs/orders.conf`, both stages log each
transaction's progress, and stage 1 logs what it still needs. See
[Following a Transaction in the Logs](docs/IMPLEMENTATION.md#following-a-transaction-in-the-logs).

## State Management

The application uses RocksDB for state storage, configured via:

```
spark.sql.streaming.stateStore.providerClass=
  org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
```

The app sets this provider itself before starting the query; `transformWithState` requires it.

State is persisted to the checkpoint location and survives application restarts. It holds:
- per-transaction buffers keyed by `xid:csn`
- the emission queue, in marker order
- the transactions an operator skipped
- a cursor recording the last emitted CSN and the xids emitted at it

The query runs with a processing-time trigger (`job.ordering.trigger-interval`, default 10 s).
This is required: in processing-time mode, Spark 4.0's `transformWithState` always requests
another micro-batch, so without a trigger interval, empty batches would run back to back.

**Upgrading:** the state layout is incompatible with checkpoints written by earlier versions,
which grouped by `xid:csn` with `flatMapGroupsWithState`. Use a new checkpoint location.

## Delta Lake Table Management

The application writes to Delta Lake tables, providing ACID transactions, time travel, and schema evolution capabilities.

See the [db/](db/) directory for:
- Table creation scripts
- Query examples
- Maintenance operations (VACUUM, OPTIMIZE)
- Schema evolution examples

To query the output table:

```bash
spark-sql \
  --packages io.delta:delta-spark_4.1_2.13:4.2.0 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  -f db/query_table.sql
```

## End-to-End Tests

Three suites run against the live stack (Oracle, GoldenGate, Kafka, Unity Catalog, both apps running) and compare Unity Catalog with what was committed in Oracle. They run only with the `e2e` profile; `./mvnw package` never connects to Oracle. Details, settings and reports: [docs/E2E-TESTING.md](docs/E2E-TESTING.md).

| Script | Purpose |
|--------|---------|
| [db/e2e/e2e-setup.sql](db/e2e/e2e-setup.sql) | Creates the ground-truth log tables `e2e_tx_log` and `e2e_tx_orders` (once, idempotent) |
| [db/e2e/e2e-cleanup.sql](db/e2e/e2e-cleanup.sql) | Deletes the test data of one run or all runs, then shrinks the tables to free the space; `--drop` also drops the log tables |
| [scripts/reset-pipeline.sh](scripts/reset-pipeline.sh) | Empties `order_stream`, `orders_current` and `dropped_events` and deletes both checkpoints, so the pipeline reprocesses from the start of the topics; both apps must be stopped |
| [scripts/purge-topics.sh](scripts/purge-topics.sh) | Purges the four Kafka topics only; both apps and the `kc`/`rep3` replicats must be stopped |

```bash
# once
sqlplus appuser/appuser@//localhost:1521/ORCLPDB @db/e2e/e2e-setup.sql

# run the suites (both apps must be running)
./mvnw -Pe2e verify -Dit.test=CorrectnessOrderingIT   # 10–20 concurrent sessions, every check
./mvnw -Pe2e verify -Dit.test=CommitLatencyIT         # 200 orders, latency per order
./mvnw -Pe2e verify -Dit.test=PerformanceIT           # sustained 100,000 events/min, then a bulk phase
./mvnw -Pe2e verify                                   # all of them

# clean up the test data in Oracle (one run, or ALL)
sqlplus appuser/appuser@//localhost:1521/ORCLPDB @db/e2e/e2e-cleanup.sql <runId>
sqlplus appuser/appuser@//localhost:1521/ORCLPDB @db/e2e/e2e-cleanup.sql ALL
```

Reports are written to `target/e2e-reports/<suite>-<runId>/` (`summary.md`, `transactions.csv`, `latency.csv`, `failures.csv`). The `appuser`/`appuser` login is the local dev default; override it with `E2E_ORACLE_USER` and `E2E_ORACLE_PASSWORD`.

## Documentation

- **[PIPELINE_DIAGRAMS.md](docs/PIPELINE_DIAGRAMS.md)** - Mermaid diagrams illustrating both pipelines and data flows
- **[IMPLEMENTATION.md](docs/IMPLEMENTATION.md)** - Detailed architecture, configuration options, and troubleshooting guide
- **[SCD_TYPE1_README.md](docs/SCD_TYPE1_README.md)** - SCD Type 1 merge application documentation
- **[oracle-schema.md](docs/oracle-schema.md)** - Oracle source table schema definitions
- **[ADDING-A-JOB.md](docs/ADDING-A-JOB.md)** - Defining a new CDC job in `jobs/<job>.conf`: tables, topics, column mapping, keys (compound ones too), DDL, hand-written transforms
- **[E2E-TESTING.md](docs/E2E-TESTING.md)** - End-to-end suites against the running stack: correctness and ordering, performance, per-order commit latency (`./mvnw -Pe2e verify`)

## SCD Type 1 Maintenance

This repository includes a second application to maintain SCD Type 1 (current state) from the SCD Type 2 (historical) data:

**[ScdType1MergeApp](docs/SCD_TYPE1_README.md)** - Maintains `orders_current` table with entity-level versioning

Key features:
- Reads from `order_stream` (SCD Type 2) as a stream
- Updates order, order details, and line items independently based on their versions
- Handles cases where order version might not increase but order detail/line item versions do
- Ignores duplicate records with same version

See [SCD_TYPE1_README.md](docs/SCD_TYPE1_README.md) for detailed documentation.

## Comparison with Flink Implementation

This Spark implementation achieves similar transactional consistency guarantees as the Flink-based [transactional-cdc-processing](../transactional-cdc-processing) but uses:
- Spark Structured Streaming instead of Flink DataStream API
- Event count-based completion with marker-order sequencing instead of watermark advancement
- RocksDB state store instead of Flink keyed state
- `transformWithState` (one global sequencer) instead of custom operators
