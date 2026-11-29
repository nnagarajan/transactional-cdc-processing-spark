# Spec Delta

## ADDED Requirements

### Requirement: A job names its control topic
A job config SHALL name the Kafka topic that carries the job's operator requests, as `job.kafka.control-topic`. The shared defaults SHALL NOT provide a value. As with other settings, a system property SHALL be able to supply or override it. Every command and stage that validates a job config SHALL require it.

#### Scenario: Missing control topic
- **WHEN** a job config doesn't set `job.kafka.control-topic`, and no system property supplies it
- **THEN** `check`, `ddl`, stage 1 and stage 2 all fail, naming `job.kafka.control-topic`

#### Scenario: Overridden for an environment
- **WHEN** the orders config sets `dev.cdc_control.orders`, and stage 1 starts with `-Djob.kafka.control-topic=prod.cdc_control.orders`
- **THEN** stage 1 uses `prod.cdc_control.orders`

## MODIFIED Requirements

### Requirement: A job lists its entities explicitly
A job config SHALL list exactly one root entity and zero or more child entities. Each entity SHALL state its output name, its source table (unqualified, as the transaction marker names it), its Kafka topic, and its columns. Together with shared infrastructure defaults, the job config SHALL be enough to run both pipeline stages. The job SHALL NOT read the Oracle data dictionary or connect to Oracle.

#### Scenario: Orders job
- **WHEN** a job config lists root `orders` (table `ORDERS`, topic `dev.appuser.orders.json`) and children `orderDetails` (`ORDER_DETAILS`) and `lineItems` (`ORDER_LINE_ITEMS`), each with its columns and keys, and names its control topic and output tables
- **THEN** the stage 1 and stage 2 pipelines start for that model without any further settings

#### Scenario: Topic as configured
- **WHEN** an entity sets its topic to `prod.orders.items`
- **THEN** the job reads that entity from `prod.orders.items`

### Requirement: Invalid job configuration fails at startup
A job SHALL refuse to start, with an error naming the problem, when any of the following holds. All problems SHALL be reported together.
- there is not exactly one root entity
- an entity lacks a name, table, topic or columns
- a column lacks an output name or a type
- a type is not a valid Spark SQL type
- two entities share an output name or a source table, or two columns of one entity share an output name or a source column
- a key, root-key or version setting names a source column the entity does not declare
- a key lists the same column twice
- a child lacks a root key or a cardinality, or a `many` child lacks its own key
- a child's root-key mapping does not cover exactly the root's key columns, or gives a single column name while the root key has several columns
- a derived column is declared but the job names no transform, or the named transform class cannot be loaded
- a starting-offsets key names neither an entity nor `transaction-metadata`
- the control topic is missing or blank, or is also an entity topic or the transaction metadata topic

#### Scenario: Child with no root-key column
- **WHEN** child `orderDetails` declares no root-key column
- **THEN** the job fails before any query starts, naming `orderDetails`

#### Scenario: Key names an undeclared column
- **WHEN** child `lineItems` declares key `LINE_ITEM_IDD`, which none of its columns use as source
- **THEN** the job fails before any query starts, naming `lineItems` and `LINE_ITEM_IDD`

#### Scenario: Root-key map misses a key column
- **WHEN** the root declares key `[REGION, ORDER_NO]` and child `shipments` maps only `ORDER_NO`
- **THEN** the job fails before any query starts, naming `shipments` and `REGION`

#### Scenario: Missing type
- **WHEN** column `orderDate` of entity `orders` has no type
- **THEN** the job fails before any query starts, naming `orders.orderDate`

#### Scenario: Control topic is also the metadata topic
- **WHEN** a job's control topic and transaction metadata topic are both `dev.transaction_metadata_json`
- **THEN** the job fails before any query starts, naming `job.kafka.control-topic` and the topic
