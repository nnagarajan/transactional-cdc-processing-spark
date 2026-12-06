# Spec Delta

## ADDED Requirements

### Requirement: The history table follows the current table
A job's history table SHALL be a Unity Catalog managed Delta table. It SHALL have every current-table column, in the same order and with the same types, followed by `sourceTableId` (STRING), `validFromVersion` and `validToVersion` (BIGINT), `validFromTs` and `validToTs` (TIMESTAMP), and `isCurrent` (BOOLEAN). Stage 3 SHALL check the schemas of both tables before its query starts, and SHALL NOT create or alter either table.

#### Scenario: Orders history schema
- **WHEN** the history schema is derived for the orders job
- **THEN** it is the `orders_current` schema followed by the six history columns

#### Scenario: Only one table was updated
- **WHEN** a new column is added to the job config and the current table, but not to the history table
- **THEN** stage 3 refuses to start, naming the history table and the column

### Requirement: Scripts cover the history table
For a job with a history output, the DDL command SHALL also write the history table's script. It SHALL use the same placeholder and have no storage location, like the other scripts. For a job without a history output, the command SHALL NOT write a history script or add change feed properties.

#### Scenario: Orders scripts
- **WHEN** the DDL command runs for the orders job
- **THEN** it writes the stream, current and history scripts

#### Scenario: Job without history
- **WHEN** the DDL command runs for a job without a history output, with either change feed type
- **THEN** it writes two scripts, and neither has a change feed property

### Requirement: Scripts match the change feed type
For a job with a history output, the current table's script SHALL set `delta.enableChangeDataFeed` to `true` for `legacy`. For `automatic`, it SHALL set `delta.enableRowTracking` to `true` and leave out `delta.enableChangeDataFeed`. The stream and history scripts SHALL set none of these. `--change-feed` SHALL override the configured type. Without a directory argument, the command SHALL write to `db` for `legacy` and `db/databricks` for `automatic`.

#### Scenario: Local scripts
- **WHEN** the DDL command runs for the orders job with no options
- **THEN** it writes to `db`, and only the current table's script turns on legacy CDF

#### Scenario: Production scripts
- **WHEN** the command runs with `--change-feed automatic` and no directory
- **THEN** it writes to `db/databricks` and leaves the scripts in `db` as they are, and only the current table's script turns on row tracking

#### Scenario: Local seed job
- **WHEN** `db/databricks` has production scripts and the seed job runs with its default settings
- **THEN** it doesn't run them

### Requirement: Scripts keep existing tables by default
The DDL command SHALL write each `DROP TABLE` statement commented out, unless it is run with `--drop`. The shipped scripts, including the one for `dropped_events`, SHALL have `DROP TABLE` commented out.

#### Scenario: Scripts regenerated, then seeded
- **WHEN** the DDL command runs without `--drop`, and the seed job then runs with the shipped `dropped_events` script
- **THEN** every existing table keeps its rows, and missing tables are created

#### Scenario: Drop requested
- **WHEN** the DDL command runs with `--drop`
- **THEN** the scripts it writes have an active `DROP TABLE` statement
