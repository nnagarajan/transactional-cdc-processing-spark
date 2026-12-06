# Spec Delta

## ADDED Requirements

### Requirement: A job can name a history table
A job config MAY name a stage 3 history table as `job.output.history.table`. The history checkpoint SHALL default to `<checkpoint root>/<job name>/history`, and `job.output.history.checkpoint` SHALL override it. `job.output.history.starting-version` MAY be set, but only to 0. The shipped orders job SHALL name `mymanaged.argus1.orders_history` and SHALL NOT set a starting version.

#### Scenario: Orders job
- **WHEN** the shipped orders job is resolved
- **THEN** its history table is `mymanaged.argus1.orders_history`, and it has no starting version

#### Scenario: Default checkpoint
- **WHEN** job `customers` names a history table but no history checkpoint, and the checkpoint root is `/chk`
- **THEN** its history checkpoint is `/chk/customers/history`

#### Scenario: Job without history
- **WHEN** a job config has no `job.output.history` block
- **THEN** it is valid, and its stages 1 and 2 work as before

### Requirement: The change feed type is set per environment
`job.output.change-feed` SHALL be `legacy` or `automatic`. The shared defaults SHALL set it to `legacy`, and a system property SHALL be able to override it. Setting it SHALL NOT by itself give a job a history output.

#### Scenario: Production override
- **WHEN** stage 3 runs the orders job with `-Djob.output.change-feed=automatic`
- **THEN** it uses the `automatic` type, and the job config doesn't need to change

#### Scenario: Default only
- **WHEN** a job config has no history block
- **THEN** the shared `change-feed` default doesn't give it a history output

### Requirement: Invalid history configuration fails validation
Validation SHALL report each of the following, together with any other config problems:
- an unknown change feed type
- a history block with no table, or a starting version other than 0
- a history table that is also the job's stream or current table
- when history is configured, a top-level current-table column whose name matches a history column or a CDF column, ignoring case
- when history is configured, a column type that can't be compared for equality

#### Scenario: Unknown change feed type
- **WHEN** `job.output.change-feed` is `auto`
- **THEN** validation fails, naming the setting and both valid values

#### Scenario: History without a table
- **WHEN** the history block sets only a checkpoint
- **THEN** validation fails, naming `job.output.history.table`

#### Scenario: Unsupported starting version
- **WHEN** the starting version is 12
- **THEN** validation fails and says that only 0 is allowed

#### Scenario: Reserved column name
- **WHEN** a job with history declares a root column named `iscurrent` or `_commit_version`
- **THEN** validation fails, naming the column

#### Scenario: Map column
- **WHEN** a job with history declares a column of type `map<string,string>`
- **THEN** validation fails, naming the entity and column

#### Scenario: Same column without history
- **WHEN** a job without history declares that map column
- **THEN** validation doesn't report it
