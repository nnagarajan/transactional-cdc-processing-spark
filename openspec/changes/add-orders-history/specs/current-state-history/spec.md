# Spec Delta

## Purpose

Keeps the history of a job's current table: one full row for each change saved to it, with the range of table versions and times in which that row was current.

## ADDED Requirements

### Requirement: History follows saved changes
For each root key, the history table SHALL hold one version for each current-table commit, from the starting point on, that adds the key's row or changes its values. A version SHALL hold every current-table column exactly as that commit saved it. It SHALL NOT be derived again from the stream table.

#### Scenario: Changes saved in separate commits
- **WHEN** stage 2 saves order 7 as `NEW` in version 80, `PAID` in version 83 and `SHIPPED` in version 91
- **THEN** the history holds three versions of order 7, even if stage 3 reads all three commits in one batch

#### Scenario: Transactions merged in one commit
- **WHEN** stage 2 applies three transactions for order 7 in one commit
- **THEN** that commit adds one version of order 7, with the row it saved

#### Scenario: Only a child changed
- **WHEN** a commit changes one line item of order 7 and none of its order columns
- **THEN** the history gets a new version of order 7 with the full row, including all its line items

### Requirement: Versions have validity ranges
Each history row SHALL hold `validFromVersion` and `validFromTs`, the current-table version and commit time from which it was current, and `validToVersion` and `validToTs`, at which it stopped being current. A range SHALL include its start and exclude its end. The end values SHALL be null, and `isCurrent` SHALL be true, only while the row is current.

#### Scenario: Row replaced
- **WHEN** order 7 is saved in version 80 and changed in version 83
- **THEN** its first history row covers 80 up to but not including 83 with `isCurrent = false`, and its second starts at 83 with null end values and `isCurrent = true`

#### Scenario: Compound root key
- **WHEN** the root key is `[REGION, ORDER_NO]` and the row for `(EU, 7)` changes
- **THEN** only the open row for `(EU, 7)` is closed, and the history of `(US, 7)` doesn't change

#### Scenario: Caught up
- **WHEN** stage 3 has processed every commit of a current table that has one row per root key and no null root key values
- **THEN** the history's open rows hold the same keys and values as the current table

### Requirement: Unchanged rows add no version
A commit that rewrites a row without changing any of its values SHALL NOT change that key's history. Nulls SHALL count as equal to each other, at any depth. The order of array elements SHALL count as part of the value.

#### Scenario: Replayed change
- **WHEN** stage 2 merges a replayed transaction that updates order 7's row but leaves every value the same
- **THEN** order 7's open history row doesn't change, and no version is added

### Requirement: Deletes close the open row
When a commit removes a key's row from the current table, the open history row for that key SHALL be closed at that commit, and no version SHALL be added. If the key is added again later, a new version SHALL start at that later commit. If one commit both removes and adds the key, it SHALL be treated as an update.

#### Scenario: Deleted, then added again
- **WHEN** order 7 is deleted in version 95 and added again in version 99
- **THEN** its earlier row ends at 95, its new row starts at 99, and no row covers versions 95 to 98

#### Scenario: Removed and added in one commit
- **WHEN** version 95 removes order 7's row and adds one with different values
- **THEN** its earlier row ends at 95, and one new version starts at 95

### Requirement: Batches are applied once
Stage 3 SHALL write each batch's changes to the history table in a single commit. Processing a batch again after a failure or restart SHALL NOT duplicate, remove or change any history that the batch already wrote.

#### Scenario: Failure after the write
- **WHEN** stage 3 stops after writing a batch to the history table, but before its checkpoint records that the batch is complete, and is then restarted
- **THEN** it processes the batch again, and the history doesn't change

#### Scenario: Repeated delete
- **WHEN** the batch processed again includes a key's update and its later delete
- **THEN** the key's history stays as it was, with no open row

### Requirement: The starting point is a snapshot or version 0
With a new checkpoint, stage 3 SHALL start from a snapshot of the current table unless the job sets its starting version to 0. A snapshot SHALL add one open row per key, starting at the snapshot's table version. Starting from version 0 SHALL include every commit since the table was created. With an existing checkpoint, stage 3 SHALL resume where it stopped.

#### Scenario: Snapshot of an existing table
- **WHEN** stage 3 first starts without a starting version and takes its snapshot at version 74, where order 7 exists
- **THEN** order 7 gets one open row with `validFromVersion = 74`, which shows when tracking began, not when the order reached that state

#### Scenario: All commits since the table was created
- **WHEN** CDF has been available since the table was created, and stage 3 first starts from version 0 while every version is still available
- **THEN** the history includes every change saved since the table was created

#### Scenario: Version 0 no longer available
- **WHEN** stage 3 first starts from version 0, but the table no longer has that version
- **THEN** it fails without writing any history

### Requirement: Missing changes stop stage 3
Stage 3 SHALL fail instead of skipping changes that are no longer available. Before it writes a batch, it SHALL check that each key's changes follow on from the key's open history row and from each other. If they don't, it SHALL fail without writing any of the batch, and name the history table, the number of keys affected and the first table version affected. It SHALL NOT log row values.

#### Scenario: Changes removed while stage 3 was stopped
- **WHEN** stage 3 restarts after cleanup removed changes that it hadn't read
- **THEN** it fails and doesn't continue from a later version

#### Scenario: An update is missing
- **WHEN** order 7's open row is `NEW`, but the next change read for it is from `PAID` to `SHIPPED`
- **THEN** stage 3 fails without writing any of the batch

#### Scenario: Key added twice
- **WHEN** a key already has an open row, and a later commit adds another row with that key
- **THEN** stage 3 fails without writing any of the batch

#### Scenario: Incomplete update
- **WHEN** a batch has the old or new row of an update that isn't in the history yet, but not both
- **THEN** stage 3 fails without writing any of the batch

### Requirement: History belongs to one current table
Each history row SHALL record the ID of the current table it came from. Stage 3 SHALL refuse to start if the history has rows from a table with a different ID. If the current table's ID changes while stage 3 runs, the next batch SHALL fail before it is written. The error SHALL say that the history table and its checkpoint must be reset together.

#### Scenario: Table recreated with the same name
- **WHEN** `orders_current` is dropped and recreated, and stage 3 starts with history from the old table
- **THEN** it refuses to start, whichever checkpoint it uses, and the history doesn't change

#### Scenario: Table recreated while stage 3 runs
- **WHEN** `orders_current` is recreated after stage 3 starts, and stage 3 receives another batch
- **THEN** the batch fails without being written

### Requirement: A new checkpoint needs an empty history
Stage 3 SHALL refuse to start with a checkpoint that has no recorded batches if the history table has rows. The error SHALL name both the table and the checkpoint.

#### Scenario: Only the checkpoint was deleted
- **WHEN** stage 3's checkpoint is deleted but `orders_history` still has rows
- **THEN** stage 3 refuses to start, and the history doesn't change

#### Scenario: First batch failed
- **WHEN** stage 3 wrote its first batch and then stopped before the checkpoint recorded that the batch was complete
- **THEN** it can restart with that checkpoint, because the batch is already recorded there as planned

### Requirement: The change feed is checked at startup
Before its query starts, stage 3 SHALL check that the current table matches the configured change feed type. For `legacy`, `delta.enableChangeDataFeed` SHALL be `true`. For `automatic`, row tracking SHALL be on and `delta.enableChangeDataFeed` SHALL NOT be `true`. If they don't match, stage 3 SHALL refuse to start and show both the configured type and the table's settings. Stage 3 SHALL NOT change the table's properties.

#### Scenario: Production override forgotten
- **WHEN** stage 3 runs on DBR 19 with the default `legacy` type, and the current table has row tracking but not the legacy property
- **THEN** it refuses to start, shows both settings, and says to check `job.output.change-feed` before changing the table

#### Scenario: Legacy property on the production table
- **WHEN** the type is `automatic`, and the current table has both row tracking and `delta.enableChangeDataFeed = true`
- **THEN** stage 3 refuses to start

### Requirement: Stage 3 needs a history output
Stage 3 SHALL refuse to start for a job that doesn't configure a history table. Stages 1 and 2 SHALL run for that job as before.

#### Scenario: Job without history
- **WHEN** stage 3 starts for a job without `job.output.history`
- **THEN** it fails before any query starts, naming `job.output.history.table`

### Requirement: Null root keys are left out
Changes whose root key has a null part SHALL be left out of the history, because such rows can't be told apart. For each batch that has any, stage 3 SHALL log a warning with the number of change rows left out. It SHALL NOT log their values.

#### Scenario: Null key
- **WHEN** a batch has one insert with a null root key and one update of order 7
- **THEN** order 7's history is updated, and a warning says that one change row was left out
