# Design

## Context

See proposal.md for the motivation and `specs/` for the requirements.

- Stage 2 merges each batch of the stream table down to one row per root key, and makes one commit to the current table. Its MERGE updates every matching row, even if no value changes.
- The history must follow what stage 2 saved, so it can't be rebuilt from `order_stream`. How stage 2 groups transactions into batches affects its commits, and possibly the result when versions tie.
- Local managed tables need Delta 4.3.0 or later to stream CDF, so this change builds on `upgrade-delta-431`. Open-source Spark can't read automatic CDF, and there are no Delta or Unity Catalog connector builds for Spark 4.3. Automatic CDF can therefore only be tested on Databricks.
- The Databricks docs say that automatic CDF needs DBR 19 and row tracking, and can't be used together with legacy CDF. They give no minimum runtime for legacy CDF, and don't say whether either kind can be streamed from tables with catalog-managed commits. They also don't say what automatic CDF returns for an update that changes nothing. That is why DBR 19 has its own gate.
- `AppConfig` lets system properties override job configs. `scripts/cdc-model.sh` can't pass them, because it puts its arguments after the class name.
- `SeedJob` runs every `*.deltalake.sql` file directly in `db/`, but not those in subdirectories.

## Goals / Non-Goals

**Goals:**
- One stage 3 app and one set of history rules for both environments.
- Stop instead of writing history that is known to be wrong.

**Non-Goals:**
- The same number of versions in both environments. That depends on how stage 2 forms its batches.
- Changes from before the starting point.
- Fixing how stage 2 handles version ties. Stage 3 records what stage 2 saved.
- Supporting manual updates that change a root key. The two halves have different keys, so stage 3 stops.

## Decisions

### D1. Stream the current table's CDF
`ScdType2HistoryApp` reads `readStream.option("readChangeFeed", "true").table(currentTable)` in both environments. It passes `startingVersion` only if the job sets it, and never sets `failOnDataLoss=false` or any option that skips changes. Each batch goes to `HistoryMerger` in `foreachBatch`. It handles log levels the same way as stage 2.

*Alternatives:*
- **Read the stream table:** gives one version per transaction, not per saved change.
- **Have stage 2 write a change log for stage 3 to stream:** works on Delta 4.2.0, but adds a table and a second write to stage 2.
- **Compare table versions using time travel:** needs its own progress tracking and a table scan for each commit, and can't find deleted rows by commit version alone.

### D2. The table goes in the job config, the CDF type in the environment
`JobModel` gets `history: Option[HistoryOutput]` (table, checkpoint and starting version) and `changeFeed`. `job.output.change-feed` is outside the `history` block, so its shared default doesn't give every job a history. Only 0 is allowed as a starting version: starting later could return an update for a key that has no open row.

The shipped orders config doesn't set a starting version. The first start after the table is recreated passes `-Djob.output.history.starting-version=0`. If it were set in the config, starting on a new checkpoint after a reset would replay the changes from before the reset, because a reset empties the table but keeps its versions.

Starting stage 3 on an empty table without version 0 isn't a safe replacement. Until the stream records its first offset, several stage 2 commits could become part of one snapshot.

Types are checked with Spark's `RowOrdering.isOrderable`, because `<=>` needs types that can be ordered. This rejects maps, including nested ones.

### D3. History rows
`Schemas.historySchema` is `currentSchema` followed by the six history columns. The versions come from `_commit_version` and the times from `_commit_timestamp`. The current table's `csn` stays in each row, so the source transaction can still be traced.

`sourceTableId` is the `id` from `DESCRIBE DETAIL`. It's read at startup and again before each write. Keeping it in the rows protects the history even if the checkpoint is replaced, which Delta's own check of its stream offsets can't do.

### D4. From changes to history rows
`HistoryMerger.merge(batch)` does the following:

1. **Prepare:** cache the batch and leave out rows with a null root key part, with a warning that gives their count.
2. **Combine:** group the rows by key and `_commit_version`. The old row comes from `update_preimage` or `delete`, and the new row from `update_postimage` or `insert`. More than one old or new row is an error. So is an `update_preimage` without its `update_postimage`, or the reverse. An unknown change type also fails the batch.

   | Old row | New row | Meaning |
   |---|---|---|
   | no | yes | Added |
   | yes | yes, with different values | Updated |
   | yes | yes, with the same values (`<=>` on every current-table column) | Unchanged: no version |
   | yes | no | Deleted |

3. **Skip what was already applied:** for each key, find the highest `validFromVersion` or `validToVersion` in the history. Leave out changes up to and including that version. This is safe because a batch is written in one commit and a source commit is never split across batches, so a key's changes from a commit are either all in the history or all missing. Unchanged rows leave nothing in the history, so processing them again has no effect. Step 2's error checks therefore apply only to changes that this step keeps.
4. **Check continuity:** in version order, each key's first old row must match its open history row, or both must be absent. After that, each old row must match the previous change's new row, or both must be absent. Rows are compared with `<=>` on every current-table column. This includes unchanged rows, so a lost change just before one is still found. If any key fails, nothing is written. The error gives the history table, the number of keys and the first version affected, but no values.
5. **Build the rows:** leave out unchanged rows. Each remaining change that has a new row starts a version, which ends at the key's next remaining change, if there is one. If the key has an open history row, its first remaining change closes it.
6. **Write:** check the source table ID again, then run one MERGE on the root key and `validFromVersion`. A row to close updates only the end columns and `isCurrent`. Other rows are inserted. Skip the MERGE if there is nothing to write.

Steps 3 and 4 read the history only for keys in the batch. The cache is released even if a step fails.

*Why check values, and not just whether an open row exists?* If one update is lost, the next update still finds an open row. Only comparing its values shows the gap. A lost change still can't be found if the key never changes again, or if its values later return to what they were. Delta failing on missing versions is therefore the main protection, and this check is a second one.

*Alternative:* remember the last `batchId` instead of step 3. Batch IDs start again with a new checkpoint, while versions are stored with each key's history.

### D5. Checks at startup
Before the query starts, in this order:

1. The job has a history output.
2. Both tables exist and match their schemas.
3. The current table's properties match the CDF type (the table in the spec). The error shows both and says to check `job.output.change-feed` before changing the table. Otherwise, someone who forgot the production setting might turn on legacy CDF there.
4. Every `sourceTableId` in the history is the current table's ID.
5. If `<checkpoint>/offsets` has no batch file, the history is empty. Spark writes that file before it processes a batch. So if the first batch fails after its MERGE, the job can still restart. The check uses Hadoop's `FileSystem`, so it also works with cloud storage and Unity Catalog volumes.

Stage 3 never changes table properties. The checks are in `HistoryStartup`, so they can be tested without starting a query.

### D6. Table scripts
`CdcModelTool ddl <job.conf> [dir] [--change-feed legacy|automatic] [--drop]` accepts its options in any position, and rejects unknown ones. `Ddl` adds CDF properties only to the current table, and only for jobs that have a history. `automatic` sets row tracking explicitly, rather than relying on the catalog's default.

The scripts for both environments are checked in: local ones in `db/`, and automatic ones in `db/databricks/`. Because `DROP` is now commented out by default, the test can require the checked-in scripts to match the generated ones exactly. Tests that run these scripts on a local catalog remove only `catalogManaged`, so the CDF setting is tested too. They delete their own tables instead of relying on `DROP` in a script.

### D7. Databricks
- Set `-Djob.output.change-feed=automatic`, and use the table names, Kafka settings and durable checkpoint root for that environment. A Unity Catalog volume is one option for the checkpoint root.
- Use DBR's own Spark, Delta and Unity Catalog libraries. Don't install the local Delta or connector packages. The local catalog address and placeholder token must not be used there.
- `SparkSessionCreator` falls back to its local settings if `spark.master` isn't set. The gate checks which path it takes on DBR. If it's the local one, stop and change the plan to fix that first.
- The setting that turns off fast reads of nested columns works around a bug in open-source Delta. It stays on for DBR, because removing it would be a separate change that needs its own tests.

Stage 3 can only go live after stages 1 and 2 run on Databricks. This change provides its runbook, but doesn't deploy it.

## Risks / Trade-offs

- **[CDF doesn't work as needed on DBR 19]** → Task 1.1 runs the check there before stage 3 is built, and work stops if it fails.
- **[Stage 3 is down for longer than changes are kept]** → It stops instead of skipping them. It then needs a reset that starts from a new snapshot, which loses the earlier history unless the history table is copied first. The runbook says to set log and file retention to cover the longest expected outage, and not to run `VACUUM` with a shorter period.
- **[An error in the data stops stage 3 each time it restarts]** → Intended, because continuing would leave known errors in the history. The runbook explains each error and how to reset safely.
- **[The current table is recreated]** → Stage 3 refuses to continue. The history table and its checkpoint must be reset together.
- **[Someone edits the history table by hand]** → The continuity check fails at that key's next change. The runbook says not to edit it.
- **[Stage 2's rebuild combines older transactions]** → The rebuilt table's commits may have fewer versions than before, and `validFromTs` shows the time of the rebuild. The old table's commits aren't in the history.
- **[Every version holds a full row, with all its child arrays]** → Accepted: that's what the history is for. Its size grows with the number of saved changes.
- **[The MERGE gets slower as the history grows]** → Reads are limited to the keys in the batch. The history isn't partitioned or clustered at first. Measure before changing that, because both environments must support the choice.
- **[A legacy table and an automatic reader, or the reverse]** → D5 stops stage 3 before it starts.
- **[Delta's CDF columns differ between the two kinds]** → The gate uses the same comparison for both.

## Migration Plan

**Local.** Every step that changes tables or checkpoints needs the user's approval:
1. Finish the tests and write the scripts for both environments. Check that `DROP` is commented out in every script in `db/`.
2. Check that `order_stream` still has every row needed to rebuild `orders_current`. If it doesn't, stop: the missing orders can't be rebuilt.
3. Stop stage 2 and, if it's running, stage 3. Record the current row count, and copy stage 2's checkpoint.
4. Drop only `orders_current`, then create it and `orders_history` from their scripts. Don't use `reset-pipeline.sh`. Keep `order_stream`, `dropped_events` and stage 1's checkpoint.
5. Delete only stage 2's checkpoint. With the old one, stage 2 would skip the older orders.
6. Start stage 3 on a new checkpoint with `-Djob.output.history.starting-version=0`, then start stage 2. Once stage 3 has written its first batch, remove that option from its start command.
7. When both have caught up, compare the number of orders with step 3, and compare the history's open rows with `orders_current`.

Dropping the table can't be undone with the checkpoint copy. The only way to get `orders_current` back is to rebuild it from `order_stream`, which is why step 2 comes first.

**Production:** after the DBR 19 gate, create the tables from `db/databricks/`. If `orders_current` already exists, check its row tracking, and that its legacy CDF property isn't on, instead of recreating it. Use version 0 for a new table, if stage 3 starts while that version is still available. Use a snapshot for an existing table.

**Rollback:** stop stage 3. Stages 1 and 2 don't depend on it. CDF can stay on. If it's turned off, the changes made while it's off can't be read later, so stage 3 then needs a reset.

**Full reset:** stop all three stages. `reset-pipeline.sh` also empties `orders_history` and deletes its checkpoint. After a reset, start stage 3 **without** a starting version, or it will replay changes from before the reset.
