# Proposal

## Why

`orders_current` keeps only the latest state of each order, so its earlier states can't be queried. `order_stream` doesn't fill that gap: it holds what each source transaction changed, not the full rows that stage 2 saved. We need a history of `orders_current` itself, with one version for each change stage 2 saves.

## What Changes

- **A stage 3 streaming job** that reads the change data feed (CDF) of a job's current table and keeps an SCD Type 2 history table, such as `orders_history`. Each version holds the full current-table row and the range of table versions and times in which it was current.
- **An optional `job.output.history` block** in each job config, with the history table's name, checkpoint and starting point. `jobs/orders.conf` gets one. Jobs without it work as before, but can't run stage 3.
- **A CDF type for each environment:** `job.output.change-feed` is `legacy` by default, for local Spark. Production on Databricks Runtime (DBR) 19 sets it to `automatic`. Stage 3 refuses to start if the current table isn't set up for that type.
- **Checks that prevent wrong history.** Stage 3 stops with an error, and doesn't write that batch, if changes are missing or don't follow on from the history. It also stops if the current table was recreated, or if a new checkpoint is used with a history table that already has rows.
- **Table scripts:** `ddl` also writes the history table's script, and sets up CDF on the current table of jobs that have a history. `--change-feed` chooses the CDF type. Automatic scripts go to `db/databricks/` by default, which the local `SeedJob` doesn't read.
- **BREAKING (tooling):** `ddl` writes `DROP TABLE` commented out, and `--drop` makes it active. The `DROP` in the `dropped_events` script is commented out too. Until now, regenerating scripts and then running `SeedJob` could delete table data.
- **A gate:** the CDF check from `upgrade-delta-431` must pass on DBR 19 in `automatic` mode before stage 3 is built.

**Not included:**
- Changes saved before stage 3's starting point.
- Oracle commit times. The validity times show when the current table held a row.
- Oracle deletes, which GoldenGate filters out.
- Changes to how stage 2 merges, including when versions tie.
- Deploying stages 1 and 2 on Databricks.

## Capabilities

### New Capabilities

- `current-state-history`: what the history table holds, how current-table changes become versions, where stage 3 starts, and when it must stop.

### Modified Capabilities

- `cdc-model-config`: adds the optional history output, the CDF type and their validation.
- `catalog-tables`: adds the history table and its script, CDF settings for each environment, and scripts that keep existing tables by default.

Both changes only add requirements. `blocked-transaction-recovery` is in progress and replaces the main list of config checks in `cdc-model-config`, so this change leaves that list alone.

## Impact

- **Depends on:** `upgrade-delta-431`, because local CDF streaming from managed tables needs Delta 4.3.0 or later. Finish `add-progress-logging` first too: it has uncommitted edits in `jobs/orders.conf` and in stage 2, which stage 3 is modeled on.
- **Code:** the job config, model, resolver, schemas, DDL writer and `CdcModelTool`, plus a new app and the classes that check and merge history. Stages 1 and 2 don't change.
- **Tables:** a new history table. The local `orders_current` must be recreated with legacy CDF on, and stage 2 then rebuilds it from `order_stream`. With legacy CDF, stage 2 may write extra change data.
- **Operations:** one more streaming job, and a limit on how long it can be down. The reset scripts, run configurations, documentation and the `create-cdc-job` skill change too.
- **Production:** DBR 19, row tracking on the current table, no legacy CDF property, and durable checkpoints. Automatic CDF doesn't support row filters or column masks on the current table.
