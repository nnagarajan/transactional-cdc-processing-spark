# Tasks

## 1. DBR 19 gate

- [ ] 1.1 Check that `upgrade-delta-431` and `add-progress-logging` are complete. Then have someone with access to the Databricks workspace approve and run `ChangeFeedCheck` on DBR 19 in `automatic` mode, using a test schema and a durable checkpoint location, without installing open-source Delta or Unity Catalog packages. Verify that all the required checks pass and nothing is left behind. Record in design.md the results, the Spark, Java and Delta versions, and whether `SparkSessionCreator` used the cluster's settings (D7). **If a required check fails, it used its local settings, or nobody can run it, stop before group 2 and tell the user.**

## 2. Configuration and schemas

- [ ] 2.1 Add the history output, the CDF type and their validation to `JobConfig`, `JobModel`, `ModelResolver` and `cdc-defaults.conf` (D2). Verify with `ModelResolverTest` and `AppConfigTest`, covering every scenario in the `cdc-model-config` delta except the shipped orders job. Also cover nested maps, checkpoint defaults and overrides, and several problems reported together.
- [ ] 2.2 Add `Schemas.historySchema` (D3). Verify with unit tests for the orders, compound-key, single-table and versionless models that it is the current schema followed by the six columns in order.
- [ ] 2.3 Add the history block to `jobs/orders.conf`, without a starting version. Document the settings in `docs/ADDING-A-JOB.md`, and add them to the `create-cdc-job` skill. Verify that `scripts/cdc-model.sh check jobs/orders.conf` passes, that a test finds the expected table and no starting version, and that the documented example passes validation.

## 3. Table scripts

- [ ] 3.1 Add the history script, CDF properties, `--change-feed`, `--drop`, and the default directories to `Ddl`, `CdcModelTool` and the usage text in `scripts/cdc-model.sh` (D6). Verify with `CdcModelToolTest`, covering every scenario about generated scripts in the `catalog-tables` delta. Also cover options in any position, unknown or incomplete options, a given directory, and an option that overrides the config.
- [ ] 3.2 Generate the orders scripts in `db/` and `db/databricks/`. Comment out `DROP TABLE` in the `dropped_events` script and update its comments. Verify that the checked-in orders scripts match the generated ones exactly, and that a test finds no active `DROP TABLE` in any `*.deltalake.sql` file under `db/`. Also test that the statements `SeedJob` would run from `db/` include no `DROP TABLE` and nothing from `db/databricks/`. Move its code for finding and splitting scripts into a testable function if needed.
- [ ] 3.3 Change the DDL helpers in `TestModels` and `GoldenOutputTest` to remove only `catalogManaged`. Make tests that use shipped or generated scripts delete their own tables. Verify that the local current table has legacy CDF on, and that the affected tests pass, including `GoldenOutputTest` without re-recording its files and `CdcOutputSinkTest`.
- [ ] 3.4 Update the script and `SeedJob` instructions in `README.md`, `db/README.md`, `docs/ADDING-A-JOB.md`, `docs/UNITY_CATALOG.md` and the `create-cdc-job` skill. Verify that none still says seeding deletes data by default, and that every documented `ddl` command works when writing to a temporary directory.

## 4. History merge

- [ ] 4.1 Implement steps 1–4 of D4 in `HistoryMerger`: preparing and combining changes, skipping those already applied, and checking continuity. Verify with `HistoryMergerTest` on local Delta tables:
  - Adds, updates, deletes and unchanged rows give the right result, including nulls, nested values and array order. Removing and adding a key in one commit counts as an update.
  - Each of these fails without a write: an incomplete update, more than one old or new row, an unknown change type, a key added twice, a lost update (including one just before an unchanged row), and an update or delete with no open row.
  - Rows with a null key part are left out and counted in a warning. Neither the warning nor the errors contain row values.
  - The cache is released after success and after failure.
- [ ] 4.2 Implement steps 5–6 of D4: building the rows, checking the table ID and running the MERGE. Verify with `HistoryMergerTest`:
  - Several commits in one batch give the same history as one batch per commit. Cover compound keys, changes after a delete, and child-only changes.
  - Processing a batch again makes no changes after an add, update, delete, or delete and re-add. Processing unchanged rows again doesn't either.
  - A batch makes at most one history commit, and none if there is nothing to write.
  - If the table ID changes between startup and the write, the batch fails and nothing is written.
- [ ] 4.3 Document the history columns in a new `docs/ORDERS_HISTORY.md`, with queries for an order's current row, its full history, and its row as of a table version or time. Explain that the times are when the table held each row, not Oracle times. Verify each query against a test table that has an update and a delete.

## 5. Stage 3 app

- [ ] 5.1 Add `HistoryStartup` with the ordered checks in D5. Verify with `HistoryStartupTest`:
  - Each check refuses with the right message, and an earlier failure is reported first.
  - Every combination of CDF type and table properties gives the right result, and the table properties never change.
  - A table with the same name but a different ID is refused.
  - A history with rows is refused with a new checkpoint, but accepted if the checkpoint has an offset file and no commit file.
- [ ] 5.2 Add `ScdType2HistoryApp` (D1), its `.run` configuration and a log summary for each batch that has no row values. Put building the query in a function that tests can call. Verify with a test that uses real stage 2 MERGEs and a legacy CDF stream on local Delta tables:
  - Starting from a snapshot and from version 0, the open rows match the current table, and the versions match its commits.
  - Stopping after the MERGE but before the checkpoint records the batch, then restarting, doesn't change the history. Cover the first batch and a later one.
  - With version 0 still set, restarting with an existing checkpoint doesn't repeat changes.
  - If version 0 or a commit that stage 3 hasn't read is no longer available, the stream fails and the history doesn't change.
  - The app's reader never sets an option that skips missing or changed data.
- [ ] 5.3 Add the stage 3 run commands for local Spark and DBR (D7) to `docs/ORDERS_HISTORY.md`, with links from `README.md`, `docs/IMPLEMENTATION.md` and `docs/PIPELINE_DIAGRAMS.md`. Update the architecture, key classes, data model and limitations in `CLAUDE.md`. Verify that the links work, that class and setting names match the code, and that the DBR command doesn't use the local catalog, its token, or the Delta or connector packages.

## 6. Operations

- [ ] 6.1 Add stage 3 to `scripts/reset-pipeline.sh` and `db/truncate_tables.sql`: refuse to run while the app is running, empty `orders_history`, and delete its checkpoint, with an environment variable to override the path. Show these in the confirmation prompt, and tell the user to restart without a starting version. Verify with `bash -n`, and by running a copy against temporary directories with fake `pgrep`, `curl` and `spark-sql` commands. Check that a running stage 3 stops it, that declining the prompt changes nothing, and that confirming deletes only the three configured checkpoints. Don't run the real script.
- [ ] 6.2 Add a runbook to `docs/ORDERS_HISTORY.md` with the local and production migration steps, retention, every startup and continuity error, reset and rollback. Verify that each error has an entry that matches its text in the code, that the steps match the Migration Plan in design.md, and that it warns about dropping tables, deleting checkpoints, and using version 0 after a reset.

## 7. Integration checks

- [ ] 7.1 Run `./mvnw clean package`. Verify that every test passes, including `GoldenOutputTest` without re-recording its files. Run `openspec validate add-orders-history --strict` and verify that it passes.
- [ ] 7.2 With the user's approval, run the local migration in design.md. Before anything is dropped, confirm that `order_stream` has every row needed for the rebuild, and stop if it doesn't. Verify that all the orders are in the rebuilt table, and that the history's open rows match `orders_current`. For a sample of orders, verify that the versions match the CDF changes, leaving out the unchanged ones. Then restart stage 3 without the starting version, and verify that the history doesn't change until stage 2 makes a new commit.
- [ ] 7.3 With stage 3 running, and with the user's approval, run `./mvnw -Pe2e verify -Dit.test=CorrectnessOrderingIT`. Verify that it passes, and that once stage 3 catches up, the open rows again match `orders_current` and no key has overlapping ranges.
- [ ] 7.4 With approval from someone with access to the workspace, run stage 3 from the same jar on DBR 19 with the automatic scripts, in a test schema. Make test MERGEs and deletes on the current table, and restart stage 3 partway through. Verify that the open rows match the current table, that the ranges are correct and don't repeat or overlap, and that stage 3 refuses to start when set to `legacy`. Remove only the test tables and checkpoints that this task created.
