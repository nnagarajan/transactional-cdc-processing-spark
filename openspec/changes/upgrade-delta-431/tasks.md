# Tasks

## 1. CDF check program

- [ ] 1.1 Add `ChangeFeedCheck` with its arguments, temporary table and cleanup (D2). Verify with `ChangeFeedCheckTest`: invalid arguments print the usage and create nothing, each CDF type sets only its own properties, an existing table is refused and left unchanged, and cleanup also runs after a failed check and removes only what the program created.
- [ ] 1.2 Add checks 1–10 and the result report (D3). Put the code that compares change rows in separate functions, and verify with unit tests that it rejects a missing commit, wrong nested values, half of an update pair, a commit split across batches, and a repeated or missing row after a restart. Also verify that a failed required check makes the exit code nonzero, and that results that are only recorded don't.
- [ ] 1.3 Document the check in `docs/UNITY_CATALOG.md`: the commands for local Spark and DBR, what it creates and removes, how to read the report, and the `zstd-jni` workaround. Verify that the documented arguments match the program's usage text.

## 2. Gates before the version changes

- [ ] 2.1 Build with `./mvnw -Ddelta.version=4.3.1 clean package`. With the user's approval to create temporary tables in the local catalog, run `ChangeFeedCheck` in `legacy` mode with Delta 4.3.1 and connector 0.5.0. Verify that all the required checks pass and that the catalog has no `cdf_check_*` table left. Record every result in design.md, including checks 5 and 10. **If a required check fails, stop this change and tell the user.**
- [ ] 2.2 With the same approval, use 4.2.0 to create a temporary managed table without CDF. Append to it and run a MERGE on it with 4.3.1. Verify that its reader and writer versions and table features haven't changed, and that 4.2.0 can read the result and run another MERGE. Drop the table and record the result in design.md. **If it fails, stop this change and tell the user.**

## 3. Upgrade

- [ ] 3.1 Set `delta.version` to 4.3.1 in `pom.xml` and correct the connector comment: 0.5.0 was built against Delta 4.2.0 and is tested here with 4.3.1. Verify that `./mvnw dependency:tree` shows 4.3.1 for every `io.delta` artifact and 0.5.0 for the connector. Then run `./mvnw clean package` and verify that every test passes, including `GoldenOutputTest` without re-recording its files.
- [ ] 3.2 Update `scripts/reset-pipeline.sh` and every current command and version statement, following D5. Replace the claims that the local versions match Databricks Runtime 18, and add the 4.3.1 / 0.5.0 results to the table in `docs/UNITY_CATALOG.md`. Verify that each remaining `4.2.0` outside archived changes, past test results, the Medium articles and the Zeppelin notebook is a record of a past test, a minimum version or a rollback step. Run `bash -n scripts/reset-pipeline.sh` and verify that it passes. Don't run the script itself.

## 4. Integration checks

- [ ] 4.1 With the user's approval, stop both stages. Copy both checkpoints, and record the protocol, features and latest version of `order_stream`, `orders_current` and `dropped_events`. Restart both stages with 4.3.1 on the existing checkpoints. Verify that both resume without reprocessing from the start, and that `./mvnw -Pe2e verify -Dit.test=CorrectnessOrderingIT` passes. Then verify that the three tables' protocols and features haven't changed.
- [ ] 4.2 Run `openspec validate upgrade-delta-431 --strict` and verify that it passes.
