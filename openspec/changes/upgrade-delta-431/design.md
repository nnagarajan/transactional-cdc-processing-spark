# Design

## Context

See proposal.md for the motivation.

Read-only tests against the live local tables, on Spark 4.1.1, found:

| Delta / connector | CDF stream of `orders_current` (CDF off) | Plain stream of `order_stream` |
|---|---|---|
| 4.2.0 / 0.5.0 | Refused in `DeltaDataSource.sourceSchema`: `CDC read is not supported for schema bypass` | Not run in these tests (stage 2 does this today) |
| 4.3.0 / 0.5.0 | Reaches the V2 CDF reader, then `DELTA_MISSING_CHANGE_DATA` | 215,469 rows |
| 4.3.0 / 0.6.0 | Same as above | 215,469 rows |
| 4.3.1 / 0.5.0 | Same as above | 215,469 rows |
| 4.4.1 / 0.7.0 | Same as above | Not tested |

`DELTA_MISSING_CHANGE_DATA` is expected, because CDF is off on that table. So the tests show that the refusal is gone, but **no test has returned a change row yet**. Writes with 4.3.1 haven't been tested either: stage 1's appends, stage 2's MERGE, and the stateful operator's checkpoints.

Managed tables must be read through Delta's V2 connector. `SparkSessionCreator` records that turning it off is refused, and works around a bug in reading nested columns through it.

## Goals / Non-Goals

**Goals:**
- Find out whether CDF works before changing the project's version.
- Have one repeatable check that also runs on DBR 19.
- Be able to return to 4.2.0.

**Non-Goals:**
- Turning on CDF for `orders_current`, or recreating it. `add-orders-history` covers both.
- Matching DBR 19 locally. It runs Spark 4.3.0, and Maven Central has no Delta or Unity Catalog connector build for Spark 4.3.
- Deploying stages 1 and 2 on Databricks.

## Decisions

### D1. Delta 4.3.1 with connector 0.5.0
This is the smallest step that removes the refusal, with the latest 4.3 patch release. Spark and the connector stay the same, so a failure points to Delta.

*Alternatives:*
- **4.3.0:** the read-only tests gave the same results, but without the patch release's fixes.
- **4.4.1 with 0.7.0:** also removes the refusal, but changes two libraries and moves further than needed.
- **Staying on 4.2.0:** stage 3 would need a custom version reader, or stage 2 would have to write a change log.

### D2. The check is a main class in the jar
`ChangeFeedCheck` takes `<catalog.schema> <checkpoint-root> --change-feed legacy|automatic`. Being in the jar, it runs the same way locally and as a DBR job. On DBR, that also tests the jar on JDK 21 and Spark 4.3.0. It uses `SparkSessionCreator`, as the stages do.

It creates a table named `cdf_check_<random id>` with the `catalogManaged` feature, a `DOUBLE` key, a struct and an array of structs. `legacy` sets `delta.enableChangeDataFeed`. `automatic` sets `delta.enableRowTracking` and leaves the legacy property out. It refuses to start if the table already exists. It only ever writes to or drops the table it created, and only deletes a checkpoint directory it created under the given root. It cleans up even when a check fails. If cleanup fails, it prints the names that are left.

*Alternative:* a `spark-shell` script. That's shorter, but wouldn't test the jar and would have to be adapted for Databricks.

### D3. What the check covers
Stage 2 writes with `DeltaTable.merge`, so the check does too.

| # | Check | Needed to pass |
|---|---|---|
| 1 | Start from version 0 | Every data commit is returned with its own `_commit_version` |
| 2 | MERGE that changes the struct and the array | One pair of old and new rows, both exactly right |
| 3 | Delete | One `delete` row with the old values |
| 4 | Start without a version | The current rows as inserts, then later commits as changes |
| 5 | MERGE that updates a row without changing its values | Nothing, or a pair of identical rows. The result is recorded |
| 6 | `foreachBatch` fails after collecting its rows, then the stream restarts | The same batch ID returns the same rows |
| 7 | Restart after commits were added while stopped, with starting version 0 still set | Only the new commits, each exactly once |
| 8 | `maxFilesPerTrigger = 1` | After the first snapshot, each commit is always in one batch, including one that writes several files and one that removes and adds the same key |
| 9 | `DESCRIBE DETAIL` ID, before and after the table is dropped and recreated | Present both times, and different |
| 10 | Restart on the old checkpoint after the table is recreated | No requirement. The result is recorded, because stage 3 checks the ID itself |

Every check runs, even after one fails. The program prints one line per check, then exits with 0 only if all the required checks passed. It also prints the Spark and Java versions.

### D4. The check runs before the version changes
`delta.version` is a Maven property, so `-Ddelta.version=4.3.1` builds against 4.3.1 without editing `pom.xml`. The `--packages` option chooses the version at run time. The edit to `pom.xml` is therefore made only after the check passes.

### D5. Update commands, but keep records
Commands and statements about current versions change to 4.3.1. Records of what was tested with an older version don't, such as the table in `docs/UNITY_CATALOG.md`, which gets a new row. "Delta 4.2.0 or later" stays where it is the minimum for managed tables. The docs say separately that streaming CDF from them needs 4.3.0 or later.

## Risks / Trade-offs

- **[The stream starts, but returns wrong or incomplete changes]** → D3 compares values, not just row counts, and runs before the version changes.
- **[4.3.1 changes a table's protocol, so 4.2.0 can't read it]** → Before the first 4.3.1 write to a live table, a temporary table created by 4.2.0 is written by 4.3.1, then compared and read again by 4.2.0. The live tables' reader and writer versions and features are also compared before and after the integration run.
- **[An existing stage 2 checkpoint can't be resumed, because it stores Delta source offsets]** → The integration run resumes the existing checkpoints, with copies made first. If it can't, stop and roll back.
- **[4.3.1 doesn't have, or no longer needs, the nested-column bug]** → Keep the workaround. Whether it can go is a separate question.
- **[`zstd-jni` fails to download]** → This happened with an empty Ivy cache, because the local Maven cache has its POM but not its jar. Spark already includes the library, so the docs describe `--exclude-packages com.github.luben:zstd-jni`.
- **[The local setup no longer uses Delta 4.2.0, which the docs tie to DBR 18]** → Accepted. Production is planned for DBR 19, which can't be matched locally, so it gets its own check.

## Migration Plan

1. Run the check with 4.3.1. If it fails, record the result and stop.
2. Run the protocol check on a temporary table. If it fails, stop.
3. Change the version and run the full test suite.
4. Stop both stages. Copy their checkpoints, and record the live tables' versions, protocols and features. Then restart both stages on 4.3.1 with the existing checkpoints and run the end-to-end correctness suite.

**Rollback:** stop both stages, restore the 4.2.0 version and commands, and restart on the existing checkpoints. Use the checkpoint copies only if 4.2.0 can't read the current ones. An older stage 1 checkpoint makes it read Kafka again, and because its batch IDs also go back, Delta could skip new output as already written. So before restoring that copy, work out which batches were committed after it was made, and get the user's approval.
