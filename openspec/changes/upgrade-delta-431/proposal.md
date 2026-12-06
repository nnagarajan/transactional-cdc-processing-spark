# Proposal

## Why

Stage 3 (change `add-orders-history`) needs to stream the change data feed (CDF) of `orders_current`, a Unity Catalog managed table. Open-source Delta 4.2.0 refuses that with `CDC read is not supported for schema bypass`. Delta 4.3.0 is the first stable release after 4.2.0, and it no longer stops there. This change moves local development to its patch release, 4.3.1, after a test shows that the stream returns the right changes.

## What Changes

- **A CDF check program** that creates its own temporary managed table, tests what stage 3 needs from CDF, and drops the table. It supports both kinds of CDF, so `add-orders-history` can run the same check on Databricks Runtime (DBR) 19.
- **A gate.** The check must pass with Delta 4.3.1 before the project's version changes. If it fails, this change stops.
- **Delta 4.2.0 → 4.3.1** in the build, scripts and documented commands. Spark 4.1.1, the Unity Catalog connector 0.5.0, Scala 2.13.17 and JDK 17 don't change.
- **Documentation** no longer says that the local versions match Databricks Runtime 18. Production is to run on DBR 19 with the libraries it includes.

Nothing changes in the pipeline's output, its table definitions or its state layout. This change doesn't turn on CDF for any existing table.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. This is a dependency upgrade plus a diagnostic program, so no requirement changes (`skip_specs: true`).

## Impact

- **Build:** `delta.version` in `pom.xml`, and the comment about the connector below it.
- **Code:** one new main class and its test. The pipeline code doesn't change.
- **Commands:** every current `--packages` option that names Delta 4.2.0, in `scripts/reset-pipeline.sh`, `README.md`, `CLAUDE.md`, `db/README.md` and `docs/`. Archived changes, past test results and the record of versions already tested stay as they are.
- **Local tables:** existing tables stay in place. Their protocol must not change when 4.3.1 writes to them, so that going back to 4.2.0 stays possible.
- **Production:** none. DBR uses its own Delta build, so passing locally doesn't show that DBR works.
- **Order:** finish `add-progress-logging` first, because it has uncommitted edits in the same documentation. `add-orders-history` depends on this change.
