# Design: datasets as Apache Iceberg tables

Status: **proposal, not built.** Nothing in pipeyard changes until this is agreed. It
needs two decisions that are yours: a new dependency (PyIceberg) and a new AWS service
(the Glue Data Catalog). Issue [#28](https://github.com/hungovercoders/pipeyard/issues/28).

## Recommendation

Keep the container contract exactly as it is. When pipeyard settles a successful run,
it **registers the run's Parquet files in an Iceberg table** for that dataset, as one
commit. Use the **AWS Glue Data Catalog** as the catalogue, in AWS and on the local
emulator. Do it as an option per deployment first, alongside today's layout, and only
later make it the way pipeyard itself reads.

What this buys:

| Today | With a table |
|---|---|
| "Committed" means a `_manifest.json` exists, and pipeyard deletes failed runs' files | A run is in the dataset when its commit lands. Files nobody committed are invisible. |
| Only pipeyard and containers that follow its rule can read a dataset correctly | Athena, Spark, Snowflake, Trino and DuckDB read it with no knowledge of pipeyard |
| Changing a column means every reader copes with mixed files | The table has one schema. Adding a column is a recorded change. |
| A deleted run is gone | Every commit is a snapshot: the dataset can be read as it was |

What it costs is in [Costs](#costs). The short version: one heavy dependency, one AWS
service, and a second place (the catalogue) that must agree with S3.

## What was tried

`docs/design/iceberg_spike.py` runs against the local AWS Emulator. Its output:

```
pyiceberg 0.12.0, duckdb 2.0.1, catalogue: Glue (emulator)

1. Two runs succeed, a third fails
   the table, read by DuckDB:         150 rows
   every Parquet file under run=*/:   1149 rows
   objects written under _table/:     8

2. Time travel
   as of run 1: 100 rows

3. A run adds a column
   registering it as it is: refused: PyArrow table contains more columns: channel. Update the schema first (hint, use union_by_name).
   after adding the column to the table: 170 rows, 20 of them with a channel

4. A run changes a column's type
   refused: Cannot change column type: order_id: long -> string

5. Delete one run
   the table now: 120 rows; the run's Parquet is still in S3: True

6. Two runs settle at the same moment
Commit failed due to a concurrent update, retrying (1/4) in 109 ms
   {'b': 'committed', 'a': 'committed'} -> 130 rows
```

What each part shows:

1. The "container" wrote plain Parquet to `run=<id>/`, as containers do now. Registering
   the files did not rewrite or move them. The failed run's 999 rows are in S3 and not
   in the table. DuckDB read the table from a fixed address, `…/datasets/orders/_table`.
2. Reading the dataset as it was after the first run works.
3. A new column is refused until the table's schema is widened, then older rows read as
   null. So schema change becomes a step pipeyard takes on purpose.
4. A changed type is refused outright. That is a run pipeyard would fail, with this message.
5. One run can be taken out of the table by its file, whatever its rows contain.
6. Two commits at once both land; PyIceberg retried the loser.

Also checked on the emulator (release 2026.11.27):

- It answers for **Glue, S3 Tables, DynamoDB and Athena**, and enforces S3 conditional
  writes (`If-Match`, `If-None-Match`). So no option below is ruled out by local development.
- Glue keeps the table's current `metadata_location`, readable with one `get_table`
  call from boto3, which pipeyard already depends on.
- DuckDB has no function to register existing files in a table, and its Glue attach
  could not be pointed at the emulator. So DuckDB alone cannot do the commit here.

Not tried: anything on real AWS, including Athena reading the table; tables with more
than a handful of commits; Fargate.

## How it would work

```mermaid
sequenceDiagram
    participant C as Run container
    participant S as S3
    participant P as pipeyard
    participant G as Glue catalogue
    C->>S: Parquet + _manifest.json under run=<id>/ (unchanged)
    C-->>P: exits 0
    P->>S: check manifest, check data contract (unchanged)
    P->>G: commit: add this run's files to the table
    P->>S: write version hint under _table/metadata/
    P->>S: save the run record as succeeded
```

**Layout.** One Glue database per org (`pipeyard_<org>`), one table per dataset. The
table's own files sit beside the runs:

```
orgs/{org}/datasets/{dataset}/run={run_id}/*.parquet      as now
orgs/{org}/datasets/{dataset}/_table/metadata/…           Iceberg metadata, written by pipeyard
orgs/{org}/datasets/{dataset}/_table/metadata/version-hint.text
```

**Settling a run.** After the manifest and data contract checks pass: widen the table's
schema if the run added columns, add the run's files, write the version hint, then save
the run record. If the commit fails (a changed type, for instance) the run fails and
its files are removed, as with any failed run. The commit comes before the run record,
so a run marked succeeded is always in the table.

**The manifest stays.** It is still how a container says it finished and what it
wrote. It stops being what readers trust.

**Deleting.** Deleting a run removes its files from the table in one commit, then
deletes the objects. Retention does the same. Deleting a dataset drops the table.
Snapshots that refer to deleted files must be expired at the same time, or time travel
to them breaks; that is one more call on the same commit path.

**pipeyard's own reads** (contract checks, recheck, the dataset page) can move from
`read_parquet` over run folders to `iceberg_scan` over the table. This is the last
step, not the first.

### How report containers read

A report container gets `INPUT_URI` today and reads `run=*/` folders that have a
manifest. Two changes, both additive:

- A new variable, `INPUT_TABLE`, holding `…/datasets/{dataset}/_table`. A container that
  reads it with any Iceberg reader gets exactly the committed runs, with one schema. In
  DuckDB that is `iceberg_scan(os.environ["INPUT_TABLE"])`. This works with the
  read-only S3 credentials reports already get: **no Glue access is needed**, because of
  the version hint file. The spike reads this way.
- `INPUT_URI` and the manifest rule stay, so existing reports keep working.

The version hint is written just after the commit, so for a moment a reader may see the
previous version. It is still a whole, consistent version.

### Which catalogue

| | Glue Data Catalog (recommended) | S3 Tables | No catalogue: a pointer object in S3 |
|---|---|---|---|
| Containers still write plain Parquet to the bucket | Yes: shown in the spike | Table data lives inside a table bucket that S3 manages. I found no documented way to register files from another bucket, so runs would be written through an Iceberg client or copied. | Yes |
| Athena, Redshift, Spark find the table | Yes, directly | Yes, through its Glue integration | No. Each engine must be given a metadata file by hand. |
| New AWS service | Glue | S3 Tables (and Glue to query it) | None |
| Works on the local emulator | Yes: spike | API calls accepted; not taken further | Yes: conditional writes are enforced |
| Compaction and snapshot clean-up | pipeyard's job | Done by S3 | pipeyard's job |
| Per-org isolation | IAM on the org's Glue database, by the same `org_id` session tag | Table bucket and table policies | The S3 prefix rule that exists now |
| New code in pipeyard | Small: PyIceberg has a Glue catalogue | Larger: changes how containers write | Largest: pipeyard implements a catalogue |

Glue is recommended because it is the only one that keeps the container contract
untouched **and** makes the tables visible to other engines, which is the point of the
exercise. S3 Tables is the better product if pipeyard were starting again with
containers that write through Iceberg; it is the wrong fit for "containers write
Parquet". The S3 Tables statements above come from AWS's user guide as read on
2026-12-24, not from trying it on AWS.

Glue itself has no charge at pipeyard's scale that I could verify here; check current
pricing before deciding.

### Migrating existing datasets

No data moves. For each dataset: create the table from the newest run's schema, then
register every succeeded run's files in start order, widening the schema as columns
appear. It is the same code path as settling, run in a loop, and it can be repeated
safely. A dataset whose runs disagree on a column's type cannot be migrated as it is;
the migration reports which runs, and the choice is to delete those runs or leave the
dataset on the old layout.

A deployment can run with tables off (today's behaviour), on for new runs, and
migrated, so there is no flag day.

## Costs

- **A dependency.** PyIceberg itself is about 6 MB, but it needs PyArrow, which is
  about 190 MB installed. The control-plane image grows by roughly that. PyIceberg is
  pre-1.0 (0.12 here), and deleting a run by file uses a lower-level part of its API
  that may change.
- **An AWS service**, with IAM to match: the control plane needs Glue permissions on
  `pipeyard_*` databases, and the stack creates nothing per org up front.
- **Two places that must agree.** S3 holds the data and Glue says which of it counts.
  A crash between the commit and the run record leaves a run in the table that the
  record calls running; the background sweep already re-settles such runs, and the
  commit must be made safe to repeat (skip files already in the table).
- **Small files.** One Parquet file per run, plus four small metadata objects per
  commit (the spike wrote 8 for two runs). A pipeline that runs hourly makes about
  35,000 metadata objects a year unless old snapshots are expired and manifests merged.
  Compacting data files would mean rewriting them, which ends the neat mapping of one
  run to one folder; I would not compact, and would expire snapshots on a schedule.
- **Strictness.** A run that changes a column's type now fails. That is the intended
  benefit, but it will fail pipelines that get away with it today.
- **Time travel is bounded by retention.** A snapshot is only readable while its files
  exist.

## Not proposed

- Containers writing Iceberg themselves. It would give atomic multi-file commits from
  the container, at the price of every pipeline needing an Iceberg library and Glue
  access.
- DuckLake. It needs a database for its catalogue, which pipeyard does not have.
- Replacing the run record. Runs, logs and lineage stay as they are.

## If this goes ahead

In order, each one shippable on its own:

1. Glue permissions in the stack, off by default, and PyIceberg as a dependency.
2. Commit on settle and remove on delete, behind a deployment setting. `INPUT_TABLE` for reports.
3. A migration command for existing datasets.
4. pipeyard's own reads move to the table.
5. Snapshot expiry on the background sweep.

The first thing to verify on a real account is step 2 read from Athena, since "other
engines can read it" is the claim this whole design rests on and the one thing the
emulator cannot prove.
