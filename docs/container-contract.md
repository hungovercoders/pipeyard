# The container contract

This is the reference for everything pipeyard expects from a pipeline. If you would rather
learn by doing, start with [your first pipeline](your-first-pipeline.md) and come back
here when you need a detail.

A pipeline is **a container image plus a `pipeline.yaml`**, and optionally one or more
**report containers**. pipeyard starts the pipeline container, tells it where to write, and
afterwards checks what it wrote. It starts a report container when someone opens the
report, and passes their browser through to it.

## The contract at a glance

A **pipeline container** must:

- [ ] read `RUN_ID` and `OUTPUT_URI` from the environment
- [ ] write one or more `*.parquet` files directly under `OUTPUT_URI`
- [ ] then write `OUTPUT_URI/_manifest.json`
- [ ] exit with code `0`
- [ ] finish within `timeout_seconds`

A **report container** must:

- [ ] listen for HTTP on `PORT`, on all interfaces (`0.0.0.0`)
- [ ] serve everything under the URL prefix `BASE_PATH`
- [ ] read its data from `INPUT_URI`, and only from `run=` folders that contain a manifest

Both may write to local disk only under `/tmp`.

## pipeline.yaml

```yaml
name: fake-transactions            # ^[a-z][a-z0-9-]{0,62}$
image: <ecr-or-local-image>        # anything the runner can pull
cpu: 256                           # Fargate CPU units: 256 | 512 | 1024 | 2048 | 4096
memory: 512                        # MiB, must be a valid Fargate size for the cpu
timeout_seconds: 600               # 1-3000; the run is killed after this
outputs:                           # one or more: see "Several datasets"
  - dataset: transactions          # ^[a-z][a-z0-9_]{0,62}$
inputs:                            # optional; any number
  - dataset: raw_events
schedule: "0 6 * * *"              # optional; cron, in UTC. Without it, runs are started by hand
retention:                         # optional; without it every run is kept
  runs: 30                         # keep the newest 30 successful runs
  days: 90                         # and drop any run that finished over 90 days ago
reports:                           # optional
  - name: Sales dashboard          # shown in the UI; its lower-case-with-dashes form is the URL slug
    image: <ecr-or-local-image>    # a web app
    dataset: transactions          # the dataset it reads
    cpu: 256                       # same sizes as above
    memory: 512
    idle_timeout_seconds: 300      # 60-3000; stopped after this long with nobody using it
    lifetime_seconds: 3000         # 60-3000; the longest one start may run, used or not
```

**Let your editor check it.** Put this as the first line of the file, and an editor with
YAML support (VS Code with the YAML extension, for one) completes the settings and flags
mistakes as you type:

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/hungovercoders/pipeyard/main/schemas/pipeline.schema.json
```

The schema is generated from the same model pipeyard validates with
([schemas/pipeline.schema.json](../schemas/pipeline.schema.json)). It cannot express the
two checks across settings (cpu with memory, unique report names); those are made when you
register.

Only `name`, `image` and `outputs` are required, and for a report `name`, `image` and
`dataset`. The sizes and the three time limits default to the values shown.

Rules checked when you register, in the UI or with `POST /api/pipelines`. Errors come back
as a list of `field: message` lines (HTTP 422 from the API), and nothing is saved until the
YAML is valid:

- Unknown keys are rejected.
- `cpu`/`memory` must be a valid Fargate combination, in local mode too, so a pipeline
  that validates on a laptop also runs in AWS.
- `timeout_seconds` is capped at 3000 because the run's S3 credentials last one hour from
  the moment of the trigger, and the task needs time to start before the timeout counts.
- `lifetime_seconds` is capped at 3000 for the same reason.
- Report names must be unique within a pipeline.

### Schedule

Give `schedule` a five-field cron expression and pipeyard starts a run at each of its
times, with nobody asking. Without it, runs start when someone presses **Trigger run** or
calls the API, and both still work on a scheduled pipeline.

```yaml
schedule: "0 6 * * *"       # 06:00 every day
schedule: "*/15 * * * *"    # every 15 minutes
schedule: "30 7 * * 1-5"    # 07:30, Monday to Friday
schedule: "0 0 1 * *"       # midnight on the first of each month
```

The fields are minute, hour, day of month, month and day of week (0 or 7 is Sunday). Each
takes a number, a range (`1-5`), a list (`1,15`), `*`, or a step (`*/15`, `9-17/2`). Names
such as `mon` or `jan` are not understood. As in cron, if both a day of month and a day of
week are given, the run happens when either matches.

- **Times are UTC.** There is no time zone setting.
- **To the minute, a few seconds late.** pipeyard looks once a minute, so a run starts up
  to about 15 seconds after its time.
- **Never two at once.** If the pipeline's previous run is still going at a scheduled
  time, the new run waits and starts when it has finished.
- **Late, up to an hour.** A run held up that way, or missed because pipeyard was not
  running, starts as soon as it can if that is within an hour of its time. After an hour
  it is skipped. Only the most recent time is made up, so a long gap produces one run,
  not one for every time missed.
- **Saving the pipeline does not run it.** A time that had already passed when you
  registered or edited the pipeline is not made up.

A scheduled run records the time it was for (`scheduled_for`), which the runs table shows,
and its lineage START event carries it as the standard `nominalTime` facet.

### Retention

Without `retention`, pipeyard keeps every run for ever. With it, older runs of this pipeline
are deleted, each with its Parquet, its record and its lineage events. Give `runs`, `days`,
or both; a run is dropped as soon as either says so.

- `runs` counts successful runs only, so a streak of failures never pushes good data out.
  Failed runs older than the oldest kept successful run go with it.
- The latest successful run is always kept, however old.
- Retention is applied when a run of the pipeline is settled, not on a clock. A pipeline
  that never runs again keeps what it has.

## Deleting

| What | How | What goes |
|---|---|---|
| A run | `DELETE /api/runs/{run_id}`, or **Delete** on its row | Its Parquet, its record and its lineage events. The dataset's row count follows. |
| A dataset | `DELETE /api/datasets/{dataset}`, or **Delete** on its page | Every run that wrote it, any other files under it, and its data contract |
| A pipeline | `DELETE /api/pipelines/{name}`, or **Delete** on its page | The definition, and its reports, which are stopped first. Its runs and its dataset are kept; delete the dataset too if you want the data gone. |

Nothing can be deleted while a run is in progress: the answer is HTTP 409, and the button is
greyed out. Deleting cannot be undone: the bucket the stack creates is not versioned.

## Pipeline containers

### What the container receives

| Variable | Example | Notes |
|---|---|---|
| `ORG_ID` | `demo` | The org this run belongs to. |
| `RUN_ID` | `20261127t180305z-3e2ee9cc` | Unique, sortable by start time. |
| `OUTPUT_URI` | `s3://bucket/orgs/demo/datasets/transactions/run=20261127t180305z-3e2ee9cc/` | Always ends in `/`. Write here and nowhere else. With several outputs, the first. |
| `OUTPUT_URI_<DATASET>` | `OUTPUT_URI_TRANSACTIONS=s3://…/datasets/transactions/run=…/` | One for every output, named after the dataset in capitals. |
| `INPUT_URI` | `s3://bucket/orgs/demo/datasets/raw_events/` | Only if the pipeline declares `inputs`. Contains `run=*/` directories. With several inputs, the first. |
| `INPUT_URI_<DATASET>` | `INPUT_URI_RAW_EVENTS=s3://…/datasets/raw_events/` | One for every input. |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | | Credentials for the org's prefix. No session token in local mode. |
| `AWS_REGION`, `AWS_DEFAULT_REGION` | `eu-west-2` | |
| `AWS_ENDPOINT_URL` | `https://127.0.0.1:9297` | Local mode only: the AWS Emulator. AWS SDKs pick it up automatically. |
| `AWS_CA_BUNDLE` | `/etc/pipeyard/emulator-ca.pem` | Local mode only: the emulator's certificate, mounted read-only. AWS SDKs and the CLI pick it up automatically. |

Use any AWS SDK with its default configuration: it reads all of the above from the
environment, so the same image runs unchanged locally and in AWS.

Runtime environment:

- **The root filesystem is read-only.** `/tmp` is writable scratch space. Bake anything
  you need (packages, DuckDB extensions) into the image.
- The container gets `cpu` and `memory` from `pipeline.yaml` and no other privileges.
- In AWS the credentials are an STS session tagged with `org_id`; IAM only allows
  `orgs/{org_id}/*`. Writing outside your prefix fails with `AccessDenied`. They expire
  after one hour.
- There are no arguments and no stdin. The image's own `ENTRYPOINT`/`CMD` runs as is.

### What the container must do

1. Write one or more `*.parquet` files directly under `OUTPUT_URI`.
2. **Last**, write `OUTPUT_URI/_manifest.json`:

   ```json
   {
     "dataset": "transactions",
     "run_id": "20261127t180305z-3e2ee9cc",
     "row_count": 10000,
     "schema": [
       {"name": "transaction_id", "type": "VARCHAR"},
       {"name": "ts", "type": "TIMESTAMP"},
       {"name": "amount", "type": "DOUBLE"}
     ],
     "created_at": "2026-11-27T18:03:07+00:00"
   }
   ```

   `dataset` and `run_id` must match the run. `schema` is a non-empty list of
   `{name, type}`; type names are informational (DuckDB names are a good choice).
   `created_at` is ISO 8601. Unknown keys are rejected.
3. Exit `0`.

The manifest is the **commit marker**: write it last. pipeyard checks it when the run
ends and records the outcome in the run record. If the run failed for any reason,
pipeyard deletes everything it wrote. So a `run=` folder that contains a manifest is a
finished, good run, and that is the rule report containers read by.

### Several datasets

A pipeline can write more than one dataset in a run, and read more than one:

```yaml
name: orders
image: acme/orders:1
inputs:
  - dataset: customers
  - dataset: products
outputs:
  - dataset: orders
  - dataset: refunds
```

The container finds each one by name: `OUTPUT_URI_ORDERS`, `OUTPUT_URI_REFUNDS`,
`INPUT_URI_CUSTOMERS`, `INPUT_URI_PRODUCTS`. For **each** output it does exactly what a
single-output container does: Parquet files, then that dataset's own `_manifest.json`
naming that dataset.

**A run is all or nothing.** It succeeds only if every output has its manifest and
Parquet and meets its own data contract, if it has one. If any one of them does not,
the run fails and pipeyard removes what it wrote to all of them, so no dataset is left
holding half of a run. The error says which dataset was the problem:
`container exited 0 but wrote no _manifest.json for refunds`.

Each dataset then stands on its own: its own row count, schema, data contract,
freshness and page. The run's `row_count` is the total, and its `outputs` list has the
count for each. Deleting a run removes it from every dataset it wrote. Deleting one of
the datasets leaves the run and its other datasets in place.

A pipeline with one output needs no change: `OUTPUT_URI` and `INPUT_URI` are what they
were.

### Success and failure

A run **succeeds** only if all of these hold: exit code 0, `_manifest.json` exists and
validates, at least one `.parquet` file exists, and, if the dataset has a data contract,
the Parquet meets it. Otherwise it **fails**, and the run
record's `error` says which check failed:

| What happened | `error` |
|---|---|
| Non-zero exit | `container exited with code N` plus the last log lines (local) or the ECS stop reason (AWS) |
| Ran past `timeout_seconds` | `timed out after Ns` |
| Killed for using more than `memory` (local) | `container exited with code 137`, `out of memory` |
| The runner no longer knows the container. This needs pipeyard to have been down for about an hour after the run ended, since ECS forgets stopped tasks after that long | Decided from the output alone: succeeded if a valid manifest and Parquet exist, otherwise `task no longer exists but wrote no _manifest.json` |
| Exit 0, no manifest | `container exited 0 but wrote no _manifest.json` |
| Exit 0, no Parquet | `container exited 0 but wrote no .parquet files` |
| Manifest invalid or for another run | the validation message |
| The dataset has a [data contract](data-contracts.md) and the output does not meet it | `data contract '...' version X is not met:` followed by each problem |
| Image could not be started | `could not start: ...` |

Logs: local runs include the log tail in `error`; in AWS, stdout/stderr go to the
CloudWatch log group named in the stack outputs.

## Report containers

A report is a web app. It can be Streamlit, Dash, Shiny, a notebook server, or thirty lines
of Flask: pipeyard does not look inside. It starts the container when someone opens the
report, waits until it answers, then forwards that person's requests to it.

### What the container receives

| Variable | Example | Notes |
|---|---|---|
| `PORT` | `8600` | Listen here, on `0.0.0.0`. Do not hard-code it: it differs between local and AWS. |
| `BASE_PATH` | `/apps/coffee-orders/coffee-dashboard` | The URL prefix the app is served under. No trailing slash. |
| `INPUT_URI` | `s3://bucket/orgs/demo/datasets/orders/` | The report's dataset. Contains `run=*/` folders. |
| `ORG_ID` | `demo` | |
| `AWS_*` | | As for pipelines, but **read-only**: the app can read its org's data, not change it. |

### What the container must do

1. **Serve HTTP on `PORT`.** WebSockets on the same port are forwarded too.
2. **Serve under `BASE_PATH`.** pipeyard forwards requests with the path unchanged, so a
   browser asking for `/apps/coffee-orders/coffee-dashboard/static/app.js` reaches your
   app as exactly that path. Most frameworks have one setting for this:

   | Framework | Setting |
   |---|---|
   | Streamlit | `--server.baseUrlPath "$BASE_PATH" --server.port "$PORT" --server.address 0.0.0.0` |
   | Dash | `Dash(url_base_pathname=os.environ["BASE_PATH"] + "/")` |
   | Flask | mount the app under `BASE_PATH`, e.g. with `DispatcherMiddleware` |
   | Shiny, static sites | use relative links and they work under any prefix |

3. **Answer a `GET` on `BASE_PATH/`** with any HTTP status. pipeyard uses this to tell
   that the app has finished starting.
4. **Read only finished runs.** List `INPUT_URI`, and use the Parquet files of `run=`
   folders that contain `_manifest.json`. A run still in progress has no manifest yet.

Things to know:

- **It scales to zero.** One instance runs per report, shared by everyone in the org who
  opens it. It is started when someone opens the report and stopped once it has had no
  requests and no open WebSocket for `idle_timeout_seconds`. Keep nothing in the
  container that you would miss: load data at start-up, or on each request.
- **Lifetime.** Independently, a container is stopped `lifetime_seconds` after it started
  even if it is in use, because its credentials expire. Opening the report again starts a
  fresh one.
- **Read-only filesystem.** As for pipelines, only `/tmp` is writable. Many frameworks
  write to the home folder; setting `ENV HOME=/tmp` in the image takes care of it.
- **Sign-in is pipeyard's job.** Only signed-in members of the org can reach the app, and
  pipeyard removes its own cookie and any `Authorization` header before forwarding. Your
  app's own cookies pass through untouched.
- **Same origin.** The app is served from pipeyard's own address. Streamlit needs
  `--server.enableCORS false --server.enableXsrfProtection false` behind a proxy like this.
- **If it exits**, the report page shows the exit code and, locally, its last log lines.

Only the Streamlit row of that table is exercised by pipeyard's own example and tests; the
others are the frameworks' documented settings.

## S3 layout

```
orgs/{org_id}/pipelines/{name}/pipeline.yaml
orgs/{org_id}/runs/{run_id}.json
orgs/{org_id}/datasets/{dataset}/run={run_id}/*.parquet + _manifest.json
orgs/{org_id}/reports/{pipeline}/{slug}.json
orgs/{org_id}/contracts/{dataset}.odcs.yaml
orgs/{org_id}/lineage/{run_id}/*.json
```

`run={run_id}` is a Hive-style partition, and runs append: a dataset is every finished
run's folder read together.

A run record (`runs/{run_id}.json`) looks like:

```json
{
  "run_id": "20261127t180305z-3e2ee9cc", "org_id": "demo", "pipeline": "fake-transactions",
  "dataset": "transactions", "status": "succeeded",
  "started_at": "2026-11-27T18:03:05Z", "finished_at": "2026-11-27T18:03:07Z",
  "timeout_seconds": 600, "output_uri": "s3://...", "row_count": 10000, "error": null,
  "image": "registry.example.com/fake-transactions:latest",
  "image_digest": "sha256:c2e5e325c776ea9e114...",
  "handle": "pipeyard-20261127t180305z-3e2ee9cc"
}
```

What your container prints is kept too. When a run is settled, pipeyard saves the last
500 lines of its output under `orgs/{org_id}/logs/{run_id}.log`, and the **Logs** link on
each run shows them (or the live output, while the run is going). A failed run's error
includes the last 15 lines. In AWS the output is read from CloudWatch Logs, so nobody
needs console access to see why a run failed.

`image` is the reference the pipeline named, which may be a moving tag such as `:latest`.
`image_digest` is the image that actually ran, so a run can be traced to exact code: the
registry's digest, or locally the image's id if it was never pushed. It is filled in when
the run is settled, and is empty for a run whose container never started.

`status` is `running`, `succeeded` or `failed`. `reports/{pipeline}/{slug}.json` is
pipeyard's note of a report's current app: `starting`, `running` or `stopped`, when it
expires, and where to reach it.

## Examples

- [Your first pipeline](your-first-pipeline.md) builds a complete one step by step.
- `examples/pipelines/fake-transactions/` is the pipeline behind `task demo`: about 50
  lines of Python that generate rows with DuckDB into `/tmp`, upload the Parquet file with
  boto3, then write the manifest. Its `report/` folder is a Streamlit dashboard.

The code that enforces this page is `src/pipeyard/contract.py` (the models and the S3
layout), `reconcile()` in `src/pipeyard/app.py` (the success check) and
`src/pipeyard/proxy.py` (what is forwarded to a report).
