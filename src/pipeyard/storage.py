"""S3 access for the control plane. Keys come from contract.py, so every call is org-scoped."""

import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime

import boto3
from botocore.exceptions import ClientError

from . import contract
from .config import Settings


@dataclass(frozen=True)
class Credentials:
    access_key: str
    secret_key: str
    session_token: str | None = None


_cache: dict[str, tuple[float, Credentials]] = {}


READ_ONLY_POLICY = json.dumps(
    {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject", "s3:ListBucket"], "Resource": "*"}
        ],
    }
)


def org_credentials(
    settings: Settings, org_id: str, *, fresh: bool = False, read_only: bool = False
) -> Credentials:
    """Credentials that can only touch ``orgs/{org_id}/``.

    AWS: assume the run role with an ``org_id`` session tag; its policy is ABAC on
    ``${aws:PrincipalTag/org_id}``. The same credentials go to run containers and to DuckDB,
    so IAM enforces the org boundary even if application code gets it wrong.
    Local: the emulator accepts any credentials (no IAM to scope with).

    ``fresh=True`` skips the cache so a container gets the full hour. ``read_only=True``
    (report apps) adds a session policy, so the credentials can read the org's prefix but
    not write to it; it implies ``fresh``.
    """
    if not settings.is_aws:
        return Credentials(settings.s3_access_key, settings.s3_secret_key)
    cached = _cache.get(org_id)
    if cached and not fresh and not read_only and cached[0] > time.time():
        return cached[1]
    request = {
        "RoleArn": settings.run_role_arn,
        "RoleSessionName": f"org-{org_id}",
        "Tags": [{"Key": "org_id", "Value": org_id}],
        "DurationSeconds": 3600,  # the maximum when one role assumes another
    }
    if read_only:
        request["Policy"] = READ_ONLY_POLICY
    raw = boto3.client("sts", region_name=settings.region).assume_role(**request)["Credentials"]
    creds = Credentials(raw["AccessKeyId"], raw["SecretAccessKey"], raw["SessionToken"])
    if not read_only:
        _cache[org_id] = (time.time() + 3000, creds)
    return creds


log = logging.getLogger("pipeyard.storage")


def listed(run: contract.RunRecord) -> dict:
    shown = run.model_dump(include=set(RUN_FIELDS))
    shown["outputs"] = [o.model_dump() for o in run.written]  # older records have none saved
    return shown


# What a run looks like in a list: its record without the parts only the runner needs.
RUN_FIELDS = (
    "run_id", "pipeline", "dataset", "status", "started_at", "finished_at", "row_count",
    "error", "warnings", "image", "image_digest", "contract_version", "scheduled_for", "outputs",
)  # fmt: skip


@dataclass
class _RunIndex:
    """One org's run records, held in memory so a page does not read every one from S3."""

    lock: threading.Lock = field(default_factory=threading.Lock)
    runs: dict[str, dict] = field(default_factory=dict)  # run id -> what a list shows
    etags: dict[str, str | None] = field(default_factory=dict)  # as S3 last listed them
    listed_all_at: float | None = None  # when every key was last listed (monotonic)
    ordered: list[dict] | None = None  # newest first; dropped whenever runs changes


class Storage:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.bucket = settings.bucket
        self._runs: dict[str, _RunIndex] = {}
        self._org_clients: dict[str, tuple[Credentials, object]] = {}
        # Local: one client for the emulator. AWS: no client of our own, only per-org ones (_s3).
        self.s3 = None
        if not settings.is_aws:
            self.s3 = boto3.client(
                "s3",
                endpoint_url=settings.s3_endpoint_url,
                aws_access_key_id=settings.s3_access_key,
                aws_secret_access_key=settings.s3_secret_key,
                region_name=settings.region,
                verify=settings.s3_ca_bundle or None,
            )

    def _s3(self, org_id: str):
        """The S3 client for one org. In AWS it carries that org's tagged credentials."""
        if self.s3 is not None:
            return self.s3
        creds = org_credentials(self.settings, org_id)
        cached = self._org_clients.get(org_id)
        if cached is None or cached[0] is not creds:
            client = boto3.client(
                "s3",
                region_name=self.settings.region,
                aws_access_key_id=creds.access_key,
                aws_secret_access_key=creds.secret_key,
                aws_session_token=creds.session_token,
            )
            cached = self._org_clients[org_id] = (creds, client)
        return cached[1]

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    def ensure_bucket(self) -> None:
        """Local convenience; in AWS the bucket is created by the stack."""
        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except ClientError:
            self.s3.create_bucket(Bucket=self.bucket)

    def _put(self, org_id: str, key: str, body: str, content_type: str) -> None:
        self._s3(org_id).put_object(
            Bucket=self.bucket, Key=key, Body=body.encode(), ContentType=content_type
        )

    def _get(self, org_id: str, key: str) -> str | None:
        try:
            return self._s3(org_id).get_object(Bucket=self.bucket, Key=key)["Body"].read().decode()
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code in ("NoSuchKey", "404"):
                return None
            # The run role may only list under its org prefix, and without list permission
            # on the exact request S3 answers 403 for a missing key. Ask with a list call,
            # which the role is allowed to make, whether the key is really there.
            if code == "AccessDenied" and not self._exists(org_id, key):
                return None
            raise

    def _exists(self, org_id: str, key: str) -> bool:
        found = self._s3(org_id).list_objects_v2(Bucket=self.bucket, Prefix=key, MaxKeys=1)
        return any(o["Key"] == key for o in found.get("Contents", []))

    # pipelines

    def put_pipeline(self, org_id: str, name: str, yaml_text: str) -> None:
        self._put(org_id, contract.pipeline_key(org_id, name), yaml_text, "application/yaml")

    def get_pipeline_text(self, org_id: str, name: str) -> str | None:
        return self._get(org_id, contract.pipeline_key(org_id, name))

    def get_pipeline(self, org_id: str, name: str) -> contract.PipelineSpec | None:
        text = self.get_pipeline_text(org_id, name)
        return contract.parse_pipeline(text) if text is not None else None

    def list_orgs(self) -> list[str]:
        """Every org with anything stored. Only the names: nothing inside an org is read.

        The one listing made as pipeyard itself, not as an org, since it spans them.
        """
        s3 = self.s3 or boto3.client("s3", region_name=self.settings.region)
        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix="orgs/", Delimiter="/"
        )
        names = [
            p["Prefix"][len("orgs/") : -1] for page in pages for p in page.get("CommonPrefixes", [])
        ]
        return sorted(n for n in names if contract.ORG_ID_RE.fullmatch(n))

    def pipeline_times(self, org_id: str) -> dict[str, datetime]:
        """When each of the org's pipelines was last saved, by name."""
        prefix, suffix = contract.pipelines_prefix(org_id), "/pipeline.yaml"
        pages = (
            self._s3(org_id)
            .get_paginator("list_objects_v2")
            .paginate(Bucket=self.bucket, Prefix=prefix)
        )
        return {
            o["Key"][len(prefix) : -len(suffix)]: o["LastModified"]
            for page in pages
            for o in page.get("Contents", [])
            if o["Key"].endswith(suffix)
        }

    def list_pipelines(self, org_id: str) -> list[contract.PipelineSpec]:
        prefix = contract.pipelines_prefix(org_id)
        names = []
        for page in (
            self._s3(org_id)
            .get_paginator("list_objects_v2")
            .paginate(Bucket=self.bucket, Prefix=prefix, Delimiter="/")
        ):
            names += [p["Prefix"][len(prefix) : -1] for p in page.get("CommonPrefixes", [])]
        specs = (self.get_pipeline(org_id, n) for n in sorted(names))
        return [s for s in specs if s is not None]

    # runs

    def put_run(self, run: contract.RunRecord) -> None:
        self._put(
            run.org_id,
            contract.run_key(run.org_id, run.run_id),
            run.model_dump_json(),
            "application/json",
        )
        index = self._runs.get(run.org_id)
        if index is not None:  # our own change shows at once, without asking S3
            with index.lock:
                index.runs[run.run_id] = listed(run)
                index.etags[run.run_id] = None  # unknown: read again when next listed
                index.ordered = None

    def list_runs(self, org_id: str, pipeline: str | None = None) -> list[dict]:
        """The org's runs, newest first, optionally one pipeline's.

        The records are kept in memory. A call lists only the keys from the newest known
        run onwards (run ids sort by start time), and reads the records that are new or
        changed. So the cost does not grow with the number of runs, except the first time
        and once every ``run_relist_seconds``, when every key is listed to notice records
        another process changed or deleted. What this process writes or deletes itself
        shows immediately.
        """
        index = self._runs.setdefault(org_id, _RunIndex())
        with index.lock:
            self._refresh(org_id, index)
            if index.ordered is None:
                # By start time; the id only breaks ties (it orders to the second, no finer).
                index.ordered = sorted(
                    index.runs.values(), key=lambda r: (r["started_at"], r["run_id"]), reverse=True
                )
            runs = index.ordered
        if pipeline is None:
            return list(runs)
        return [r for r in runs if r["pipeline"] == pipeline]

    def _refresh(self, org_id: str, index: _RunIndex) -> None:
        prefix = contract.runs_prefix(org_id)
        now = time.monotonic()
        everything = (
            index.listed_all_at is None
            or now - index.listed_all_at >= self.settings.run_relist_seconds
            or not index.runs
        )
        request = {"Bucket": self.bucket, "Prefix": prefix}
        if not everything:
            # From the newest run's second onwards. Later runs sort after it; the few from
            # that same second are listed again, which costs nothing.
            request["StartAfter"] = prefix + max(index.runs)[:17]
        s3 = self._s3(org_id)
        found: dict[str, str] = {}
        for page in s3.get_paginator("list_objects_v2").paginate(**request):
            for obj in page.get("Contents", []):
                name = obj["Key"][len(prefix) :]
                if name.endswith(".json") and "/" not in name:
                    found[name[: -len(".json")]] = obj["ETag"]
        changed = [run_id for run_id, etag in found.items() if index.etags.get(run_id) != etag]

        def read(run_id: str) -> dict | None:
            try:
                text = self._get(org_id, contract.run_key(org_id, run_id))
                return (
                    None if text is None else listed(contract.RunRecord.model_validate_json(text))
                )
            except ValueError:  # not a run record: leave it out rather than break every page
                log.warning("org %s: the record of run %s cannot be read", org_id, run_id)
                return None

        if len(changed) > 8:
            with ThreadPoolExecutor(max_workers=16) as pool:
                records = list(pool.map(read, changed))
        else:
            records = [read(run_id) for run_id in changed]
        for run_id, record in zip(changed, records, strict=True):
            index.etags[run_id] = found[run_id]
            if record is None:
                index.runs.pop(run_id, None)
            else:
                index.runs[run_id] = record
        gone = [run_id for run_id in index.runs if run_id not in found] if everything else []
        for run_id in gone:
            del index.runs[run_id]
            index.etags.pop(run_id, None)
        if everything:
            index.listed_all_at = now
        if changed or gone:
            index.ordered = None

    def get_run(self, org_id: str, run_id: str) -> contract.RunRecord | None:
        text = self._get(org_id, contract.run_key(org_id, run_id))
        return contract.RunRecord.model_validate_json(text) if text is not None else None

    # datasets

    def get_manifest_text(self, org_id: str, dataset: str, run_id: str) -> str | None:
        return self._get(
            org_id, contract.output_prefix(org_id, dataset, run_id) + contract.MANIFEST_FILE
        )

    def has_parquet(self, org_id: str, dataset: str, run_id: str) -> bool:
        prefix = contract.output_prefix(org_id, dataset, run_id)
        for page in (
            self._s3(org_id)
            .get_paginator("list_objects_v2")
            .paginate(Bucket=self.bucket, Prefix=prefix)
        ):
            if any(o["Key"].endswith(".parquet") for o in page.get("Contents", [])):
                return True
        return False

    def _delete_prefix(self, org_id: str, prefix: str) -> None:
        # Every prefix comes from contract.py, so it starts with this org's own prefix and
        # ends with "/": nothing outside the org, and no sibling with a longer name.
        assert prefix.startswith(contract.org_prefix(org_id)) and prefix.endswith("/")
        s3 = self._s3(org_id)
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                s3.delete_object(Bucket=self.bucket, Key=obj["Key"])

    def delete_output(self, org_id: str, dataset: str, run_id: str) -> None:
        """Remove what a failed run left behind, so readers of the dataset never see it."""
        self._delete_prefix(org_id, contract.output_prefix(org_id, dataset, run_id))

    def delete_run(self, org_id: str, datasets: list[str], run_id: str) -> None:
        """Remove a run entirely: its data, its lineage events, and last its record.

        The record goes last. Until then the run is still listed, so a delete that stops
        half way can be repeated; and once it has gone nothing counts its data.
        """
        for dataset in datasets:
            self.delete_output(org_id, dataset, run_id)
        self._delete_prefix(org_id, contract.lineage_prefix(org_id, run_id))
        s3 = self._s3(org_id)
        s3.delete_object(Bucket=self.bucket, Key=contract.run_log_key(org_id, run_id))
        s3.delete_object(Bucket=self.bucket, Key=contract.run_key(org_id, run_id))
        index = self._runs.get(org_id)
        if index is not None:
            with index.lock:
                index.runs.pop(run_id, None)
                index.etags.pop(run_id, None)
                index.ordered = None

    # What a run's container printed, kept when the run is settled (the container is then
    # removed, and CloudWatch is not somewhere an org's people can look).

    def put_run_log(self, org_id: str, run_id: str, text: str) -> None:
        self._put(org_id, contract.run_log_key(org_id, run_id), text, "text/plain; charset=utf-8")

    def get_run_log(self, org_id: str, run_id: str) -> str | None:
        return self._get(org_id, contract.run_log_key(org_id, run_id))

    def delete_dataset_files(self, org_id: str, dataset: str) -> None:
        """Anything left under the dataset that no run record accounts for."""
        self._delete_prefix(org_id, contract.dataset_prefix(org_id, dataset))

    def delete_pipeline(self, org_id: str, name: str) -> None:
        """The definition and its report app records. Runs and data are separate."""
        self._delete_prefix(org_id, contract.report_apps_prefix(org_id, name))
        self._delete_prefix(org_id, contract.pipeline_prefix(org_id, name))

    # report apps

    def put_report_app(self, app: contract.ReportApp) -> None:
        key = contract.report_app_key(app.org_id, app.pipeline, app.slug)
        self._put(app.org_id, key, app.model_dump_json(), "application/json")

    def get_report_app(self, org_id: str, pipeline: str, slug: str) -> contract.ReportApp | None:
        text = self._get(org_id, contract.report_app_key(org_id, pipeline, slug))
        return contract.ReportApp.model_validate_json(text) if text is not None else None

    def list_report_apps(self, org_id: str) -> list[contract.ReportApp]:
        prefix, s3 = f"{contract.org_prefix(org_id)}reports/", self._s3(org_id)
        keys = [
            obj["Key"]
            for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix
            )
            for obj in page.get("Contents", [])
            if obj["Key"].endswith(".json")
        ]
        texts = (self._get(org_id, key) for key in keys)
        return [contract.ReportApp.model_validate_json(t) for t in texts if t is not None]

    # When a report was last used, as epoch seconds. Its own object, so noting use never
    # races with a change to the app's record.

    def put_report_used(self, org_id: str, pipeline: str, slug: str, when: float) -> None:
        self._put(org_id, contract.report_used_key(org_id, pipeline, slug), str(when), "text/plain")

    def get_report_used(self, org_id: str, pipeline: str, slug: str) -> float | None:
        text = self._get(org_id, contract.report_used_key(org_id, pipeline, slug))
        try:
            return float(text) if text is not None else None
        except ValueError:
            return None

    # data contracts (ODCS documents, stored exactly as registered)

    def put_data_contract(self, org_id: str, dataset: str, text: str) -> None:
        """Save the contract, and keep a copy: every document that was ever in force."""
        if text != self.get_data_contract(org_id, dataset):  # saving it unchanged adds nothing
            save_id = datetime.now(UTC).strftime("%Y%m%dt%H%M%S%fz")
            key = contract.contract_history_key(org_id, dataset, save_id)
            self._put(org_id, key, text, "application/yaml")
        self._put(org_id, contract.data_contract_key(org_id, dataset), text, "application/yaml")

    def list_contract_history(self, org_id: str, dataset: str) -> list[str]:
        """The id of every saved copy of the dataset's contract, newest first."""
        prefix, suffix = contract.contract_history_prefix(org_id, dataset), ".odcs.yaml"
        pages = (
            self._s3(org_id)
            .get_paginator("list_objects_v2")
            .paginate(Bucket=self.bucket, Prefix=prefix)
        )
        ids = [o["Key"][len(prefix) : -len(suffix)] for p in pages for o in p.get("Contents", [])]
        return sorted(ids, reverse=True)

    def get_contract_history(self, org_id: str, dataset: str, save_id: str) -> str | None:
        return self._get(org_id, contract.contract_history_key(org_id, dataset, save_id))

    def delete_contract_history(self, org_id: str, dataset: str) -> None:
        self._delete_prefix(org_id, contract.contract_history_prefix(org_id, dataset))

    def get_data_contract(self, org_id: str, dataset: str) -> str | None:
        return self._get(org_id, contract.data_contract_key(org_id, dataset))

    def delete_data_contract(self, org_id: str, dataset: str) -> None:
        key = contract.data_contract_key(org_id, dataset)
        self._s3(org_id).delete_object(Bucket=self.bucket, Key=key)

    def list_data_contracts(self, org_id: str) -> list[str]:
        """Names of the datasets that have a contract."""
        prefix, suffix = contract.data_contracts_prefix(org_id), ".odcs.yaml"
        s3 = self._s3(org_id)
        return sorted(
            obj["Key"][len(prefix) : -len(suffix)]
            for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix
            )
            for obj in page.get("Contents", [])
            if obj["Key"].endswith(suffix) and "/" not in obj["Key"][len(prefix) :]  # not history
        )

    # lineage (OpenLineage events, one object per event)

    def put_lineage_event(self, org_id: str, run_id: str, event: dict) -> None:
        # One object per transition, so settling a run twice at once stores its end once.
        order = "1" if event["eventType"] == "START" else "2"
        name = f"{order}-{event['eventType'].lower()}.json"
        key = contract.lineage_prefix(org_id, run_id) + name
        self._put(org_id, key, json.dumps(event), "application/json")

    def list_lineage_events(self, org_id: str, run_id: str) -> list[dict]:
        prefix = contract.lineage_prefix(org_id, run_id)
        s3 = self._s3(org_id)
        keys = sorted(
            obj["Key"]
            for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix
            )
            for obj in page.get("Contents", [])
        )
        return [json.loads(self._get(org_id, key)) for key in keys]
