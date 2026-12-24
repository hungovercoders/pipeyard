"""OpenLineage (https://openlineage.io) events for pipeline runs and report apps.

Every run produces a START event and then exactly one COMPLETE or FAIL, as the standard
requires. Each event is always written to the org's prefix in S3, so lineage is on record
whatever else happens; if ``OPENLINEAGE_URL`` is set it is also POSTed there, in order, by a
background thread. Sending is best effort: an unreachable lineage server never fails a run.

The events are built by hand against spec 2-0-2 rather than with the OpenLineage client
library, to avoid a dependency for what is a handful of JSON documents.
"""

import json
import logging
import queue
import threading
import uuid
from datetime import UTC, datetime

import httpx

from . import contract
from .config import Settings
from .storage import Storage

PRODUCER = "https://github.com/hungovercoders/pipeyard"
SPEC = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
FACETS = "https://openlineage.io/spec/facets"
log = logging.getLogger("pipeyard.lineage")


def run_uuid(org_id: str, run_id: str) -> str:
    """OpenLineage run ids must be UUIDs. This one is derived, so it is stable and unique."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{PRODUCER}/orgs/{org_id}/runs/{run_id}"))


def _facet(version_and_name: str, **fields) -> dict:
    name = version_and_name.split("/")[-1]
    schema_url = f"{FACETS}/{version_and_name}.json#/$defs/{name}"
    return {"_producer": PRODUCER, "_schemaURL": schema_url, **fields}


def schema_facet(columns: list[dict]) -> dict:
    """``columns`` is a list of {name, type}, optionally with a description."""
    fields = [{k: c[k] for k in ("name", "type", "description") if c.get(k)} for c in columns]
    return _facet("1-2-0/SchemaDatasetFacet", fields=fields)


def statistics_facet(row_count: int) -> dict:
    return _facet("1-0-2/OutputStatisticsOutputDatasetFacet", rowCount=row_count)


def assertions_facet(assertions: list[dict]) -> dict:
    """Every data contract test made on a run, passed or not."""
    return _facet("1-1-0/DataQualityAssertionsDatasetFacet", assertions=assertions)


IMAGE_FACET = (
    "https://raw.githubusercontent.com/hungovercoders/pipeyard/main/schemas/ImageRunFacet.json"
)


def image_facet(image: str | None, digest: str | None) -> dict:
    """Which container image a run used. A custom facet: the standard has none for this."""
    fields = {k: v for k, v in (("image", image), ("digest", digest)) if v}
    return {
        "_producer": PRODUCER,
        "_schemaURL": f"{IMAGE_FACET}#/$defs/ImageRunFacet",
        **fields,
    }


def nominal_time_facet(when: datetime) -> dict:
    """The time a scheduled run was for, which is not quite when it started."""
    stamp = when.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return _facet("1-0-1/NominalTimeRunFacet", nominalStartTime=stamp)


def error_facet(message: str) -> dict:
    # The run is a container in any language, so there is no language to report.
    return _facet("1-0-1/ErrorMessageRunFacet", message=message, programmingLanguage="unknown")


def job_type_facet(job_type: str, processing: str = "BATCH") -> dict:
    return _facet(
        "2-0-4/JobTypeJobFacet", processingType=processing, integration="PIPEYARD", jobType=job_type
    )


class Lineage:
    def __init__(self, settings: Settings, storage: Storage):
        self.settings = settings
        self.storage = storage
        self._queue: queue.Queue | None = None

    # --- building -----------------------------------------------------------------------

    def dataset(self, org_id: str, name: str, facets: dict | None = None, **extra) -> dict:
        """A pipeyard dataset in OpenLineage's naming for S3: bucket as namespace, key as name."""
        key = contract.dataset_prefix(org_id, name).rstrip("/")
        return {
            "namespace": f"s3://{self.storage.bucket}",
            "name": key,
            "facets": facets or {},
            **extra,
        }

    def event(
        self,
        event_type: str,
        *,
        org_id: str,
        run_id: str,
        job: str,
        job_type: dict,
        when: datetime | None = None,
        inputs: list[dict] | None = None,
        outputs: list[dict] | None = None,
        run_facets: dict | None = None,
    ) -> dict:
        when = when or datetime.now(UTC)
        return {
            "eventType": event_type,
            "eventTime": when.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            "producer": PRODUCER,
            "schemaURL": f"{SPEC}#/$defs/RunEvent",
            "run": {"runId": run_uuid(org_id, run_id), "facets": run_facets or {}},
            "job": {
                "namespace": f"{self.settings.openlineage_namespace}/{org_id}",
                "name": job,
                "facets": {"jobType": job_type},
            },
            "inputs": inputs or [],
            "outputs": outputs or [],
        }

    # --- emitting -----------------------------------------------------------------------

    def emit(self, org_id: str, run_id: str, event: dict) -> None:
        """Record the event in S3, then hand it to the sender if a server is configured."""
        try:
            self.storage.put_lineage_event(org_id, run_id, event)
        except Exception:  # noqa: BLE001 - lineage must never break the thing it describes
            log.exception("could not store lineage event for run %s", run_id)
        if self.settings.openlineage_url:
            if self._queue is None:
                self._queue = queue.Queue()
                threading.Thread(target=self._send_forever, daemon=True).start()
            self._queue.put(event)

    def _send_forever(self) -> None:
        url = (
            self.settings.openlineage_url.rstrip("/")
            + "/"
            + self.settings.openlineage_endpoint.lstrip("/")
        )
        headers = {"Content-Type": "application/json"}
        if self.settings.openlineage_api_key:
            headers["Authorization"] = f"Bearer {self.settings.openlineage_api_key}"
        with httpx.Client(timeout=5) as client:
            while True:
                event = self._queue.get()
                try:
                    client.post(url, content=json.dumps(event), headers=headers).raise_for_status()
                except httpx.HTTPError as e:
                    log.warning("lineage event not delivered to %s: %s", url, e)
                finally:
                    self._queue.task_done()

    def flush(self, timeout: float = 5) -> None:
        """Wait for queued events to be sent (used by tests)."""
        if self._queue is not None:
            done = threading.Event()
            threading.Thread(target=lambda: (self._queue.join(), done.set()), daemon=True).start()
            done.wait(timeout)


# --- the whole org on one page --------------------------------------------------------------

# Narrow enough that a chain of three pipelines (seven columns) fits a laptop screen.
NODE_W, NODE_H, GAP_X, GAP_Y, PAD = 142, 50, 32, 14, 6


def org_graph(specs: list, recorded: dict[str, dict]) -> dict:
    """Every pipeline, dataset and report in an org, and what flows between them.

    ``specs`` is what the pipelines declare. ``recorded`` is, for each pipeline that has run,
    the ``inputs`` and ``outputs`` its latest run's lineage events name. Where the two
    disagree the YAML has changed since that run, and the edge says which side it is on:
    ``changed_since_last_run`` (declared, but the latest run did not do it) or
    ``last_run_only`` (the latest run did it, but it is no longer declared).
    """
    nodes: dict[str, dict] = {}
    edges: dict[tuple[str, str], str] = {}

    def node(kind: str, key: str, label: str, href: str) -> str:
        nodes.setdefault(f"{kind}:{key}", {"kind": kind, "label": label, "href": href})
        return f"{kind}:{key}"

    def dataset(name: str) -> str:
        return node("dataset", name, name, f"/datasets/{name}")

    for spec in specs:
        pipeline = node("pipeline", spec.name, spec.name, f"/pipelines/{spec.name}")
        declared = {(dataset(i.dataset), pipeline) for i in spec.inputs}
        declared |= {(pipeline, dataset(name)) for name in spec.output_datasets}
        ran = recorded.get(spec.name)
        seen = set(declared)
        if ran is not None:
            seen = {(dataset(i), pipeline) for i in ran["inputs"]}
            seen |= {(pipeline, dataset(o)) for o in ran["outputs"]}
        for edge in sorted(declared | seen):
            edges[edge] = (
                "declared"
                if edge in declared and edge in seen
                else "changed_since_last_run"
                if edge in declared
                else "last_run_only"
            )
        for report in spec.reports:
            href = f"/pipelines/{spec.name}/reports/{report.slug}"
            target = node("report", f"{spec.name}/{report.slug}", report.name, href)
            edges[(dataset(report.dataset), target)] = "declared"
    return {
        "nodes": [{"id": key, **value} for key, value in nodes.items()],
        "edges": [{"from": a, "to": b, "status": status} for (a, b), status in edges.items()],
    }


def layout(graph: dict) -> dict:
    """Place a graph left to right: each node one column beyond the furthest thing feeding it."""
    ids = [n["id"] for n in graph["nodes"]]
    links = [(e["from"], e["to"]) for e in graph["edges"]]
    depth = dict.fromkeys(ids, 0)
    for _ in ids:  # longest path; bounded, so a loop between pipelines cannot run for ever
        moved = False
        for a, b in links:
            if depth[b] <= depth[a] and depth[a] + 1 < len(ids):
                depth[b], moved = depth[a] + 1, True
        if not moved:
            break
    labels = {n["id"]: n["label"] for n in graph["nodes"]}
    row: dict[str, float] = {}
    columns: list[list[str]] = [[] for _ in range(max(depth.values(), default=-1) + 1)]
    for key in ids:
        columns[depth[key]].append(key)
    for column in columns:  # keep each node near what feeds it, so fewer lines cross

        def feeders(key: str) -> float:
            rows = [row[a] for a, b in links if b == key and a in row]
            return sum(rows) / len(rows) if rows else 0.0

        column.sort(key=lambda key: (feeders(key), labels[key]))
        for i, key in enumerate(column):
            row[key] = i
    place = {
        key: (PAD + depth[key] * (NODE_W + GAP_X), PAD + int(row[key]) * (NODE_H + GAP_Y))
        for key in ids
    }
    for n in graph["nodes"]:
        n["x"], n["y"] = place[n["id"]]
    for e in graph["edges"]:
        (x1, y1), (x2, y2) = place[e["from"]], place[e["to"]]
        x1, y1, y2, bend = x1 + NODE_W, y1 + NODE_H // 2, y2 + NODE_H // 2, GAP_X // 2
        e["path"] = f"M{x1} {y1} C{x1 + bend} {y1} {x2 - bend} {y2} {x2 - 6} {y2}"
    tallest = max((len(c) for c in columns), default=0)
    return {
        **graph,
        "width": 2 * PAD + len(columns) * (NODE_W + GAP_X) - (GAP_X if columns else 0),
        "height": 2 * PAD + tallest * (NODE_H + GAP_Y) - (GAP_Y if tallest else 0),
        "node_width": NODE_W,
        "node_height": NODE_H,
    }
