"""The container contract: pipeline.yaml, manifest and record models, and the S3 layout.

This module is the only place S3 keys are built. Every helper takes ``org_id`` first, so
nothing can address an object outside ``orgs/{org_id}/``. See docs/container-contract.md.
"""

import re
import secrets
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

ORG_ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
RUN_ID_RE = re.compile(r"^[0-9]{8}t[0-9]{6}z-[0-9a-f]{8}$")
PIPELINE_NAME = r"^[a-z][a-z0-9-]{0,62}$"
DATASET_NAME = r"^[a-z][a-z0-9_]{0,62}$"
IMAGE = r"^\S+$"
# What each pattern means, in words. People are shown this, never the pattern itself.
PLAIN_PATTERNS: dict[str, str] = {
    PIPELINE_NAME: "must be lowercase letters, digits and dashes, starting with a letter "
    "(63 characters at most)",
    DATASET_NAME: "must be lowercase letters, digits and underscores, starting with a letter "
    "(63 characters at most)",
    IMAGE: "must not contain spaces",
}
MANIFEST_FILE = "_manifest.json"

# Fargate task sizes: cpu units -> allowed memory (MiB). Enforced locally too, so a
# pipeline that validates on a laptop also runs in AWS.
FARGATE_SIZES: dict[int, range] = {
    256: range(512, 2049, 512),
    512: range(1024, 4097, 1024),
    1024: range(2048, 8193, 1024),
    2048: range(4096, 16385, 1024),
    4096: range(8192, 30721, 1024),
}


class ContractError(ValueError):
    """A pipeline.yaml or manifest broke the contract. ``errors`` is a list of plain messages."""

    def __init__(self, errors: list[str]):
        self.errors = errors
        super().__init__("; ".join(errors))


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class DatasetRef(_Strict):
    dataset: str = Field(
        pattern=DATASET_NAME,
        description="A dataset name: lowercase letters, digits and underscores.",
    )


def _size_problem(cpu: int, memory: int) -> str | None:
    if cpu not in FARGATE_SIZES:
        sizes = ", ".join(str(c) for c in sorted(FARGATE_SIZES))
        return f"cpu must be one of {sizes} (Fargate CPU units)"
    if memory not in FARGATE_SIZES[cpu]:
        allowed = FARGATE_SIZES[cpu]
        return (
            f"memory {memory} is not valid for cpu {cpu}: use "
            f"{allowed.start}-{allowed.stop - 1} MiB in steps of {allowed.step}"
        )
    return None


def _check_size(cpu: int, memory: int) -> None:
    if problem := _size_problem(cpu, memory):
        raise ValueError(problem)


def _slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


DUPLICATE_REPORTS = "report names must be unique"


class Report(_Strict):
    """A report is a web app in a container. pipeyard starts it on demand and proxies to it."""

    name: str = Field(
        min_length=1,
        max_length=80,
        description="Shown in the UI. Its lower-case-with-dashes form is the URL slug.",
    )
    image: str = Field(
        pattern=IMAGE, max_length=255, description="The image of a web app that serves the report."
    )
    dataset: str = Field(pattern=DATASET_NAME, description="The dataset the report reads.")
    cpu: int = Field(default=256, description="Fargate CPU units: 256, 512, 1024, 2048 or 4096.")
    memory: int = Field(
        default=512, description="Memory in MiB. Must be a valid Fargate size for the cpu."
    )
    idle_timeout_seconds: int = Field(
        default=300,
        ge=60,
        le=3000,
        description="The app is stopped after this long with no request and no open WebSocket.",
    )
    # Capped like run timeouts: its credentials last an hour.
    lifetime_seconds: int = Field(
        default=3000,
        ge=60,
        le=3000,
        description="The longest one start may run, in use or not.",
    )

    @property
    def slug(self) -> str:
        return _slug(self.name)

    @field_validator("name")
    @classmethod
    def _name_has_slug(cls, v: str) -> str:
        if not re.search(r"[A-Za-z0-9]", v):
            raise ValueError("must contain at least one letter or digit")
        return v

    @model_validator(mode="after")
    def _check(self) -> "Report":
        _check_size(self.cpu, self.memory)
        return self


# --- schedules: five-field cron, in UTC ---------------------------------------------------

CRON_FIELDS = (("minute", 0, 59), ("hour", 0, 23), ("day of month", 1, 31), ("month", 1, 12))
CRON_EXAMPLE = "for example '0 6 * * *' for 06:00 UTC every day"
CRON_SEARCH_DAYS = 366 * 5  # far enough to find 29 February


def _cron_field(text: str, name: str, low: int, high: int) -> frozenset[int]:
    """The values one field allows: ``*``, ``5``, ``1-5``, ``*/15``, ``1-10/2``, or a list."""
    values: set[int] = set()
    for part in text.split(","):
        span, _, step = part.partition("/")
        first, dash, last = span.partition("-")
        if span == "*":
            first, last = str(low), str(high)
        elif not dash:
            last = str(high) if step else first
        if not (first.isdigit() and last.isdigit() and (step.isdigit() or "/" not in part)):
            raise ValueError(f"the {name} '{text}' is not understood; {CRON_EXAMPLE}")
        start, end, every = int(first), int(last), int(step or 1)
        if not (low <= start <= end <= high) or every < 1:
            raise ValueError(f"the {name} '{text}' must be within {low} to {high}")
        values.update(range(start, end + 1, every))
    return frozenset(values)


@lru_cache(maxsize=256)
def _cron(expression: str) -> tuple:
    fields = expression.split()
    if len(fields) != 5:
        raise ValueError(
            "must be five fields: minute, hour, day of month, month and day of week; "
            + CRON_EXAMPLE
        )
    minute, hour, day, month = (
        _cron_field(text, *spec) for text, spec in zip(fields, CRON_FIELDS, strict=False)
    )
    weekday = frozenset(d % 7 for d in _cron_field(fields[4], "day of week", 0, 7))  # 7 is Sunday
    return minute, hour, day, month, weekday, fields[2] == "*", fields[4] == "*"


def _cron_days(expression: str, start: datetime, step: int):
    """Each day the schedule runs on, from ``start`` forwards or backwards, with its times."""
    minute, hour, day, month, weekday, any_day, any_weekday = _cron(expression)
    times = [(h, m) for h in sorted(hour) for m in sorted(minute)]
    date = start.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    for _ in range(CRON_SEARCH_DAYS):
        on_day, on_weekday = date.day in day, date.isoweekday() % 7 in weekday
        # As cron has it: with both a day of month and a day of week given, either will do.
        chosen = on_day and on_weekday if any_day or any_weekday else on_day or on_weekday
        if date.month in month and chosen:
            yield [date.replace(hour=h, minute=m) for h, m in times]
        date += timedelta(days=step)


def cron_next(expression: str, after: datetime) -> datetime | None:
    """The first time the schedule comes round after ``after``."""
    for times in _cron_days(expression, after, 1):
        later = [t for t in times if t > after]
        if later:
            return later[0]
    return None


def cron_previous(expression: str, now: datetime) -> datetime | None:
    """The most recent time the schedule came round, ``now`` included."""
    for times in _cron_days(expression, now, -1):
        earlier = [t for t in times if t <= now]
        if earlier:
            return earlier[-1]
    return None


class Retention(_Strict):
    """What to keep of a pipeline's runs. The latest successful run is always kept."""

    runs: int | None = Field(
        default=None, ge=1, description="Keep this many of the newest successful runs."
    )
    days: int | None = Field(
        default=None, ge=1, description="Drop runs that finished more than this many days ago."
    )

    @model_validator(mode="after")
    def _check(self) -> "Retention":
        if self.runs is None and self.days is None:
            raise ValueError("give runs, days, or both")
        return self


class PipelineSpec(_Strict):
    name: str = Field(
        pattern=PIPELINE_NAME,
        description="The pipeline's name: lowercase letters, digits and dashes.",
    )
    image: str = Field(pattern=IMAGE, max_length=255, description="The container image to run.")
    cpu: int = Field(default=256, description="Fargate CPU units: 256, 512, 1024, 2048 or 4096.")
    memory: int = Field(
        default=512, description="Memory in MiB. Must be a valid Fargate size for the cpu."
    )
    # Run credentials last 3600s from the trigger; leave room for the task to start.
    timeout_seconds: int = Field(
        default=600, ge=1, le=3000, description="The run is stopped after this many seconds."
    )
    inputs: list[DatasetRef] = Field(
        default_factory=list, max_length=20, description="The datasets the run reads, if any."
    )
    outputs: list[DatasetRef] = Field(
        min_length=1,
        max_length=20,
        description="The datasets the run writes. At least one. A run succeeds only if it "
        "writes every one of them.",
    )
    reports: list[Report] = Field(
        default_factory=list, description="Web apps in containers that show the dataset."
    )
    retention: Retention | None = Field(
        default=None, description="Which runs to keep. Without it, every run is kept."
    )
    schedule: str | None = Field(
        default=None,
        max_length=100,
        description="When to run it without being asked: a five-field cron expression, in "
        "UTC. For example '0 6 * * *' runs at 06:00 UTC every day.",
    )

    @field_validator("schedule")
    @classmethod
    def _check_schedule(cls, value: str | None) -> str | None:
        if value is not None and cron_next(value, datetime.now(UTC)) is None:
            raise ValueError("never comes round: no date matches it")
        return value

    @model_validator(mode="after")
    def _check(self) -> "PipelineSpec":
        _check_size(self.cpu, self.memory)
        slugs = [r.slug for r in self.reports]
        if len(slugs) != len(set(slugs)):
            raise ValueError(DUPLICATE_REPORTS)
        for what, refs in (("inputs", self.inputs), ("outputs", self.outputs)):
            names = [r.dataset for r in refs]
            twice = sorted({n for n in names if names.count(n) > 1})
            if twice:
                raise ValueError(f"{what}: {', '.join(twice)} is listed more than once")
        return self

    @property
    def output_dataset(self) -> str:
        """The first output: the one ``OUTPUT_URI`` points at."""
        return self.outputs[0].dataset

    @property
    def output_datasets(self) -> list[str]:
        return [o.dataset for o in self.outputs]

    def report(self, slug: str) -> Report | None:
        return next((r for r in self.reports if r.slug == slug), None)


class Column(_Strict):
    name: str
    type: str


class Manifest(_Strict):
    dataset: str = Field(pattern=DATASET_NAME)
    run_id: str
    row_count: int = Field(ge=0)
    schema_: list[Column] = Field(alias="schema", min_length=1)
    created_at: datetime


def uri_variable(kind: str, dataset: str) -> str:
    """The environment variable that carries one dataset's location: OUTPUT_URI_ORDERS."""
    return f"{kind}_URI_{dataset.upper()}"


class RunOutput(BaseModel):
    """One of the datasets a run writes, and what became of it."""

    dataset: str
    row_count: int | None = None
    contract_version: str | None = None  # the data contract version it was checked against


class RunRecord(BaseModel):
    run_id: str
    org_id: str
    pipeline: str
    dataset: str
    status: Literal["running", "succeeded", "failed"]
    started_at: datetime
    timeout_seconds: int
    output_uri: str
    handle: str | None = None  # runner's reference: container id or task ARN
    finished_at: datetime | None = None
    row_count: int | None = None
    error: str | None = None
    image: str | None = None  # the image reference the pipeline named, e.g. repo/app:latest
    image_digest: str | None = None  # the image that actually ran, as sha256:...
    contract_version: str | None = None  # the data contract version it was checked against
    warnings: str | None = None  # contract rules of severity warning/info that were not met
    scheduled_for: datetime | None = None  # the scheduled time this run is for; None if asked for
    # Every dataset the run writes. ``dataset`` is the first of them, ``row_count`` their
    # total. Records from before runs could write several have none: see ``written``.
    outputs: list[RunOutput] = []

    @property
    def written(self) -> list[RunOutput]:
        if self.outputs:
            return self.outputs
        return [RunOutput(dataset=self.dataset, row_count=self.row_count,
                          contract_version=self.contract_version)]  # fmt: skip


class ReportApp(BaseModel):
    """One report's running (or last) app instance. Stored at reports/{pipeline}/{slug}.json."""

    org_id: str
    pipeline: str
    slug: str
    status: Literal["starting", "running", "stopped"]
    instance_id: str
    started_at: datetime
    expires_at: datetime
    port: int
    idle_timeout_seconds: int = 300
    image: str | None = None
    image_digest: str | None = None  # the image that is actually running, once known
    handle: str | None = None  # runner's reference: container name or task ARN
    address: str | None = None  # host:port the control plane proxies to, once known
    error: str | None = None


SCHEMA_URL = (
    "https://raw.githubusercontent.com/hungovercoders/pipeyard/main/schemas/pipeline.schema.json"
)


def pipeline_json_schema() -> dict:
    """JSON Schema for pipeline.yaml, so editors can check and complete it.

    It covers what a schema can say. The checks across settings (cpu with memory, unique
    report names) are made when the pipeline is registered.
    """
    schema = PipelineSpec.model_json_schema()
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": SCHEMA_URL,
        "title": "pipeyard pipeline.yaml",
        "description": "A pipeyard pipeline: a container that writes one dataset.",
        **{k: v for k, v in schema.items() if k != "title"},
    }


def _plural(n: int, word: str) -> str:
    return f"{n} {word}" if n == 1 else f"{n} {word}s"


def _plain(err: dict) -> str:
    """One pydantic error in plain words. No pattern or library wording reaches a person."""
    kind, ctx = err["type"], err.get("ctx") or {}
    if kind == "value_error":
        return err["msg"].removeprefix("Value error, ")
    if kind == "missing":
        return "is required"
    if kind == "extra_forbidden":
        return "is not a setting pipeyard knows; check the spelling"
    if kind == "string_pattern_mismatch":
        return PLAIN_PATTERNS.get(ctx.get("pattern", ""), "is not in the expected format")
    if kind == "literal_error":
        return f"must be {ctx['expected']}"
    if kind in ("greater_than_equal", "less_than_equal"):
        bound = ctx["ge"] if kind == "greater_than_equal" else ctx["le"]
        return f"must be {bound} or {'more' if kind == 'greater_than_equal' else 'less'}"
    if kind in ("too_short", "too_long"):
        limit = ctx["min_length"] if kind == "too_short" else ctx["max_length"]
        had = _plural(ctx["actual_length"], "entry").replace("entrys", "entries")
        most = "at least" if kind == "too_short" else "at most"
        return f"needs {most} {limit}, but has {had}"
    if kind in ("string_too_short", "string_too_long"):
        limit = ctx["min_length"] if kind == "string_too_short" else ctx["max_length"]
        return f"must be {'at least' if kind == 'string_too_short' else 'at most'} " + _plural(
            limit, "character"
        )
    if kind.startswith("int_"):
        return "must be a whole number"
    if kind.startswith("string_"):
        return "must be text"
    if kind.startswith("list_"):
        return "must be a list"
    if kind.startswith(("dict_", "model_")):
        return "must be a mapping of settings, like `name: value`"
    if kind.startswith(("datetime_", "date_")):
        return "must be a date and time, like 2026-01-31T09:00:00Z"
    if kind.startswith("bool_"):
        return "must be true or false"
    return err["msg"]


def _messages(e: ValidationError) -> list[str]:
    out = []
    for err in e.errors():
        loc = ".".join(str(p) for p in err["loc"])
        out.append(f"{loc}: {_plain(err)}" if loc else _plain(err))
    return out


def _combination_problems(data: dict) -> list[str]:
    """Checks across settings, made on the raw YAML.

    The models make these checks too, but only once every single setting is valid, which
    would have people fix their file in two rounds. This lets one answer list everything.
    """

    def whole(value: object, default: int) -> int | None:
        value = default if value is None else value
        return value if isinstance(value, int) and not isinstance(value, bool) else None

    def size(d: dict, where: str) -> list[str]:
        cpu, memory = whole(d.get("cpu"), 256), whole(d.get("memory"), 512)
        problem = None if cpu is None or memory is None else _size_problem(cpu, memory)
        return [where + problem] if problem else []

    out = size(data, "")
    reports = data.get("reports")
    reports = reports if isinstance(reports, list) else []
    for i, report in enumerate(reports):
        if isinstance(report, dict):
            out += size(report, f"reports.{i}: ")
    slugs = [
        _slug(r["name"]) for r in reports if isinstance(r, dict) and isinstance(r.get("name"), str)
    ]
    if len(slugs) != len(set(slugs)):
        out.append(DUPLICATE_REPORTS)
    return out


def parse_pipeline(text: str) -> PipelineSpec:
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as e:
        raise ContractError([f"not valid YAML: {e}"]) from e
    if not isinstance(data, dict):
        raise ContractError(["pipeline.yaml must be a mapping with name, image and outputs"])
    try:
        return PipelineSpec.model_validate(data)
    except ValidationError as e:
        messages = _messages(e)
        messages += [p for p in _combination_problems(data) if p not in messages]
        raise ContractError(messages) from e


def parse_manifest(text: str, *, dataset: str, run_id: str) -> Manifest:
    try:
        manifest = Manifest.model_validate_json(text)
    except ValidationError as e:
        raise ContractError([f"{MANIFEST_FILE} {m}" for m in _messages(e)]) from e
    if manifest.dataset != dataset or manifest.run_id != run_id:
        raise ContractError(
            [
                f"{MANIFEST_FILE} is for {manifest.dataset}/{manifest.run_id}, "
                f"expected {dataset}/{run_id}"
            ]
        )
    return manifest


def new_run_id() -> str:
    """Sortable by start time; lowercase so it is safe in keys, tags and container names."""
    return f"{datetime.now(UTC):%Y%m%dt%H%M%Sz}-{secrets.token_hex(4)}"


def _org(org_id: str) -> str:
    if not ORG_ID_RE.fullmatch(org_id):
        raise ValueError(f"invalid org_id: {org_id!r}")
    return org_id


def org_prefix(org_id: str) -> str:
    return f"orgs/{_org(org_id)}/"


def pipelines_prefix(org_id: str) -> str:
    return f"{org_prefix(org_id)}pipelines/"


def pipeline_key(org_id: str, name: str) -> str:
    return f"{pipelines_prefix(org_id)}{name}/pipeline.yaml"


def runs_prefix(org_id: str) -> str:
    return f"{org_prefix(org_id)}runs/"


def run_key(org_id: str, run_id: str) -> str:
    return f"{runs_prefix(org_id)}{run_id}.json"


def run_log_key(org_id: str, run_id: str) -> str:
    return f"{org_prefix(org_id)}logs/{run_id}.log"


def datasets_prefix(org_id: str) -> str:
    return f"{org_prefix(org_id)}datasets/"


def dataset_prefix(org_id: str, dataset: str) -> str:
    return f"{datasets_prefix(org_id)}{dataset}/"


def output_prefix(org_id: str, dataset: str, run_id: str) -> str:
    return f"{dataset_prefix(org_id, dataset)}run={run_id}/"


def pipeline_prefix(org_id: str, name: str) -> str:
    return f"{pipelines_prefix(org_id)}{name}/"


def report_apps_prefix(org_id: str, pipeline: str) -> str:
    return f"{org_prefix(org_id)}reports/{pipeline}/"


def report_app_key(org_id: str, pipeline: str, slug: str) -> str:
    return f"{report_apps_prefix(org_id, pipeline)}{slug}.json"


def report_used_key(org_id: str, pipeline: str, slug: str) -> str:
    return f"{report_apps_prefix(org_id, pipeline)}{slug}.used"


def data_contracts_prefix(org_id: str) -> str:
    return f"{org_prefix(org_id)}contracts/"


def data_contract_key(org_id: str, dataset: str) -> str:
    return f"{data_contracts_prefix(org_id)}{dataset}.odcs.yaml"


CONTRACT_SAVE_ID = r"^\d{8}t\d{12}z$"  # when a contract was saved, to the microsecond


def contract_history_prefix(org_id: str, dataset: str) -> str:
    return f"{data_contracts_prefix(org_id)}{dataset}/history/"


def contract_history_key(org_id: str, dataset: str, save_id: str) -> str:
    return f"{contract_history_prefix(org_id, dataset)}{save_id}.odcs.yaml"


def lineage_prefix(org_id: str, run_id: str) -> str:
    return f"{org_prefix(org_id)}lineage/{run_id}/"
