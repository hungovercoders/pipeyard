"""Runs one container: a pipeline run, or a report app. Two implementations, one interface.

The control plane never waits on a container: ``start`` returns a handle that is stored in
the run (or report app) record, and ``poll`` is called when someone next reads it.
"""

import hashlib
import json
import os
import subprocess
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

import boto3

from .config import Settings

TIMEOUT_EXIT_CODE = 124
TIMEOUT_LABEL = "pipeyard.timeout_seconds"
ERROR_LINES = 15  # of a failed container's output, shown with the run's error
FINGERPRINT_TAG = "pipeyard_definition"  # on a task definition: what it was registered from


@dataclass(frozen=True)
class Job:
    """What to run. A pipeline run exits by itself; a report app serves on ``port``."""

    name: str  # labels the container / names the task definition family
    image: str
    cpu: int
    memory: int
    timeout_seconds: int  # hard limit: a run's timeout, or a report app's lifetime
    port: int | None = None


@dataclass
class RunState:
    running: bool
    exit_code: int | None = None
    detail: str = ""  # why it failed, if it did: log tail or stop reason
    gone: bool = False  # the runner no longer knows this container; nothing can be said
    image_digest: str = ""  # exactly which image it is running or ran, once known


class Runner(Protocol):
    def start(self, job: Job, org_id: str, run_id: str, env: dict[str, str]) -> str:
        """Start the container with ``env`` and return a handle for ``poll``."""

    def poll(self, handle: str) -> RunState:
        """Report whether the container is still running and, if not, how it ended.

        Must be safe to call repeatedly and concurrently: it never discards the outcome.
        """

    def cleanup(self, handle: str) -> None:
        """Called once the outcome has been saved to the run record."""

    def address(self, handle: str, port: int) -> str | None:
        """``host:port`` where the control plane can reach a report app, once it has one."""

    def stop(self, handle: str) -> None:
        """Stop a container now. Harmless if it has already gone."""

    def logs(self, handle: str, lines: int) -> str:
        """The last ``lines`` lines the container printed; empty if there are none to be had."""

    def known(self) -> list[tuple[str, str]]:
        """``(org_id, run_id)`` of every container the runner still knows, running or stopped.

        This is how runs are found to settle with nobody watching, and after a restart.
        """


class DockerRunner:
    """Local mode: ``docker run`` in the AWS Emulator's network namespace."""

    CA_PATH = "/etc/pipeyard/emulator-ca.pem"

    def __init__(self, settings: Settings):
        self.network = settings.docker_network
        self.ca_bundle = settings.s3_ca_bundle

    def start(self, job: Job, org_id: str, run_id: str, env: dict[str, str]) -> str:
        name = f"pipeyard-{run_id}"
        cmd = [
            "docker",
            "run",
            "--detach",
            "--name",
            name,
            "--network",
            self.network,
            "--read-only",
            "--tmpfs",
            "/tmp",  # same shape as the Fargate task
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--cpus",
            str(job.cpu / 1024),
            "--memory",
            f"{job.memory}m",
            "--label",
            f"pipeyard.org_id={org_id}",
            "--label",
            f"pipeyard.run_id={run_id}",
            "--label",
            f"{TIMEOUT_LABEL}={job.timeout_seconds}",
        ]
        if self.ca_bundle:
            # Let the container's AWS SDK trust the emulator's certificate. The emulator
            # writes it owner-only and rewrites it at each start, so mount a fresh
            # world-readable copy (it is a public certificate).
            source = Path(self.ca_bundle).resolve()
            copy = source.parent / "ca-for-runs.pem"
            copy.write_bytes(source.read_bytes())
            copy.chmod(0o644)
            cmd += ["--volume", f"{copy}:{self.CA_PATH}:ro"]
            env = {**env, "AWS_CA_BUNDLE": self.CA_PATH}
        for key in env:
            cmd += ["--env", key]  # values come from the subprocess env, not the command line
        cmd.append(job.image)
        proc = subprocess.run(cmd, env={**_base_env(), **env}, capture_output=True, text=True)
        if proc.returncode != 0:
            raise RuntimeError(f"docker run failed: {proc.stderr.strip()}")
        # Hard timeout, even if nobody is watching the run. `docker kill` on a finished
        # container is a harmless error. If this process restarts the timer is lost, so
        # poll() enforces the same deadline from the container's own start time.
        timer = threading.Timer(
            job.timeout_seconds,
            subprocess.run,
            [["docker", "kill", name]],
            {"capture_output": True},
        )
        timer.daemon = True
        timer.start()
        return name

    def poll(self, handle: str) -> RunState:
        proc = subprocess.run(
            ["docker", "inspect", "--format", "{{json .}}", handle],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            return RunState(False, None, "container no longer exists", gone=True)
        info = json.loads(proc.stdout)
        result = self._state(handle, info)
        result.image_digest = self._digest(info.get("Image", ""))
        return result

    @staticmethod
    def _digest(image_id: str) -> str:
        """The registry digest if the image was pulled, else its local id. Both are sha256."""
        if not image_id:
            return ""
        proc = subprocess.run(
            ["docker", "image", "inspect", "--format", "{{json .RepoDigests}}", image_id],
            capture_output=True,
            text=True,
        )
        pulled = json.loads(proc.stdout) if proc.returncode == 0 and proc.stdout.strip() else []
        return pulled[0].split("@", 1)[1] if pulled else image_id

    def _state(self, handle: str, info: dict) -> RunState:
        state = info["State"]
        timeout = int(info["Config"]["Labels"].get(TIMEOUT_LABEL, 0))
        started = _docker_time(state["StartedAt"])
        if state["Status"] in ("created", "running"):
            overdue = (
                timeout and started and (datetime.now(UTC) - started).total_seconds() > timeout
            )
            if not overdue:
                return RunState(True)
            subprocess.run(["docker", "kill", handle], capture_output=True)
            return RunState(False, TIMEOUT_EXIT_CODE, "timed out")
        code = state["ExitCode"]
        if code == 137 and not state.get("OOMKilled"):
            finished = _docker_time(state["FinishedAt"])
            if timeout and started and finished and (finished - started).total_seconds() >= timeout:
                return RunState(False, TIMEOUT_EXIT_CODE, "timed out")
        detail = ""
        if code != 0:
            detail = self.logs(handle, ERROR_LINES)
            if state.get("OOMKilled"):
                detail = f"out of memory\n{detail}".strip()
        return RunState(False, code, detail)

    def logs(self, handle: str, lines: int) -> str:
        proc = subprocess.run(
            ["docker", "logs", "--tail", str(lines), handle], capture_output=True, text=True
        )
        return (proc.stdout + proc.stderr).strip() if proc.returncode == 0 else ""

    def cleanup(self, handle: str) -> None:
        subprocess.run(["docker", "rm", "--force", handle], capture_output=True)

    def address(self, handle: str, port: int) -> str | None:
        # The container shares the emulator's network namespace, and the emulator publishes
        # the report port range on the host's loopback (see docker-compose.yml).
        return f"127.0.0.1:{port}"

    def stop(self, handle: str) -> None:
        self.cleanup(handle)

    def known(self) -> list[tuple[str, str]]:
        proc = subprocess.run(
            [
                "docker", "ps", "--all", "--filter", "label=pipeyard.run_id",
                "--format", '{{.Label "pipeyard.org_id"}} {{.Label "pipeyard.run_id"}}',
            ],
            capture_output=True,
            text=True,
        )  # fmt: skip
        if proc.returncode != 0:
            raise RuntimeError(f"docker ps failed: {proc.stderr.strip()}")
        pairs = (line.split() for line in proc.stdout.splitlines())
        return [(p[0], p[1]) for p in pairs if len(p) == 2]


def _docker_time(value: str) -> datetime | None:
    """Docker timestamps have nanoseconds; '0001-01-01...' means 'not yet'."""
    if value.startswith("0001"):
        return None
    head, _, fraction = value.rstrip("Z").partition(".")
    return datetime.fromisoformat(f"{head}.{(fraction + '000000')[:6]}+00:00")


def _base_env() -> dict[str, str]:
    return {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "DOCKER_HOST")}


class FargateRunner:
    """AWS mode: ECS ``RunTask`` on Fargate.

    The stack owns a template task definition (read-only root filesystem, /tmp scratch
    volume, logging, timeout sidecar). Images cannot be overridden at RunTask time, so each
    job has a task definition ``pipeyard-{org}-{pipeline}`` copied from the template with
    its image, cpu and memory. A new revision is registered only when one of those, or the
    template, has changed.
    """

    def __init__(self, settings: Settings, ecs=None, cloudwatch=None):
        self.settings = settings
        self.ecs = ecs or boto3.client("ecs", region_name=settings.region)
        self.cloudwatch = cloudwatch or boto3.client("logs", region_name=settings.region)

    def start(self, job: Job, org_id: str, run_id: str, env: dict[str, str]) -> str:
        template = self.ecs.describe_task_definition(
            taskDefinition=self.settings.run_task_template
        )["taskDefinition"]
        containers = template["containerDefinitions"]
        main = next(c for c in containers if c["name"] == "pipeline")
        main["image"] = job.image
        if job.port:
            main["portMappings"] = [{"containerPort": job.port, "protocol": "tcp"}]
        # Report apps accept connections from the control plane; runs accept none.
        security_group = (
            self.settings.report_security_group if job.port else self.settings.run_security_group
        )
        tags = [{"key": "org_id", "value": org_id}, {"key": "pipeline", "value": job.name}]
        task_def = self._task_definition(
            tags,
            family=f"pipeyard-{org_id}-{job.name}"[:255],
            containerDefinitions=containers,
            cpu=str(job.cpu),
            memory=str(job.memory),
            networkMode="awsvpc",
            requiresCompatibilities=["FARGATE"],
            executionRoleArn=template["executionRoleArn"],
            volumes=template.get("volumes", []),
            runtimePlatform=template.get("runtimePlatform", {"operatingSystemFamily": "LINUX"}),
        )
        result = self.ecs.run_task(
            cluster=self.settings.ecs_cluster,
            taskDefinition=task_def,
            launchType="FARGATE",
            networkConfiguration={
                "awsvpcConfiguration": {
                    "subnets": self.settings.run_subnets.split(","),
                    "securityGroups": [security_group],
                    "assignPublicIp": "ENABLED",
                }
            },
            overrides={
                "containerOverrides": [
                    {
                        "name": "pipeline",
                        "environment": [{"name": k, "value": v} for k, v in env.items()],
                    },
                    {
                        "name": "timeout",
                        "environment": [
                            {"name": "TIMEOUT_SECONDS", "value": str(job.timeout_seconds)}
                        ],
                    },
                ]
            },
            tags=[*tags, {"key": "run_id", "value": run_id}],
        )
        if not result["tasks"]:
            reasons = "; ".join(f["reason"] for f in result.get("failures", [])) or "unknown"
            raise RuntimeError(f"ECS did not start the task: {reasons}")
        return result["tasks"][0]["taskArn"]

    def _task_definition(self, tags: list[dict], **definition) -> str:
        """The task definition for this job, registered only if it is new or has changed.

        A revision carries a fingerprint of what it was registered from. If the family's
        latest revision has the same one, it is used again: nothing about the pipeline,
        the report or the stack's template has changed since.
        """
        text = json.dumps(definition, sort_keys=True, default=str)
        fingerprint = hashlib.sha256(text.encode()).hexdigest()[:32]
        try:
            latest = self.ecs.describe_task_definition(
                taskDefinition=definition["family"], include=["TAGS"]
            )
        except self.ecs.exceptions.ClientError:
            latest = None  # the first run of this job
        if latest and latest["taskDefinition"].get("status", "ACTIVE") == "ACTIVE":
            recorded = {t["key"]: t["value"] for t in latest.get("tags", [])}
            if recorded.get(FINGERPRINT_TAG) == fingerprint:
                return latest["taskDefinition"]["taskDefinitionArn"]
        registered = self.ecs.register_task_definition(
            **definition, tags=[*tags, {"key": FINGERPRINT_TAG, "value": fingerprint}]
        )
        return registered["taskDefinition"]["taskDefinitionArn"]

    def poll(self, handle: str) -> RunState:
        result = self.ecs.describe_tasks(cluster=self.settings.ecs_cluster, tasks=[handle])
        if not result["tasks"]:  # ECS forgets stopped tasks after about an hour
            return RunState(False, None, "task no longer exists", gone=True)
        task = result["tasks"][0]
        main = next((c for c in task["containers"] if c["name"] == "pipeline"), {})
        digest = main.get("imageDigest", "")  # filled in once the image has been pulled
        if task["lastStatus"] != "STOPPED":
            return RunState(True, image_digest=digest)
        codes = {c["name"]: c.get("exitCode") for c in task["containers"]}
        if codes.get("timeout") == TIMEOUT_EXIT_CODE:
            return RunState(False, TIMEOUT_EXIT_CODE, "timed out", image_digest=digest)
        code = codes.get("pipeline")
        detail = ""
        if code != 0:  # why ECS stopped it, then what the container had to say for itself
            parts = [task.get("stoppedReason", ""), self.logs(handle, ERROR_LINES)]
            detail = "\n".join(p for p in parts if p)
        return RunState(False, code, detail, image_digest=digest)

    def logs(self, handle: str, lines: int) -> str:
        """From CloudWatch Logs, where the task template sends the container's output."""
        if not self.settings.run_log_group:
            return ""
        stream = f"{self.settings.run_log_prefix}/pipeline/{handle.rsplit('/', 1)[-1]}"
        try:
            events = self.cloudwatch.get_log_events(
                logGroupName=self.settings.run_log_group,
                logStreamName=stream,
                limit=lines,
                startFromHead=False,
            )["events"]
        except self.cloudwatch.exceptions.ClientError:
            return ""  # no stream: the container never started, or printed nothing
        return "\n".join(e["message"].rstrip("\n") for e in events)

    def cleanup(self, handle: str) -> None:
        pass  # ECS removes stopped tasks itself

    def address(self, handle: str, port: int) -> str | None:
        result = self.ecs.describe_tasks(cluster=self.settings.ecs_cluster, tasks=[handle])
        for task in result["tasks"]:
            for attachment in task.get("attachments", []):
                for detail in attachment.get("details", []):
                    if detail["name"] == "privateIPv4Address":
                        return f"{detail['value']}:{port}"
        return None  # the task has no network interface yet

    def stop(self, handle: str) -> None:
        try:
            self.ecs.stop_task(
                cluster=self.settings.ecs_cluster, task=handle, reason="report stopped"
            )
        except self.ecs.exceptions.ClientError:
            pass  # already gone

    def known(self) -> list[tuple[str, str]]:
        cluster, out = self.settings.ecs_cluster, []
        for status in ("RUNNING", "STOPPED"):  # stopped tasks stay listed for about an hour
            for page in self.ecs.get_paginator("list_tasks").paginate(
                cluster=cluster, desiredStatus=status
            ):
                arns = page["taskArns"]
                if not arns:
                    continue
                tasks = self.ecs.describe_tasks(cluster=cluster, tasks=arns, include=["TAGS"])
                for task in tasks["tasks"]:
                    tags = {t["key"]: t["value"] for t in task.get("tags", [])}
                    if "org_id" in tags and "run_id" in tags:
                        out.append((tags["org_id"], tags["run_id"]))
        return out


def make_runner(settings: Settings) -> Runner:
    return FargateRunner(settings) if settings.is_aws else DockerRunner(settings)
