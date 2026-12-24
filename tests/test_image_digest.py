"""Runs and report apps record which image actually ran, not just the tag that was named."""

import json
import subprocess
from pathlib import Path

from botocore.stub import ANY
from conftest import DIGEST, register
from test_aws_mode import AWS, TASK, ecs  # noqa: F401 - the stubbed ECS client fixture

from pipeyard.lineage import IMAGE_FACET
from pipeyard.runner import DockerRunner, FargateRunner

P = "/api/pipelines/fake-transactions"
IMAGE = "pipeyard-example-fake-transactions:latest"
REPORT = f"{P}/reports/transactions-dashboard"
DESCRIBE = {"cluster": ANY, "tasks": ANY}


def test_a_run_records_the_tag_and_the_digest(client, example_yaml):
    register(client, example_yaml)
    started = client.post(f"{P}/runs").json()
    assert (started["image"], started["image_digest"]) == (IMAGE, None)  # not known yet
    run = client.get(f"/api/runs/{started['run_id']}").json()
    assert (run["image"], run["image_digest"]) == (IMAGE, DIGEST)
    listed = client.get(f"{P}/runs").json()[0]
    assert (listed["image"], listed["image_digest"]) == (IMAGE, DIGEST)
    page = client.get("/pipelines/fake-transactions").text
    assert f"image {DIGEST[7:19]}" in page and f"{IMAGE}@{DIGEST}" in page


def test_a_failed_run_records_it_too(client, runner, example_yaml):
    register(client, example_yaml)
    runner.behaviour = "exit1_after_manifest"
    run = client.post(f"{P}/runs").json()
    assert client.get(f"/api/runs/{run['run_id']}").json()["image_digest"] == DIGEST


def test_a_run_that_never_started_has_no_digest(client, runner, example_yaml, monkeypatch):
    register(client, example_yaml)
    monkeypatch.setattr(runner, "start", lambda *a: (_ for _ in ()).throw(RuntimeError("no")))
    run = client.post(f"{P}/runs").json()
    assert (run["status"], run["image"], run["image_digest"]) == ("failed", IMAGE, None)
    facet = client.get(f"/api/runs/{run['run_id']}/lineage").json()[-1]["run"]["facets"]
    assert "digest" not in facet["pipeyard_image"]


def test_the_lineage_event_says_which_image_ran(client, example_yaml):
    register(client, example_yaml)
    run = client.post(f"{P}/runs").json()
    client.get(f"/api/runs/{run['run_id']}")
    start, end = client.get(f"/api/runs/{run['run_id']}/lineage").json()
    assert (
        "pipeyard_image" not in start["run"]["facets"]
        or "digest" not in (start["run"]["facets"]["pipeyard_image"])
    )
    facet = end["run"]["facets"]["pipeyard_image"]
    assert (facet["image"], facet["digest"]) == (IMAGE, DIGEST)
    assert facet["_schemaURL"] == f"{IMAGE_FACET}#/$defs/ImageRunFacet"
    schema = json.loads(
        (Path(__file__).parent.parent / "schemas" / "ImageRunFacet.json").read_text()
    )
    assert schema["$id"] == IMAGE_FACET
    assert set(facet) - {"_producer", "_schemaURL"} <= set(
        schema["$defs"]["ImageRunFacet"]["allOf"][1]["properties"]
    )


def test_a_report_app_records_what_it_is_running(client, example_yaml):
    register(client, example_yaml)
    client.post(f"{REPORT}/start")
    report = client.get(REPORT).json()
    assert report["status"] == "running" and report["image_digest"] == DIGEST
    client.post(f"{REPORT}/stop")
    assert client.get(REPORT).json()["image_digest"] is None  # nothing is running


def test_fargate_reports_the_digest_ecs_pulled(ecs):  # noqa: F811
    client, stub = ecs
    containers = [
        {"name": "pipeline", "exitCode": 0, "imageDigest": "sha256:feed"},
        {"name": "timeout", "exitCode": 0, "imageDigest": "sha256:other"},
    ]
    for status in ("RUNNING", "STOPPED"):
        stub.add_response(
            "describe_tasks",
            {"tasks": [{"lastStatus": status, "containers": containers}]},
            DESCRIBE,
        )
        assert FargateRunner(AWS, client).poll(TASK).image_digest == "sha256:feed"
    pending = [{"name": "pipeline"}]  # not pulled yet
    stub.add_response(
        "describe_tasks", {"tasks": [{"lastStatus": "PENDING", "containers": pending}]}, DESCRIBE
    )
    assert FargateRunner(AWS, client).poll(TASK).image_digest == ""


def test_docker_prefers_the_registry_digest_to_the_local_id(monkeypatch):
    answers = {"sha256:pulled": '["repo/app@sha256:registry"]', "sha256:built": "[]"}

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=answers[cmd[-1]], stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert DockerRunner._digest("sha256:pulled") == "sha256:registry"
    assert DockerRunner._digest("sha256:built") == "sha256:built"  # never pushed anywhere
    assert DockerRunner._digest("") == ""
