"""What a run's container printed is kept with the run and can be read back."""

import boto3
import pytest
from botocore.stub import Stubber
from conftest import register
from test_aws_mode import AWS, TASK, ecs  # noqa: F401 - the stubbed ECS client fixture

from pipeyard import contract
from pipeyard.runner import FargateRunner, RunState

P = "/api/pipelines/fake-transactions"


def trigger(client) -> str:
    return client.post(f"{P}/runs").json()["run_id"]


def test_a_settled_run_keeps_its_output(client, runner, storage, org, example_yaml):
    register(client, example_yaml)
    run_id = trigger(client)
    runner.output[run_id] = [f"line {i}" for i in range(600)]
    assert client.get(f"/api/runs/{run_id}").json()["status"] == "succeeded"
    assert run_id in runner.cleaned  # the container has gone; the log has not

    text = client.get(f"/api/runs/{run_id}/logs")
    assert text.status_code == 200 and text.headers["content-type"].startswith("text/plain")
    lines = text.text.splitlines()
    assert (len(lines), lines[0], lines[-1]) == (500, "line 100", "line 599")  # the last 500
    assert storage.get_run_log(org, run_id) == text.text
    assert client.get(f"/runs/{run_id}/logs").text == text.text  # the page the UI links to


def test_a_failed_run_keeps_its_output_too(client, runner, example_yaml):
    register(client, example_yaml)
    runner.behaviour = "exit1"
    run_id = trigger(client)
    runner.output[run_id] = ["Traceback (most recent call last):", "ValueError: no"]
    assert client.get(f"/api/runs/{run_id}").json()["status"] == "failed"
    assert client.get(f"/api/runs/{run_id}/logs").text.endswith("ValueError: no")


def test_a_running_run_shows_its_output_so_far(client, runner, storage, org, example_yaml):
    register(client, example_yaml)
    runner.behaviour = "running"
    run_id = trigger(client)
    runner.output[run_id] = ["starting"]
    assert client.get(f"/api/runs/{run_id}/logs").text == "starting"
    runner.output[run_id].append("still going")
    assert client.get(f"/api/runs/{run_id}/logs").text == "starting\nstill going"
    assert storage.get_run_log(org, run_id) is None  # nothing is saved until it ends


def test_a_run_that_printed_nothing_or_never_started(client, runner, example_yaml, monkeypatch):
    register(client, example_yaml)
    run_id = trigger(client)
    runner.output[run_id] = []
    client.get(f"/api/runs/{run_id}")
    missing = client.get(f"/api/runs/{run_id}/logs")
    assert missing.status_code == 404 and "printed nothing" in missing.json()["detail"]

    monkeypatch.setattr(runner, "start", lambda *a: (_ for _ in ()).throw(RuntimeError("no")))
    assert client.get(f"/api/runs/{trigger(client)}/logs").status_code == 404
    assert client.get("/api/runs/20260101t000000z-00000000/logs").status_code == 404


def test_logs_are_per_org_and_need_a_token(client, client_for, example_yaml):
    register(client, example_yaml)
    run_id = trigger(client)
    client.get(f"/api/runs/{run_id}")
    assert client_for("someone-else").get(f"/api/runs/{run_id}/logs").status_code == 404
    assert client_for(None).get(f"/api/runs/{run_id}/logs").status_code == 401
    assert client_for(None).get(f"/runs/{run_id}/logs").status_code in (303, 401)


def test_deleting_a_run_deletes_its_log(client, storage, org, example_yaml):
    register(client, example_yaml)
    run_id = trigger(client)
    client.get(f"/api/runs/{run_id}")
    assert storage.get_run_log(org, run_id)
    client.delete(f"/api/runs/{run_id}")
    assert storage.get_run_log(org, run_id) is None
    assert contract.run_log_key(org, run_id) == f"orgs/{org}/logs/{run_id}.log"


def test_a_log_that_cannot_be_saved_does_not_undo_the_run(client, app, example_yaml, monkeypatch):
    register(client, example_yaml)
    monkeypatch.setattr(
        app.state.storage, "put_run_log", lambda *a: (_ for _ in ()).throw(RuntimeError("S3"))
    )
    assert client.get(f"/api/runs/{trigger(client)}").json()["status"] == "succeeded"


def test_the_runs_table_links_to_each_log(client, example_yaml):
    register(client, example_yaml)
    run_id = trigger(client)
    assert f'href="/runs/{run_id}/logs"' in client.get("/pipelines/fake-transactions").text


# --- Fargate: output comes from CloudWatch Logs


@pytest.fixture
def cloudwatch():
    client = boto3.client(
        "logs", region_name="eu-west-2", aws_access_key_id="x", aws_secret_access_key="x"
    )
    with Stubber(client) as stub:
        yield client, stub
        stub.assert_no_pending_responses()


LOGGED = AWS.__class__(**{**AWS.__dict__, "run_log_group": "/pipeyard/runs"})
STREAM = {
    "logGroupName": "/pipeyard/runs",
    "logStreamName": "run/pipeline/abc",  # prefix / container / task id
    "limit": 15,
    "startFromHead": False,
}


def test_fargate_reads_a_tasks_stream(ecs, cloudwatch):  # noqa: F811
    logs, stub = cloudwatch
    events = [{"message": "one\n"}, {"message": "two"}]
    stub.add_response("get_log_events", {"events": events}, {**STREAM, "limit": 500})
    assert FargateRunner(LOGGED, ecs[0], logs).logs(TASK, 500) == "one\ntwo"


def test_fargate_adds_the_output_to_a_failed_runs_error(ecs, cloudwatch):  # noqa: F811
    (client, ecs_stub), (logs, stub) = ecs, cloudwatch
    task = {
        "lastStatus": "STOPPED",
        "stoppedReason": "Essential container in task exited",
        "containers": [{"name": "pipeline", "exitCode": 1}, {"name": "timeout"}],
    }
    ecs_stub.add_response("describe_tasks", {"tasks": [task]})
    stub.add_response("get_log_events", {"events": [{"message": "KeyError: 'amount'"}]}, STREAM)
    state = FargateRunner(LOGGED, client, logs).poll(TASK)
    assert state == RunState(False, 1, "Essential container in task exited\nKeyError: 'amount'")


def test_fargate_without_a_stream_or_a_log_group(ecs, cloudwatch):  # noqa: F811
    logs, stub = cloudwatch
    stub.add_client_error("get_log_events", "ResourceNotFoundException")
    assert FargateRunner(LOGGED, ecs[0], logs).logs(TASK, 15) == ""  # it never started
    assert FargateRunner(AWS, ecs[0], logs).logs(TASK, 15) == ""  # not configured: no call


def test_stack_lets_the_control_plane_read_run_logs_and_tells_it_where():
    from test_aws_mode import _control_plane_env, _resources, _stack

    template = _stack()
    env = _control_plane_env(template)
    assert env["PIPEYARD_RUN_LOG_PREFIX"] == "run" and "PIPEYARD_RUN_LOG_GROUP" in env
    statements = [
        st
        for policy in _resources(template, "AWS::IAM::Policy")
        for st in policy["PolicyDocument"]["Statement"]
        if "logs:GetLogEvents" in st["Action"]
    ]
    assert len(statements) == 1 and statements[0]["Resource"] != "*"  # that log group only
