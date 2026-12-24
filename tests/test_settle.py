"""Runs are settled in the background: nobody has to look at a run for it to finish."""

from conftest import register
from test_aws_mode import AWS, ecs  # noqa: F401 - the stubbed ECS client fixture

from pipeyard.app import create_app
from pipeyard.runner import FargateRunner, RunState

P = "/api/pipelines/fake-transactions"


def trigger(client) -> str:
    return client.post(f"{P}/runs").json()["run_id"]


def test_a_finished_run_is_settled_with_nobody_looking(app, client, storage, org, example_yaml):
    register(client, example_yaml)
    run_id = trigger(client)
    assert storage.get_run(org, run_id).status == "running"  # nothing has read it yet

    assert app.state.settle_runs() == [run_id]

    run = storage.get_run(org, run_id)  # the stored record, not a view worked out on read
    assert (run.status, run.row_count) == ("succeeded", 30)
    assert run.finished_at is not None
    assert app.state.settle_runs() == []  # and it is settled once


def test_lineage_end_event_goes_out_when_the_sweep_settles(app, client, storage, org, example_yaml):
    register(client, example_yaml)
    run_id = trigger(client)
    assert [e["eventType"] for e in storage.list_lineage_events(org, run_id)] == ["START"]
    app.state.settle_runs()
    events = [e["eventType"] for e in storage.list_lineage_events(org, run_id)]
    assert events == ["START", "COMPLETE"]


def test_a_run_that_is_still_going_is_left_alone(app, client, runner, storage, org, example_yaml):
    register(client, example_yaml)
    runner.behaviour = "running"
    run_id = trigger(client)
    assert app.state.settle_runs() == []
    assert storage.get_run(org, run_id).status == "running"

    runner.states[run_id] = RunState(False, 3, "boom")
    assert app.state.settle_runs() == [run_id]
    run = storage.get_run(org, run_id)
    assert run.status == "failed" and "exited with code 3" in run.error


def test_a_failed_run_that_wrote_a_manifest_fails_even_if_never_viewed(
    app, client, runner, storage, org, example_yaml
):
    """The case this exists for. ECS forgets a stopped task after about an hour, and a
    forgotten run is decided from its output, so this run used to count as succeeded if
    nobody opened it in time. The sweep settles it while its exit code is still known."""
    register(client, example_yaml)
    runner.behaviour = "exit1_after_manifest"
    run_id = trigger(client)

    app.state.settle_runs()  # within a sweep of the container stopping
    runner.forgotten.add(run_id)  # ...and only later does the runner forget it

    run = client.get(f"/api/runs/{run_id}").json()
    assert run["status"] == "failed" and "exited with code 1" in run["error"]
    assert client.get("/api/datasets").json() == []
    assert not storage.has_parquet(org, "transactions", run_id)


def test_runs_started_before_a_restart_are_found(
    settings, storage, runner, client, org, example_yaml
):
    register(client, example_yaml)
    run_id = trigger(client)
    restarted = create_app(settings, runner)  # a new process: nothing in memory
    assert restarted.state.settle_runs() == [run_id]
    assert storage.get_run(org, run_id).status == "succeeded"


def test_every_org_is_swept(app, client_for, storage, example_yaml):
    ids = {}
    for org_id in ("sweep-a", "sweep-b"):
        register(client_for(org_id), example_yaml)
        ids[org_id] = trigger(client_for(org_id))
    assert sorted(app.state.settle_runs()) == sorted(ids.values())
    for org_id, run_id in ids.items():
        assert storage.get_run(org_id, run_id).status == "succeeded"


def test_one_bad_run_does_not_hold_up_the_others(
    app, client, runner, storage, org, example_yaml, monkeypatch
):
    register(client, example_yaml)
    first, second = trigger(client), trigger(client)
    real = runner.poll
    monkeypatch.setattr(
        runner,
        "poll",
        lambda h: (_ for _ in ()).throw(RuntimeError("x")) if h == first else real(h),
    )
    assert app.state.settle_runs() == [second]
    assert storage.get_run(org, first).status == "running"
    monkeypatch.setattr(runner, "poll", real)
    assert app.state.settle_runs() == [first]  # and it is tried again next time


def test_report_apps_and_unknown_containers_are_ignored(app, client, runner, example_yaml):
    register(client, example_yaml)
    client.get(f"/api/runs/{trigger(client)}")
    assert client.post(f"{P}/reports/transactions-dashboard/start").status_code == 200
    runner.started.append({"org_id": "x", "run_id": "not-a-run-id"})
    runner.states["not-a-run-id"] = RunState(False, 0)
    assert len(runner.known()) >= 2
    assert app.state.settle_runs() == []


def test_fargate_lists_running_and_recently_stopped_tasks(ecs):  # noqa: F811
    client, stub = ecs
    arn = "arn:aws:ecs:eu-west-2:111111111111:task/cluster/"

    def tags(**kv):
        return [{"key": k, "value": v} for k, v in kv.items()]

    stub.add_response(
        "list_tasks", {"taskArns": [arn + "a"]}, {"cluster": "cluster", "desiredStatus": "RUNNING"}
    )
    stub.add_response(
        "describe_tasks",
        {"tasks": [{"taskArn": arn + "a", "tags": tags(org_id="acme", run_id="r1", pipeline="p")}]},
        {"cluster": "cluster", "tasks": [arn + "a"], "include": ["TAGS"]},
    )
    stub.add_response(
        "list_tasks",
        {"taskArns": [arn + "b", arn + "c"]},
        {"cluster": "cluster", "desiredStatus": "STOPPED"},
    )
    stub.add_response(
        "describe_tasks",
        {
            "tasks": [
                {"taskArn": arn + "b", "tags": tags(org_id="other", run_id="r2")},
                {"taskArn": arn + "c", "tags": tags(service="the control plane itself")},
            ]
        },
        {"cluster": "cluster", "tasks": [arn + "b", arn + "c"], "include": ["TAGS"]},
    )
    assert FargateRunner(AWS, client).known() == [("acme", "r1"), ("other", "r2")]


def test_fargate_lists_nothing_without_describing(ecs):  # noqa: F811
    client, stub = ecs
    for status in ("RUNNING", "STOPPED"):
        stub.add_response(
            "list_tasks", {"taskArns": []}, {"cluster": "cluster", "desiredStatus": status}
        )
    assert FargateRunner(AWS, client).known() == []
