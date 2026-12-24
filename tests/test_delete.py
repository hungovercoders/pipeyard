"""Deleting runs, datasets and pipelines, and retention."""

from datetime import UTC, datetime, timedelta

import pytest
from conftest import register

from pipeyard import contract

P = "/api/pipelines/fake-transactions"


def run_once(client) -> dict:
    run = client.post(f"{P}/runs").json()
    return client.get(f"/api/runs/{run['run_id']}").json()


def keys(storage, org) -> list[str]:
    found = storage.s3.list_objects_v2(Bucket=storage.bucket, Prefix=f"orgs/{org}/")
    return [o["Key"] for o in found.get("Contents", [])]


def dataset(client) -> dict | None:
    return next(iter(client.get("/api/datasets").json()), None)


# --- runs


def test_delete_a_run_removes_its_data_lineage_and_record(client, storage, org, example_yaml):
    register(client, example_yaml)
    first, second = run_once(client)["run_id"], run_once(client)["run_id"]
    assert (dataset(client)["runs"], dataset(client)["row_count"]) == (2, 60)

    assert client.delete(f"/api/runs/{first}").status_code == 204

    assert client.get(f"/api/runs/{first}").status_code == 404
    assert (dataset(client)["runs"], dataset(client)["row_count"]) == (1, 30)
    left = keys(storage, org)
    assert not [k for k in left if first in k]
    assert [k for k in left if second in k]
    assert client.delete(f"/api/runs/{first}").status_code == 404


def test_a_running_run_cannot_be_deleted(client, runner, example_yaml):
    register(client, example_yaml)
    runner.behaviour = "running"
    run_id = client.post(f"{P}/runs").json()["run_id"]
    response = client.delete(f"/api/runs/{run_id}")
    assert response.status_code == 409 and "still running" in response.json()["detail"]
    assert client.get(f"/api/runs/{run_id}").json()["status"] == "running"


# --- datasets


def test_delete_a_dataset_removes_runs_files_and_contract(client, storage, org, example_yaml):
    register(client, example_yaml)
    run_once(client), run_once(client)
    doc = open("examples/pipelines/fake-transactions/transactions.odcs.yaml").read()
    assert client.put("/api/datasets/transactions/contract", content=doc).status_code == 200
    stray = contract.dataset_prefix(org, "transactions") + "run=left-behind/x.parquet"
    storage.s3.put_object(Bucket=storage.bucket, Key=stray, Body=b"x")

    response = client.delete("/api/datasets/transactions")
    assert response.json() == {"dataset": "transactions", "runs_deleted": 2}

    assert client.get("/api/datasets").json() == []
    assert client.get(f"{P}/runs").json() == []
    assert keys(storage, org) == [contract.pipeline_key(org, "fake-transactions")]
    assert client.delete("/api/datasets/transactions").status_code == 404
    assert run_once(client)["status"] == "succeeded"  # the pipeline can fill it again


def test_a_dataset_being_written_cannot_be_deleted(client, runner, example_yaml):
    register(client, example_yaml)
    run_once(client)
    runner.behaviour = "running"
    client.post(f"{P}/runs")
    assert client.delete("/api/datasets/transactions").status_code == 409
    assert dataset(client)["runs"] == 1


def test_a_dataset_with_only_a_contract_can_be_deleted(client):
    doc = open("examples/pipelines/fake-transactions/transactions.odcs.yaml").read()
    client.put("/api/datasets/transactions/contract", content=doc)
    assert client.delete("/api/datasets/transactions").json()["runs_deleted"] == 0
    assert client.get("/api/datasets").json() == []


def test_deleting_one_dataset_leaves_a_longer_named_one_alone(client, storage, org, example_yaml):
    register(client, example_yaml)
    register(
        client,
        example_yaml.replace("fake-transactions", "other", 1)
        .replace("- dataset: transactions", "- dataset: transactions_archive", 1)
        .split("reports:")[0],
    )
    run_once(client)
    client.get(f"/api/runs/{client.post('/api/pipelines/other/runs').json()['run_id']}")
    client.delete("/api/datasets/transactions")
    assert [d["dataset"] for d in client.get("/api/datasets").json()] == ["transactions_archive"]


# --- pipelines


def test_delete_a_pipeline_stops_its_reports_and_keeps_its_data(
    client, runner, storage, org, example_yaml
):
    register(client, example_yaml)
    run_id = run_once(client)["run_id"]
    assert client.post(f"{P}/reports/transactions-dashboard/start").status_code == 200
    assert len(runner.apps) == 1

    assert client.delete(P).status_code == 204

    assert client.get(P).status_code == 404
    assert client.get("/api/pipelines").json() == []
    assert runner.apps == {}  # the report container was stopped
    assert not [k for k in keys(storage, org) if "/reports/" in k or "/pipelines/" in k]
    assert client.get(f"/api/runs/{run_id}").json()["status"] == "succeeded"
    assert dataset(client)["row_count"] == 30
    assert client.delete(P).status_code == 404


def test_a_pipeline_with_a_run_in_progress_cannot_be_deleted(client, runner, example_yaml):
    register(client, example_yaml)
    runner.behaviour = "running"
    client.post(f"{P}/runs")
    assert client.delete(P).status_code == 409
    assert client.get(P).status_code == 200


def test_deleting_a_pipeline_leaves_a_longer_named_one_alone(client, example_yaml):
    register(client, example_yaml)
    register(client, example_yaml.replace("fake-transactions", "fake-transactions-2", 1))
    client.delete(P)
    assert [p["name"] for p in client.get("/api/pipelines").json()] == ["fake-transactions-2"]


# --- other orgs


def test_deleting_never_touches_another_org(client_for, storage, example_yaml):
    ours, theirs = client_for("del-ours"), client_for("del-theirs")
    for c in (ours, theirs):
        register(c, example_yaml)
    their_run = run_once(theirs)["run_id"]
    run_once(ours)
    before = keys(storage, "del-theirs")

    assert ours.delete(f"/api/runs/{their_run}").status_code == 404
    assert ours.delete("/api/datasets/transactions").status_code == 200
    assert ours.delete(P).status_code == 204

    assert keys(storage, "del-ours") == []
    assert keys(storage, "del-theirs") == before
    assert theirs.get(f"/api/runs/{their_run}").json()["status"] == "succeeded"


def test_delete_needs_a_token(client_for, client, example_yaml):
    register(client, example_yaml)
    anonymous = client_for(None)
    for path in (P, "/api/datasets/transactions", "/api/runs/20260101t000000z-00000000"):
        assert anonymous.delete(path).status_code == 401
    assert anonymous.post("/pipelines/fake-transactions/delete").status_code in (303, 401)
    assert client.get(P).status_code == 200


# --- retention


def test_retention_keeps_the_last_n_successful_runs(client, runner, example_yaml):
    register(client, example_yaml + "retention: {runs: 2}\n")
    ids = [run_once(client)["run_id"] for _ in range(3)]
    runner.behaviour = "exit1"
    failed = run_once(client)["run_id"]  # a failure does not push good data out
    runner.behaviour = "ok"
    assert {r["run_id"] for r in client.get(f"{P}/runs").json()} == {failed, ids[2], ids[1]}
    assert (dataset(client)["runs"], dataset(client)["row_count"]) == (2, 60)

    ids.append(run_once(client)["run_id"])
    assert {r["run_id"] for r in client.get(f"{P}/runs").json()} == {ids[3], failed, ids[2]}
    assert dataset(client)["row_count"] == 60


def test_retention_by_age_always_keeps_the_latest_successful_run(
    app, client, storage, org, example_yaml
):
    register(client, example_yaml + "retention: {days: 7}\n")
    old = [run_once(client)["run_id"] for _ in range(2)]
    for run_id in old:  # as if they had finished a month ago
        run = storage.get_run(org, run_id)
        run.finished_at = datetime.now(UTC) - timedelta(days=30)
        storage.put_run(run)

    new = run_once(client)["run_id"]  # settling a run is when retention is applied
    assert [r["run_id"] for r in client.get(f"{P}/runs").json()] == [new]
    assert dataset(client)["row_count"] == 30

    run = storage.get_run(org, new)
    run.finished_at = datetime.now(UTC) - timedelta(days=30)
    storage.put_run(run)
    client.app.state.settle_runs()
    assert [r["run_id"] for r in client.get(f"{P}/runs").json()] == [new]  # never the last one


def test_no_retention_keeps_everything(client, example_yaml):
    register(client, example_yaml)
    for _ in range(3):
        run_once(client)
    assert dataset(client)["runs"] == 3


def test_a_retention_failure_does_not_undo_the_run(client, app, example_yaml, monkeypatch):
    register(client, example_yaml + "retention: {runs: 1}\n")
    run_once(client)
    monkeypatch.setattr(
        app.state.storage, "delete_run", lambda *a: (_ for _ in ()).throw(RuntimeError("S3 down"))
    )
    assert run_once(client)["status"] == "succeeded"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("retention: {}", "retention: give runs, days, or both"),
        ("retention: {runs: 0}", "retention.runs: must be 1 or more"),
        ("retention: {days: soon}", "retention.days: must be a whole number"),
        ("retention: {weeks: 2}", "retention.weeks: is not a setting pipeyard knows"),
    ],
)
def test_retention_is_validated(example_yaml, text, expected):
    with pytest.raises(contract.ContractError) as e:
        contract.parse_pipeline(example_yaml + text + "\n")
    assert any(expected in m for m in e.value.errors), e.value.errors


# --- UI


def test_ui_has_delete_buttons_and_they_work(client, runner, example_yaml):
    register(client, example_yaml)
    run_id = run_once(client)["run_id"]
    page = client.get("/pipelines/fake-transactions").text
    assert 'hx-post="/pipelines/fake-transactions/delete"' in page
    assert f'hx-post="/pipelines/fake-transactions/runs/{run_id}/delete"' in page
    assert 'hx-post="/datasets/transactions/delete"' in client.get("/datasets/transactions").text

    runs = client.post(f"/pipelines/fake-transactions/runs/{run_id}/delete")
    assert runs.status_code == 200 and run_id not in runs.text

    run_once(client)
    gone = client.post("/datasets/transactions/delete")
    assert (gone.status_code, gone.headers["HX-Redirect"]) == (204, "/datasets")
    gone = client.post("/pipelines/fake-transactions/delete")
    assert (gone.status_code, gone.headers["HX-Redirect"]) == (204, "/pipelines")
    assert "fake-transactions" not in client.get("/pipelines").text


def test_ui_offers_no_delete_while_a_run_is_in_progress(client, runner, example_yaml):
    register(client, example_yaml)
    run_once(client)
    runner.behaviour = "running"
    running = client.post(f"{P}/runs").json()["run_id"]
    page = client.get("/pipelines/fake-transactions").text
    assert 'disabled title="A run is in progress"' in page
    assert f"/runs/{running}/delete" not in page
    assert 'disabled title="A run is in progress"' in client.get("/datasets/transactions").text
