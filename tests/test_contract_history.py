"""Every saved data contract is kept, and existing runs can be rechecked against one."""

from conftest import register
from test_dataquality import CONTRACT, P, contract_yaml, put

from pipeyard import contract

LOOSE = contract_yaml()
TIGHT = contract_yaml(
    table=[{"name": "enough rows", "metric": "rowCount", "mustBeGreaterThan": 100}]
).replace("version: 1.0.0", "version: 2.0.0")
HISTORY = f"{CONTRACT}/history"


def run(client) -> dict:
    started = client.post(f"{P}/runs").json()
    return client.get(f"/api/runs/{started['run_id']}").json()


def test_every_saved_contract_is_kept(client, storage, org):
    assert client.get(HISTORY).json() == []
    assert put(client, LOOSE).status_code == 200
    assert put(client, TIGHT).status_code == 200
    assert put(client, TIGHT).status_code == 200  # saved again unchanged: nothing new to keep

    newest, oldest = client.get(HISTORY).json()
    assert (newest["version"], newest["current"]) == ("2.0.0", True)
    assert (oldest["version"], oldest["current"]) == ("1.0.0", False)
    assert newest["saved_at"] > oldest["saved_at"]
    copy = client.get(f"{HISTORY}/{oldest['id']}")
    assert copy.text == LOOSE and copy.headers["content-type"].startswith("application/yaml")
    key = contract.contract_history_key(org, "transactions", oldest["id"])
    assert key == f"orgs/{org}/contracts/transactions/history/{oldest['id']}.odcs.yaml"
    # The copies are not mistaken for contracts of other datasets.
    assert storage.list_data_contracts(org) == ["transactions"]


def test_a_contract_that_is_refused_is_not_kept(client):
    assert put(client, "apiVersion: v3.2.0").status_code == 422
    assert client.get(HISTORY).json() == []


def test_restoring_a_previous_version(client):
    put(client, LOOSE)
    put(client, TIGHT)
    first = client.get(HISTORY).json()[-1]["id"]
    restored = client.post(f"{HISTORY}/{first}/restore")
    assert restored.status_code == 200 and restored.json()["version"] == "1.0.0"
    assert client.get(CONTRACT).text == LOOSE
    history = client.get(HISTORY).json()
    assert [h["version"] for h in history] == ["1.0.0", "2.0.0", "1.0.0"]  # restoring is a save
    assert [h["current"] for h in history] == [True, False, True]  # the same document twice

    assert client.post(f"{HISTORY}/20260101t000000000000z/restore").status_code == 404
    assert client.get(f"{HISTORY}/not-an-id").status_code == 422


def test_a_removed_contract_can_be_restored(client):
    put(client, LOOSE)
    client.delete(CONTRACT)
    assert client.get(CONTRACT).status_code == 404
    (kept,) = client.get(HISTORY).json()
    assert kept["current"] is False
    assert client.post(f"{HISTORY}/{kept['id']}/restore").status_code == 200
    assert client.get(CONTRACT).text == LOOSE


def test_history_is_per_org(client, client_for):
    put(client, LOOSE)
    save_id = client.get(HISTORY).json()[0]["id"]
    other = client_for("someone-else")
    assert other.get(HISTORY).json() == []
    assert other.get(f"{HISTORY}/{save_id}").status_code == 404
    assert other.post(f"{HISTORY}/{save_id}/restore").status_code == 404
    assert other.post(f"{CONTRACT}/recheck").status_code == 404


def test_recheck_lists_the_runs_that_no_longer_conform(client, storage, org, example_yaml):
    register(client, example_yaml)
    before = run(client)  # 30 rows, and no contract yet
    put(client, LOOSE)
    under_loose = run(client)
    assert (before["status"], under_loose["status"]) == ("succeeded", "succeeded")

    result = client.post(f"{CONTRACT}/recheck").json()
    assert (result["checked"], result["conforming"], result["not_checked"]) == (2, 2, 0)

    put(client, TIGHT)  # tightened: more than 100 rows
    result = client.post(f"{CONTRACT}/recheck").json()
    assert (result["contract_version"], result["checked"], result["conforming"]) == ("2.0.0", 2, 0)
    newest, oldest = result["runs"]
    assert (newest["run_id"], oldest["run_id"]) == (under_loose["run_id"], before["run_id"])
    assert (newest["checked_against"], oldest["checked_against"]) == ("1.0.0", None)
    assert newest["conforms"] is False
    assert newest["problems"] == [
        "quality rule 'enough rows' is not met: rowCount must be greater than 100, but it is 30"
    ]
    # It only reports: both runs and their data are still there.
    assert [r["status"] for r in client.get(f"{P}/runs").json()] == ["succeeded", "succeeded"]
    assert storage.get_manifest_text(org, "transactions", before["run_id"]) is not None


def test_recheck_skips_failed_runs_and_reports_warnings(client, runner, example_yaml):
    register(client, example_yaml)
    run(client)
    runner.behaviour = "exit1"
    assert run(client)["status"] == "failed"
    warn = [{"name": "big", "metric": "rowCount", "mustBeGreaterThan": 100, "severity": "warning"}]
    put(client, contract_yaml(table=warn))
    result = client.post(f"{CONTRACT}/recheck").json()
    assert (result["checked"], result["conforming"]) == (1, 1)
    assert "big" in result["runs"][0]["warnings"][0]


def test_recheck_needs_a_contract_and_checks_only_the_newest(client, example_yaml, monkeypatch):
    register(client, example_yaml)
    assert client.post(f"{CONTRACT}/recheck").status_code == 404
    for _ in range(3):
        run(client)
    put(client, LOOSE)
    monkeypatch.setattr("pipeyard.app.RECHECK_RUNS", 2)
    result = client.post(f"{CONTRACT}/recheck").json()
    assert (result["checked"], result["not_checked"]) == (2, 1)


def test_deleting_a_dataset_deletes_its_contract_history(client, storage, org, example_yaml):
    register(client, example_yaml)
    run(client)
    put(client, LOOSE)
    put(client, TIGHT)
    assert client.delete("/api/datasets/transactions").status_code == 200
    assert storage.list_contract_history(org, "transactions") == []
    # A dataset left with nothing but old copies of a contract can still be cleared away.
    put(client, LOOSE)
    client.delete(CONTRACT)
    assert client.delete("/api/datasets/transactions").status_code == 200
    assert client.get(HISTORY).json() == []


def test_the_contract_page_offers_history_restore_and_recheck(client, example_yaml):
    register(client, example_yaml)
    run(client)
    page = client.get("/datasets/transactions/contract").text
    assert "Saved versions" not in page and "contract/recheck" not in page  # no contract yet

    put(client, LOOSE)
    put(client, TIGHT)
    first = client.get(HISTORY).json()[-1]["id"]
    page = client.get("/datasets/transactions/contract").text
    assert "Saved versions" in page and "in force" in page
    assert f'href="/datasets/transactions/contract?saved={first}"' in page
    assert 'hx-post="/datasets/transactions/contract/recheck"' in page

    old = client.get(f"/datasets/transactions/contract?saved={first}").text
    assert "not the contract in force" in old and "version: 1.0.0" in old
    assert (
        client.get("/datasets/transactions/contract?saved=20260101t000000000000z").status_code
        == 404
    )

    fragment = client.post("/datasets/transactions/contract/recheck").text
    assert "0 of 1." in fragment and "does not meet it" in fragment and "enough rows" in fragment
