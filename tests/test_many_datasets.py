"""A pipeline may write several datasets and read several: all or nothing, each on its own terms."""

import pytest
from conftest import register

from pipeyard import contract
from pipeyard.contract import ContractError, parse_pipeline

TWO = """
name: orders
image: img:1
inputs:
  - dataset: customers
  - dataset: products
outputs:
  - dataset: orders
  - dataset: refunds
"""
P = "/api/pipelines/orders"

# What the fake runner writes to every dataset: ts TIMESTAMP, amount DOUBLE, owner VARCHAR.
CONTRACT = """
apiVersion: v3.2.0
kind: DataContract
id: test-{dataset}
version: {version}
status: active
schema:
  - name: {dataset}
    properties:
      - {{name: ts, logicalType: timestamp, required: true}}
      - {{name: {column}, logicalType: number}}
"""


def run_once(client, pipeline=P):
    run = client.post(f"{pipeline}/runs").json()
    return client.get(f"/api/runs/{run['run_id']}").json()


def datasets(client) -> dict:
    return {d["dataset"]: d for d in client.get("/api/datasets").json()}


def put_contract(client, dataset, version="1.0.0", column="amount"):
    text = CONTRACT.format(dataset=dataset, version=version, column=column)
    saved = client.put(
        f"/api/datasets/{dataset}/contract",
        content=text,
        headers={"Content-Type": "application/yaml"},
    )
    assert saved.status_code in (200, 201), saved.text


def files(storage, org, dataset) -> list[str]:
    prefix = contract.dataset_prefix(org, dataset)
    found = storage.s3.list_objects_v2(Bucket=storage.bucket, Prefix=prefix).get("Contents", [])
    return [o["Key"] for o in found]


# --- the pipeline.yaml ---------------------------------------------------------------------


def test_a_pipeline_may_name_several_inputs_and_outputs():
    spec = parse_pipeline(TWO)
    assert spec.output_datasets == ["orders", "refunds"] and spec.output_dataset == "orders"
    assert [i.dataset for i in spec.inputs] == ["customers", "products"]


@pytest.mark.parametrize(
    ("text", "message"),
    [
        (TWO + "  - dataset: orders\n", "outputs: orders is listed more than once"),
        (
            TWO.replace("  - dataset: products", "  - dataset: customers"),
            "inputs: customers is listed more than once",
        ),
        ("name: p\nimage: i\noutputs: []", "outputs: needs at least 1"),
    ],
)
def test_what_is_refused(text, message):
    with pytest.raises(ContractError) as e:
        parse_pipeline(text)
    assert any(message in problem for problem in e.value.errors), e.value.errors


# --- a run ---------------------------------------------------------------------------------


def test_the_container_is_told_where_each_dataset_is(client, runner, settings, org):
    register(client, TWO)
    run = client.post(f"{P}/runs").json()
    env = runner.started[-1]["env"]
    root = f"s3://{settings.bucket}/orgs/{org}/datasets"
    assert env["OUTPUT_URI_ORDERS"] == f"{root}/orders/run={run['run_id']}/"
    assert env["OUTPUT_URI_REFUNDS"] == f"{root}/refunds/run={run['run_id']}/"
    assert env["INPUT_URI_CUSTOMERS"] == f"{root}/customers/"
    assert env["INPUT_URI_PRODUCTS"] == f"{root}/products/"
    # The variables there have always been still mean the first of each.
    assert env["OUTPUT_URI"] == env["OUTPUT_URI_ORDERS"]
    assert env["INPUT_URI"] == env["INPUT_URI_CUSTOMERS"]


def test_a_run_that_writes_both_succeeds_and_each_dataset_counts_its_own(client):
    register(client, TWO)
    run = run_once(client)
    assert (run["status"], run["error"]) == ("succeeded", None)
    assert run["outputs"] == [
        {"dataset": "orders", "row_count": 30, "contract_version": None},
        {"dataset": "refunds", "row_count": 30, "contract_version": None},
    ]
    assert (run["dataset"], run["row_count"]) == ("orders", 60)  # the first, and the total
    run_once(client)
    found = datasets(client)
    assert sorted(found) == ["orders", "refunds"]
    assert [(d["runs"], d["row_count"]) for d in found.values()] == [(2, 60), (2, 60)]
    assert [c["name"] for c in found["refunds"]["schema"]] == ["ts", "amount", "owner"]


def test_a_run_that_writes_only_one_fails_and_keeps_neither(client, runner, storage, org):
    register(client, TWO)
    runner.skip = {"refunds"}
    run = run_once(client)
    assert run["status"] == "failed"
    assert run["error"] == "container exited 0 but wrote no _manifest.json for refunds"
    assert run["row_count"] is None
    assert [o["row_count"] for o in run["outputs"]] == [None, None]  # nothing is counted
    assert files(storage, org, "orders") == [] and files(storage, org, "refunds") == []
    assert datasets(client) == {}

    runner.skip = set()
    assert run_once(client)["status"] == "succeeded"
    assert [d["runs"] for d in datasets(client).values()] == [1, 1]  # the failed one counts nowhere


def test_a_pipeline_with_one_output_is_as_it_was(client, runner, example_yaml):
    register(client, example_yaml)
    run = run_once(client, "/api/pipelines/fake-transactions")
    env = runner.started[-1]["env"]
    assert env["OUTPUT_URI"] == env["OUTPUT_URI_TRANSACTIONS"] and "INPUT_URI" not in env
    assert (run["status"], run["dataset"], run["row_count"]) == ("succeeded", "transactions", 30)
    assert run["outputs"] == [
        {"dataset": "transactions", "row_count": 30, "contract_version": None}
    ]
    assert run["error"] is None and "for transactions" not in str(run)


def test_runs_recorded_before_this_still_count(client, storage, org, example_yaml):
    register(client, example_yaml)
    run_id = run_once(client, "/api/pipelines/fake-transactions")["run_id"]
    record = storage.get_run(org, run_id)
    record.outputs = []  # as every record was saved before a run could write several
    storage.put_run(record)
    listed = client.get("/api/pipelines/fake-transactions/runs").json()[0]
    assert listed["outputs"] == [
        {"dataset": "transactions", "row_count": 30, "contract_version": None}
    ]
    assert datasets(client)["transactions"]["row_count"] == 30
    assert client.delete(f"/api/runs/{run_id}").status_code in (200, 204)
    assert datasets(client) == {}


# --- data contracts ------------------------------------------------------------------------


def test_each_dataset_is_checked_against_its_own_contract(client):
    register(client, TWO)
    put_contract(client, "orders", "1.2.0")
    run = run_once(client)
    assert run["status"] == "succeeded"
    assert [o["contract_version"] for o in run["outputs"]] == ["1.2.0", None]
    assert run["contract_version"] == "1.2.0"


def test_one_dataset_failing_its_contract_fails_the_run_for_both(client, storage, org):
    register(client, TWO)
    put_contract(client, "orders")
    put_contract(client, "refunds", column="no_such_column")
    run = run_once(client)
    assert run["status"] == "failed"
    assert run["error"].startswith("refunds: data contract ") and "no_such_column" in run["error"]
    assert "orders:" not in run["error"]
    assert files(storage, org, "orders") == [] and files(storage, org, "refunds") == []


# --- lineage -------------------------------------------------------------------------------


def test_lineage_names_every_dataset(client, org):
    register(client, TWO)
    run = run_once(client)
    start, end = client.get(f"/api/runs/{run['run_id']}/lineage").json()
    for event in (start, end):
        root = f"orgs/{org}/datasets"
        assert [d["name"] for d in event["inputs"]] == [f"{root}/customers", f"{root}/products"]
        assert [d["name"] for d in event["outputs"]] == [f"{root}/orders", f"{root}/refunds"]
    assert [d["outputFacets"]["outputStatistics"]["rowCount"] for d in end["outputs"]] == [30, 30]
    assert all("schema" in d["facets"] for d in end["outputs"])

    for name in ("orders", "refunds"):
        flow = client.get(f"/api/datasets/{name}/lineage").json()
        assert flow["written_by"] == [{"pipeline": "orders"}]
    assert {"kind": "pipeline", "pipeline": "orders"} in client.get(
        "/api/datasets/products/lineage"
    ).json()["read_by"]

    graph = client.get("/api/lineage").json()
    edges = {(e["from"], e["to"]) for e in graph["edges"]}
    assert {
        ("dataset:customers", "pipeline:orders"), ("dataset:products", "pipeline:orders"),
        ("pipeline:orders", "dataset:orders"), ("pipeline:orders", "dataset:refunds"),
    } <= edges  # fmt: skip
    assert {e["status"] for e in graph["edges"]} == {"declared"}


# --- deleting ------------------------------------------------------------------------------


def test_deleting_a_run_removes_what_it_wrote_everywhere(client, storage, org):
    register(client, TWO)
    run = run_once(client)
    assert files(storage, org, "orders") and files(storage, org, "refunds")
    assert client.delete(f"/api/runs/{run['run_id']}").status_code in (200, 204)
    assert files(storage, org, "orders") == [] and files(storage, org, "refunds") == []
    assert datasets(client) == {}


def test_deleting_one_dataset_leaves_the_other_and_the_run(client, storage, org):
    register(client, TWO)
    run = run_once(client)
    assert client.delete("/api/datasets/refunds").status_code in (200, 204)
    assert files(storage, org, "refunds") == [] and files(storage, org, "orders")
    assert sorted(datasets(client)) == ["orders"]
    after = client.get(f"/api/runs/{run['run_id']}").json()
    assert after["status"] == "succeeded"
    assert after["outputs"] == [{"dataset": "orders", "row_count": 30, "contract_version": None}]
    assert (after["dataset"], after["row_count"]) == ("orders", 30)

    # The first dataset can go too, which leaves nothing of the run.
    assert client.delete("/api/datasets/orders").status_code in (200, 204)
    assert client.get(f"/api/runs/{run['run_id']}").status_code == 404


def test_retention_drops_a_run_from_every_dataset(client, storage, org):
    register(client, TWO + "retention: {runs: 1}\n")
    first = run_once(client)
    second = run_once(client)
    assert [r["run_id"] for r in client.get(f"{P}/runs").json()] == [second["run_id"]]
    for name in ("orders", "refunds"):
        assert not any(first["run_id"] in key for key in files(storage, org, name))
        assert datasets(client)[name]["runs"] == 1


# --- the pages -----------------------------------------------------------------------------


def test_the_pages_show_every_dataset(client):
    register(client, TWO)
    run_once(client)
    page = client.get("/pipelines/orders").text
    assert "Output datasets" in page and "orders, refunds" in page
    assert "Input datasets" in page and "customers, products" in page
    for name in ("orders", "refunds", "customers", "products"):
        assert f'href="/datasets/{name}"' in page
    assert ">refunds 30<" in page.replace("\n", "")  # each dataset's rows under the total
    assert "orders, refunds" in client.get("/pipelines").text
    for name in ("orders", "refunds"):
        assert client.get(f"/datasets/{name}").status_code == 200


def test_a_run_in_flight_from_before_this_is_settled(client, runner, storage, org, example_yaml):
    register(client, example_yaml)
    runner.behaviour = "running"
    started = client.post("/api/pipelines/fake-transactions/runs").json()
    record = storage.get_run(org, started["run_id"])
    record.outputs = []  # as it was saved by the version that started it
    storage.put_run(record)
    prefix = runner.started[-1]["env"]["OUTPUT_URI"]
    runner.behaviour = "ok"
    runner.start(runner.started[-1]["job"], org, started["run_id"], runner.started[-1]["env"])
    run = client.get(f"/api/runs/{started['run_id']}").json()
    assert (run["status"], run["row_count"]) == ("succeeded", 30), run["error"]
    assert run["outputs"] == [
        {"dataset": "transactions", "row_count": 30, "contract_version": None}
    ]
    assert prefix.endswith(f"run={started['run_id']}/")
