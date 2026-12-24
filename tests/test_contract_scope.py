"""Contract rules over the whole dataset, and freshness from the contract's service levels."""

import time

import pytest
import yaml
from conftest import register
from test_dataquality import CONTRACT, P, contract_yaml, put

from pipeyard import datacontract

WHOLE = [{"property": "scope", "value": "dataset"}]
UNIQUE = {"name": "no repeats", "metric": "duplicateValues", "mustBe": 0}


def run(client) -> dict:
    started = client.post(f"{P}/runs").json()
    return client.get(f"/api/runs/{started['run_id']}").json()


def with_levels(*levels: dict, **kwargs) -> str:
    doc = yaml.safe_load(contract_yaml(**kwargs))
    doc["slaProperties"] = list(levels)
    return yaml.safe_dump(doc, sort_keys=False)


# --- rules of dataset scope ------------------------------------------------------------------
# Every fake run writes the same 30 amounts, so they are unique in a run and not across two.


def test_a_rule_looks_at_one_run_unless_it_says_otherwise(client, example_yaml):
    register(client, example_yaml)
    put(client, contract_yaml(amount=[UNIQUE]))
    assert run(client)["status"] == "succeeded"
    assert run(client)["status"] == "succeeded"  # the same values again, in another run


def test_a_duplicate_across_two_runs_fails_a_dataset_scoped_rule(client, example_yaml):
    register(client, example_yaml)
    put(client, contract_yaml(amount=[UNIQUE | {"customProperties": WHOLE}]))
    first = run(client)
    assert first["status"] == "succeeded"

    second = run(client)
    assert second["status"] == "failed"
    assert second["error"].endswith(
        "- quality rule 'no repeats' on column 'amount' is not met: "
        "duplicateValues must be 0 across the whole dataset, but it is 30"
    )
    # The failed run added nothing, so the dataset is as it was and still passes by itself.
    (dataset,) = client.get("/api/datasets").json()
    assert (dataset["runs"], dataset["row_count"]) == (1, 30)

    client.delete(f"/api/runs/{first['run_id']}")
    assert run(client)["status"] == "succeeded"  # nothing left to repeat


def test_percentages_and_sql_rules_work_over_the_dataset_too(client, example_yaml):
    register(client, example_yaml)
    half = {"name": "half", "metric": "duplicateValues", "unit": "percent", "mustBeLessThan": 50}
    size = {"name": "size", "type": "sql", "query": "select count(*) from run_output"}
    rules = [half | {"customProperties": WHOLE}]
    table = [size | {"mustBeLessThan": 60, "customProperties": WHOLE, "severity": "warning"}]
    put(client, contract_yaml(amount=rules, table=table))
    assert run(client)["status"] == "succeeded"
    second = run(client)  # 60 rows in all, 30 of them repeats
    assert second["status"] == "failed" and "but it is 50%" in second["error"]

    put(client, contract_yaml(table=table))
    third = run(client)
    assert third["status"] == "succeeded"
    assert (
        "'size' is not met: query result must be less than 60 across the whole dataset"
        in third["warnings"]
    )


def test_the_scope_is_shown_and_a_wrong_one_is_refused(client):
    put(client, contract_yaml(amount=[UNIQUE | {"customProperties": WHOLE}, UNIQUE]))
    whole, alone = client.get("/api/datasets").json()[0]["contract"]["rules"]
    assert whole["requires"] == "duplicateValues must be 0 across the whole dataset"
    assert alone["requires"] == "duplicateValues must be 0"

    bad = [{"property": "scope", "value": "everything"}]
    refused = put(client, contract_yaml(amount=[UNIQUE | {"customProperties": bad}]))
    assert refused.status_code == 422
    assert refused.json()["detail"] == [
        "schema.transactions.properties.amount.quality.0.customProperties: "
        "scope must be 'run' or 'dataset', not 'everything'"
    ]
    other = [{"property": "owner", "value": "finance"}]  # anyone's own properties are fine
    assert (
        put(client, contract_yaml(amount=[UNIQUE | {"customProperties": other}])).status_code == 200
    )


def test_recheck_applies_dataset_scope_to_what_is_already_there(client, example_yaml):
    register(client, example_yaml)
    run(client)
    run(client)
    put(client, contract_yaml(amount=[UNIQUE | {"customProperties": WHOLE}]))
    result = client.post(f"{CONTRACT}/recheck").json()
    assert (result["checked"], result["conforming"]) == (2, 0)
    assert "across the whole dataset, but it is 30" in result["runs"][0]["problems"][0]


def test_another_orgs_runs_are_not_part_of_the_dataset(client, client_for, example_yaml):
    other = client_for("someone-else")
    register(other, example_yaml)
    assert run(other)["status"] == "succeeded"
    register(client, example_yaml)
    put(client, contract_yaml(amount=[UNIQUE | {"customProperties": WHOLE}]))
    assert run(client)["status"] == "succeeded"  # the same values exist, but in another org
    other.delete("/api/datasets/transactions")
    other.delete(P)


# --- freshness -------------------------------------------------------------------------------

LEVELS = [
    ({"property": "frequency", "value": 1, "unit": "d"}, ("1 d", 86400)),
    ({"property": "frequency", "value": 6, "unit": "hours"}, ("6 hours", 21600)),
    ({"property": "frequency", "value": 30, "unit": "min"}, ("30 min", 1800)),
    ({"property": "frequency", "value": 2, "unit": "W"}, ("2 w", 1209600)),
    ({"property": "frequency", "value": 1, "unit": "y"}, ("1 y", 31536000)),
    ({"property": "frequency", "value": 1.5, "unit": "h"}, ("1.50 h", 5400)),
    ({"property": "frequency", "value": 1, "unit": "fortnights"}, ("1 fortnights", None)),
    ({"property": "frequency", "value": 1}, ("1", None)),
    ({"property": "frequency", "value": "daily", "unit": "d"}, ("daily d", None)),
    ({"property": "frequency", "value": 0, "unit": "d"}, ("0 d", None)),
    ({"property": "frequency", "value": True, "unit": "d"}, ("True d", None)),
]


@pytest.mark.parametrize(("level", "expected"), LEVELS)
def test_reading_the_frequency_service_level(level, expected):
    dc = datacontract.parse(with_levels({"property": "retention", "value": 3, "unit": "y"}, level),
                            "transactions")  # fmt: skip
    found = datacontract.freshness(dc)
    assert (found["every"], found["seconds"]) == expected
    assert ("not monitored" in found.get("note", "")) is (expected[1] is None)


def test_no_frequency_means_no_freshness(client, example_yaml):
    assert datacontract.freshness(datacontract.parse(contract_yaml(), "transactions")) is None
    for levels in ("not a list", [{"property": "latency", "value": 4, "unit": "d"}], ["x"]):
        doc = yaml.safe_load(contract_yaml()) | {"slaProperties": levels}
        assert (
            datacontract.freshness(datacontract.parse(yaml.safe_dump(doc), "transactions")) is None
        )
    register(client, example_yaml)
    run(client)
    put(client, contract_yaml())
    assert client.get("/api/datasets").json()[0]["freshness"] is None
    assert "Freshness" not in client.get("/datasets/transactions").text


def test_a_fresh_dataset_and_then_a_stale_one(client, example_yaml):
    register(client, example_yaml)
    run(client)
    put(client, with_levels({"property": "frequency", "value": 1, "unit": "d"}))
    (dataset,) = client.get("/api/datasets").json()
    fresh = dataset["freshness"]
    assert (fresh["expected_every"], fresh["stale"]) == ("1 d", False)
    assert fresh["due_by"][:10] > dataset["updated_at"][:10]  # a day after the latest run
    page = client.get("/datasets/transactions").text
    assert "new data every 1 d" in page and ">fresh</span> until" in page
    assert ">stale<" not in client.get("/datasets").text

    put(client, with_levels({"property": "frequency", "value": 0.001, "unit": "min"}))
    time.sleep(0.1)  # longer than the 0.06 seconds this contract allows
    assert client.get("/api/datasets").json()[0]["freshness"]["stale"] is True
    assert ">stale</span> since" in client.get("/datasets/transactions").text
    assert ">stale</span>" in client.get("/datasets").text

    assert run(client)["status"] == "succeeded"  # freshness never fails a run


def test_a_contract_with_no_data_yet_is_stale(client):
    put(client, with_levels({"property": "frequency", "value": 1, "unit": "d"}))
    fresh = client.get("/api/datasets").json()[0]["freshness"]
    assert (fresh["stale"], fresh["due_by"]) == (True, None)
    assert "no successful run yet" in client.get("/datasets/transactions").text


def test_a_frequency_pipeyard_cannot_read_is_shown_and_not_flagged(client, example_yaml):
    register(client, example_yaml)
    run(client)
    put(client, with_levels({"property": "frequency", "value": 1, "unit": "fortnights"}))
    fresh = client.get("/api/datasets").json()[0]["freshness"]
    assert fresh["stale"] is None and "not monitored" in fresh["note"]
    page = client.get("/datasets/transactions").text
    assert "not monitored" in page and ">stale<" not in page
