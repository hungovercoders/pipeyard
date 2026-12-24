"""pipeline.yaml and manifest validation: bad input gets a clear, specific message."""

import re

import pytest
from conftest import register

from pipeyard import contract

VALID = """
name: p
image: img:1
outputs: [{dataset: d}]
"""


def errors(yaml_text: str) -> list[str]:
    with pytest.raises(contract.ContractError) as e:
        contract.parse_pipeline(yaml_text)
    return e.value.errors


def test_example_is_valid(example_yaml):
    spec = contract.parse_pipeline(example_yaml)
    assert spec.output_dataset == "transactions"
    assert [r.slug for r in spec.reports] == ["transactions-dashboard"]


def test_defaults():
    spec = contract.parse_pipeline(VALID)
    assert (spec.cpu, spec.memory, spec.timeout_seconds, spec.reports) == (256, 512, 600, [])


@pytest.mark.parametrize(
    ("yaml_text", "expected"),
    [
        ("- just\n- a list", "pipeline.yaml must be a mapping"),
        ("name: [unclosed", "not valid YAML"),
        ("image: i\noutputs: [{dataset: d}]", "name: is required"),
        ("name: p\noutputs: [{dataset: d}]", "image: is required"),
        ("name: p\nimage: i", "outputs: is required"),
        (
            "name: Bad Name\nimage: i\noutputs: [{dataset: d}]",
            "name: must be lowercase letters, digits and dashes, starting with a letter",
        ),
        ("name: p\nimage: i\noutputs: []", "outputs: needs at least 1, but has 0 entries"),
        (
            "name: p\nimage: i\noutputs: [{dataset: a}, {dataset: b}, {dataset: a}]",
            "outputs: a is listed more than once",
        ),
        (
            "name: p\nimage: i\noutputs: [{dataset: ../x}]",
            "outputs.0.dataset: must be lowercase letters, digits and underscores",
        ),
        (VALID + "cpu: 300", "cpu must be one of 256, 512, 1024, 2048, 4096"),
        (VALID + "cpu: 256\nmemory: 4096", "memory 4096 is not valid for cpu 256"),
        (
            VALID + "timeout_seconds: 0",
            "timeout_seconds: must be 1 or more",
        ),
        (
            VALID + "timeout_seconds: 99999",
            "timeout_seconds: must be 3000 or less",
        ),
        (VALID + "priority: high", "priority: is not a setting pipeyard knows"),
        (VALID + "reports: [{name: r, dataset: d}]", "reports.0.image: is required"),
        (VALID + "reports: [{name: r, image: i}]", "reports.0.dataset: is required"),
        (
            VALID + "reports: [{name: r, image: i, dataset: d, sql: select 1}]",
            "reports.0.sql: is not a setting pipeyard knows",
        ),
        (
            VALID + "reports: [{name: r, image: i, dataset: d, cpu: 256, memory: 4096}]",
            "reports.0: memory 4096 is not valid for cpu 256",
        ),
        (
            VALID + "reports: [{name: r, image: i, dataset: d, idle_timeout_seconds: 5}]",
            "reports.0.idle_timeout_seconds: must be 60 or more",
        ),
        (
            VALID + "reports: [{name: r, image: i, dataset: d, lifetime_seconds: 99999}]",
            "reports.0.lifetime_seconds: must be 3000 or less",
        ),
        (
            VALID + "reports: [{name: A b, image: i, dataset: d}, "
            "{name: a-B, image: i, dataset: d}]",
            "report names must be unique",
        ),
    ],
)
def test_clear_errors(yaml_text, expected):
    found = errors(yaml_text)
    assert any(expected in e for e in found), found


def test_all_errors_are_reported_together():
    assert len(errors("name: BAD\nimage: 'has space'\noutputs: []")) == 3


def test_api_returns_errors_as_a_list(client):
    response = register(client, "name: p\nimage: i\noutputs: [{dataset: d}]\ncpu: 300")
    assert response.status_code == 422
    assert response.json() == {
        "detail": ["cpu must be one of 256, 512, 1024, 2048, 4096 (Fargate CPU units)"]
    }
    assert client.get("/api/pipelines").json() == []


def test_manifest_validation():
    good = (
        '{"dataset": "d", "run_id": "r", "row_count": 1, '
        '"schema": [{"name": "a", "type": "INT"}], "created_at": "2026-01-01T00:00:00Z"}'
    )
    assert contract.parse_manifest(good, dataset="d", run_id="r").row_count == 1
    with pytest.raises(contract.ContractError, match="expected d/other"):
        contract.parse_manifest(good, dataset="d", run_id="other")
    with pytest.raises(contract.ContractError, match="row_count"):
        contract.parse_manifest(good.replace('"row_count": 1, ', ""), dataset="d", run_id="r")
    with pytest.raises(contract.ContractError, match="schema"):
        contract.parse_manifest(
            good.replace('[{"name": "a", "type": "INT"}]', "[]"), dataset="d", run_id="r"
        )


def test_keys_are_always_under_the_org_prefix():
    assert contract.pipeline_key("acme", "p") == "orgs/acme/pipelines/p/pipeline.yaml"
    assert contract.run_key("acme", "r1") == "orgs/acme/runs/r1.json"
    assert contract.output_prefix("acme", "d", "r1") == "orgs/acme/datasets/d/run=r1/"
    for bad in ("", "..", "a/b", "A", "acme/../other", "*"):
        with pytest.raises(ValueError, match="invalid org_id"):
            contract.org_prefix(bad)


EVERYTHING_WRONG = """
name: Bad Name
image: "my image"
cpu: 300
timeout_seconds: 0
priority: high
outputs: []
inputs: {dataset: a}
reports:
  - {name: A b, image: i, dataset: ../x, cpu: 256, memory: 4096, idle_timeout_seconds: 5}
  - {name: a-B, dataset: d, cpu: lots}
  - {name: "!!", image: i, dataset: d, lifetime_seconds: 99999}
"""


def test_one_answer_lists_every_problem_including_combinations():
    with pytest.raises(contract.ContractError) as e:
        contract.parse_pipeline(EVERYTHING_WRONG)
    text = "\n".join(e.value.errors)
    for expected in (
        "name: must be lowercase letters, digits and dashes",
        "image: must not contain spaces",
        "timeout_seconds: must be 1 or more",
        "priority: is not a setting pipeyard knows",
        "outputs: needs at least 1, but has 0 entries",
        "inputs: must be a list",
        "reports.0.dataset: must be lowercase letters, digits and underscores",
        "reports.0.idle_timeout_seconds: must be 60 or more",
        "reports.1.image: is required",
        "reports.1.cpu: must be a whole number",
        "reports.2.name: must contain at least one letter or digit",
        "reports.2.lifetime_seconds: must be 3000 or less",
        # Combinations, which the models only check once every single setting is valid.
        "cpu must be one of 256, 512, 1024, 2048, 4096",
        "reports.0: memory 4096 is not valid for cpu 256",
        "report names must be unique",
    ):
        assert expected in text, expected
    assert len(e.value.errors) == len(set(e.value.errors)) == 15


def test_combination_problems_are_not_repeated_when_they_are_the_only_ones():
    with pytest.raises(contract.ContractError) as e:
        contract.parse_pipeline(VALID + "cpu: 256\nmemory: 4096")
    assert e.value.errors == [
        "memory 4096 is not valid for cpu 256: use 512-2048 MiB in steps of 512"
    ]


LIBRARY_WORDING = re.compile(r"should|Input|Extra inputs|Value error|\^|\$|\\[dSw]|\{\d|\[a-z")


@pytest.mark.parametrize(
    "yaml_text",
    [
        EVERYTHING_WRONG,
        "name: 5\nimage: [a]\noutputs: {a: 1}",
        "name: p\nimage: i\noutputs: [d]\nreports: r",
        "name: p\nimage: i\noutputs: [{dataset: d}]\ncpu: 1.5\nmemory: true\ntimeout_seconds: soon",
        "name: " + "p" * 80 + "\nimage: " + "i" * 300 + "\noutputs: [{dataset: d}]",
        VALID + "reports: [{name: '', image: i, dataset: d}, {name: " + "n" * 90 + "}]",
    ],
)
def test_no_pattern_or_library_wording_reaches_a_person(yaml_text):
    with pytest.raises(contract.ContractError) as e:
        contract.parse_pipeline(yaml_text)
    for message in e.value.errors:
        assert not LIBRARY_WORDING.search(message), message
