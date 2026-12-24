"""The published schemas in schemas/ match the code, and say what the code enforces."""

import importlib.util
import json
from pathlib import Path

import pytest
import yaml

from pipeyard import contract

ROOT = Path(__file__).parent.parent
spec = importlib.util.spec_from_file_location("schemas_script", ROOT / "scripts" / "schemas.py")
schemas_script = importlib.util.module_from_spec(spec)
spec.loader.exec_module(schemas_script)


@pytest.mark.parametrize("name", ["pipeline.schema.json", "openapi.json"])
def test_committed_schemas_match_the_code(app, name):
    committed = (ROOT / "schemas" / name).read_text()
    assert committed == schemas_script.documents(app)[name], (
        f"schemas/{name} is out of date: run `task schemas` and commit the result"
    )


def test_pipeline_schema_says_what_registration_enforces():
    schema = contract.pipeline_json_schema()
    assert schema["$id"] == contract.SCHEMA_URL
    assert schema["required"] == ["name", "image", "outputs"]
    assert schema["additionalProperties"] is False  # a misspelt key is flagged in the editor
    props = schema["properties"]
    assert props["name"]["pattern"] == contract.PIPELINE_NAME
    assert (props["timeout_seconds"]["minimum"], props["timeout_seconds"]["maximum"]) == (1, 3000)
    assert (props["outputs"]["minItems"], props["outputs"]["maxItems"]) == (1, 20)
    assert all("description" in p for p in props.values())
    report = schema["$defs"]["Report"]
    assert report["required"] == ["name", "image", "dataset"]
    assert all("description" in p for p in report["properties"].values())


def test_the_example_points_its_editor_at_the_schema(example_yaml):
    first = example_yaml.splitlines()[0]
    assert first == f"# yaml-language-server: $schema={contract.SCHEMA_URL}"
    assert contract.parse_pipeline(example_yaml).name == "fake-transactions"
    assert set(yaml.safe_load(example_yaml)) <= set(contract.pipeline_json_schema()["properties"])


def test_openapi_is_served_only_with_a_token(client, client_for):
    assert client_for(None).get("/api/openapi.json").status_code == 401
    doc = client.get("/api/openapi.json").json()
    assert doc["info"]["title"] == "pipeyard API"
    assert doc["security"] == [{"token": []}]
    assert "/api/pipelines/{name}/runs" in doc["paths"]
    assert all(path.startswith("/api/") for path in doc["paths"])  # no UI, no report proxy
    assert doc == json.loads((ROOT / "schemas" / "openapi.json").read_text())


def test_the_generated_docs_pages_stay_off(client):
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 404
