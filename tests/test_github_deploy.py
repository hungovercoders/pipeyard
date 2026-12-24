"""Deploying from a GitHub Actions workflow: the job's own identity, and a list of repositories."""

import dataclasses
import json
import time
from pathlib import Path

import pytest
import yaml
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from test_oidc import provider  # noqa: F401 - the stand-in issuer, here playing GitHub

from pipeyard import cli
from pipeyard.app import create_app
from pipeyard.auth import Auth, parse_deployers

YAML = {"Content-Type": "application/yaml"}
P = "/api/pipelines/fake-transactions"
REPO = "acme-co/orders"


def configured(settings, provider, deployers: dict):  # noqa: F811
    return dataclasses.replace(
        settings, github_issuer=provider.issuer, github_deployers=json.dumps(deployers)
    )


@pytest.fixture
def github(settings, runner, provider, org):  # noqa: F811
    """make(deployers=None) -> (app, token): an app that trusts the stand-in, and a way to
    mint the token a workflow in a repository would present."""

    def make(deployers: dict | None = None):
        chosen = {REPO: {"org": org}} if deployers is None else deployers
        app = create_app(configured(settings, provider, chosen), runner)

        def token(repository: str = REPO, ref: str = "refs/heads/main", **claims) -> str:
            base = {"aud": "pipeyard", "repository": repository, "ref": ref, "org_id": "evil"}
            return provider.id_token(**(base | claims))

        return app, token

    return make


def as_workflow(app, token: str) -> TestClient:
    return TestClient(app, headers={"Authorization": f"Bearer {token}"})


def as_person(app, settings, org: str) -> TestClient:
    token = Auth(settings).dev_token(org)
    return TestClient(app, headers={"Authorization": f"Bearer {token}"})


def test_a_listed_repository_deploys_and_runs_with_no_secret(github, settings, org, example_yaml):
    app, token = github()
    workflow = as_workflow(app, token())
    assert workflow.post("/api/pipelines", content=example_yaml, headers=YAML).status_code == 201
    run = workflow.post(f"{P}/runs")
    assert run.status_code == 201
    assert workflow.get(f"/api/runs/{run.json()['run_id']}").json()["status"] == "succeeded"
    # It landed in the org the list names, whatever the token itself may claim.
    person = as_person(app, settings, org)
    assert [p["name"] for p in person.get("/api/pipelines").json()] == ["fake-transactions"]
    assert as_person(app, settings, "evil").get("/api/pipelines").json() == []


def test_a_repository_that_is_not_listed_is_refused(github, example_yaml):
    app, token = github()
    refused = as_workflow(app, token("someone/else")).post(
        "/api/pipelines", content=example_yaml, headers=YAML
    )
    assert refused.status_code == 401
    assert refused.json()["detail"] == "the repository 'someone/else' is not allowed to deploy here"
    assert as_workflow(app, token("Acme-Co/Orders")).get("/api/pipelines").status_code == 200


def test_with_no_list_github_tokens_mean_nothing(github, example_yaml):
    app, token = github({})
    assert as_workflow(app, token()).get("/api/pipelines").status_code == 401


def test_a_repository_can_be_held_to_one_branch(github, org, example_yaml):
    app, token = github({REPO: {"org": org, "ref": "refs/heads/main"}})
    assert as_workflow(app, token()).get("/api/pipelines").status_code == 200
    branch = as_workflow(app, token(ref="refs/heads/try-something")).get("/api/pipelines")
    assert branch.status_code == 401
    assert "from refs/heads/main only, not from refs/heads/try-something" in branch.json()["detail"]
    assert as_workflow(app, token(ref="refs/pull/7/merge")).get("/api/pipelines").status_code == 401


def test_a_repository_can_be_held_to_its_own_pipelines(github, settings, org, example_yaml):
    app, token = github({REPO: {"org": org, "pipelines": ["orders", "orders-*"]}})
    workflow = as_workflow(app, token())
    refused = workflow.post("/api/pipelines", content=example_yaml, headers=YAML)
    assert refused.status_code == 403
    assert refused.json()["detail"] == (
        "this repository may not deploy the pipeline 'fake-transactions'"
    )
    for name in ("orders", "orders-eu"):
        text = example_yaml.replace("name: fake-transactions", f"name: {name}")
        assert workflow.post("/api/pipelines", content=text, headers=YAML).status_code == 201

    # Someone else's pipeline in the same org: it cannot be started from this repository.
    as_person(app, settings, org).post("/api/pipelines", content=example_yaml, headers=YAML)
    assert workflow.post(f"{P}/runs").status_code == 403
    assert workflow.post("/api/pipelines/orders/runs").status_code == 201


CANNOT = [
    ("delete", P),
    ("delete", "/api/datasets/transactions"),
    ("put", "/api/datasets/transactions/contract"),
    ("delete", "/api/datasets/transactions/contract"),
    ("post", "/register"),
    ("post", "/pipelines/fake-transactions/runs"),
    ("post", "/pipelines/fake-transactions/delete"),
]


@pytest.mark.parametrize(("method", "path"), CANNOT)
def test_a_workflow_can_deploy_and_run_and_nothing_else(github, example_yaml, method, path):
    app, token = github()
    workflow = as_workflow(app, token())
    workflow.post("/api/pipelines", content=example_yaml, headers=YAML)
    refused = workflow.request(method, path, content=example_yaml, headers=YAML)
    assert refused.status_code == 403 and "nothing else" in refused.text
    assert workflow.get(P).status_code == 200  # it may look


OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
BAD = {
    "for another audience": {"aud": "https://github.com/acme-co"},
    "expired": {"exp": int(time.time()) - 10},
    "signed by someone else": {"signing_key": OTHER_KEY},
    "no repository": {"repository": None},
}


@pytest.mark.parametrize("name", BAD)
def test_bad_github_tokens_are_refused(github, name):
    app, token = github()
    assert as_workflow(app, token(**BAD[name])).get("/api/pipelines").status_code == 401


def test_a_token_from_elsewhere_naming_a_listed_repository_is_refused(github, settings):
    """Only the configured issuer's keys count: saying "repository" proves nothing."""
    app, _ = github()
    import jwt

    claims = {"iss": "https://evil.example", "aud": "pipeyard", "repository": REPO,
              "exp": int(time.time()) + 60}  # fmt: skip
    evil = jwt.encode(claims, OTHER_KEY, algorithm="RS256", headers={"kid": "k1"})
    assert as_workflow(app, evil).get("/api/pipelines").status_code == 401


WRONG = [
    ("{", "is not valid JSON"),
    ("[]", "must be a mapping"),
    ('{"orders": {"org": "acme"}}', "a repository is written owner/name"),
    ('{"a/b": {}}', 'needs "org"'),
    ('{"a/b": {"org": "Not An Org"}}', 'needs "org"'),
    ('{"a/b": {"org": "acme", "branch": "main"}}', "does not understand branch"),
    ('{"a/b": {"org": "acme", "pipelines": "orders"}}', '"pipelines" is a list'),
    ('{"a/b": {"org": "acme", "ref": "main"}}', '"ref" is a full ref'),
]


@pytest.mark.parametrize(("text", "message"), WRONG)
def test_a_list_that_is_wrong_stops_pipeyard_starting(settings, runner, text, message):
    with pytest.raises(ValueError, match=message):
        parse_deployers(text)
    with pytest.raises(ValueError, match=message):
        create_app(dataclasses.replace(settings, github_deployers=text), runner)


def test_reading_the_list():
    assert parse_deployers("") == {} and parse_deployers("  ") == {}
    found = parse_deployers(
        '{"Acme/Orders": {"org": "acme", "pipelines": ["o-*"]}, "a/b": {"org": "x"}}'
    )
    assert found == {
        "acme/orders": {"org": "acme", "pipelines": ("o-*",), "ref": None},
        "a/b": {"org": "x", "pipelines": ("*",), "ref": None},
    }


# --- the command ---------------------------------------------------------------------------


@pytest.fixture
def command(github, monkeypatch, tmp_path, example_yaml, capsys):
    """run(*args) -> (exit code, what it printed, what it complained of)."""
    app, token = github()
    monkeypatch.setattr(cli.httpx, "Client", lambda **kw: TestClient(app, headers=kw["headers"]))
    for name in ("PIPEYARD_TOKEN", "PIPEYARD_URL", "ACTIONS_ID_TOKEN_REQUEST_URL"):
        monkeypatch.delenv(name, raising=False)
    file = tmp_path / "pipeline.yaml"
    file.write_text(example_yaml)

    def run(*args: str):
        code = cli.main(
            ["deploy", str(file), "--url", "http://pipeyard.test", "--poll", "0", *args]
        )
        printed = capsys.readouterr()
        return code, printed.out, printed.err

    run.token, run.file = token, file
    return run


def test_the_command_deploys_and_runs(command):
    code, out, _ = command("--token", command.token())
    assert (code, out) == (0, "deployed fake-transactions\n")
    code, out, _ = command("--token", command.token(), "--wait")
    assert code == 0 and "started run " in out and "succeeded: 30 rows" in out


def test_the_command_says_what_is_wrong_and_fails(command, runner):
    command.file.write_text("name: Not Valid\nimage: img:1\n")
    code, _, err = command("--token", command.token())
    assert code == 1 and "was not deployed (422)" in err
    assert "  - name: must be lowercase letters" in err and "  - outputs: is required" in err

    code, _, err = command("--token", command.token("someone/else"))
    assert code == 1 and "is not allowed to deploy here" in err

    code, _, err = command()  # no token and not in a CI job
    assert code == 1 and "permissions: id-token: write" in err


def test_a_run_that_fails_fails_the_command(command, runner, example_yaml):
    command.file.write_text(example_yaml)
    runner.behaviour = "exit1"
    code, _, err = command("--token", command.token(), "--wait")
    assert code == 1 and "failed:" in err


def test_in_a_github_job_the_command_uses_the_jobs_own_identity(command, monkeypatch):
    asked = {}

    class Answer:
        def raise_for_status(self): ...

        def json(self):
            return {"value": command.token()}

    def get(url, params, headers, timeout):
        asked.update(url=url, params=params, headers=headers)
        return Answer()

    monkeypatch.setattr(cli.httpx, "get", get)
    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_URL", "https://actions.example/token?x=1")
    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "job-secret")
    code, out, _ = command("--audience", "pipeyard")
    assert (code, out) == (0, "deployed fake-transactions\n")
    assert asked == {
        "url": "https://actions.example/token?x=1",
        "params": {"audience": "pipeyard"},
        "headers": {"Authorization": "bearer job-secret"},
    }


def test_the_action_is_well_formed():
    action = yaml.safe_load((Path(__file__).parent.parent / "action.yml").read_text())
    assert action["runs"]["using"] == "composite"
    assert set(action["inputs"]) == {"url", "file", "run", "audience"}
    assert action["inputs"]["url"]["required"] is True
    script = action["runs"]["steps"][0]["run"]
    assert "ACTIONS_ID_TOKEN_REQUEST_URL" in script and "::add-mask::" in script
    assert "${{" not in script  # inputs reach the script as environment, never as text in it


def test_stack_passes_the_list_of_repositories():
    from test_aws_mode import _control_plane_env, _stack

    assert _control_plane_env(_stack())["PIPEYARD_GITHUB_DEPLOYERS"] == ""
    listed = '{"acme-co/orders": {"org": "acme"}}'
    env = _control_plane_env(_stack(github_deployers=listed))
    assert env["PIPEYARD_GITHUB_DEPLOYERS"] == listed
