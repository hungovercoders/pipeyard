"""Roles within an org: with a role claim configured, only editors may change things."""

import dataclasses
import html

import jwt
import pytest
from conftest import register
from fastapi.testclient import TestClient
from test_dataquality import contract_yaml
from test_oidc import oidc, provider, sign_in  # noqa: F401 - fixtures

from pipeyard.app import COOKIE, create_app
from pipeyard.auth import Auth

P = "/api/pipelines/fake-transactions"
YAML = {"Content-Type": "application/yaml"}
SAVE = "20260101t000000000000z"
RUN = "20260101t000000z-00000000"

# Every route that changes something, as (method, path).
PROTECTED = [
    ("post", "/api/pipelines"),
    ("delete", P),
    ("post", f"{P}/runs"),
    ("delete", f"/api/runs/{RUN}"),
    ("delete", "/api/datasets/transactions"),
    ("put", "/api/datasets/transactions/contract"),
    ("delete", "/api/datasets/transactions/contract"),
    ("post", f"/api/datasets/transactions/contract/history/{SAVE}/restore"),
    ("post", "/register"),
    ("post", "/pipelines/fake-transactions/runs"),
    ("post", "/pipelines/fake-transactions/delete"),
    ("post", f"/pipelines/fake-transactions/runs/{RUN}/delete"),
    ("post", "/datasets/transactions/delete"),
    ("post", "/datasets/transactions/contract"),
]
# What a viewer can still do: look at everything, and open (start) or stop a report.
READABLE = [
    "/api/pipelines", P, f"{P}/runs", "/api/datasets", "/api/lineage",
    "/api/datasets/transactions/lineage", "/api/datasets/transactions/contract/history",
    f"{P}/reports/transactions-dashboard", "/api/openapi.json",
    "/pipelines", "/pipelines/fake-transactions", "/datasets", "/datasets/transactions",
    "/datasets/transactions/contract", "/lineage", "/register?pipeline=fake-transactions",
]  # fmt: skip


@pytest.fixture
def people(settings, storage, runner, org):
    """(editor, viewer): two clients of one app and one org, with a role claim configured."""
    configured = dataclasses.replace(settings, role_claim="groups")
    app, auth = create_app(configured, runner), Auth(configured)

    def client(roles: list[str]) -> TestClient:
        c = TestClient(app, follow_redirects=False)
        c.headers["Authorization"] = f"Bearer {auth.dev_token(org, roles=roles)}"
        return c

    return client(["staff", "editor"]), client(["staff"])


@pytest.mark.parametrize(("method", "path"), PROTECTED)
def test_a_viewer_cannot_change_anything(people, example_yaml, method, path):
    editor, viewer = people
    register(editor, example_yaml)
    refused = viewer.request(method, path, content=example_yaml, headers=YAML)
    assert refused.status_code == 403, refused.text
    said = html.unescape(refused.text)  # the UI's routes answer with a page
    assert "can look at org" in said and "'editor' role" in said
    # and nothing happened
    assert [p["name"] for p in editor.get("/api/pipelines").json()] == ["fake-transactions"]
    assert editor.get(f"{P}/runs").json() == []


@pytest.mark.parametrize(("method", "path"), PROTECTED)
def test_an_editor_is_not_refused(people, example_yaml, method, path):
    editor, _ = people
    register(editor, example_yaml)
    answer = editor.request(method, path, content=example_yaml, headers=YAML)
    assert answer.status_code not in (401, 403), answer.text


def test_the_protected_list_is_every_route_that_changes_something(app):
    """A new POST, PUT or DELETE route must be added to one list or the other."""
    open_to_viewers = {
        ("post", "/login"), ("post", "/dev/token"),
        ("post", "/api/pipelines/{name}/reports/{slug}/start"),
        ("post", "/api/pipelines/{name}/reports/{slug}/stop"),
        ("post", "/pipelines/{name}/reports/{slug}/start"),
        ("post", "/pipelines/{name}/reports/{slug}/stop"),
        ("post", "/api/datasets/{dataset}/contract/recheck"),  # reports; changes nothing
        ("post", "/datasets/{dataset}/contract/recheck"),
    }  # fmt: skip
    changing = {
        (m.lower(), r.path)
        for r in app.routes
        for m in getattr(r, "methods", None) or ()
        if m in ("POST", "PUT", "DELETE", "PATCH") and not r.path.startswith("/apps/")
    }
    protected = {
        (m, p.replace("fake-transactions", "{name}").replace("transactions", "{dataset}")
         .replace(RUN, "{run_id}").replace(SAVE, "{save_id}"))
        for m, p in PROTECTED
    }  # fmt: skip
    assert changing == protected | open_to_viewers


def test_a_viewer_can_look_at_everything_and_open_reports(people, example_yaml):
    editor, viewer = people
    register(editor, example_yaml)
    run = editor.post(f"{P}/runs").json()
    editor.get(f"/api/runs/{run['run_id']}")
    put = editor.put("/api/datasets/transactions/contract", content=contract_yaml(), headers=YAML)
    assert put.status_code == 200
    for path in [*READABLE, f"/api/runs/{run['run_id']}", f"/api/runs/{run['run_id']}/logs"]:
        assert viewer.get(path).status_code == 200, path
    report = f"{P}/reports/transactions-dashboard"
    assert viewer.post(f"{report}/start").status_code == 200
    assert viewer.post(f"{report}/stop").status_code == 200
    assert viewer.post("/api/datasets/transactions/contract/recheck").json()["checked"] == 1


def test_a_viewer_is_not_offered_what_they_cannot_do(people, example_yaml):
    editor, viewer = people
    register(editor, example_yaml)
    run = editor.post(f"{P}/runs").json()
    editor.get(f"/api/runs/{run['run_id']}")
    offered = {
        "/pipelines": ["Register pipeline"],
        "/pipelines/fake-transactions": ["Trigger run", ">Delete<", "Edit YAML"],
        "/datasets/transactions": [">Delete<", "Add a data contract"],
        "/register?pipeline=fake-transactions": ["Save pipeline"],
        "/datasets/transactions/contract": ["Save contract"],
    }
    for path, labels in offered.items():
        mine, theirs = editor.get(path).text, viewer.get(path).text
        for label in labels:
            assert label in mine and label not in theirs, (path, label)
        assert "view only" in theirs and "view only" not in mine
    assert "View YAML" in viewer.get("/pipelines/fake-transactions").text
    assert "not change it" in viewer.get("/register?pipeline=fake-transactions").text


CLAIMS = [
    (["editor"], "editor"),
    (["staff", "editor"], "editor"),
    ("editor", "editor"),
    ("staff editor", "editor"),
    ("staff,editor", "editor"),
    (["staff"], "viewer"),
    (["Editor"], "viewer"),  # exact match only
    (["editors"], "viewer"),
    ("", "viewer"),
    (None, "viewer"),
    ({"editor": True}, "viewer"),
    (7, "viewer"),
]


@pytest.mark.parametrize(("held", "role"), CLAIMS)
def test_reading_the_role_claim(settings, held, role):
    auth = Auth(dataclasses.replace(settings, role_claim="groups"))
    assert auth.role({"groups": held} if held is not None else {}) == role


def test_roles_are_off_unless_a_claim_is_named(settings, client, example_yaml):
    assert Auth(settings).role({}) == "editor"
    assert register(client, example_yaml).status_code == 201  # the default: as it always was
    assert "view only" not in client.get("/pipelines").text


def test_the_claim_and_the_role_name_are_configurable(settings, runner, org, example_yaml):
    configured = dataclasses.replace(settings, role_claim="roles", editor_role="data-engineer")
    auth, client = Auth(configured), TestClient(create_app(configured, runner))
    client.headers["Authorization"] = f"Bearer {auth.dev_token(org, roles=['data-engineer'])}"
    assert register(client, example_yaml).status_code == 201
    client.headers["Authorization"] = f"Bearer {auth.dev_token(org, roles=['editor'])}"
    refused = client.post(f"{P}/runs")
    assert refused.status_code == 403 and "'data-engineer' role" in refused.text


def test_the_dev_token_can_be_asked_for_as_a_viewer(settings, runner):
    configured = dataclasses.replace(settings, role_claim="groups")
    client = TestClient(create_app(configured, runner))
    for query, expected in (("", 201), ("?role=viewer", 403)):
        token = client.post(f"/dev/token{query}").json()["token"]
        answer = client.post(
            "/api/pipelines",
            content="name: p\nimage: img:1\noutputs: [{dataset: d}]\n",
            headers={**YAML, "Authorization": f"Bearer {token}"},
        )
        assert answer.status_code == expected
    client.delete("/api/pipelines/p", headers={"Authorization": f"Bearer {token}"})


def test_roles_through_a_sign_in_provider(oidc, provider, example_yaml):  # noqa: F811
    provider.claims = {"org_id": "acme", "groups": ["editor"]}
    editor = oidc(role_claim="groups")
    sign_in(editor, provider)
    session = jwt.decode(editor.cookies[COOKIE], options={"verify_signature": False})
    assert session["role"] == "editor"
    assert register(editor, example_yaml).status_code == 201

    provider.claims = {"org_id": "acme", "groups": ["staff"]}
    viewer = TestClient(editor.app, follow_redirects=False)
    sign_in(viewer, provider)
    assert (
        jwt.decode(viewer.cookies[COOKIE], options={"verify_signature": False})["role"] == "viewer"
    )
    assert viewer.get("/api/pipelines").status_code == 200
    assert viewer.post(f"{P}/runs").status_code == 403
    # An API client's own ID token is read the same way.
    as_viewer = {"Authorization": f"Bearer {provider.id_token()}"}
    assert TestClient(editor.app).post(f"{P}/runs", headers=as_viewer).status_code == 403
    as_editor = {"Authorization": f"Bearer {provider.id_token(groups=['editor'])}"}
    assert TestClient(editor.app).post(f"{P}/runs", headers=as_editor).status_code == 201
    editor.delete("/api/datasets/transactions")
    editor.delete(P)


def test_a_session_from_before_roles_were_turned_on_is_a_viewer(oidc, provider):  # noqa: F811
    """Its role is unknown, so it gets the lesser one until the person signs in again."""
    provider.claims = {"org_id": "acme", "groups": ["editor"]}
    before = oidc(session_secret="s" * 48)
    sign_in(before, provider)
    after = oidc(session_secret="s" * 48, role_claim="other")
    after.cookies.set(COOKIE, before.cookies[COOKIE])
    assert after.get("/api/pipelines").status_code == 200
    assert after.post(f"{P}/runs").status_code == 403


def test_stack_passes_the_role_settings():
    from test_aws_mode import _control_plane_env, _stack

    env = _control_plane_env(_stack())
    assert (env["PIPEYARD_ROLE_CLAIM"], env["PIPEYARD_EDITOR_ROLE"]) == ("", "editor")
    env = _control_plane_env(_stack(role_claim="cognito:groups", editor_role="admins"))
    assert (env["PIPEYARD_ROLE_CLAIM"], env["PIPEYARD_EDITOR_ROLE"]) == ("cognito:groups", "admins")
