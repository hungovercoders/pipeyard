"""The built-in dev secret is public, so with it pipeyard only answers its own machine."""

import dataclasses

import pytest
from fastapi.testclient import TestClient

from pipeyard.app import create_app
from pipeyard.config import DEV_SECRET, Settings


@pytest.fixture
def builtin(settings, storage, runner):
    assert Settings(mode="local").dev_secret == DEV_SECRET  # what you get out of the box
    return create_app(dataclasses.replace(settings, dev_secret=DEV_SECRET), runner)


@pytest.mark.parametrize("address", ["127.0.0.1", "::1", "127.0.0.9"])
def test_this_machine_is_answered(builtin, address):
    client = TestClient(builtin, client=(address, 50000), follow_redirects=False)
    token = client.post("/dev/token").json()["token"]
    assert client.get("/api/pipelines", headers={"Authorization": f"Bearer {token}"}).json() == []
    assert client.get("/healthz").status_code == 200


@pytest.mark.parametrize("address", ["10.0.0.5", "192.168.1.20", "203.0.113.7", "2001:db8::1", "x"])
def test_anyone_else_is_refused_before_anything_runs(builtin, address):
    client = TestClient(builtin, client=(address, 50000), follow_redirects=False)
    for method, path in [
        ("post", "/dev/token"),
        ("get", "/login"),
        ("get", "/api/pipelines"),
        ("get", "/healthz"),
        ("get", "/apps/p/r/"),
    ]:
        response = getattr(client, method)(path)
        assert response.status_code == 403, path
        assert "PIPEYARD_DEV_SECRET" in response.text


def test_a_forged_token_from_elsewhere_gets_nowhere(builtin, settings):
    import jwt

    forged = jwt.encode({"org_id": "victim", "exp": 9999999999}, DEV_SECRET, algorithm="HS256")
    remote = TestClient(builtin, client=("10.0.0.5", 50000))
    response = remote.get("/api/pipelines", headers={"Authorization": f"Bearer {forged}"})
    assert response.status_code == 403


def test_websockets_from_elsewhere_are_closed(builtin):
    from starlette.websockets import WebSocketDisconnect

    remote = TestClient(builtin, client=("10.0.0.5", 50000))
    with pytest.raises(WebSocketDisconnect) as e, remote.websocket_connect("/apps/p/r/ws"):
        pass
    assert e.value.code == 1008


def test_your_own_secret_serves_everyone(settings, storage, runner):
    app = create_app(dataclasses.replace(settings, dev_secret="my-own-secret-" + "x" * 32), runner)
    remote = TestClient(app, client=("10.0.0.5", 50000))
    assert remote.post("/dev/token").status_code == 200


def test_real_sign_in_is_not_affected(settings, storage, runner):
    """With a sign-in provider configured, the dev secret is not what guards the door."""
    oidc = dataclasses.replace(
        settings,
        dev_secret=DEV_SECRET,
        oidc_issuer="https://id.example.com",
        oidc_client_id="pipeyard",
        session_secret="s" * 32,
    )
    remote = TestClient(create_app(oidc, runner), client=("10.0.0.5", 50000))
    assert remote.get("/healthz").status_code == 200
