"""Sessions are renewed while someone is active, up to a limit; sign-out reaches the provider."""

import time
from urllib.parse import parse_qs, urlparse

import jwt
from conftest import register
from fastapi.testclient import TestClient
from test_oidc import CLIENT_ID, oidc, provider, sign_in  # noqa: F401 - fixtures

from pipeyard.app import COOKIE

SECOND = 1 / 3600  # of an hour
REPORT = "/api/pipelines/fake-transactions/reports/transactions-dashboard"
APP = "/apps/fake-transactions/transactions-dashboard/"


def session(client) -> dict:
    return jwt.decode(client.cookies[COOKIE], options={"verify_signature": False})


def test_a_session_is_renewed_once_it_is_past_half_its_life(oidc, provider):  # noqa: F811
    client = oidc(session_hours=4 * SECOND)
    sign_in(client, provider)
    first = session(client)
    assert first["auth_time"] == first["iat"]

    fresh = client.get("/api/pipelines")
    assert fresh.status_code == 200 and "set-cookie" not in fresh.headers  # plenty left

    time.sleep(2.2)
    renewed = client.get("/api/pipelines")
    cookie = renewed.headers["set-cookie"]
    assert cookie.startswith(f"{COOKIE}=") and "HttpOnly" in cookie and "SameSite=lax" in cookie
    second = session(client)
    assert second["exp"] > first["exp"] and second["auth_time"] == first["auth_time"]
    assert (second["org_id"], second["sub"]) == (first["org_id"], first["sub"])

    time.sleep(2.2)  # past when the first session would have ended
    assert client.get("/api/pipelines").status_code == 200


def test_an_idle_session_still_ends(oidc, provider):  # noqa: F811
    client = oidc(session_hours=1 * SECOND)
    sign_in(client, provider)
    time.sleep(1.2)
    gone = client.get("/api/pipelines")
    assert gone.status_code == 401 and "set-cookie" not in gone.headers  # too late to renew


def test_renewal_stops_at_the_limit_and_the_provider_is_asked_again(oidc, provider):  # noqa: F811
    client = oidc(session_hours=2 * SECOND, session_max_hours=3 * SECOND)
    sign_in(client, provider)
    began = session(client)["auth_time"]
    time.sleep(1.2)
    assert client.get("/api/pipelines").status_code == 200
    assert session(client)["exp"] == began + 3  # renewed, but only up to the limit
    time.sleep(1)
    assert "set-cookie" not in client.get("/api/pipelines").headers  # nothing more to give
    time.sleep(1.2)
    assert client.get("/api/pipelines").status_code == 401
    assert client.get("/pipelines").headers["location"].startswith("/login")


def test_an_open_report_keeps_its_session_alive(oidc, provider, example_yaml):  # noqa: F811
    client = oidc(session_hours=3 * SECOND)
    sign_in(client, provider)
    register(client, example_yaml)
    run = client.post("/api/pipelines/fake-transactions/runs").json()
    client.get(f"/api/runs/{run['run_id']}")
    client.post(f"{REPORT}/start")
    assert client.get(REPORT).json()["status"] == "running"

    for _ in range(3):  # nine seconds of a report asking for things: three sessions' worth
        time.sleep(1.7)
        assert client.get(APP).status_code == 200  # the report's own request, via the proxy
    assert client.get("/api/pipelines").status_code == 200
    client.post(f"{REPORT}/stop")
    client.delete("/api/datasets/transactions")
    client.delete("/api/pipelines/fake-transactions")


def test_only_pipeyards_own_sessions_are_renewed(oidc, provider, client):  # noqa: F811
    browser = oidc(session_hours=2 * SECOND)
    as_api = {"Authorization": f"Bearer {provider.id_token()}"}  # the provider's own token
    stranger = TestClient(browser.app, cookies={COOKIE: "not-a-session"})
    time.sleep(1.2)
    assert "set-cookie" not in TestClient(browser.app).get("/api/pipelines", headers=as_api).headers
    assert "set-cookie" not in stranger.get("/api/pipelines").headers
    assert "set-cookie" not in client.get("/api/pipelines").headers  # dev sign-in: no sessions


def test_signing_out_is_not_undone_by_a_renewal(oidc, provider):  # noqa: F811
    client = oidc(session_hours=2 * SECOND)
    sign_in(client, provider)
    time.sleep(1.2)  # due a renewal
    out = client.get("/logout")
    assert COOKIE not in client.cookies and out.headers["set-cookie"].count(f"{COOKIE}=") == 1
    assert client.get("/api/pipelines").status_code == 401


def test_signing_out_ends_the_providers_session_where_it_can(oidc, provider):  # noqa: F811
    provider.also_offers = {"end_session_endpoint": provider.issuer + "/logout"}
    client = oidc()
    sign_in(client, provider)
    out = client.get("/logout")
    assert COOKIE not in client.cookies
    target = urlparse(out.headers["location"])
    assert out.headers["location"].startswith(provider.issuer + "/logout?")
    assert parse_qs(target.query) == {
        "client_id": [CLIENT_ID],
        "post_logout_redirect_uri": ["http://testserver/login?signed_out=true"],
    }
    # The provider sends the browser back to the signed-out page, not into a new sign-in.
    back = client.get("/login?signed_out=true")
    assert back.status_code == 200 and "You are signed out" in back.text


def test_signing_out_uses_the_public_address_when_one_is_set(oidc, provider):  # noqa: F811
    provider.also_offers = {"end_session_endpoint": provider.issuer + "/logout?realm=a"}
    client = oidc(public_url="https://pipeyard.example.com/")
    sign_in(client, provider)
    where = client.get("/logout").headers["location"]
    assert where.startswith(provider.issuer + f"/logout?realm=a&client_id={CLIENT_ID}&")
    assert parse_qs(urlparse(where).query)["post_logout_redirect_uri"] == [
        "https://pipeyard.example.com/login?signed_out=true"
    ]
