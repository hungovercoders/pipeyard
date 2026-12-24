"""Who is calling, and for which org. The org is only ever read from a verified token.

There are three ways to sign in, chosen by configuration:

  oidc     Any OpenID Connect provider (Okta, Entra ID, Keycloak, Google, Cognito's hosted
           UI...). The browser is sent to the provider and comes back with a code
           (authorization code flow with PKCE); pipeyard never sees a password. Used
           whenever ``PIPEYARD_OIDC_ISSUER`` is set.
  cognito  A username/password form checked against a Cognito user pool. The fallback in
           AWS when there is no HTTPS address for a provider to redirect back to.
  dev      Local only: everyone is signed in as one org. No passwords, no provider.

API callers send ``Authorization: Bearer <token>``: an ID token from the provider (oidc,
cognito) or a dev token. Browsers hold a cookie: in oidc mode a session token that pipeyard
signs itself after a successful sign-in, otherwise the same token an API caller would send.
"""

import base64
import hashlib
import json
import secrets
import time
from dataclasses import dataclass
from typing import NamedTuple
from urllib.parse import urlencode

import boto3
import httpx
import jwt
from botocore.exceptions import ClientError

from .config import Settings
from .contract import ORG_ID_RE

COGNITO_ORG_CLAIM = "custom:org_id"
ORG_CLAIM = COGNITO_ORG_CLAIM  # what dev tokens and Cognito tokens call the org
COOKIE = "pipeyard_token"
LOGIN_COOKIE = "pipeyard_login"  # carries one sign-in attempt to the provider and back
SESSION = "pipeyard-session"
LOGIN = "pipeyard-login"
# Providers sign ID tokens with a private key. Shared-secret algorithms are never accepted
# for them, so a token signed with something an attacker knows cannot pass as one.
PROVIDER_ALGORITHMS = ["RS256", "RS384", "RS512", "ES256", "ES384", "PS256"]


class AuthError(Exception):
    pass


@dataclass(frozen=True)
class LoginAttempt:
    state: str
    nonce: str
    verifier: str
    next: str


class Identity(NamedTuple):
    """Who a token is for. ``pipelines`` limits a deployer to names matching these patterns."""

    org_id: str
    role: str  # editor, viewer, or deployer (a repository's workflow)
    pipelines: tuple[str, ...] | None = None


def parse_deployers(text: str) -> dict[str, dict]:
    """The repositories allowed to deploy, from PIPEYARD_GITHUB_DEPLOYERS. Raises ValueError."""
    if not text.strip():
        return {}
    try:
        raw = json.loads(text)
    except ValueError as e:
        raise ValueError(f"PIPEYARD_GITHUB_DEPLOYERS is not valid JSON: {e}") from e
    if not isinstance(raw, dict):
        raise ValueError('PIPEYARD_GITHUB_DEPLOYERS must be a mapping: {"owner/repo": {...}}')
    out = {}
    for repo, entry in raw.items():
        where = f"PIPEYARD_GITHUB_DEPLOYERS['{repo}']"
        if repo.count("/") != 1 or not all(repo.split("/")):
            raise ValueError(f"{where}: a repository is written owner/name")
        if not isinstance(entry, dict) or not ORG_ID_RE.fullmatch(str(entry.get("org", ""))):
            raise ValueError(f'{where}: needs "org", the org it deploys to')
        unknown = set(entry) - {"org", "pipelines", "ref"}
        if unknown:
            raise ValueError(f"{where}: does not understand {', '.join(sorted(unknown))}")
        patterns = entry.get("pipelines", ["*"])
        if not isinstance(patterns, list) or not all(isinstance(p, str) and p for p in patterns):
            raise ValueError(f'{where}: "pipelines" is a list of names or patterns like "orders-*"')
        ref = entry.get("ref")
        if ref is not None and not (isinstance(ref, str) and ref.startswith("refs/")):
            raise ValueError(f'{where}: "ref" is a full ref such as refs/heads/main')
        # GitHub treats owner and repository names without regard to case.
        out[repo.lower()] = {"org": entry["org"], "pipelines": tuple(patterns), "ref": ref}
    return out


class Auth:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.deployers = parse_deployers(settings.github_deployers)
        self._github_keys = jwt.PyJWKClient(
            settings.github_issuer.rstrip("/") + "/.well-known/jwks"
        )
        if settings.oidc_issuer:
            self.kind = "oidc"
            self.issuer = settings.oidc_issuer.rstrip("/")
            self.client_id = settings.oidc_client_id
            self.org_claim = settings.oidc_org_claim
        elif settings.is_aws:
            self.kind = "cognito"
            self.issuer = (
                f"https://cognito-idp.{settings.region}.amazonaws.com/"
                f"{settings.cognito_user_pool_id}"
            )
            self.client_id = settings.cognito_client_id
            self.org_claim = COGNITO_ORG_CLAIM
            self._jwks = jwt.PyJWKClient(f"{self.issuer}/.well-known/jwks.json")
        else:
            self.kind = "dev"
            self.org_claim = ORG_CLAIM
        # Signs session and sign-in cookies. Random per process unless configured, so
        # restarting pipeyard signs browsers out (they are sent through the provider again).
        self._secret = settings.session_secret or secrets.token_urlsafe(48)
        self._provider: dict | None = None

    # --- verifying tokens ---------------------------------------------------------------

    def org_id(self, token: str) -> str:
        """Verify the token and return its org. Raises AuthError on anything unexpected."""
        return self.identity(token)[0]

    def role(self, claims: dict) -> str:
        """``editor`` or ``viewer``. Everyone is an editor unless a role claim is configured."""
        if not self.settings.role_claim:
            return "editor"
        held = claims.get(self.settings.role_claim)
        if isinstance(held, str):  # some providers send one string, space or comma separated
            held = held.replace(",", " ").split()
        elif not isinstance(held, list):
            held = []
        return "editor" if self.settings.editor_role in held else "viewer"

    def identity(self, token: str) -> Identity:
        """Verify the token and say who it is for. Raises AuthError if it is not good."""
        if self.deployers and self._issuer(token) == self.settings.github_issuer:
            return self._github(token)
        return Identity(*self._person(token))

    @staticmethod
    def _issuer(token: str) -> str | None:
        """Who a token claims to be from. Unverified: only used to choose how to verify it."""
        try:
            return jwt.decode(token, options={"verify_signature": False}).get("iss")
        except jwt.PyJWTError:
            return None

    def _github(self, token: str) -> Identity:
        """A workflow's token from GitHub Actions: good only for a repository on the list."""
        try:
            claims = jwt.decode(
                token,
                self._github_keys.get_signing_key_from_jwt(token).key,
                algorithms=["RS256"],
                issuer=self.settings.github_issuer,
                audience=self.settings.github_audience,
                options={"require": ["exp", "iss", "aud"]},
            )
        except jwt.PyJWTError as e:
            raise AuthError(f"invalid GitHub Actions token: {e}") from e
        repository = str(claims.get("repository", ""))
        allowed = self.deployers.get(repository.lower())
        if allowed is None:
            raise AuthError(f"the repository '{repository}' is not allowed to deploy here")
        if allowed["ref"] and claims.get("ref") != allowed["ref"]:
            raise AuthError(
                f"the repository '{repository}' may deploy here from {allowed['ref']} only, "
                f"not from {claims.get('ref')}"
            )
        return Identity(allowed["org"], "deployer", allowed["pipelines"])

    def _person(self, token: str) -> tuple[str, str]:
        """Verify a person's token and return its org and role."""
        try:
            if self.kind == "dev":
                claims = jwt.decode(
                    token,
                    self.settings.dev_secret,
                    algorithms=["HS256"],
                    options={"require": ["exp"]},
                )
            elif self.kind == "oidc" and jwt.get_unverified_header(token).get("alg") == "HS256":
                # Only pipeyard's own session tokens are HS256, signed with its own secret.
                claims = jwt.decode(
                    token, self._secret, algorithms=["HS256"], audience=SESSION,
                    options={"require": ["exp", "aud"]},
                )  # fmt: skip
                # The role was read from the provider's token at sign-in and kept with it.
                viewer = self.settings.role_claim and claims.get("role") != "editor"
                return self._org(claims.get("org_id"), "org_id"), "viewer" if viewer else "editor"
            else:
                claims = self._provider_claims(token)
        except jwt.PyJWTError as e:
            raise AuthError(f"invalid token: {e}") from e
        return self._org(claims.get(self.org_claim), self.org_claim), self.role(claims)

    def _org(self, value, claim: str) -> str:
        if not isinstance(value, str) or not ORG_ID_RE.fullmatch(value):
            raise AuthError(f"token has no valid {claim} claim")
        return value

    def _provider_claims(self, token: str, nonce: str | None = None) -> dict:
        """Verify an ID token issued by the provider (or by Cognito) for this client."""
        if self.kind == "oidc":
            provider = self.provider()
            algorithms = [
                a
                for a in provider.get("id_token_signing_alg_values_supported", ["RS256"])
                if a in PROVIDER_ALGORITHMS
            ] or ["RS256"]
            jwks = provider["jwks_client"]
        else:
            algorithms, jwks = ["RS256"], self._jwks
        claims = jwt.decode(
            token,
            jwks.get_signing_key_from_jwt(token).key,
            algorithms=algorithms,
            issuer=self.issuer,
            audience=self.client_id,
            options={"require": ["exp", "iss", "aud"]},
        )
        if claims.get("token_use", "id") != "id":  # Cognito also issues access tokens
            raise AuthError("not an ID token")
        if nonce is not None and claims.get("nonce") != nonce:
            raise AuthError("the sign-in response does not belong to this sign-in attempt")
        return claims

    # --- OpenID Connect -----------------------------------------------------------------

    def provider(self) -> dict:
        """The provider's published configuration (OIDC discovery), fetched once."""
        if self._provider is None:
            url = f"{self.issuer}/.well-known/openid-configuration"
            try:
                response = httpx.get(url, timeout=10)
                response.raise_for_status()
                config = response.json()
            except (httpx.HTTPError, ValueError) as e:
                raise AuthError(f"could not read the sign-in provider's configuration: {e}") from e
            if config.get("issuer", "").rstrip("/") != self.issuer:
                raise AuthError(
                    f"the provider at {self.issuer} says its issuer is {config.get('issuer')!r}"
                )
            for required in ("authorization_endpoint", "token_endpoint", "jwks_uri"):
                if not config.get(required):
                    raise AuthError(f"the sign-in provider's configuration has no {required}")
            config["jwks_client"] = jwt.PyJWKClient(config["jwks_uri"])
            self._provider = config
        return self._provider

    def begin_login(self, next_path: str, redirect_uri: str) -> tuple[str, str]:
        """Start a sign-in: (URL to send the browser to, value for the sign-in cookie)."""
        attempt = LoginAttempt(
            state=secrets.token_urlsafe(24),
            nonce=secrets.token_urlsafe(24),
            verifier=secrets.token_urlsafe(48),
            next=next_path,
        )
        challenge = base64.urlsafe_b64encode(hashlib.sha256(attempt.verifier.encode()).digest())
        query = {
            "response_type": "code",
            "client_id": self.client_id,
            "redirect_uri": redirect_uri,
            "scope": self.settings.oidc_scopes,
            "state": attempt.state,
            "nonce": attempt.nonce,
            "code_challenge": challenge.rstrip(b"=").decode(),
            "code_challenge_method": "S256",
        }
        endpoint = self.provider()["authorization_endpoint"]
        separator = "&" if "?" in endpoint else "?"
        cookie = jwt.encode(
            {**attempt.__dict__, "aud": LOGIN, "exp": int(time.time()) + 600},
            self._secret,
            algorithm="HS256",
        )
        return f"{endpoint}{separator}{urlencode(query)}", cookie

    def finish_login(self, cookie: str | None, state: str, code: str, redirect_uri: str):
        """Complete a sign-in: returns (session token, where to send the browser)."""
        try:
            saved = jwt.decode(cookie or "", self._secret, algorithms=["HS256"], audience=LOGIN)
        except jwt.PyJWTError as e:
            raise AuthError("this sign-in attempt has expired; please try again") from e
        if not state or not secrets.compare_digest(state, saved["state"]):
            raise AuthError("the sign-in response does not match the request; please try again")
        form = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect_uri,
            "client_id": self.client_id,
            "code_verifier": saved["verifier"],
        }
        secret = self.settings.oidc_client_secret
        try:
            response = httpx.post(
                self.provider()["token_endpoint"],
                data=form,
                auth=(self.client_id, secret) if secret else None,
                timeout=10,
            )
            response.raise_for_status()
            id_token = response.json()["id_token"]
        except (httpx.HTTPError, ValueError, KeyError) as e:
            raise AuthError(f"the sign-in provider did not complete the sign-in: {e}") from e
        try:
            claims = self._provider_claims(id_token, nonce=saved["nonce"])
        except jwt.PyJWTError as e:
            raise AuthError(f"the sign-in provider returned an invalid token: {e}") from e
        try:
            org_id = self._org(claims.get(self.org_claim), self.org_claim)
        except AuthError as e:
            raise AuthError(
                f"you signed in, but your account has no '{self.org_claim}' claim saying which "
                "org you belong to; ask whoever manages sign-in to add it"
            ) from e
        now = int(time.time())
        session = jwt.encode(
            {
                "aud": SESSION,
                "sub": str(claims.get("sub", "")),
                "org_id": org_id,
                # Only when roles are on: a session from before they were is then a viewer's,
                # until its owner signs in again and the provider says otherwise.
                "role": self.role(claims) if self.settings.role_claim else None,
                "auth_time": now,  # when the provider last vouched for this person
                "iat": now,
                "exp": now + self.session_seconds,
            },
            self._secret,
            algorithm="HS256",
        )
        return session, saved["next"]

    def renew(self, token: str) -> str | None:
        """A fresh session for one past half its life, or None if there is nothing to do.

        Someone who keeps using pipeyard, or has a report open, is not interrupted when the
        session's time is up. The provider is still consulted again in the end: a session is
        never extended beyond ``session_max_hours`` after the sign-in it came from.
        """
        if self.kind != "oidc":
            return None
        try:
            claims = jwt.decode(token, self._secret, algorithms=["HS256"], audience=SESSION)
        except jwt.PyJWTError:
            return None  # not a session of ours, or no longer good
        now = int(time.time())
        last = claims.get("auth_time", claims["iat"]) + int(self.settings.session_max_hours * 3600)
        fresh = min(now + self.session_seconds, last)
        if claims["exp"] - now > self.session_seconds / 2 or fresh <= claims["exp"]:
            return None
        return jwt.encode(claims | {"iat": now, "exp": fresh}, self._secret, algorithm="HS256")

    def end_session_url(self, back_to: str) -> str | None:
        """Where to send the browser to sign out at the provider too, if it offers that."""
        try:
            endpoint = self.provider().get("end_session_endpoint")
        except AuthError:
            return None
        if not endpoint:
            return None
        query = {"client_id": self.client_id, "post_logout_redirect_uri": back_to}
        return f"{endpoint}{'&' if '?' in endpoint else '?'}{urlencode(query)}"

    @property
    def session_seconds(self) -> int:
        """How long a browser stays signed in."""
        if self.kind == "oidc":
            return int(self.settings.session_hours * 3600)
        return 3600 if self.kind == "cognito" else 12 * 3600

    # --- the other two ways in ----------------------------------------------------------

    def dev_token(self, org_id: str | None = None, roles: list[str] | None = None) -> str:
        """The local stub. Only exists when nothing else is configured.

        ``roles`` goes in the role claim, if one is configured, to try roles out locally.
        """
        if self.kind != "dev":
            raise AuthError("dev tokens are disabled when a sign-in provider is configured")
        now = int(time.time())
        claims = {
            "sub": "dev-user",
            ORG_CLAIM: org_id or self.settings.dev_org_id,
            "iat": now,
            "exp": now + 12 * 3600,
        }
        if self.settings.role_claim:
            claims[self.settings.role_claim] = (
                [self.settings.editor_role] if roles is None else roles
            )
        return jwt.encode(claims, self.settings.dev_secret, algorithm="HS256")

    def cognito_login(self, username: str, password: str) -> str:
        """Username + password -> Cognito ID token (USER_PASSWORD_AUTH)."""
        idp = boto3.client("cognito-idp", region_name=self.settings.region)
        try:
            result = idp.initiate_auth(
                ClientId=self.settings.cognito_client_id,
                AuthFlow="USER_PASSWORD_AUTH",
                AuthParameters={"USERNAME": username, "PASSWORD": password},
            )
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code in ("NotAuthorizedException", "UserNotFoundException"):
                raise AuthError("Incorrect username or password") from e
            raise
        if "AuthenticationResult" not in result:
            raise AuthError(
                f"Sign-in needs an extra step ({result.get('ChallengeName')}); "
                "set a permanent password with `task create-user`"
            )
        return result["AuthenticationResult"]["IdToken"]
