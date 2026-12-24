"""The control plane: JSON API under /api and the HTMX UI, in one FastAPI app.

Every handler gets ``org_id`` from the ``current_org`` dependency (a verified token) and
nowhere else. No route takes an org in its path, query or body.
"""

import asyncio
import ipaddress
import logging
import re
import threading
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from fnmatch import fnmatchcase
from pathlib import Path as FsPath
from typing import Annotated
from urllib.parse import parse_qs, quote

import httpx
from fastapi import Body, Depends, FastAPI, HTTPException, Path, Query, Request, WebSocket
from fastapi.concurrency import run_in_threadpool
from fastapi.openapi.utils import get_openapi
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    Response,
)
from fastapi.templating import Jinja2Templates

from . import contract, datacontract, proxy, query
from .auth import COOKIE, LOGIN_COOKIE, Auth, AuthError, Identity
from .config import DEV_SECRET, Settings
from .contract import ContractError, PipelineSpec, Report, ReportApp, RunRecord
from .lineage import (
    Lineage,
    assertions_facet,
    error_facet,
    image_facet,
    job_type_facet,
    layout,
    nominal_time_facet,
    org_graph,
    schema_facet,
    statistics_facet,
)
from .runner import TIMEOUT_EXIT_CODE, Job, Runner, make_runner
from .storage import Storage, org_credentials
from .storage import listed as listed_run

PipelineName = Annotated[str, Path(pattern=contract.PIPELINE_NAME)]
DatasetName = Annotated[str, Path(pattern=contract.DATASET_NAME)]
RunId = Annotated[str, Path(pattern=contract.RUN_ID_RE.pattern)]
SaveId = Annotated[str, Path(pattern=contract.CONTRACT_SAVE_ID)]
SLUG = r"^[a-z0-9-]{1,80}$"
Slug = Annotated[str, Path(pattern=SLUG)]

STARTER_YAML = """\
name: my-pipeline
image: my-image:latest
cpu: 256
memory: 512
timeout_seconds: 600
outputs:
  - dataset: my_dataset
reports:
  - name: My dashboard
    image: my-dashboard:latest
    dataset: my_dataset
"""

FARGATE_REPORT_PORT = 8080
API_VERSION = "0.1.0"
HISTORY_SHOWN = 20  # saved copies of a contract listed
RECHECK_RUNS = 50  # runs checked by one recheck, newest first
RUNS_SHOWN = 25  # runs on one page of a pipeline's runs table
RUNS_LISTED, RUNS_LISTED_MOST = 100, 1000  # runs in one API answer: by default, and at most
SCHEDULE_LATE = timedelta(hours=1)  # how long after its time a scheduled run may still start
LOG_LINES = 500  # of a run's output, kept with it
USAGE_SAVE_SECONDS = 60  # how often a report's last use is written to S3, at most
SWEEP_SECONDS = 15  # how often finished runs and idle report apps are looked for
log = logging.getLogger("pipeyard")
ROUTE_CACHE_SECONDS = 15


def _answers(address: str, path: str = "/") -> bool:
    """True if an HTTP server answers at the address, with any status.

    A plain TCP connect is not enough: Docker accepts connections on a published port even
    when nothing inside the container is listening on it yet.
    """
    try:
        httpx.get(f"http://{address}{path}", timeout=1.5, trust_env=False)
        return True
    except httpx.HTTPError:
        return False


def create_app(settings: Settings | None = None, runner: Runner | None = None) -> FastAPI:
    settings = settings or Settings()
    runner = runner or make_runner(settings)
    storage = Storage(settings)
    auth = Auth(settings)
    templates = Jinja2Templates(directory=FsPath(__file__).parent / "templates")
    templates.env.globals["insecure_http"] = settings.insecure_http
    query.install_extensions()
    if not settings.is_aws:
        storage.ensure_bucket()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        async def sweeper() -> None:
            try:
                await run_in_threadpool(adopt_reports)
            except Exception:  # noqa: BLE001 - reports are then picked up when next opened
                log.exception("adopt_reports failed")
            while True:
                await asyncio.sleep(SWEEP_SECONDS)
                for sweep in (settle_runs, run_schedules, save_usage, sweep_idle):
                    try:
                        await run_in_threadpool(sweep)
                    except Exception:  # noqa: BLE001 - keep sweeping whatever one pass hits
                        log.exception("%s failed", sweep.__name__)

        task = asyncio.create_task(sweeper())
        yield
        task.cancel()
        await http.aclose()

    app = FastAPI(
        title="pipeyard", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan
    )
    app.state.storage = storage
    lineage = Lineage(settings, storage)
    app.state.lineage = lineage
    # For the report proxy. trust_env=False: report apps are on private addresses, so
    # never send their traffic through an outbound proxy from the environment.
    http = httpx.AsyncClient(
        follow_redirects=False,
        trust_env=False,
        timeout=httpx.Timeout(60, connect=5),
        limits=httpx.Limits(max_keepalive_connections=0),  # no pooled state between requests
    )

    # --- auth -------------------------------------------------------------------------

    if auth.kind == "dev" and settings.dev_secret == DEV_SECRET:
        # Dev tokens are signed with a secret that is in the source code, so anyone who can
        # reach this server can sign in as any org. Only this machine may reach it.
        log.warning(
            "dev sign-in with the built-in secret: only requests from this machine are "
            "answered. Set PIPEYARD_DEV_SECRET to serve others."
        )
        refusal = (
            b"pipeyard is in local dev mode with its built-in secret, so it only answers "
            b"requests from the machine it runs on. To reach it from elsewhere, set "
            b"PIPEYARD_DEV_SECRET to a secret of your own, or configure real sign-in.\n"
        )

        def local(scope: dict) -> bool:
            try:
                return ipaddress.ip_address((scope.get("client") or ("",))[0]).is_loopback
            except ValueError:
                return False

        class LocalOnly:
            def __init__(self, inner):
                self.inner = inner

            async def __call__(self, scope, receive, send):
                if scope["type"] == "lifespan" or local(scope):
                    return await self.inner(scope, receive, send)
                if scope["type"] == "websocket":
                    return await send({"type": "websocket.close", "code": 1008})
                headers = [(b"content-type", b"text/plain; charset=utf-8")]
                await send({"type": "http.response.start", "status": 403, "headers": headers})
                await send({"type": "http.response.body", "body": refusal})

        app.add_middleware(LocalOnly)

    class RenewSession:
        """Keep the session of someone who is still here.

        Any request with a session past half its life is answered with a renewed cookie:
        pages, the API, and a report's own requests through the proxy, so a report left
        open keeps working. Plain ASGI, so streamed and proxied responses pass untouched.
        """

        def __init__(self, inner):
            self.inner = inner

        async def __call__(self, scope, receive, send):
            if scope["type"] != "http":
                return await self.inner(scope, receive, send)
            request = Request(scope)
            current = request.cookies.get(COOKIE)
            fresh = auth.renew(current) if current else None
            if fresh is None:
                return await self.inner(scope, receive, send)
            cookie = (
                f"{COOKIE}={fresh}; HttpOnly; Max-Age={auth.session_seconds}; Path=/; "
                f"SameSite=lax{'; Secure' if _secure(request) else ''}"
            )

            async def renewing(message):
                if message["type"] == "http.response.start":
                    headers = list(message.get("headers", []))
                    ours = f"{COOKIE}=".encode()
                    # Not when the response sets the cookie itself: signing in, or out.
                    if not any(k == b"set-cookie" and v.startswith(ours) for k, v in headers):
                        message = {
                            **message,
                            "headers": [*headers, (b"set-cookie", cookie.encode())],
                        }
                await send(message)

            await self.inner(scope, receive, renewing)

    if auth.kind == "oidc":
        app.add_middleware(RenewSession)

    def current_org(request: Request) -> str:
        who = identity_from(request)
        request.state.role, request.state.pipelines = who.role, who.pipelines
        return who.org_id

    def current_deployer(request: Request) -> str:
        """The org of someone, or of a repository's workflow, that may deploy pipelines."""
        org_id = current_org(request)
        return org_id if request.state.role == "deployer" else current_editor(request)

    def may_deploy(request: Request, name: str) -> None:
        """A repository's workflow may only touch the pipelines it was given."""
        allowed = request.state.pipelines
        if allowed is not None and not any(fnmatchcase(name, pattern) for pattern in allowed):
            raise HTTPException(403, f"this repository may not deploy the pipeline '{name}'")

    def current_editor(request: Request) -> str:
        """The org of someone who may change things. Viewers are refused."""
        org_id = current_org(request)
        if request.state.role == "deployer":
            raise HTTPException(
                403, "a repository's workflow can deploy and run its pipelines, and nothing else"
            )
        if request.state.role != "editor":
            raise HTTPException(
                403,
                f"your account can look at org '{org_id}' but not change it: that needs the "
                f"'{settings.editor_role}' role",
            )
        return org_id

    def org_from(connection: Request | WebSocket) -> str:
        return identity_from(connection).org_id

    def identity_from(connection: Request | WebSocket) -> Identity:
        header = connection.headers.get("authorization", "")
        bearer = header.lower().startswith("bearer ")
        token = header[7:] if bearer else connection.cookies.get(COOKIE)
        if not token:
            raise HTTPException(401, "missing token")
        try:
            return auth.identity(token)
        except AuthError as e:
            raise HTTPException(401, str(e)) from e

    Org = Annotated[str, Depends(current_org)]
    Editor = Annotated[str, Depends(current_editor)]  # for every route that changes something
    Deployer = Annotated[str, Depends(current_deployer)]  # ...or that a workflow may use too

    @app.exception_handler(HTTPException)
    def on_http_error(request: Request, exc: HTTPException):
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
        if exc.status_code == 401:
            return RedirectResponse(f"/login?next={quote(request.url.path)}", status_code=303)
        return templates.TemplateResponse(
            request,
            "error.html",
            {"status": exc.status_code, "detail": exc.detail},
            status_code=exc.status_code,
        )

    def _safe_next(next_path: str) -> str:
        """Only ever redirect back into pipeyard itself."""
        return next_path if next_path.startswith("/") and not next_path.startswith("//") else "/"

    def _secure(request: Request) -> bool:
        public = settings.public_url or str(request.base_url)
        return settings.secure_cookies or public.startswith("https://")

    def _callback_url(request: Request) -> str:
        base = settings.public_url or str(request.base_url)
        return base.rstrip("/") + "/auth/callback"

    def _signed_in(request: Request, token: str, next_path: str) -> RedirectResponse:
        response = RedirectResponse(_safe_next(next_path), status_code=303)
        response.set_cookie(
            COOKIE,
            token,
            httponly=True,
            samesite="lax",
            secure=_secure(request),
            max_age=auth.session_seconds,
        )
        return response

    def _login_page(request: Request, next_path: str, error: str | None, status: int = 200):
        context = {"next": next_path, "error": error, "kind": auth.kind}
        return templates.TemplateResponse(request, "login.html", context, status_code=status)

    @app.get("/login")
    def login_page(request: Request, next: str = "/", signed_out: bool = False):
        if auth.kind == "dev":  # everyone is signed straight in as the dev org
            return _signed_in(request, auth.dev_token(), next)
        if auth.kind == "cognito" or signed_out:
            return _login_page(request, next, None)
        try:  # OpenID Connect: hand the browser to the provider
            url, attempt = auth.begin_login(_safe_next(next), _callback_url(request))
        except AuthError as e:
            return _login_page(request, next, str(e), 502)
        response = RedirectResponse(url, status_code=303)
        response.set_cookie(
            LOGIN_COOKIE, attempt, httponly=True, samesite="lax", secure=_secure(request),
            max_age=600,
        )  # fmt: skip
        return response

    @app.get("/auth/callback")
    def login_callback(
        request: Request, code: str = "", state: str = "", error: str = "",
        error_description: str = "",
    ):  # fmt: skip
        """Where the OpenID Connect provider sends the browser back to."""
        if auth.kind != "oidc":
            raise HTTPException(404, "not found")
        try:
            if error or not code:
                reason = error_description or error or "no code was returned"
                raise AuthError(f"the sign-in provider reported: {reason}")
            token, next_path = auth.finish_login(
                request.cookies.get(LOGIN_COOKIE), state, code, _callback_url(request)
            )
        except AuthError as e:
            response = _login_page(request, "/", str(e), 401)
        else:
            response = _signed_in(request, token, next_path)
        response.delete_cookie(LOGIN_COOKIE)
        return response

    @app.post("/login")
    def login(request: Request, body: Annotated[bytes, Body()], next: str = "/"):
        if auth.kind != "cognito":
            raise HTTPException(404, "not found")
        form = parse_qs(body.decode())
        try:
            token = auth.cognito_login(form.get("username", [""])[0], form.get("password", [""])[0])
            auth.org_id(token)
        except AuthError as e:
            return _login_page(request, next, str(e), 401)
        return _signed_in(request, token, next)

    @app.get("/logout")
    def logout(request: Request):
        # With a provider, going straight back to /login would sign the person in again
        # at once, so show a signed-out page instead.
        target = {"dev": "/", "cognito": "/login", "oidc": "/login?signed_out=true"}[auth.kind]
        if auth.kind == "oidc":
            # End the provider's session as well, if it has a way: otherwise "Sign in"
            # brings the same person straight back without asking who they are.
            base = (settings.public_url or str(request.base_url)).rstrip("/")
            target = auth.end_session_url(base + target) or target
        response = RedirectResponse(target, status_code=303)
        response.delete_cookie(COOKIE)
        return response

    @app.post("/dev/token")
    def dev_token(role: str | None = None):
        """Local stub: a token for the dev org. Only exists when no provider is configured.

        ``?role=viewer`` gives a token without the editor role, if a role claim is set.
        """
        if auth.kind != "dev":
            raise HTTPException(404, "not found")
        roles = None if role is None else [role]
        return {"token": auth.dev_token(roles=roles), "org_id": settings.dev_org_id}

    @app.get("/healthz")
    def healthz():
        return {"ok": True}

    def api_description() -> dict:
        """OpenAPI description of the JSON API (not the UI or the report proxy)."""
        routes = [r for r in app.routes if getattr(r, "path", "").startswith("/api/")]
        doc = get_openapi(
            title="pipeyard API",
            version=API_VERSION,
            description="Send the token as `Authorization: Bearer <token>`. The org always "
            "comes from the token, never from the address or the body.",
            routes=routes,
        )
        doc["components"].setdefault("securitySchemes", {})["token"] = {
            "type": "http",
            "scheme": "bearer",
        }
        doc["security"] = [{"token": []}]
        for path in doc["paths"].values():
            for operation in path.values():
                operation["summary"] = operation["summary"].removeprefix("Api ")
        return doc

    app.state.api_description = api_description

    @app.get("/api/openapi.json", include_in_schema=False)
    def api_openapi(org_id: Org):
        return api_description()

    # --- operations (shared by API and UI) --------------------------------------------

    def save_contract(org_id: str, dataset: str, text: str) -> datacontract.DataContract:
        try:
            dc = datacontract.parse(text, dataset)
        except ContractError as e:
            raise HTTPException(422, e.errors) from e
        storage.put_data_contract(org_id, dataset, text)
        return dc

    def get_pipeline(org_id: str, name: str) -> PipelineSpec:
        spec = storage.get_pipeline(org_id, name)
        if spec is None:
            raise HTTPException(404, f"pipeline '{name}' not found")
        return spec

    def load_data_contract(org_id: str, dataset: str) -> datacontract.DataContract | None:
        text = storage.get_data_contract(org_id, dataset)
        return datacontract.parse(text, dataset) if text is not None else None

    def check_run(dc, org_id: str, dataset: str, run_id: str) -> tuple[list, list, list]:
        """Check one run's output against a contract: (problems, warnings, assertions).

        Rules of dataset scope are checked on the run together with every other committed
        run. The run list is read as it is saved: settling a run must not settle others.
        """
        wide = any(r.scope == "dataset" and not r.skipped for r in datacontract.rules(dc, dataset))
        with query.RunOutput(settings, org_id, dataset, run_id) as out:
            if not wide:
                return datacontract.check_all(dc, dataset, out)
            others = tuple(
                r["run_id"]
                for r in query.by_dataset(storage.list_runs(org_id))
                if r["dataset"] == dataset and r["status"] == "succeeded" and r["run_id"] != run_id
            )
            with query.RunOutput(settings, org_id, dataset, run_id, also=others) as whole:
                return datacontract.check_all(dc, dataset, out, whole)

    def freshness(dc, updated_at: datetime | None) -> dict | None:
        """Whether a dataset is as fresh as its contract says it should be."""
        expected = datacontract.freshness(dc)
        if expected is None:
            return None
        view = {"expected_every": expected["every"], "note": expected.get("note"), "stale": None}
        if expected["seconds"] is not None:
            due = updated_at + timedelta(seconds=expected["seconds"]) if updated_at else None
            view |= {"due_by": due, "stale": due is None or due < datetime.now(UTC)}
        return view

    def contract_history(org_id: str, dataset: str) -> list[dict]:
        """Every saved copy of the dataset's contract, newest first."""
        current = storage.get_data_contract(org_id, dataset)
        history = []
        for save_id in storage.list_contract_history(org_id, dataset)[:HISTORY_SHOWN]:
            text = storage.get_contract_history(org_id, dataset, save_id) or ""
            try:
                version = datacontract.parse(text, dataset).version
            except ContractError:  # saved under rules that have since been tightened
                version = None
            saved_at = datetime.strptime(save_id, "%Y%m%dt%H%M%S%fz").replace(tzinfo=UTC)
            history.append(
                {
                    "id": save_id,
                    "saved_at": saved_at,
                    "version": version,
                    "current": text == current,
                }
            )
        return history

    def contract_copy(org_id: str, dataset: str, save_id: str) -> str:
        text = storage.get_contract_history(org_id, dataset, save_id)
        if text is None:
            raise HTTPException(404, f"dataset '{dataset}' has no contract saved as '{save_id}'")
        return text

    def recheck(org_id: str, dataset: str) -> dict:
        """Check the runs already in a dataset against its contract as it is now.

        Nothing is changed or removed: this only reports. A contract is otherwise enforced
        on runs as they finish, so adding or tightening one says nothing about older runs.
        """
        dc = load_data_contract(org_id, dataset)
        if dc is None:
            raise HTTPException(404, f"dataset '{dataset}' has no data contract")
        committed = [r for r in dataset_runs(org_id, dataset) if r["status"] == "succeeded"]
        results = []
        for r in committed[:RECHECK_RUNS]:
            try:
                problems, warnings, _ = check_run(dc, org_id, dataset, r["run_id"])
            except query.duckdb.Error as e:
                problems, warnings = [f"could not be checked: {str(e).splitlines()[0]}"], []
            results.append(
                {
                    "run_id": r["run_id"],
                    "pipeline": r["pipeline"],
                    "started_at": r["started_at"],
                    "checked_against": r.get("contract_version"),
                    "conforms": not problems,
                    "problems": problems,
                    "warnings": warnings,
                }
            )
        return {
            "dataset": dataset,
            "contract_version": dc.version,
            "checked": len(results),
            "not_checked": len(committed) - len(results),  # older than the newest RECHECK_RUNS
            "conforming": sum(r["conforms"] for r in results),
            "runs": results,
        }

    def contract_problem(run: RunRecord) -> tuple[str | None, dict[str, list[dict]]]:
        """Check what the run wrote against the data contract of each dataset that has one.

        Returns the problem, if any, and every test that was made on each dataset, for the
        lineage event. A run that writes several datasets fails if any of them fails.
        """
        failures, noted, tests = [], [], {}
        several = len(run.written) > 1
        for output in run.written:
            dc = load_data_contract(run.org_id, output.dataset)
            if dc is None:
                continue
            output.contract_version = dc.version
            where = f"{output.dataset}: " if several else ""
            try:
                problems, warnings, tests[output.dataset] = check_run(
                    dc, run.org_id, output.dataset, run.run_id
                )
            except query.duckdb.Error as e:
                problem = str(e).splitlines()[0]
                failures.append(
                    f"{where}could not check the run against its data contract: {problem}"
                )
                continue
            noted += [f"- {where}{w}" for w in warnings]
            if problems:
                found = "\n".join(f"- {p}" for p in problems)
                failures.append(f"{where}data contract {dc.label} is not met:\n{found}")
        run.contract_version = run.written[0].contract_version
        run.warnings = "\n".join(noted) or None
        return "\n".join(failures) or None, tests

    # --- lineage (OpenLineage) ---------------------------------------------------------

    PIPELINE_JOB = job_type_facet("JOB")
    REPORT_JOB = job_type_facet("REPORT_APP", processing="STREAMING")

    def run_inputs(org_id: str, spec: PipelineSpec | None) -> list[dict]:
        return [lineage.dataset(org_id, i.dataset) for i in (spec.inputs if spec else [])]

    def emit_run_start(run: RunRecord, spec: PipelineSpec) -> None:
        event = lineage.event(
            "START",
            org_id=run.org_id,
            run_id=run.run_id,
            job=run.pipeline,
            job_type=PIPELINE_JOB,
            when=run.started_at,
            inputs=run_inputs(run.org_id, spec),
            outputs=[lineage.dataset(run.org_id, o.dataset) for o in run.written],
            run_facets=(
                {"nominalTime": nominal_time_facet(run.scheduled_for)} if run.scheduled_for else {}
            ),
        )
        lineage.emit(run.org_id, run.run_id, event)

    def emit_run_end(
        run: RunRecord,
        columns: dict[str, list[dict]],
        assertions: dict[str, list[dict]] | None = None,
    ) -> None:
        """``columns`` and ``assertions`` are by dataset: what was declared, what was tested."""
        ok = run.status == "succeeded"
        outputs = []
        for o in run.written:
            declared = columns.get(o.dataset)
            facets = {"schema": schema_facet(declared)} if ok and declared else {}
            output_facets = {"outputStatistics": statistics_facet(o.row_count)} if ok else {}
            tested = (assertions or {}).get(o.dataset)
            if tested:  # on a failed run too: which tests failed is the point
                output_facets["dataQualityAssertions"] = assertions_facet(tested)
            extra = {"outputFacets": output_facets} if output_facets else {}
            outputs.append(lineage.dataset(run.org_id, o.dataset, facets, **extra))
        run_facets = {} if ok else {"errorMessage": error_facet(run.error or "failed")}
        if run.image:
            run_facets["pipeyard_image"] = image_facet(run.image, run.image_digest)
        event = lineage.event(
            "COMPLETE" if ok else "FAIL",
            org_id=run.org_id,
            run_id=run.run_id,
            job=run.pipeline,
            job_type=PIPELINE_JOB,
            when=run.finished_at,
            inputs=run_inputs(run.org_id, storage.get_pipeline(run.org_id, run.pipeline)),
            outputs=outputs,
            run_facets=run_facets,
        )
        lineage.emit(run.org_id, run.run_id, event)

    def emit_report(app_: ReportApp, event_type: str) -> None:
        """A report app is a job that reads a dataset: START on start, an end when it stops."""
        try:
            _, report = get_report(app_.org_id, app_.pipeline, app_.slug)
        except HTTPException:
            return  # the report was removed from pipeline.yaml while its app was running
        failed = event_type == "FAIL"
        run_facets = {"errorMessage": error_facet(app_.error or "failed")} if failed else {}
        if app_.image:
            run_facets["pipeyard_image"] = image_facet(app_.image, app_.image_digest)
        event = lineage.event(
            event_type,
            org_id=app_.org_id,
            run_id=app_.instance_id,
            job=f"{app_.pipeline}.{app_.slug}",
            job_type=REPORT_JOB,
            when=app_.started_at if event_type == "START" else None,
            inputs=[lineage.dataset(app_.org_id, report.dataset)],
            run_facets=run_facets,
        )
        lineage.emit(app_.org_id, app_.instance_id, event)

    settling: dict[str, threading.Lock] = {}  # one lock per run being settled right now
    settling_guard = threading.Lock()

    def reconcile(run: RunRecord) -> RunRecord:
        """If a run is still marked running, ask the runner and settle the record.

        A page poll and the background sweep can reach the same run together. Only one
        settles it; the other waits and takes the saved result.
        """
        if run.status != "running" or run.handle is None:
            return run
        with settling_guard:
            lock = settling.setdefault(run.run_id, threading.Lock())
        waited = not lock.acquire(blocking=False)
        if waited:
            lock.acquire()
        try:
            if waited:
                run = storage.get_run(run.org_id, run.run_id) or run
                if run.status != "running":
                    return run
            return settle(run)
        finally:
            lock.release()
            with settling_guard:
                settling.pop(run.run_id, None)

    def settle(run: RunRecord) -> RunRecord:
        state = runner.poll(run.handle)
        if state.running:
            return run
        if not run.outputs:  # started before a run could write several datasets
            run.outputs = run.written
        columns: dict[str, list[dict]] = {}  # what the run declared it wrote, by dataset
        assertions: dict[str, list[dict]] = {}  # the data contract tests made, likewise
        if state.gone:
            # Another request may have settled this run and cleaned up in the meantime.
            latest = storage.get_run(run.org_id, run.run_id)
            if latest is not None and latest.status != "running":
                return latest
        error = None
        if state.exit_code == TIMEOUT_EXIT_CODE:
            error = f"timed out after {run.timeout_seconds}s"
        elif state.gone or state.exit_code == 0:
            # Exit 0, or the runner has forgotten the container (ECS drops stopped tasks
            # after about an hour): either way the output in S3 decides.
            ended = state.detail if state.gone else "container exited 0"
            several = len(run.written) > 1
            try:
                for output in run.written:
                    what = f" for {output.dataset}" if several else ""
                    text = storage.get_manifest_text(run.org_id, output.dataset, run.run_id)
                    if text is None:
                        error = f"{ended} but wrote no {contract.MANIFEST_FILE}{what}"
                    elif not storage.has_parquet(run.org_id, output.dataset, run.run_id):
                        error = f"{ended} but wrote no .parquet files{what}"
                    if error:
                        break
                    manifest = contract.parse_manifest(
                        text, dataset=output.dataset, run_id=run.run_id
                    )
                    output.row_count = manifest.row_count
                    columns[output.dataset] = [c.model_dump() for c in manifest.schema_]
                if not error:
                    run.row_count = sum(o.row_count for o in run.written)
                    error, assertions = contract_problem(run)
            except ContractError as e:
                error = str(e)
            if run.row_count is None:  # not everything was written: nothing is counted
                for output in run.written:
                    output.row_count = None
        elif state.exit_code is None:
            error = f"container did not run: {state.detail or 'unknown reason'}"
        else:
            error = f"container exited with code {state.exit_code}"
            if state.detail:
                error += f"\n{state.detail}"
        run.status = "failed" if error else "succeeded"
        run.image_digest = state.image_digest or None
        run.error = error
        run.finished_at = datetime.now(UTC)
        storage.put_run(run)
        emit_run_end(run, columns, assertions)
        if error:
            # Report apps read the dataset's files directly, so a failed run must not leave
            # any behind: after this, a run= directory with a manifest is always a good one.
            # A run that writes several datasets is all or nothing: none of them keeps a part.
            for output in run.written:
                storage.delete_output(run.org_id, output.dataset, run.run_id)
        try:  # keep what it printed: the container is about to be removed
            output = runner.logs(run.handle, LOG_LINES)
            if output:
                storage.put_run_log(run.org_id, run.run_id, output)
        except Exception:  # noqa: BLE001 - a run without saved logs is still a settled run
            log.exception("could not save the log of run %s", run.run_id)
        runner.cleanup(run.handle)  # only after the outcome is saved
        try:
            apply_retention(run.org_id, run.pipeline)
        except Exception:  # noqa: BLE001 - tidying up must never undo a settled run
            log.exception("retention failed for pipeline %s", run.pipeline)
        return run

    # --- deleting ----------------------------------------------------------------------
    # Nothing is removed while it is still running, and a run's record is removed last.

    def expired(runs: list[dict], keep: contract.Retention, now: datetime) -> list[dict]:
        """Which of one pipeline's runs its retention drops."""

        def age(r: dict) -> tuple:  # run ids only order runs to the second
            return (r["started_at"], r["run_id"])

        settled = [r for r in runs if r["status"] != "running"]
        good = sorted((r for r in settled if r["status"] == "succeeded"), key=age, reverse=True)
        if not good:
            return []  # nothing to protect yet, and failed runs explain why
        oldest_kept = age(good[min(keep.runs, len(good)) - 1]) if keep.runs else None
        cutoff = now - timedelta(days=keep.days) if keep.days else None
        out = []
        for r in settled:
            if r is good[0]:
                continue  # the latest successful run always stays
            too_many = oldest_kept is not None and age(r) < oldest_kept
            too_old = cutoff is not None and (r["finished_at"] or r["started_at"]) < cutoff
            if too_many or too_old:
                out.append(r)
        return out

    def apply_retention(org_id: str, pipeline: str) -> list[str]:
        try:
            spec = storage.get_pipeline(org_id, pipeline)
        except ContractError:
            return []
        if spec is None or spec.retention is None:
            return []
        runs = storage.list_runs(org_id, pipeline)
        gone = expired(runs, spec.retention, datetime.now(UTC))
        for r in gone:
            storage.delete_run(org_id, [o["dataset"] for o in r["outputs"]], r["run_id"])
        return [r["run_id"] for r in gone]

    def delete_run(org_id: str, run_id: str) -> None:
        run = storage.get_run(org_id, run_id)
        if run is None:
            raise HTTPException(404, f"run '{run_id}' not found")
        if reconcile(run).status == "running":
            raise HTTPException(409, f"run '{run_id}' is still running")
        storage.delete_run(org_id, [o.dataset for o in run.written], run_id)

    def delete_dataset(org_id: str, dataset: str) -> int:
        """Remove a dataset: every run that wrote it, its files and its data contract."""
        runs = dataset_runs(org_id, dataset)
        has_contract = storage.get_data_contract(org_id, dataset) is not None
        history = storage.list_contract_history(org_id, dataset)
        if not runs and not has_contract and not history:
            raise HTTPException(404, f"dataset '{dataset}' not found")
        if any(r["status"] == "running" for r in runs):
            raise HTTPException(409, f"a run is still writing to '{dataset}'")
        for r in runs:
            if len(r["outputs"]) == 1:
                storage.delete_run(org_id, [dataset], r["run_id"])
                continue
            # The run wrote other datasets too. Those stay, and so does the run: it only
            # stops counting this one.
            run = storage.get_run(org_id, r["run_id"])
            if run is not None:
                run.outputs = [o for o in run.outputs if o.dataset != dataset]
                run.dataset = run.outputs[0].dataset
                run.contract_version = run.outputs[0].contract_version
                if run.status == "succeeded":
                    run.row_count = sum(o.row_count or 0 for o in run.outputs)
                storage.put_run(run)
        storage.delete_dataset_files(org_id, dataset)
        if has_contract:
            storage.delete_data_contract(org_id, dataset)
        storage.delete_contract_history(org_id, dataset)
        return len(runs)

    def delete_pipeline(org_id: str, name: str) -> None:
        """Remove a pipeline and stop its reports. Its runs and its dataset are kept."""
        spec = get_pipeline(org_id, name)
        if any(r["status"] == "running" for r in list_runs(org_id, name)):
            raise HTTPException(409, f"pipeline '{name}' has a run in progress")
        for report in spec.reports:
            stop_report(org_id, name, report.slug)
        storage.delete_pipeline(org_id, name)

    def contract_view(dataset: str, dc: datacontract.DataContract) -> dict:
        return {
            "dataset": dataset,
            "id": dc.id,
            "name": dc.name or dc.id,
            "version": dc.version,
            "status": dc.status,
            "api_version": dc.apiVersion,
            "purpose": dc.purpose,
            "properties": [
                {
                    "name": p.column,
                    "type": p.physicalType or p.logicalType or "",
                    "logical_type": p.logicalType,
                    "required": p.required,
                    "description": p.description,
                }
                for p in dc.table(dataset).properties
            ],
            "rules": [
                {
                    "rule": r.label,
                    "requires": r.summary,
                    "severity": r.severity,
                    "checked": r.skipped is None,
                    "note": r.skipped,
                }
                for r in datacontract.rules(dc, dataset)
            ],
        }

    def list_datasets(org_id: str) -> list[dict]:
        """Datasets with succeeded runs, plus any that so far only have a contract."""
        listed = {
            d["dataset"]: d for d in query.list_datasets(settings, org_id, dataset_runs(org_id))
        }
        for name in storage.list_data_contracts(org_id):
            entry = listed.setdefault(
                name,
                {"dataset": name, "runs": 0, "row_count": 0, "schema": [], "updated_at": None},
            )
            try:
                dc = load_data_contract(org_id, name)
                entry["contract"] = contract_view(name, dc)
            except ContractError:
                continue  # stored before a rule tightened: show the dataset without it
            entry["freshness"] = freshness(dc, entry["updated_at"])
        for entry in listed.values():
            entry.setdefault("contract", None)
            entry.setdefault("freshness", None)
        return sorted(listed.values(), key=lambda d: d["dataset"])

    settled: set[str] = set()  # runs the sweep need not read again

    def settle_runs() -> list[str]:
        """Settle every finished run, whether or not anyone is looking. Returns their ids.

        The runner says which containers exist, so this needs no list of its own and finds
        runs started before a restart. A run is settled within one sweep of its container
        stopping, which is also when its lineage end event goes out.
        """
        known = [(o, r) for o, r in runner.known() if contract.RUN_ID_RE.fullmatch(r)]
        settled.intersection_update(r for _, r in known)
        done = []
        for org_id, run_id in known:
            if run_id in settled:
                continue
            try:
                run = storage.get_run(org_id, run_id)
                if run is None:  # a report app, or a run whose record is about to be written
                    continue
                was_running = run.status == "running"
                if reconcile(run).status != "running":
                    settled.add(run_id)
                    if was_running:
                        done.append(run_id)
            except Exception:  # noqa: BLE001 - one bad run must not hold up the others
                log.exception("could not settle run %s", run_id)
        return done

    app.state.settle_runs = settle_runs

    def list_runs(org_id: str, pipeline: str | None = None) -> list[dict]:
        runs = storage.list_runs(org_id, pipeline)
        for i, r in enumerate(runs):
            if r["status"] == "running":
                record = storage.get_run(org_id, r["run_id"])
                if record is not None:
                    runs[i] = listed_run(reconcile(record))
        return runs

    def dataset_runs(org_id: str, dataset: str | None = None) -> list[dict]:
        """Runs as one dataset sees them: once per dataset written, with its own row count."""
        runs = query.by_dataset(list_runs(org_id))
        return runs if dataset is None else [r for r in runs if r["dataset"] == dataset]

    def runs_after(runs: list[dict], before: str | None) -> list[dict]:
        """The runs older than the one named, which is how a list is paged through."""
        if before is None:
            return runs
        at = next((i for i, r in enumerate(runs) if r["run_id"] == before), None)
        if at is None:
            raise HTTPException(404, f"run '{before}' not found")
        return runs[at + 1 :]

    def runs_page(request: Request, org_id: str, spec, before: str | None = None, **more):
        """What the runs table needs: one page of the pipeline's runs, and where the next is."""
        runs = runs_after(list_runs(org_id, spec.name), before)
        return page(
            request,
            more.pop("template", "_runs.html"),
            org_id,
            spec=spec,
            runs=runs[:RUNS_SHOWN],
            before=before,
            older=runs[RUNS_SHOWN - 1]["run_id"] if len(runs) > RUNS_SHOWN else None,
            **more,
        )

    def container_env(org_id: str, *, read_only: bool = False) -> dict[str, str]:
        """What every container gets: its org and S3 credentials scoped to that org."""
        creds = org_credentials(settings, org_id, fresh=True, read_only=read_only)
        env = {
            "ORG_ID": org_id,
            "AWS_REGION": settings.region,
            "AWS_DEFAULT_REGION": settings.region,
            "AWS_ACCESS_KEY_ID": creds.access_key,
            "AWS_SECRET_ACCESS_KEY": creds.secret_key,
        }
        if creds.session_token:
            env["AWS_SESSION_TOKEN"] = creds.session_token
        if not settings.is_aws:
            env["AWS_ENDPOINT_URL"] = settings.runner_s3_endpoint_url
        return env

    def trigger(
        org_id: str, spec: PipelineSpec, scheduled_for: datetime | None = None
    ) -> RunRecord:
        run_id = contract.new_run_id()
        dataset = spec.output_dataset
        output_uri = storage.uri(contract.output_prefix(org_id, dataset, run_id))
        env = {"RUN_ID": run_id, "OUTPUT_URI": output_uri, **container_env(org_id)}
        # One variable per dataset as well, so a container with several is told which is
        # which. OUTPUT_URI and INPUT_URI stay, and mean the first of each.
        for name in spec.output_datasets:
            env[contract.uri_variable("OUTPUT", name)] = storage.uri(
                contract.output_prefix(org_id, name, run_id)
            )
        for i in spec.inputs:
            env[contract.uri_variable("INPUT", i.dataset)] = storage.uri(
                contract.dataset_prefix(org_id, i.dataset)
            )
        if spec.inputs:
            env["INPUT_URI"] = storage.uri(contract.dataset_prefix(org_id, spec.inputs[0].dataset))
        run = RunRecord(
            run_id=run_id,
            org_id=org_id,
            pipeline=spec.name,
            dataset=dataset,
            status="running",
            started_at=datetime.now(UTC),
            timeout_seconds=spec.timeout_seconds,
            output_uri=output_uri,
            image=spec.image,
            scheduled_for=scheduled_for,
            outputs=[contract.RunOutput(dataset=name) for name in spec.output_datasets],
        )
        try:
            job = Job(spec.name, spec.image, spec.cpu, spec.memory, spec.timeout_seconds)
            run.handle = runner.start(job, org_id, run_id, env)
        except Exception as e:  # noqa: BLE001 - any start failure becomes a failed run
            run.status, run.error, run.finished_at = (
                "failed",
                f"could not start: {e}",
                run.started_at,
            )
        storage.put_run(run)
        emit_run_start(run, spec)
        if run.status == "failed":
            emit_run_end(run, {})
        return run

    # --- schedules --------------------------------------------------------------------
    # The clock is the sweep. Nothing is remembered between passes but what S3 holds: a
    # scheduled time has been dealt with once a run of the pipeline has started since it.

    scheduled_specs: dict[tuple[str, str], tuple[datetime, PipelineSpec | None]] = {}
    schedule_state: dict = {"minute": None, "handled": {}}

    def run_schedules(now: datetime | None = None) -> list[str]:
        """Start the runs whose scheduled time has come. Returns their ids.

        A time is run as soon after it as possible, up to SCHEDULE_LATE afterwards: late if
        pipeyard was down, or if the pipeline's previous run was still going. Only the most
        recent time counts, so several missed in a row make one run, not a burst.
        """
        now = now or datetime.now(UTC)
        minute = now.replace(second=0, microsecond=0)
        if schedule_state["minute"] == minute:
            return []  # schedules are to the minute; the sweep comes round more often
        schedule_state["minute"] = minute
        handled, started = schedule_state["handled"], []
        for org_id in storage.list_orgs():
            runs = None
            for name, saved in storage.pipeline_times(org_id).items():
                key = (org_id, name)
                if scheduled_specs.get(key, (None, None))[0] != saved:
                    try:
                        scheduled_specs[key] = (saved, storage.get_pipeline(org_id, name))
                    except ContractError:  # saved under rules that have since been tightened
                        scheduled_specs[key] = (saved, None)
                spec = scheduled_specs[key][1]
                if spec is None or not spec.schedule:
                    continue
                due = contract.cron_previous(spec.schedule, now)
                # Not times from before the pipeline was last saved: registering a pipeline
                # must not run it at once for a time that had already gone by.
                if (
                    due is None
                    or due < now - SCHEDULE_LATE
                    or due <= saved
                    or handled.get(key) == due
                ):
                    continue
                runs = list_runs(org_id) if runs is None else runs
                mine = [r for r in runs if r["pipeline"] == name]
                if any(r["status"] == "running" for r in mine):
                    continue  # never two at once; look again on the next pass
                if not any(r["started_at"] >= due for r in mine):
                    started.append(trigger(org_id, spec, scheduled_for=due).run_id)
                handled[key] = due
        return started

    app.state.run_schedules = run_schedules

    # --- report apps ------------------------------------------------------------------
    # A report is a web app in a container. One instance per report at a time: started on
    # demand, reached through the proxy below, stopped by its lifetime or the Stop button.

    recent_ports: dict[int, float] = {}  # local ports handed out in the last minute
    routes: dict[tuple[str, str, str], tuple[float, str]] = {}  # proxy targets, briefly cached
    # Scale to zero: when each live app was last used. Kept in memory and saved to S3 about
    # once a minute, so a restart picks up where it left off (adopt_reports).
    usage: dict[tuple[str, str, str], dict] = {}

    def touch(app_: ReportApp) -> dict:
        key = (app_.org_id, app_.pipeline, app_.slug)
        entry = usage.setdefault(key, {"sockets": 0})
        entry["last"], entry["idle"] = time.time(), app_.idle_timeout_seconds
        return entry

    def sweep_idle(now: float | None = None) -> list[tuple[str, str, str]]:
        """Stop every report app nobody has used for its idle timeout. Returns what it stopped."""
        now = now or time.time()
        idle = [k for k, u in usage.items() if not u["sockets"] and now - u["last"] > u["idle"]]
        for key in idle:
            usage.pop(key, None)
            app_ = storage.get_report_app(*key)
            if app_ is not None and app_.status != "stopped":
                stopped(app_)
        return idle

    app.state.sweep_idle = sweep_idle

    def save_usage(now: float | None = None) -> int:
        """Note in S3 when each live app was last used, at most once a minute each."""
        now, saved = now or time.time(), 0
        for key, entry in list(usage.items()):
            used = now if entry["sockets"] else entry["last"]  # an open socket is use
            if used - entry.get("saved", 0) >= USAGE_SAVE_SECONDS:
                storage.put_report_used(*key, used)
                entry["saved"] = used
                saved += 1
        return saved

    def adopt_reports() -> int:
        """After a restart, take over the report apps the last process left running.

        Each resumes its idle clock from when it was last known to be used, so an app
        nobody comes back to is still stopped on time rather than at its hard lifetime.
        """
        adopted = 0
        for org_id in sorted({org for org, _ in runner.known()}):
            for app_ in storage.list_report_apps(org_id):
                key = (app_.org_id, app_.pipeline, app_.slug)
                if app_.status == "stopped" or key in usage:
                    continue
                used = storage.get_report_used(*key)
                entry = touch(app_)
                entry["last"] = entry["saved"] = used or app_.started_at.timestamp()
                adopted += 1
        return adopted

    app.state.save_usage, app.state.adopt_reports = save_usage, adopt_reports

    def get_report(org_id: str, name: str, slug: str) -> tuple[PipelineSpec, Report]:
        spec = get_pipeline(org_id, name)
        report = spec.report(slug)
        if report is None:
            raise HTTPException(404, f"report '{slug}' not found")
        return spec, report

    def base_path(pipeline: str, slug: str) -> str:
        return f"/apps/{pipeline}/{slug}"

    def pick_port() -> int:
        if settings.is_aws:
            return FARGATE_REPORT_PORT  # each task has its own address
        first, _, last = settings.report_ports.partition("-")
        now = time.time()
        for port in range(int(first), int(last or first) + 1):
            if recent_ports.get(port, 0) < now - 60 and not _answers(f"127.0.0.1:{port}"):
                recent_ports[port] = now
                return port
        raise RuntimeError(
            f"all local report ports ({settings.report_ports}) are in use; stop a report first"
        )

    def stopped(app_: ReportApp, error: str | None = None) -> ReportApp:
        app_.status, app_.error = "stopped", error
        storage.put_report_app(app_)
        emit_report(app_, "FAIL" if error else "COMPLETE")
        routes.pop((app_.org_id, app_.pipeline, app_.slug), None)
        usage.pop((app_.org_id, app_.pipeline, app_.slug), None)
        if app_.handle:
            runner.stop(app_.handle)
        return app_

    def refresh_report(app_: ReportApp | None) -> ReportApp | None:
        """Bring a report app's record up to date with what its container is doing."""
        if app_ is None or app_.status == "stopped" or app_.handle is None:
            return app_
        state = runner.poll(app_.handle)
        if not state.running:
            expired = state.exit_code == TIMEOUT_EXIT_CODE or datetime.now(UTC) >= app_.expires_at
            error = None
            if not expired:
                error = f"the app exited (code {state.exit_code})"
                if state.detail:
                    error += f"\n{state.detail}"
            return stopped(app_, error)
        if datetime.now(UTC) >= app_.expires_at:
            return stopped(app_)
        if (app_.org_id, app_.pipeline, app_.slug) not in usage:
            touch(app_)  # this process has not seen it before (it restarted): count from now
        if app_.status == "starting":
            touch(app_)  # someone is waiting for it
            address = app_.address or runner.address(app_.handle, app_.port)
            ready_path = base_path(app_.pipeline, app_.slug) + "/"
            if address and _answers(address, ready_path):
                app_.status = "running"
            digest = state.image_digest or app_.image_digest
            if address != app_.address or app_.status == "running" or digest != app_.image_digest:
                app_.address, app_.image_digest = address, digest
                storage.put_report_app(app_)
        return app_

    def report_app(org_id: str, pipeline: str, slug: str) -> ReportApp | None:
        return refresh_report(storage.get_report_app(org_id, pipeline, slug))

    def start_report(org_id: str, spec: PipelineSpec, report: Report) -> ReportApp:
        current = report_app(org_id, spec.name, report.slug)
        if current is not None and current.status != "stopped":
            return current
        now = datetime.now(UTC)
        app_ = ReportApp(
            org_id=org_id,
            pipeline=spec.name,
            slug=report.slug,
            status="starting",
            instance_id=contract.new_run_id(),
            started_at=now,
            expires_at=now + timedelta(seconds=report.lifetime_seconds),
            port=0,
            idle_timeout_seconds=report.idle_timeout_seconds,
            image=report.image,
        )
        try:
            app_.port = pick_port()
            env = {
                "PORT": str(app_.port),
                "BASE_PATH": base_path(spec.name, report.slug),
                "INPUT_URI": storage.uri(contract.dataset_prefix(org_id, report.dataset)),
                **container_env(org_id, read_only=True),
            }
            job = Job(
                name=f"{spec.name}-{report.slug}",
                image=report.image,
                cpu=report.cpu,
                memory=report.memory,
                timeout_seconds=report.lifetime_seconds,
                port=app_.port,
            )
            app_.handle = runner.start(job, org_id, app_.instance_id, env)
        except Exception as e:  # noqa: BLE001 - any start failure is shown on the report page
            app_.status, app_.error = "stopped", f"could not start: {e}"
        storage.put_report_app(app_)
        emit_report(app_, "START")
        if app_.status == "stopped":
            emit_report(app_, "FAIL")
        else:
            touch(app_)
        return app_

    def stop_report(org_id: str, pipeline: str, slug: str) -> ReportApp | None:
        app_ = storage.get_report_app(org_id, pipeline, slug)
        if app_ is not None and app_.status != "stopped":
            stopped(app_)
        return app_

    def report_view(spec: PipelineSpec, report: Report, app_: ReportApp | None) -> dict:
        """What the API returns and the templates render for one report."""
        live = app_ is not None and app_.status != "stopped"
        return {
            "pipeline": spec.name,
            "name": report.name,
            "slug": report.slug,
            "image": report.image,
            "image_digest": app_.image_digest if live else None,
            "dataset": report.dataset,
            "status": app_.status if app_ else "stopped",
            "url": base_path(spec.name, report.slug) + "/" if live else None,
            "started_at": app_.started_at if live else None,
            "expires_at": app_.expires_at if live else None,
            "idle_timeout_seconds": report.idle_timeout_seconds,
            "error": app_.error if app_ else None,
        }

    def proxy_target(org_id: str, pipeline: str, slug: str) -> str:
        """Address of a running report app, or 404/409. Blocking: call it in a thread."""
        key = (org_id, pipeline, slug)
        cached = routes.get(key)
        if cached and cached[0] > time.time():
            return cached[1]
        get_report(org_id, pipeline, slug)
        app_ = report_app(org_id, pipeline, slug)
        if app_ is None or app_.status != "running" or not app_.address:
            routes.pop(key, None)
            raise HTTPException(409, "this report is not running; start it from its page")
        routes[key] = (time.time() + ROUTE_CACHE_SECONDS, app_.address)
        touch(app_)
        return app_.address

    @app.api_route(
        "/apps/{name}/{slug}/{path:path}",
        methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"],
    )
    async def proxy_http(request: Request, org_id: Org, name: PipelineName, slug: Slug, path: str):
        address = await run_in_threadpool(proxy_target, org_id, name, slug)
        usage[(org_id, name, slug)]["last"] = time.time()  # in use
        try:
            return await proxy.forward_http(http, request, address)
        except HTTPException:
            routes.pop((org_id, name, slug), None)  # look it up afresh next time
            raise

    @app.get("/apps/{name}/{slug}")
    def proxy_root(org_id: Org, name: PipelineName, slug: Slug):
        return RedirectResponse(base_path(name, slug) + "/", status_code=307)

    @app.websocket("/apps/{name}/{slug}/{path:path}")
    async def proxy_websocket(websocket: WebSocket, name: str, slug: str, path: str):
        try:
            org_id = org_from(websocket)
            if not re.fullmatch(contract.PIPELINE_NAME, name) or not re.fullmatch(SLUG, slug):
                raise HTTPException(404, "not found")
            address = await run_in_threadpool(proxy_target, org_id, name, slug)
        except HTTPException:
            await websocket.close(code=1008)
            return
        entry = usage[(org_id, name, slug)]
        entry["sockets"] += 1  # an open socket means someone has the report open
        try:
            await proxy.forward_websocket(websocket, address)
        finally:
            entry["sockets"] -= 1
            entry["last"] = time.time()

    # --- API --------------------------------------------------------------------------

    @app.post("/api/pipelines", status_code=201)
    def api_register_pipeline(
        request: Request,
        org_id: Deployer,
        body: Annotated[bytes, Body(media_type="application/yaml")],
    ):
        """Body is the pipeline.yaml text. Re-posting the same name replaces it."""
        try:
            text = body.decode()
            spec = contract.parse_pipeline(text)
        except UnicodeDecodeError as e:
            raise HTTPException(422, ["pipeline.yaml must be UTF-8"]) from e
        except ContractError as e:
            raise HTTPException(422, e.errors) from e
        may_deploy(request, spec.name)
        storage.put_pipeline(org_id, spec.name, text)
        return spec

    @app.get("/api/pipelines")
    def api_pipelines(org_id: Org):
        return storage.list_pipelines(org_id)

    @app.delete("/api/pipelines/{name}", status_code=204)
    def api_delete_pipeline(org_id: Editor, name: PipelineName):
        delete_pipeline(org_id, name)

    def run_log(org_id: str, run_id: str) -> str:
        """What a run's container printed: live while it runs, then the last lines kept."""
        run = storage.get_run(org_id, run_id)
        if run is None:
            raise HTTPException(404, f"run '{run_id}' not found")
        if run.status == "running" and run.handle:
            return runner.logs(run.handle, LOG_LINES)
        text = storage.get_run_log(org_id, run_id)
        if text is None:
            raise HTTPException(404, f"run '{run_id}' has no log: its container printed nothing")
        return text

    @app.get("/api/runs/{run_id}/logs", response_class=PlainTextResponse)
    def api_run_log(org_id: Org, run_id: RunId):
        return run_log(org_id, run_id)

    @app.get("/runs/{run_id}/logs", response_class=PlainTextResponse)
    def ui_run_log(org_id: Org, run_id: RunId):
        return run_log(org_id, run_id)

    @app.delete("/api/runs/{run_id}", status_code=204)
    def api_delete_run(org_id: Editor, run_id: RunId):
        delete_run(org_id, run_id)

    @app.delete("/api/datasets/{dataset}")
    def api_delete_dataset(org_id: Editor, dataset: DatasetName):
        return {"dataset": dataset, "runs_deleted": delete_dataset(org_id, dataset)}

    @app.get("/api/pipelines/{name}")
    def api_pipeline(org_id: Org, name: PipelineName):
        return get_pipeline(org_id, name)

    @app.post("/api/pipelines/{name}/runs", status_code=201)
    def api_trigger(request: Request, org_id: Deployer, name: PipelineName):
        may_deploy(request, name)
        return trigger(org_id, get_pipeline(org_id, name))

    @app.get("/api/pipelines/{name}/runs")
    def api_pipeline_runs(
        org_id: Org,
        name: PipelineName,
        limit: Annotated[int, Query(ge=1, le=RUNS_LISTED_MOST)] = RUNS_LISTED,
        before: Annotated[str | None, Query(pattern=contract.RUN_ID_RE.pattern)] = None,
    ):
        """The pipeline's runs, newest first, ``limit`` at a time.

        For the next page, pass the last run's id as ``before``. Fewer runs than ``limit``
        means there are no more.
        """
        get_pipeline(org_id, name)
        return runs_after(list_runs(org_id, name), before)[:limit]

    @app.get("/api/runs/{run_id}")
    def api_run(org_id: Org, run_id: RunId):
        run = storage.get_run(org_id, run_id)
        if run is None:
            raise HTTPException(404, f"run '{run_id}' not found")
        return reconcile(run).model_dump(exclude={"handle"})

    def dataset_lineage(org_id: str, dataset: str, specs: list[PipelineSpec]) -> dict:
        """Who writes a dataset and who reads it, from what the org's pipelines declare."""
        writers = [{"pipeline": s.name} for s in specs if dataset in s.output_datasets]
        readers = [
            {"kind": "pipeline", "pipeline": s.name}
            for s in specs
            if any(i.dataset == dataset for i in s.inputs)
        ]
        readers += [
            {"kind": "report", "pipeline": s.name, "report": r.name, "slug": r.slug}
            for s in specs
            for r in s.reports
            if r.dataset == dataset
        ]
        return {"dataset": dataset, "written_by": writers, "read_by": readers}

    def pipeline_flow(org_id: str, spec: PipelineSpec) -> dict:
        """What reads any of the datasets a pipeline writes, each reader once."""
        specs, readers = storage.list_pipelines(org_id), []
        for name in spec.output_datasets:
            for reader in dataset_lineage(org_id, name, specs)["read_by"]:
                if reader not in readers:
                    readers.append(reader)
        return {"read_by": readers}

    def org_lineage(org_id: str) -> dict:
        """The org's whole lineage: declared by its pipelines, checked against their last runs."""
        latest: dict[str, dict] = {}
        for run in list_runs(org_id):
            latest.setdefault(run["pipeline"], run)

        def names(datasets: list[dict]) -> list[str]:
            return [d["name"].rsplit("/", 1)[-1] for d in datasets]

        recorded = {}
        for name, run in latest.items():
            events = storage.list_lineage_events(org_id, run["run_id"])
            if events:  # the START event says what the run was given to read and write
                recorded[name] = {
                    "inputs": names(events[0]["inputs"]),
                    "outputs": names(events[0]["outputs"]),
                }
        return org_graph(storage.list_pipelines(org_id), recorded)

    @app.get("/api/lineage")
    def api_lineage(org_id: Org):
        """Every pipeline, dataset and report in the org, and what flows between them."""
        return org_lineage(org_id)

    @app.get("/api/datasets/{dataset}/lineage")
    def api_dataset_lineage(org_id: Org, dataset: DatasetName):
        """What writes this dataset and what reads it."""
        result = dataset_lineage(org_id, dataset, storage.list_pipelines(org_id))
        if not result["written_by"] and not result["read_by"]:
            raise HTTPException(404, f"nothing reads or writes dataset '{dataset}'")
        return result

    @app.get("/api/runs/{run_id}/lineage")
    def api_run_lineage(org_id: Org, run_id: RunId):
        """The OpenLineage events recorded for a pipeline run or a report app instance."""
        events = storage.list_lineage_events(org_id, run_id)
        if not events:
            raise HTTPException(404, f"no lineage recorded for '{run_id}'")
        return events

    @app.get("/api/datasets")
    def api_datasets(org_id: Org):
        return list_datasets(org_id)

    @app.get("/api/datasets/{dataset}/contract")
    def api_get_contract(org_id: Org, dataset: DatasetName):
        text = storage.get_data_contract(org_id, dataset)
        if text is None:
            raise HTTPException(404, f"dataset '{dataset}' has no data contract")
        return PlainTextResponse(text, media_type="application/yaml")

    @app.put("/api/datasets/{dataset}/contract")
    def api_put_contract(
        org_id: Editor,
        dataset: DatasetName,
        body: Annotated[bytes, Body(media_type="application/yaml")],
    ):
        """Body is an ODCS v3 document. It applies to runs settled from now on."""
        return contract_view(dataset, save_contract(org_id, dataset, body.decode(errors="replace")))

    @app.delete("/api/datasets/{dataset}/contract", status_code=204)
    def api_delete_contract(org_id: Editor, dataset: DatasetName):
        """Stop enforcing the contract. Its saved copies are kept and can be restored."""
        storage.delete_data_contract(org_id, dataset)

    @app.get("/api/datasets/{dataset}/contract/history")
    def api_contract_history(org_id: Org, dataset: DatasetName):
        return contract_history(org_id, dataset)

    @app.get("/api/datasets/{dataset}/contract/history/{save_id}")
    def api_contract_copy(org_id: Org, dataset: DatasetName, save_id: SaveId):
        text = contract_copy(org_id, dataset, save_id)
        return PlainTextResponse(text, media_type="application/yaml")

    @app.post("/api/datasets/{dataset}/contract/history/{save_id}/restore")
    def api_contract_restore(org_id: Editor, dataset: DatasetName, save_id: SaveId):
        """Make a saved copy the contract in force again. It applies to runs from now on."""
        text = contract_copy(org_id, dataset, save_id)
        return contract_view(dataset, save_contract(org_id, dataset, text))

    @app.post("/api/datasets/{dataset}/contract/recheck")
    def api_contract_recheck(org_id: Org, dataset: DatasetName):
        """Report which runs already in the dataset meet the contract. Changes nothing."""
        return recheck(org_id, dataset)

    @app.get("/api/pipelines/{name}/reports/{slug}")
    def api_report(org_id: Org, name: PipelineName, slug: Slug):
        spec, report = get_report(org_id, name, slug)
        return report_view(spec, report, report_app(org_id, name, slug))

    @app.post("/api/pipelines/{name}/reports/{slug}/start")
    def api_report_start(org_id: Org, name: PipelineName, slug: Slug):
        spec, report = get_report(org_id, name, slug)
        return report_view(spec, report, start_report(org_id, spec, report))

    @app.post("/api/pipelines/{name}/reports/{slug}/stop")
    def api_report_stop(org_id: Org, name: PipelineName, slug: Slug):
        spec, report = get_report(org_id, name, slug)
        return report_view(spec, report, stop_report(org_id, name, slug))

    # --- UI ---------------------------------------------------------------------------

    def page(request: Request, template: str, org_id: str, status_code: int = 200, **context):
        return templates.TemplateResponse(
            request,
            template,
            {"org_id": org_id, "can_edit": request.state.role == "editor", **context},
            status_code=status_code,
        )

    @app.get("/", response_class=HTMLResponse)
    def home():
        return RedirectResponse("/pipelines", status_code=303)

    @app.get("/lineage", response_class=HTMLResponse)
    def ui_lineage(request: Request, org_id: Org):
        graph = layout(org_lineage(org_id))
        labels = {n["id"]: n for n in graph["nodes"]}
        return page(request, "lineage.html", org_id, nav="lineage", graph=graph, labels=labels)

    @app.get("/pipelines", response_class=HTMLResponse)
    def ui_pipelines(request: Request, org_id: Org):
        latest: dict[str, dict] = {}
        for run in list_runs(org_id):
            latest.setdefault(run["pipeline"], run)
        return page(
            request,
            "pipelines.html",
            org_id,
            nav="pipelines",
            pipelines=storage.list_pipelines(org_id),
            latest=latest,
        )

    @app.get("/register", response_class=HTMLResponse)
    def ui_register_form(request: Request, org_id: Org, pipeline: str | None = None):
        """Blank form, or with ?pipeline=name, that pipeline's YAML ready to edit."""
        text = None
        if pipeline and re.fullmatch(contract.PIPELINE_NAME, pipeline):
            text = storage.get_pipeline_text(org_id, pipeline)
        return page(
            request,
            "register.html",
            org_id,
            nav="pipelines",
            yaml_text=text or STARTER_YAML,
            editing=pipeline if text else None,
            errors=[],
        )

    @app.post("/register", response_class=HTMLResponse)
    def ui_register(request: Request, org_id: Editor, body: Annotated[bytes, Body()]):
        # Browsers send textarea line breaks as CRLF.
        text = parse_qs(body.decode(errors="replace")).get("yaml", [""])[0].replace("\r\n", "\n")
        try:
            spec = contract.parse_pipeline(text)
        except ContractError as e:
            return page(
                request,
                "register.html",
                org_id,
                nav="pipelines",
                yaml_text=text,
                editing=None,
                errors=e.errors,
                status_code=422,
            )
        storage.put_pipeline(org_id, spec.name, text)
        return RedirectResponse(f"/pipelines/{spec.name}", status_code=303)

    @app.get("/pipelines/{name}", response_class=HTMLResponse)
    def ui_pipeline(request: Request, org_id: Org, name: PipelineName):
        spec = get_pipeline(org_id, name)
        return runs_page(
            request,
            org_id,
            spec,
            template="pipeline.html",
            nav="pipelines",
            next_run=contract.cron_next(spec.schedule, datetime.now(UTC))
            if spec.schedule
            else None,
            reports=[report_view(spec, r, report_app(org_id, name, r.slug)) for r in spec.reports],
            flow=pipeline_flow(org_id, spec),
        )

    @app.get("/pipelines/{name}/runs", response_class=HTMLResponse)
    def ui_runs(
        request: Request,
        org_id: Org,
        name: PipelineName,
        before: Annotated[str | None, Query(pattern=contract.RUN_ID_RE.pattern)] = None,
    ):
        return runs_page(request, org_id, get_pipeline(org_id, name), before)

    @app.post("/pipelines/{name}/runs", response_class=HTMLResponse)
    def ui_trigger(request: Request, org_id: Editor, name: PipelineName):
        spec = get_pipeline(org_id, name)
        trigger(org_id, spec)
        return runs_page(request, org_id, spec)

    def go(path: str) -> Response:
        """Send an HTMX request to another page."""
        return Response(status_code=204, headers={"HX-Redirect": path})

    @app.post("/pipelines/{name}/delete")
    def ui_delete_pipeline(org_id: Editor, name: PipelineName):
        delete_pipeline(org_id, name)
        return go("/pipelines")

    @app.post("/pipelines/{name}/runs/{run_id}/delete", response_class=HTMLResponse)
    def ui_delete_run(
        request: Request,
        org_id: Editor,
        name: PipelineName,
        run_id: RunId,
        before: Annotated[str | None, Query(pattern=contract.RUN_ID_RE.pattern)] = None,
    ):
        spec = get_pipeline(org_id, name)
        delete_run(org_id, run_id)
        try:
            return runs_page(request, org_id, spec, before)  # stay on the page it was on
        except HTTPException:
            return runs_page(request, org_id, spec)  # the run that page began after has gone

    @app.post("/datasets/{dataset}/delete")
    def ui_delete_dataset(org_id: Editor, dataset: DatasetName):
        delete_dataset(org_id, dataset)
        return go("/datasets")

    @app.get("/datasets", response_class=HTMLResponse)
    def ui_datasets(request: Request, org_id: Org):
        producers: dict[str, list[PipelineSpec]] = {}
        for spec in storage.list_pipelines(org_id):
            for name in spec.output_datasets:
                producers.setdefault(name, []).append(spec)
        return page(
            request,
            "datasets.html",
            org_id,
            nav="datasets",
            datasets=list_datasets(org_id),
            producers=producers,
        )

    @app.get("/datasets/{dataset}", response_class=HTMLResponse)
    def ui_dataset(request: Request, org_id: Org, dataset: DatasetName):
        entry = next((d for d in list_datasets(org_id) if d["dataset"] == dataset), None)
        if entry is None:
            raise HTTPException(404, f"dataset '{dataset}' not found")
        runs = dataset_runs(org_id, dataset)
        latest: dict[str, dict] = {}
        for run in runs:
            latest.setdefault(run["pipeline"], run)
        flow = dataset_lineage(org_id, dataset, storage.list_pipelines(org_id))
        for writer in flow["written_by"]:
            writer["latest_status"] = latest.get(writer["pipeline"], {}).get("status")
        return page(
            request, "dataset.html", org_id, nav="datasets", dataset=entry, runs=runs[:10],
            flow=flow, busy=any(r["status"] == "running" for r in runs),
        )  # fmt: skip

    @app.get("/datasets/{dataset}/contract", response_class=HTMLResponse)
    def ui_contract_form(
        request: Request,
        org_id: Org,
        dataset: DatasetName,
        saved: Annotated[str | None, Query(pattern=contract.CONTRACT_SAVE_ID)] = None,
    ):
        current = storage.get_data_contract(org_id, dataset)
        text = contract_copy(org_id, dataset, saved) if saved else current
        if text is None:  # offer a first draft written from what the dataset contains
            listed = query.list_datasets(settings, org_id, dataset_runs(org_id))
            observed = next((d["schema"] for d in listed if d["dataset"] == dataset), [])
            text = datacontract.starter(dataset, observed)
        return page(
            request, "contract.html", org_id, nav="datasets", dataset=dataset, yaml_text=text,
            errors=[], history=contract_history(org_id, dataset), saved=saved,
            has_contract=current is not None,
        )  # fmt: skip

    @app.post("/datasets/{dataset}/contract/recheck", response_class=HTMLResponse)
    def ui_contract_recheck(request: Request, org_id: Org, dataset: DatasetName):
        return page(request, "_recheck.html", org_id, result=recheck(org_id, dataset))

    @app.post("/datasets/{dataset}/contract", response_class=HTMLResponse)
    def ui_contract_save(
        request: Request, org_id: Editor, dataset: DatasetName, body: Annotated[bytes, Body()]
    ):
        text = parse_qs(body.decode(errors="replace")).get("yaml", [""])[0].replace("\r\n", "\n")
        try:
            save_contract(org_id, dataset, text)
        except HTTPException as e:
            return page(
                request, "contract.html", org_id, nav="datasets", dataset=dataset,
                yaml_text=text, errors=e.detail, status_code=422,
            )  # fmt: skip
        return RedirectResponse(f"/datasets/{dataset}", status_code=303)

    def report_page(request: Request, org_id: str, template: str, spec, report, app_):
        view = report_view(spec, report, app_)
        return page(request, template, org_id, nav="pipelines", spec=spec, report=view)

    @app.get("/pipelines/{name}/reports/{slug}", response_class=HTMLResponse)
    def ui_report(request: Request, org_id: Org, name: PipelineName, slug: Slug):
        spec, report = get_report(org_id, name, slug)
        app_ = report_app(org_id, name, slug)
        if app_ is None or (app_.status == "stopped" and not app_.error):
            # Opening a report wakes it up. One that stopped with an error waits for the
            # button instead, so reloading the page does not restart a crashing app forever.
            app_ = start_report(org_id, spec, report)
        return report_page(request, org_id, "report.html", spec, report, app_)

    @app.get("/pipelines/{name}/reports/{slug}/state", response_class=HTMLResponse)
    def ui_report_state(request: Request, org_id: Org, name: PipelineName, slug: Slug):
        spec, report = get_report(org_id, name, slug)
        app_ = report_app(org_id, name, slug)
        return report_page(request, org_id, "_report.html", spec, report, app_)

    @app.post("/pipelines/{name}/reports/{slug}/start", response_class=HTMLResponse)
    def ui_report_start(request: Request, org_id: Org, name: PipelineName, slug: Slug):
        spec, report = get_report(org_id, name, slug)
        app_ = start_report(org_id, spec, report)
        return report_page(request, org_id, "_report.html", spec, report, app_)

    @app.post("/pipelines/{name}/reports/{slug}/stop", response_class=HTMLResponse)
    def ui_report_stop(request: Request, org_id: Org, name: PipelineName, slug: Slug):
        spec, report = get_report(org_id, name, slug)
        app_ = stop_report(org_id, name, slug)
        return report_page(request, org_id, "_report.html", spec, report, app_)

    return app
