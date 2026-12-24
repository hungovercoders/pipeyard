"""The pipeyard command: deploy a pipeline from a terminal or a CI job.

    pipeyard deploy pipeline.yaml --url https://pipeyard.example.com --run --wait

The token comes from --token or PIPEYARD_TOKEN. Inside a GitHub Actions job that has
``permissions: id-token: write`` none is needed: the job's own identity is used, and
pipeyard decides from its list of repositories whether to accept it.
"""

import argparse
import os
import sys
import time
from pathlib import Path

import httpx


class Refused(Exception):
    """Something the person running the command can act on."""


def actions_token(audience: str) -> str:
    """This job's identity, from GitHub Actions. No secret is stored anywhere."""
    url, bearer = (
        os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL"),
        os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN"),
    )
    if not url or not bearer:
        raise Refused(
            "no token: pass --token, set PIPEYARD_TOKEN, or run in a GitHub Actions job with "
            "`permissions: id-token: write`"
        )
    response = httpx.get(
        url,
        params={"audience": audience},
        headers={"Authorization": f"bearer {bearer}"},
        timeout=30,
    )
    response.raise_for_status()
    return response.json()["value"]


def explain(response: httpx.Response) -> str:
    try:
        detail = response.json().get("detail")
    except ValueError:
        detail = None
    if isinstance(detail, list):
        return "\n".join(f"  - {problem}" for problem in detail)
    return f"  {detail or response.text.strip() or response.reason_phrase}"


def deploy(args: argparse.Namespace, out=print) -> int:
    token = args.token or os.environ.get("PIPEYARD_TOKEN") or actions_token(args.audience)
    with httpx.Client(
        base_url=args.url.rstrip("/"), headers={"Authorization": f"Bearer {token}"}, timeout=60
    ) as api:
        text = Path(args.file).read_text()
        saved = api.post(
            "/api/pipelines", content=text, headers={"Content-Type": "application/yaml"}
        )
        if saved.status_code != 201:
            raise Refused(f"{args.file} was not deployed ({saved.status_code}):\n{explain(saved)}")
        name = saved.json()["name"]
        out(f"deployed {name}")
        if not (args.run or args.wait):
            return 0
        started = api.post(f"/api/pipelines/{name}/runs")
        if started.status_code != 201:
            raise Refused(f"{name} was not started ({started.status_code}):\n{explain(started)}")
        run = started.json()
        out(f"started run {run['run_id']}")
        while args.wait and run["status"] == "running":
            time.sleep(args.poll)
            run = api.get(f"/api/runs/{run['run_id']}").json()
        if run["status"] == "failed":
            raise Refused(f"run {run['run_id']} failed:\n  {run.get('error')}")
        if args.wait:
            out(f"run {run['run_id']} succeeded: {run.get('row_count')} rows")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pipeyard", description=__doc__.split("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    d = commands.add_parser("deploy", help="register a pipeline.yaml, and optionally run it")
    d.add_argument("file", help="the pipeline.yaml to deploy")
    d.add_argument("--url", default=os.environ.get("PIPEYARD_URL"), help="where pipeyard is")
    d.add_argument("--token", help="a token to send; otherwise PIPEYARD_TOKEN or the CI job's own")
    d.add_argument("--audience", default="pipeyard", help="the audience pipeyard expects")
    d.add_argument("--run", action="store_true", help="start a run once it is deployed")
    d.add_argument("--wait", action="store_true", help="run it and wait: fail if the run fails")
    d.add_argument("--poll", type=float, default=3, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if not args.url:
        parser.error("say where pipeyard is with --url or PIPEYARD_URL")
    try:
        return deploy(args)
    except (Refused, OSError, httpx.HTTPError) as e:
        print(f"pipeyard: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
