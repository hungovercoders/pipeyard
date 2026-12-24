# Deploy a pipeline from GitHub Actions

A pipeline usually lives in its own repository: the code, a Dockerfile and a
`pipeline.yaml`. This page sets up that repository so a push deploys the pipeline to
your pipeyard, **with no password or token stored in GitHub**.

## How it works

Every GitHub Actions job can ask GitHub for a short-lived token that says which
repository and branch it is running for. pipeyard checks that token against GitHub's
public keys, then looks the repository up in a list you give it.

```mermaid
sequenceDiagram
    participant J as Workflow job
    participant G as GitHub
    participant P as pipeyard
    J->>G: who am I? (audience: pipeyard)
    G-->>J: a signed token: repository acme-co/orders, ref refs/heads/main
    J->>P: POST /api/pipelines, with the token
    P->>G: fetch public keys
    P->>P: signature good? repository on the list? branch allowed? pipeline name allowed?
    P-->>J: 201 deployed
```

The token lasts a few minutes and is useless outside that job.

## 1. Tell pipeyard which repositories may deploy

Set `PIPEYARD_GITHUB_DEPLOYERS` to a JSON mapping. With the CDK stack, pass it as context:

```bash
task deploy -- -c 'github_deployers={"acme-co/orders": {"org": "acme", "pipelines": ["orders", "orders-*"], "ref": "refs/heads/main"}}'
```

| Key | Required | Meaning |
| --- | --- | --- |
| `org` | yes | The org the repository deploys to. It comes from this list, never from the token. |
| `pipelines` | no | Pipeline names the repository may deploy and run. `*` matches any run of characters. Default: any name. |
| `ref` | no | The only ref allowed, such as `refs/heads/main`. Default: any branch, tag or pull request. |

Set `ref`. Without it, a pull request branch in that repository can deploy too.

Leaving the setting empty (the default) turns the whole feature off: GitHub tokens are
then refused like any unknown token. A list pipeyard cannot read stops it from starting,
with a message that names the entry.

| Setting | Default | Meaning |
| --- | --- | --- |
| `PIPEYARD_GITHUB_DEPLOYERS` | empty | The list above |
| `PIPEYARD_GITHUB_AUDIENCE` | `pipeyard` | The audience the token must be issued for |
| `PIPEYARD_GITHUB_ISSUER` | `https://token.actions.githubusercontent.com` | Change only for GitHub Enterprise Server |

## 2. Add the workflow

```yaml
name: Deploy pipeline
on:
  push:
    branches: [main]

permissions:
  contents: read
  id-token: write   # lets the job ask GitHub who it is

jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      # Build and push your image here, to wherever pipeyard pulls it from.
      - uses: hungovercoders/pipeyard@main
        with:
          url: https://pipeyard.example.com
          file: pipeline.yaml
          run: "true"   # optional: run it now, and fail the job if the run fails
```

| Input | Default | Meaning |
| --- | --- | --- |
| `url` | required | Where your pipeyard is |
| `file` | `pipeline.yaml` | The file to deploy |
| `run` | `false` | `true` starts a run and waits for it |
| `audience` | `pipeyard` | Must match `PIPEYARD_GITHUB_AUDIENCE` |

Outputs: `pipeline` (the name deployed) and `run-id`.

The job must be able to reach your pipeyard. GitHub's hosted runners are on the public
internet, so a pipeyard that is only reachable inside your network needs a self-hosted
runner.

## From a terminal, or another CI system

The same thing is available as a command, installed with pipeyard:

```bash
pipeyard deploy pipeline.yaml --url https://pipeyard.example.com --wait
```

It takes a token from `--token` or `PIPEYARD_TOKEN`. Inside a GitHub Actions job it asks
GitHub for one itself. `--run` starts a run; `--wait` also waits for it and exits 1 if
the run fails. Problems with the file are printed one per line.

## What a workflow may do

| | |
| --- | --- |
| Register or replace a pipeline whose name it was given | yes |
| Start a run of such a pipeline, and read runs, datasets and logs in its org | yes |
| Delete anything, or save or delete a data contract | no (403) |
| Touch a pipeline whose name is not on its list | no (403) |
| Use the web pages' buttons | no (403) |

Reads are org-wide: a repository on the list can read every dataset in its org through
the API. Give a repository its own org if that is too much.

## What has been tested

This repository's own CI deploys to a pipeyard started inside the job, using a real
GitHub token checked against GitHub's real keys, and confirms that a pipeline name off
the list is refused. It has not been tried against GitHub Enterprise Server, or against
a pipeyard running on AWS.
