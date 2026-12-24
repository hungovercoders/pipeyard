"""CDK entry point.

Context (all optional), passed as -c name=value:
  org_id, certificate_arn, domain_name, allow_insecure_http, oidc_issuer, oidc_client_id,
  oidc_org_claim, role_claim, editor_role, github_deployers, openlineage_url.
See docs/deploy-aws.md and docs/sign-in.md.
"""

import aws_cdk as cdk
from stack import PipeyardStack

app = cdk.App()
PipeyardStack(
    app,
    "pipeyard",
    org_id=app.node.try_get_context("org_id") or "demo",
    certificate_arn=app.node.try_get_context("certificate_arn"),
    openlineage_url=app.node.try_get_context("openlineage_url"),
    domain_name=app.node.try_get_context("domain_name"),
    allow_insecure_http=str(app.node.try_get_context("allow_insecure_http")).lower() == "true",
    oidc_issuer=app.node.try_get_context("oidc_issuer"),
    oidc_client_id=app.node.try_get_context("oidc_client_id"),
    oidc_org_claim=app.node.try_get_context("oidc_org_claim"),
    role_claim=app.node.try_get_context("role_claim"),
    editor_role=app.node.try_get_context("editor_role"),
    github_deployers=app.node.try_get_context("github_deployers"),
)
app.synth()
