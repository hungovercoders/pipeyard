"""Write the published schemas: schemas/pipeline.schema.json and schemas/openapi.json.

Run `task schemas` after changing the pipeline model or an API route. A test fails if the
committed files no longer match the code.
"""

import json
from pathlib import Path

from pipeyard import contract
from pipeyard.app import create_app

OUT = Path(__file__).parent.parent / "schemas"


def render(document: dict) -> str:
    return json.dumps(document, indent=2) + "\n"


def documents(app=None) -> dict[str, str]:
    app = app or create_app()
    return {
        "pipeline.schema.json": render(contract.pipeline_json_schema()),
        "openapi.json": render(app.state.api_description()),
    }


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    for name, text in documents().items():
        (OUT / name).write_text(text)
        print(f"wrote schemas/{name}")
