"""The whole org's lineage on one page, checked against what the latest runs did."""

from conftest import register

from pipeyard.contract import parse_pipeline
from pipeyard.lineage import GAP_X, NODE_W, layout, org_graph


def pipeline(name: str, output: str, reads: str | None = None, report: str | None = None) -> str:
    text = f"name: {name}\nimage: img:1\noutputs: [{{dataset: {output}}}]\n"
    if reads:
        text += f"inputs: [{{dataset: {reads}}}]\n"
    if report:
        text += f"reports: [{{name: {report}, image: app:1, dataset: {output}}}]\n"
    return text


CHAIN = [
    pipeline("ingest", "raw"),
    pipeline("clean", "tidy", reads="raw"),
    pipeline("summarise", "daily", reads="tidy", report="Daily sales"),
]


def edges(graph: dict) -> set[tuple[str, str, str]]:
    return {(e["from"], e["to"], e["status"]) for e in graph["edges"]}


def test_a_chain_of_three_pipelines_is_one_graph():
    graph = org_graph([parse_pipeline(t) for t in CHAIN], {})
    assert [n["id"] for n in graph["nodes"]] == [
        "pipeline:ingest", "dataset:raw", "pipeline:clean", "dataset:tidy",
        "pipeline:summarise", "dataset:daily", "report:summarise/daily-sales",
    ]  # fmt: skip
    assert edges(graph) == {
        ("pipeline:ingest", "dataset:raw", "declared"),
        ("dataset:raw", "pipeline:clean", "declared"),
        ("pipeline:clean", "dataset:tidy", "declared"),
        ("dataset:tidy", "pipeline:summarise", "declared"),
        ("pipeline:summarise", "dataset:daily", "declared"),
        ("dataset:daily", "report:summarise/daily-sales", "declared"),
    }
    report = graph["nodes"][-1]
    assert (report["label"], report["href"]) == (
        "Daily sales",
        "/pipelines/summarise/reports/daily-sales",
    )


def test_layout_runs_left_to_right_one_column_per_step():
    placed = layout(org_graph([parse_pipeline(t) for t in CHAIN], {}))
    xs = [n["x"] for n in placed["nodes"]]
    assert xs == sorted(xs) and len(set(xs)) == 7  # seven steps, seven columns
    assert xs[1] - xs[0] == NODE_W + GAP_X
    assert len({n["y"] for n in placed["nodes"]}) == 1  # a straight line
    assert placed["width"] > xs[-1] + NODE_W and placed["height"] > placed["nodes"][0]["y"]
    assert all(e["path"].startswith("M") for e in placed["edges"])


def test_layout_stacks_what_shares_a_step_and_survives_a_loop():
    fan = [pipeline("a", "one"), pipeline("b", "two"), pipeline("c", "three", reads="one")]
    placed = layout(org_graph([parse_pipeline(t) for t in fan], {}))
    at = {n["id"]: (n["x"], n["y"]) for n in placed["nodes"]}
    assert at["pipeline:a"][0] == at["pipeline:b"][0] == at["pipeline:c"][0] - 2 * (NODE_W + GAP_X)
    assert at["pipeline:a"][1] != at["pipeline:b"][1]
    assert len(set(at.values())) == len(at)  # nothing is drawn on top of anything else

    loop = [pipeline("there", "x", reads="y"), pipeline("back", "y", reads="x")]
    placed = layout(org_graph([parse_pipeline(t) for t in loop], {}))  # must come back
    assert len(placed["nodes"]) == 4 and len(placed["edges"]) == 4

    assert layout({"nodes": [], "edges": []})["width"] >= 0


def test_edges_say_where_the_latest_run_and_the_yaml_disagree():
    specs = [parse_pipeline(pipeline("clean", "tidy", reads="raw"))]
    same = org_graph(specs, {"clean": {"inputs": ["raw"], "outputs": ["tidy"]}})
    assert {s for *_, s in edges(same)} == {"declared"}

    # Its latest run read `old` and wrote `tidy`; the YAML has since been pointed at `raw`.
    moved = org_graph(specs, {"clean": {"inputs": ["old"], "outputs": ["tidy"]}})
    assert edges(moved) == {
        ("dataset:raw", "pipeline:clean", "changed_since_last_run"),
        ("dataset:old", "pipeline:clean", "last_run_only"),
        ("pipeline:clean", "dataset:tidy", "declared"),
    }


def test_the_api_and_the_page_show_the_whole_chain(client, client_for):
    assert client.get("/api/lineage").json() == {"nodes": [], "edges": []}
    assert "Nothing to show yet" in client.get("/lineage").text
    for text in CHAIN:
        register(client, text)
    graph = client.get("/api/lineage").json()
    assert len(graph["nodes"]) == 7 and len(graph["edges"]) == 6
    page = client.get("/lineage").text
    for label in ("ingest", "raw", "clean", "tidy", "summarise", "daily", "Daily sales"):
        assert f">{label}</text>" in page, label
    assert page.count("<rect ") == 7 and page.count('marker-end="url(#tip)"') == 6
    assert 'href="/lineage" class="on"' in page and "Dashed lines" not in page
    assert '<main class="wide">' in page and "<main>" in client.get("/pipelines").text
    assert client_for("someone-else").get("/api/lineage").json() == {"nodes": [], "edges": []}


def test_a_run_then_an_edit_shows_as_a_disagreement(client, example_yaml):
    register(client, example_yaml)
    run = client.post("/api/pipelines/fake-transactions/runs").json()
    client.get(f"/api/runs/{run['run_id']}")
    assert {e["status"] for e in client.get("/api/lineage").json()["edges"]} == {"declared"}

    register(client, example_yaml.replace("dataset: transactions", "dataset: payments"))
    statuses = {(e["to"], e["status"]) for e in client.get("/api/lineage").json()["edges"]}
    assert ("dataset:payments", "changed_since_last_run") in statuses
    assert ("dataset:transactions", "last_run_only") in statuses
    page = client.get("/lineage").text
    assert "Dashed lines" in page and "no longer declared" in page


def test_pipeline_and_dataset_pages_link_to_the_whole_chain(client, example_yaml):
    register(client, example_yaml)
    run = client.post("/api/pipelines/fake-transactions/runs").json()
    client.get(f"/api/runs/{run['run_id']}")
    for path in ("/pipelines/fake-transactions", "/datasets/transactions"):
        assert 'href="/lineage">See the whole chain' in client.get(path).text
