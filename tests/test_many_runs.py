"""Run lists stay fast as runs pile up: records are kept in memory, and lists are paged."""

import dataclasses
import io
import re
import time
from datetime import UTC, datetime, timedelta

import pytest
from conftest import register

from pipeyard import contract
from pipeyard.app import RUNS_SHOWN
from pipeyard.storage import Storage

P = "/api/pipelines/fake-transactions"
T0 = datetime(2026, 1, 1, tzinfo=UTC)


def record(org: str, i: int, pipeline: str = "fake-transactions", **more) -> contract.RunRecord:
    at = T0 + timedelta(minutes=i)
    fields = {
        "run_id": f"{at:%Y%m%dt%H%M%Sz}-{i:08x}", "org_id": org, "pipeline": pipeline,
        "dataset": "transactions", "status": "succeeded", "started_at": at, "finished_at": at,
        "timeout_seconds": 60, "output_uri": "s3://b/x/", "row_count": 10,
    }  # fmt: skip
    return contract.RunRecord(**(fields | more))


def seed(storage, org: str, count: int) -> list[str]:
    """Run records written straight to S3, as if by an earlier life of pipeyard."""
    writer = Storage(storage.settings)  # its own: nothing here shares the app's memory
    runs = [record(org, i) for i in range(count)]
    for run in runs:
        writer.put_run(run)
    return [r.run_id for r in reversed(runs)]  # newest first


# --- paging --------------------------------------------------------------------------------


def test_the_api_lists_runs_a_page_at_a_time(client, storage, org, example_yaml):
    register(client, example_yaml)
    ids = seed(storage, org, 7)
    assert [r["run_id"] for r in client.get(f"{P}/runs").json()] == ids  # all fit in one page

    first = client.get(f"{P}/runs?limit=3").json()
    assert [r["run_id"] for r in first] == ids[:3]
    second = client.get(f"{P}/runs?limit=3&before={first[-1]['run_id']}").json()
    assert [r["run_id"] for r in second] == ids[3:6]
    last = client.get(f"{P}/runs?limit=3&before={second[-1]['run_id']}").json()
    assert [r["run_id"] for r in last] == ids[6:]  # fewer than asked for: the end
    assert client.get(f"{P}/runs?limit=3&before={ids[-1]}").json() == []


@pytest.mark.parametrize(
    ("query", "status"),
    [
        ("limit=0", 422),
        ("limit=1001", 422),
        ("limit=x", 422),
        ("before=../../etc", 422),
        ("before=20200101t000000z-00000000", 404),  # well formed, but no such run
    ],
)
def test_bad_paging_is_refused(client, example_yaml, query, status):
    register(client, example_yaml)
    assert client.get(f"{P}/runs?{query}").status_code == status


def test_paging_does_not_cross_pipelines_or_orgs(client, client_for, storage, org, example_yaml):
    register(client, example_yaml)
    ids = seed(storage, org, 3)
    storage.put_run(record(org, 50, pipeline="another"))
    storage.put_run(record("someone-else", 60))
    assert [r["run_id"] for r in client.get(f"{P}/runs").json()] == ids
    theirs = record("someone-else", 60).run_id
    assert client.get(f"{P}/runs?before={theirs}").status_code == 404
    assert client.get(f"{P}/runs?before={record(org, 50).run_id}").status_code == 404


def shown(html: str) -> list[str]:
    return re.findall(r'<td class="mono">(\d{8}t\d{6}z-[0-9a-f]{8})', html)


def test_the_runs_table_shows_a_page_with_a_way_to_older_runs(client, storage, org, example_yaml):
    register(client, example_yaml)
    ids = seed(storage, org, RUNS_SHOWN * 2 + 3)

    first = client.get("/pipelines/fake-transactions").text
    assert shown(first) == ids[:RUNS_SHOWN]
    assert f'hx-get="/pipelines/fake-transactions/runs?before={ids[RUNS_SHOWN - 1]}"' in first
    assert "Older runs" in first and "Newest runs" not in first

    second = client.get(f"/pipelines/fake-transactions/runs?before={ids[RUNS_SHOWN - 1]}").text
    assert shown(second) == ids[RUNS_SHOWN : RUNS_SHOWN * 2]
    assert "Older runs" in second and "Newest runs" in second

    third = client.get(f"/pipelines/fake-transactions/runs?before={ids[RUNS_SHOWN * 2 - 1]}").text
    assert shown(third) == ids[RUNS_SHOWN * 2 :]
    assert "Older runs" not in third and "Newest runs" in third


def test_a_short_list_has_no_pager(client, storage, org, example_yaml):
    register(client, example_yaml)
    seed(storage, org, RUNS_SHOWN)  # exactly one page
    html = client.get("/pipelines/fake-transactions").text
    assert len(shown(html)) == RUNS_SHOWN and 'class="pager"' not in html


def test_deleting_a_run_keeps_you_on_the_page_you_were_on(client, storage, org, example_yaml):
    register(client, example_yaml)
    ids = seed(storage, org, RUNS_SHOWN + 5)
    start = ids[RUNS_SHOWN - 1]  # the second page begins after this one
    page = client.get(f"/pipelines/fake-transactions/runs?before={start}").text
    victim = ids[RUNS_SHOWN + 1]
    assert f"/runs/{victim}/delete?before={start}" in page

    after = client.post(f"/pipelines/fake-transactions/runs/{victim}/delete?before={start}").text
    assert shown(after) == [i for i in ids[RUNS_SHOWN:] if i != victim]
    # Deleting the very run the page began after: there is no such page now, so the first.
    gone = client.post(f"/pipelines/fake-transactions/runs/{start}/delete?before={start}")
    assert gone.status_code == 200 and shown(gone.text)[0] == ids[0]


# --- the records in memory -----------------------------------------------------------------


def test_runs_written_by_another_process_appear(client, storage, settings, org, example_yaml):
    register(client, example_yaml)
    assert client.get(f"{P}/runs").json() == []
    other = Storage(settings)  # another process: nothing shared but the bucket
    other.put_run(record(org, 1))
    assert len(client.get(f"{P}/runs").json()) == 1
    other.put_run(record(org, 2))
    other.put_run(record(org, 3))
    assert [r["row_count"] for r in client.get(f"{P}/runs").json()] == [10, 10, 10]


def test_changes_by_another_process_show_when_everything_is_listed_again(settings, org):
    ours = Storage(dataclasses.replace(settings, run_relist_seconds=0.8))
    other = Storage(settings)
    for i in range(3):
        other.put_run(record(org, i))
    assert len(ours.list_runs(org)) == 3

    other.put_run(record(org, 0, status="failed", error="changed elsewhere"))
    other.delete_run(org, ["transactions"], record(org, 1).run_id)
    stale = ours.list_runs(org)  # only newer keys were asked for
    assert len(stale) == 3 and stale[-1]["status"] == "succeeded"

    time.sleep(0.9)
    fresh = ours.list_runs(org)
    assert [r["run_id"] for r in fresh] == [record(org, 2).run_id, record(org, 0).run_id]
    assert (fresh[-1]["status"], fresh[-1]["error"]) == ("failed", "changed elsewhere")


def test_our_own_changes_show_at_once(storage, org):
    for i in range(3):
        storage.put_run(record(org, i))
    assert len(storage.list_runs(org)) == 3
    storage.put_run(record(org, 0, status="failed", error="boom"))  # an old run, changed
    storage.delete_run(org, ["transactions"], record(org, 1).run_id)
    now = storage.list_runs(org)
    assert [(r["run_id"], r["status"]) for r in now] == [
        (record(org, 2).run_id, "succeeded"),
        (record(org, 0).run_id, "failed"),
    ]


def test_a_record_that_cannot_be_read_is_left_out(storage, org):
    storage.put_run(record(org, 1))
    storage.s3.put_object(
        Bucket=storage.bucket, Key=contract.run_key(org, "20260101t000500z-0000beef"), Body=b"{"
    )
    assert [r["run_id"] for r in storage.list_runs(org)] == [record(org, 1).run_id]


def test_orgs_do_not_share_records(storage, org):
    storage.put_run(record(org, 1))
    storage.put_run(record("someone-else", 2))
    assert [r["run_id"] for r in storage.list_runs(org)] == [record(org, 1).run_id]
    assert [r["run_id"] for r in storage.list_runs("someone-else")] == [
        record("someone-else", 2).run_id
    ]


# --- 50,000 runs ---------------------------------------------------------------------------


class CountingS3:
    """S3 with a great many run records, which counts what it is asked for.

    The AWS Emulator keeps at most 1,000 objects in a bucket, so 50,000 real records cannot
    be tried here. What this shows is the number of requests a run list costs and the time
    pipeyard itself spends, not how long S3 takes to answer.
    """

    def __init__(self, org: str, count: int):
        self.prefix = contract.runs_prefix(org)
        runs = [record(org, i, pipeline=f"p{i % 20}") for i in range(count)]
        self.objects = {contract.run_key(org, r.run_id): r.model_dump_json().encode() for r in runs}
        self.keys = sorted(self.objects)
        self.lists = self.gets = 0

    def get_paginator(self, _):
        return self

    def paginate(self, Bucket, Prefix, StartAfter=""):  # noqa: N803 - boto3's names
        keys = [k for k in self.keys if k.startswith(Prefix) and k > StartAfter]
        for at in range(0, max(len(keys), 1), 1000):  # S3 answers 1,000 keys at a time
            self.lists += 1
            yield {
                "Contents": [
                    {"Key": k, "ETag": f'"{len(self.objects[k])}-{k[-13:]}"'}
                    for k in keys[at : at + 1000]
                ]
            }

    def get_object(self, Bucket, Key):  # noqa: N803
        self.gets += 1
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType):  # noqa: N803
        self.objects[Key] = Body
        self.keys = sorted(self.objects)


def test_a_run_list_does_not_slow_down_with_50_000_runs(settings, org):
    count = 50_000
    s3 = CountingS3(org, count)
    storage = Storage(dataclasses.replace(settings, run_relist_seconds=60))
    storage._s3 = lambda _org: s3

    assert len(storage.list_runs(org)) == count  # the first time: every record is read
    assert (s3.lists, s3.gets) == (50, count)

    # After that, a list asks S3 one question and reads nothing.
    s3.lists = s3.gets = 0
    started = time.perf_counter()
    for _ in range(10):
        runs = storage.list_runs(org, "p7")
    each = (time.perf_counter() - started) / 10
    assert len(runs) == count // 20 and runs[0]["started_at"] > runs[-1]["started_at"]
    assert (s3.lists, s3.gets) == (10, 0)
    assert each < 0.1, f"a warm run list took {each:.3f} s"

    # A new run costs one more read, not fifty thousand.
    storage.put_run(record(org, count, pipeline="p7"))
    s3.lists = s3.gets = 0
    assert len(storage.list_runs(org, "p7")) == count // 20 + 1
    assert (s3.lists, s3.gets) == (1, 1)
