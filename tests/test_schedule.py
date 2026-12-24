"""Pipelines with a schedule run by themselves, at most one at a time."""

from datetime import UTC, datetime, timedelta

import pytest
from conftest import register

from pipeyard import contract
from pipeyard.contract import ContractError, cron_next, cron_previous, parse_pipeline
from pipeyard.runner import RunState

P = "/api/pipelines/fake-transactions"


def at(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


CASES = [
    # expression, now, the time before (or at) now, the time after
    ("0 6 * * *", "2026-03-10 06:00", "2026-03-10 06:00", "2026-03-11 06:00"),
    ("0 6 * * *", "2026-03-10 05:59", "2026-03-09 06:00", "2026-03-10 06:00"),
    ("*/15 * * * *", "2026-03-10 10:07", "2026-03-10 10:00", "2026-03-10 10:15"),
    ("30 9-17/4 * * *", "2026-03-10 14:00", "2026-03-10 13:30", "2026-03-10 17:30"),
    ("0 0 1 * *", "2026-03-10 00:00", "2026-03-01 00:00", "2026-04-01 00:00"),
    ("0 0 1 1,7 *", "2026-03-10 00:00", "2026-01-01 00:00", "2026-07-01 00:00"),
    ("0 9 * * 1-5", "2026-03-14 12:00", "2026-03-13 09:00", "2026-03-16 09:00"),  # a Saturday
    ("0 9 * * 0", "2026-03-10 12:00", "2026-03-08 09:00", "2026-03-15 09:00"),  # Sundays
    ("0 9 * * 7", "2026-03-10 12:00", "2026-03-08 09:00", "2026-03-15 09:00"),  # 7 is Sunday too
    ("0 0 29 2 *", "2026-03-10 00:00", "2024-02-29 00:00", "2028-02-29 00:00"),
    # A day of month and a day of week together: either will do, as cron has it.
    ("0 0 13 * 5", "2026-03-10 00:00", "2026-03-06 00:00", "2026-03-13 00:00"),
    ("0 0 13 * 5", "2026-03-14 00:00", "2026-03-13 00:00", "2026-03-20 00:00"),
    ("59 23 31 12 *", "2026-12-31 23:59", "2026-12-31 23:59", "2027-12-31 23:59"),
]


@pytest.mark.parametrize(("expression", "now", "before", "after"), CASES)
def test_cron_times(expression, now, before, after):
    assert cron_previous(expression, at(now)) == at(before)
    assert cron_next(expression, at(now)) == at(after)


BAD = [
    ("0 6 * *", "schedule: must be five fields"),
    ("every day", "schedule: must be five fields"),
    ("60 6 * * *", "schedule: the minute '60' must be within 0 to 59"),
    ("0 24 * * *", "schedule: the hour '24' must be within 0 to 23"),
    ("0 6 0 * *", "schedule: the day of month '0' must be within 1 to 31"),
    ("0 6 * 13 *", "schedule: the month '13' must be within 1 to 12"),
    ("0 6 * * 8", "schedule: the day of week '8' must be within 0 to 7"),
    ("0 6 * * mon", "schedule: the day of week 'mon' is not understood"),
    ("*/0 * * * *", "schedule: the minute '*/0' must be within 0 to 59"),
    ("5-1 * * * *", "schedule: the minute '5-1' must be within 0 to 59"),
    ("1,,2 * * * *", "schedule: the minute '1,,2' is not understood"),
    ("0 0 31 2 *", "schedule: never comes round: no date matches it"),
]


@pytest.mark.parametrize(("expression", "message"), BAD)
def test_schedules_that_are_refused(example_yaml, expression, message):
    with pytest.raises(ContractError) as e:
        parse_pipeline(example_yaml + f'schedule: "{expression}"\n')
    assert len(e.value.errors) == 1 and e.value.errors[0].startswith(message), e.value.errors


def scheduled(client, app, example_yaml, expression: str, saved: str):
    """Register the example with a schedule, as if it had been saved at ``saved``.

    The tests' clock is in 2030, so that the runs they start (stamped with the real time)
    are older than the scheduled times they are for, as they would be in life.
    """
    register(client, example_yaml + f'schedule: "{expression}"\n')
    storage = app.state.storage
    real = storage.pipeline_times
    storage.pipeline_times = lambda org: dict.fromkeys(real(org), at(saved))
    return lambda now: app.state.run_schedules(at(now))


def runs(client) -> list[dict]:
    return client.get(f"{P}/runs").json()


def test_a_scheduled_pipeline_runs_at_its_time(client, app, example_yaml):
    tick = scheduled(client, app, example_yaml, "0 6 * * *", "2030-03-09 12:00")
    assert tick("2030-03-10 05:59") == [] and runs(client) == []
    (run_id,) = tick("2030-03-10 06:00")
    (run,) = runs(client)
    assert (run["run_id"], run["status"]) == (run_id, "succeeded")
    assert run["scheduled_for"].startswith("2030-03-10T06:00:00")
    assert tick("2030-03-10 06:01") == [] and tick("2030-03-10 06:30") == []  # once per time
    assert len(tick("2030-03-11 06:00")) == 1 and len(runs(client)) == 2

    start = client.get(f"/api/runs/{run_id}/lineage").json()[0]
    assert start["run"]["facets"]["nominalTime"]["nominalStartTime"] == "2030-03-10T06:00:00Z"
    page = client.get("/pipelines/fake-transactions").text
    assert "0 6 * * *</span> UTC" in page and "scheduled for 2030-03-10 06:00" in page


def test_the_sweep_looks_once_a_minute(client, app, example_yaml, monkeypatch):
    tick = scheduled(client, app, example_yaml, "0 6 * * *", "2030-03-09 12:00")
    assert tick("2030-03-10 05:59") == []
    looked = []
    monkeypatch.setattr(app.state.storage, "list_orgs", lambda: looked.append(1) or [])
    assert app.state.run_schedules(at("2030-03-10 05:59") + timedelta(seconds=30)) == []
    assert looked == []  # the same minute: nothing is listed again
    tick("2030-03-10 06:00")
    assert looked == [1]


def test_registering_does_not_run_a_time_that_had_already_passed(client, app, example_yaml):
    tick = scheduled(client, app, example_yaml, "0 6 * * *", "2030-03-10 06:20")
    assert tick("2030-03-10 06:21") == [] and runs(client) == []
    assert len(tick("2030-03-11 06:00")) == 1


def test_a_missed_time_runs_late_once_or_not_at_all(client, app, example_yaml):
    tick = scheduled(client, app, example_yaml, "*/10 * * * *", "2030-03-09 12:00")
    # pipeyard was down from before 06:00 to 06:45: four times went by, one run is made.
    (run_id,) = tick("2030-03-10 06:45")
    assert client.get(f"/api/runs/{run_id}").json()["scheduled_for"].startswith("2030-03-10T06:40")
    assert tick("2030-03-10 06:46") == [] and len(runs(client)) == 1

    client.delete(f"/api/runs/{run_id}")
    tick = scheduled(client, app, example_yaml, "0 6 * * *", "2030-03-10 12:00")  # daily now
    assert tick("2030-03-11 07:01") == [] and runs(client) == []  # over an hour late: skipped


def test_never_two_runs_of_a_pipeline_at_once(client, app, runner, example_yaml):
    tick = scheduled(client, app, example_yaml, "*/10 * * * *", "2030-03-09 12:00")
    runner.behaviour = "running"
    (first,) = tick("2030-03-10 06:00")
    assert tick("2030-03-10 06:10") == [] and tick("2030-03-10 06:11") == []  # still going
    runner.states[first] = RunState(False, 3, "boom")  # it ends, as a failure
    runner.behaviour = "ok"
    (late,) = tick("2030-03-10 06:12")  # the 06:10 time, as soon as the way is clear
    assert client.get(f"/api/runs/{late}").json()["scheduled_for"].startswith("2030-03-10T06:10")


def test_a_run_asked_for_by_hand_is_not_scheduled_and_counts(client, app, example_yaml):
    tick = scheduled(client, app, example_yaml, "0 6 * * *", "2026-03-09 12:00")
    by_hand = client.post(f"{P}/runs").json()
    assert by_hand["scheduled_for"] is None
    start = client.get(f"/api/runs/{by_hand['run_id']}/lineage").json()[0]
    assert "nominalTime" not in start["run"]["facets"]
    # It started after 06:00 today (the clock in this test is in the past), so 06:00 is done.
    assert tick("2026-03-10 06:00") == []


def test_schedules_run_for_every_org_and_only_where_set(client, client_for, app, example_yaml):
    tick = scheduled(client, app, example_yaml, "0 6 * * *", "2030-03-09 12:00")
    other = client_for("someone-else")
    register(other, example_yaml)  # no schedule
    third = client_for("a-third")
    register(third, example_yaml + 'schedule: "0 6 * * *"\n')
    assert len(tick("2030-03-10 06:00")) == 2
    assert len(runs(client)) == 1 and len(runs(third)) == 1 and runs(other) == []


def test_a_schedule_can_be_changed_or_removed(client, app, example_yaml):
    tick = scheduled(client, app, example_yaml, "0 6 * * *", "2030-03-09 12:00")
    register(client, example_yaml)  # saved again without it
    assert tick("2030-03-10 06:00") == [] and runs(client) == []
    assert "Schedule" not in client.get("/pipelines/fake-transactions").text


def test_orgs_are_listed_by_name_only(storage, client, client_for, example_yaml):
    register(client, example_yaml)
    register(client_for("someone-else"), example_yaml)
    storage.s3.put_object(Bucket=storage.bucket, Key="orgs/Not_An_Org/x", Body=b"")
    storage.s3.put_object(Bucket=storage.bucket, Key="elsewhere/x", Body=b"")
    orgs = storage.list_orgs()
    assert "someone-else" in orgs and len(orgs) == 2
    assert contract.ORG_ID_RE.fullmatch(orgs[0])


def test_stack_lets_the_control_plane_list_org_names_and_nothing_inside():
    from test_aws_mode import _resources, _stack

    statements = [
        st
        for policy in _resources(_stack(), "AWS::IAM::Policy")
        for st in policy["PolicyDocument"]["Statement"]
        if st.get("Condition", {}).get("StringEquals", {}).get("s3:prefix") == "orgs/"
    ]
    (listing,) = statements
    assert listing["Action"] == "s3:ListBucket"
    assert listing["Condition"]["StringEquals"]["s3:delimiter"] == "/"
