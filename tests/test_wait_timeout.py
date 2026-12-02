"""wait_timeout: the flows do what W1 and W2 rely on, and the harness reads the queues while CDF waits."""

import time

import pytest

from cdfx import config, lab
from cdfx.builder.lib import check, iter_processors
from cdfx.lab import connections_of, id_diff
from suites import wait_timeout

FIRE = time.time() + 600
VARIANTS = wait_timeout.LOADS + wait_timeout.FIXES


def build(variant, n=1000):
    return wait_timeout.build(variant, FIRE, n)


def period_of(variant, n=1000):
    return next(p["schedulingPeriod"] for _, _, p in iter_processors(build(variant, n)) if p["name"] == "EXP Stage")


def seconds(period):
    value, unit = period.split()

    return int(value) * {"millis": 0.001, "sec": 1, "day": 86400}[unit]


@pytest.mark.parametrize("variant", VARIANTS)
def test_every_variant_passes_the_checks(variant):
    assert check(build(variant))["problems"] == []


@pytest.mark.parametrize("variant", VARIANTS)
def test_every_variant_has_the_same_identifiers(variant):
    # Only EXP Stage's schedule changes, so nothing is added or removed.
    d = id_diff(build("load"), build(variant))

    assert d["removed"] == [] and d["added"] == []
    assert connections_of(build(variant)) == ["exp-held", "exp-staged"]


def test_the_group_comment_does_not_change_between_variants():
    groups = {build(v)["flowContents"]["processGroups"][0]["comments"] for v in VARIANTS}

    assert len(groups) == 1


def test_w1_cannot_drain_within_its_wait():
    spec = wait_timeout.TRIALS["W1"]

    assert spec.load == "load"
    assert seconds(period_of(spec.load)) > spec.wait_minutes * 60


@pytest.mark.parametrize("n", (100, wait_timeout.DEFAULT_N, wait_timeout.MAX_N))
def test_w2_drains_inside_its_wait_whatever_n(n):
    spec = wait_timeout.TRIALS["W2"]
    drain = n * seconds(period_of(spec.load, n))

    # Well inside the wait, and long enough to be under way at the swap.
    assert 5 * 60 < drain < spec.wait_minutes * 60 - 3 * 60


def test_both_trials_use_stop_and_process_data_with_their_own_wait():
    assert {t: (s.strategy, s.wait_minutes) for t, s in wait_timeout.TRIALS.items()} == {
        "W1": ("STOP_AND_PROCESS_DATA", 1), "W2": ("STOP_AND_PROCESS_DATA", 15)}


# ---------------------------------------------------------------------
# The readings while CDF works, against a fake tenant
# ---------------------------------------------------------------------


class FakeTenant:
    """A swap that CDF finishes 200 s after it is sent."""

    def __init__(self, name):
        self.name, self.t, self.sent = name, 1_000_000.0, None

    def now(self):
        return self.t

    def sleep(self, seconds):
        self.t += seconds

    def argv(self, plane, args):
        return [plane] + [str(a) for a in args]

    def df(self, *args):
        self.sent = self.t
        return {}

    def deployment_facts(self, crn):
        return {"name": self.name}

    def done(self):
        return self.sent is not None and self.t >= self.sent + 200

    def flow_facts(self, deployment, flow):
        return {"state": "GOOD_HEALTH", "flow_version_crn": "<fix>"} if self.done() else {"state": "UPDATING"}

    def deployment_events(self, deployment, max_items=20):
        events = [{"name": "Change Flow Version Initiated", "firstOccurrence": self.sent * 1000}]

        if self.done():
            events.append({"name": "Change Flow Version Completed", "firstOccurrence": (self.sent + 200) * 1000})

        return events

    def metric_charts(self, deployment, flow, system=True):
        return {"charts": []}


@pytest.fixture
def fake_lab(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "OUT_DIR", str(tmp_path))
    the_lab = lab.Lab(wait_timeout, live=False)
    the_lab.live, the_lab.client = True, FakeTenant(the_lab.name)
    the_lab.state.update(deployment_crn="<deployment>", deployed_flow_crn="<flow>")

    return the_lab


def test_the_queues_are_read_every_minute_while_cdf_works(fake_lab):
    outcome = fake_lab.change_version("<fix>", "STOP_AND_PROCESS_DATA", 15, watch=["exp-held", "exp-staged"])

    assert outcome["facts"]["flow_version_crn"] == "<fix>"
    assert 3 <= len(outcome["during"]) <= 4
    assert all(set(r["connections"]) == {"exp-held", "exp-staged"} for r in outcome["during"])
    assert outcome["finished"] - outcome["started"] >= 200


def test_a_failed_reading_does_not_end_the_wait(fake_lab, monkeypatch):
    monkeypatch.setattr(fake_lab, "gauges", lambda *a: 1 / 0)
    outcome = fake_lab.change_version("<fix>", "STOP_AND_PROCESS_DATA", 15, watch=["exp-staged"])

    assert outcome["facts"]["state"] == "GOOD_HEALTH"
    assert "ZeroDivisionError" in outcome["during"][0]["error"]


def test_without_watch_nothing_is_read(fake_lab):
    assert fake_lab.change_version("<fix>", "ONLY_RESTART_AFFECTED_COMPONENTS")["during"] == []


def test_the_verdict_gives_the_swap_time_against_the_wait():
    record = {"live": True, "n": 1000, "applied": True, "strategy": "STOP_AND_PROCESS_DATA", "wait_minutes": 15,
              "after": [{"total": 1000}], "redeploy": {"started": 0, "finished": 9 * 60}}

    assert lab.verdict(record) == "preserved (1000/1000); the swap took 9.0 min (wait 15)"

    record.update(strategy="ONLY_RESTART_AFFECTED_COMPONENTS", wait_minutes=None)
    assert lab.verdict(record) == "preserved (1000/1000)"
