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


@pytest.mark.parametrize("n", (100, wait_timeout.DEFAULT_N, wait_timeout.MAX_N))
def test_w3_empties_between_cdfs_15_minutes_and_its_wait_whatever_n(n):
    spec = wait_timeout.TRIALS["W3"]
    drain = n * seconds(period_of(spec.load, n))

    # Left after a swap sent 2-4 minutes into the batch: past 15 min by a
    # margin, and inside the wait by one.
    assert 15 * 60 + 3 * 60 < drain - 4 * 60 < drain - 2 * 60 < spec.wait_minutes * 60 - 5 * 60


def test_only_w3s_load_lets_the_batch_leave():
    def park(variant):
        return next(p["scheduledState"] for _, _, p in iter_processors(build(variant)) if p["name"] == "EXP Park")

    assert {v: park(v) for v in VARIANTS} == {"load": "DISABLED", "load-draining": "DISABLED",
                                              "load-through": "ENABLED", "F1": "DISABLED"}
    assert wait_timeout.TRIALS["W3"].drains and not any(s.drains for t, s in wait_timeout.TRIALS.items() if t != "W3")


def test_every_trial_uses_stop_and_process_data_with_its_own_wait():
    assert {t: (s.strategy, s.wait_minutes) for t, s in wait_timeout.TRIALS.items()} == {
        "W1": ("STOP_AND_PROCESS_DATA", 1), "W2": ("STOP_AND_PROCESS_DATA", 15),
        "W3": ("STOP_AND_PROCESS_DATA", 30)}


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


def test_a_draining_trials_verdict_gives_what_was_left_when_cdf_answered():
    def during(staged, held):
        return {"connections": {"exp-staged": {"queued_count": staged}, "exp-held": {"queued_count": held}}}

    record = {"live": True, "n": 1000, "applied": True, "strategy": "STOP_AND_PROCESS_DATA", "wait_minutes": 30,
              "drains": True, "after": [{"total": 0}],
              "redeploy": {"started": 0, "finished": 21 * 60,
                           "during": [during(900.0, 0.0), during(40.0, 1.0), {"error": "x"}, during(None, 0.0)]}}

    assert lab.verdict(record) == ("41 of 1000 still queued at the last reading before CDF answered; "
                                   "the swap took 21.0 min (wait 30)")

    record.update(applied=False, redeploy=dict(record["redeploy"], finished=15 * 60,
                                               facts={"state": "BAD_HEALTH", "detailed_state": "FAILED_X"}))
    assert lab.verdict(record).startswith("change not applied (BAD_HEALTH FAILED_X); 41 of 1000 still queued")


def test_a_draining_load_is_in_once_it_shows_not_when_it_holds_n(fake_lab, monkeypatch):
    # The empty check before the batch reads 0; the batch then shows 870
    # and draining, never the same twice.
    shown = []

    def settle(connections, since, minutes, until=None, empty=None, hold=True):
        total = 0 if until and until(0) else 870
        shown.append((hold, until(total) if until else None))

        return [{"total": total}]

    monkeypatch.setattr(fake_lab, "settle", settle)
    monkeypatch.setattr(fake_lab, "import_version", lambda *a: "<v>")
    monkeypatch.setattr(fake_lab, "change_version", lambda *a, **k: {"result": {}, "facts": {"flow_version_crn": "<v>"},
                                                                    "finished": fake_lab.now(), "during": []})
    monkeypatch.setattr(fake_lab, "ensure_kpis", lambda c: None)
    monkeypatch.setattr(fake_lab, "running_connections", lambda f: ["exp-held", "exp-staged"])
    monkeypatch.setattr(fake_lab, "evidence", lambda: {})
    monkeypatch.setattr(lab, "verdict", lambda r: "v")
    record = lab.run_trial(fake_lab, "W3", 1000, 1, 1)

    assert "aborted" not in record["verdict"]
    assert shown[1] == (False, True)
