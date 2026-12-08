"""edge: the flows do what each E trial relies on, and the harness's new redeploy ways behave against a fake tenant."""

import time

import pytest

from cdfx import config, lab
from cdfx.builder.lib import check, iter_connections, iter_processors
from cdfx.builder.processors import relationships
from cdfx.lab import connections_of, id_diff
from suites import edge, redeploy_basic

FIRE = time.time() + 600
VARIANTS = edge.LOADS + edge.FIXES


def build(variant, n=1000):
    return edge.build(variant, FIRE, n)


def processor(variant, name, n=1000):
    return next(p for _, _, p in iter_processors(build(variant, n)) if p["name"] == name)


def connection(variant, name):
    return next(c for _, _, c in iter_connections(build(variant)) if c["name"] == name)


def seconds(period):
    value, unit = period.split()

    return int(value) * {"millis": 0.001, "sec": 1, "secs": 1, "day": 86400}[unit]


@pytest.mark.parametrize("variant", VARIANTS)
def test_every_variant_passes_the_checks(variant):
    assert check(build(variant))["problems"] == []


@pytest.mark.parametrize("variant", VARIANTS)
def test_every_variant_carries_the_parameter_context(variant):
    definition = build(variant)

    assert list(definition["parameterContexts"]) == [edge.CONTEXT]
    assert definition["flowContents"]["processGroups"][0]["parameterContextName"] == edge.CONTEXT


@pytest.mark.parametrize("suite, sent", [(edge, '[{"name": "cdfx-edge", "parameters": [{"name": "tag", "value": "v1"}]}]'),
                                         (redeploy_basic, None)])
def test_create_deployment_gives_every_parameter_a_value(suite, sent, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "OUT_DIR", str(tmp_path))
    the_lab, written = lab.Lab(suite, live=False), []
    monkeypatch.setattr(the_lab, "write", lambda plane, args, what: written.append(args) or {})
    the_lab.create_deployment("<version>")
    args = written[0]

    assert (args[args.index("--parameter-groups") + 1] if "--parameter-groups" in args else None) == sent


def test_the_flow_carries_the_values_create_deployment_sends():
    context = build("load")["parameterContexts"][edge.CONTEXT]

    assert {p["name"]: p["value"] for p in context["parameters"]} == edge.PARAMETERS[edge.CONTEXT]


def test_the_groups_do_not_change_between_variants():
    groups = {(g["identifier"], g["name"], g["comments"])
              for g in (build(v)["flowContents"]["processGroups"][0] for v in VARIANTS)}

    assert len(groups) == 1


def diff(trial, fix=None):
    spec = edge.TRIALS[trial]

    return id_diff(build(spec.load), build(fix or spec.fix))


@pytest.mark.parametrize("trial", ["E1", "E2", "E6", "E5b", "E3", "E8", "E9", "E10", "E11", "E11b"])
def test_these_fixes_keep_every_identifier(trial):
    d = diff(trial)

    assert d["removed"] == [] and d["added"] == []


def test_e9_both_swaps_keep_every_identifier():
    for fix in ("E9-fix", "E9-fix-b"):
        d = id_diff(build("load"), build(fix))

        assert d["removed"] == [] and d["added"] == []

    # The second differs from the first, so it is a real change on its own.
    assert processor("E9-fix", "EXP Broken") != processor("E9-fix-b", "EXP Broken")


def test_e5_replaces_the_lister_and_e5b_only_renames_it():
    assert diff("E5")["removed"] == ["connection e5-listed -> E5 Count", "processor E5 Lister"]
    assert diff("E5")["added"] == ["connection e5-listed-v2 -> E5 Count", "processor E5 Lister v2"]
    assert "processor E5 Lister (renamed) (was processor E5 Lister)" in diff("E5b")["kept"]


def test_e5_writes_where_it_lists_one_directory_per_batch():
    writer = processor("E5-load", "E5 Writer")["properties"]
    lister = processor("E5-load", "E5 Lister")["properties"]

    assert writer["Directory"] == lister["Input Directory"] == f"{edge.FILES}/e5-{int(FIRE)}"
    assert processor("E5-load", "E5 Name")["properties"]["filename"] == "${uuid}"


def test_e7_removes_the_connection_the_race_fills():
    d = diff("E7")

    assert d["removed"] == ["connection e7-moved -> E7 Broken"]
    assert d["added"] == ["connection e7-moved-v2 -> E7 Broken"]
    assert [edge.TRIALS[t].race_seconds for t in ("E7", "E7b")] == [30, 10]


def test_e9b_refused_fix_removes_the_queue_that_holds_the_batch():
    d = id_diff(build("load"), build("E9-refused"))

    assert d["removed"] == ["connection exp-staged -> EXP Broken"]
    assert edge.TRIALS["E9b"].then == "E9-fix"


def test_e12_is_e9b_with_restart_affected_swaps_that_wait_for_each_other():
    e9b, e12 = edge.TRIALS["E9b"], edge.TRIALS["E12"]

    assert (e12.fix, e12.then, e12.load, e12.strategy) == (e9b.fix, e9b.then, e9b.load, edge.ONLY)
    assert e12.then_waits and not e9b.then_waits and e12.gap_seconds == 60


def test_e1_has_a_full_queue_in_front_of_a_once_a_day_stage():
    assert connection("E1-load", "e1-full")["backPressureObjectThreshold"] == edge.THRESHOLD
    assert processor("E1-load", "E1 Broken")["schedulingPeriod"] == "1 day"
    assert processor("E1-fix", "E1 Broken")["schedulingPeriod"] == "0 sec"


def test_e2_and_e6_send_to_their_own_receivers():
    for lane, variant in (("e2", "E2-load"), ("e6", "E6-load")):
        title = lane.upper()
        port = processor(variant, f"{title} Receiver")["properties"]["Listening Port"]

        assert port == str(edge.PORTS[lane])
        assert processor(variant, f"{title} Sender")["properties"]["HTTP URL"] == \
            f"http://localhost:{port}/contentListener"

    assert len(set(edge.PORTS.values())) == 2
    assert connection("E2-load", "e2-received")["backPressureObjectThreshold"] == edge.THRESHOLD
    assert connection("E6-load", "e6-received")["backPressureObjectThreshold"] == 10000


def test_e2_changes_the_receiver_and_e6_the_sender():
    assert processor("E2-fix", "E2 Receiver") != processor("E2-load", "E2 Receiver")
    assert processor("E2-fix", "E2 Sender") == processor("E2-load", "E2 Sender")
    assert processor("E6-fix", "E6 Sender") != processor("E6-load", "E6 Sender")
    assert processor("E6-fix", "E6 Receiver") == processor("E6-load", "E6 Receiver")


@pytest.mark.parametrize("n", (100, edge.DEFAULT_N, edge.MAX_N))
def test_the_send_takes_about_send_seconds_whatever_n(n):
    send = n * seconds(processor("E2-load", "E2 Sender", n)["schedulingPeriod"])
    drain = n * seconds(processor("E8-fix", "E8 Broken", n)["schedulingPeriod"])
    even = n - n % 2
    feed = even * seconds(processor("E11-load", "E11 Feed", even)["schedulingPeriod"])

    for took in (send, drain, feed):
        assert 0.9 * edge.SEND_SECONDS <= took <= edge.SEND_SECONDS


def test_only_e4_uses_tag_refers_to_the_parameter():
    users = sorted({p["name"] for v in VARIANTS for _, _, p in iter_processors(build(v))
                    if any("#{" in value for value in p["properties"].values())})

    assert users == ["E4 Uses Tag"]
    assert set(edge.PROBES.values()) == {"E4 Uses Tag", "E4 Plain"}
    assert set(edge.PROBES) <= set(connections_of(build("E4-load")))
    assert all(processor("E4-load", name)["schedulingPeriod"] == "1 day" for name in edge.PROBES.values())


def test_e4_lanes_add_up_to_n():
    batches = [int(processor("E4-load", f"E4 Source {lane}", 999)["properties"]["Batch Size"]) for lane in "AB"]

    assert sum(batches) == 999


def test_e3_holds_its_thread_until_the_fix():
    load, fix = (processor(v, "E3 Stuck")["properties"] for v in ("E3-load", "E3-fix"))

    assert load["OnTrigger Pause Time"] == edge.PAUSE and fix["OnTrigger Pause Time"] == "0 sec"
    assert load["Ignore Interrupts When Paused"] == "true"


def test_e3b_holds_its_thread_for_an_hour_and_the_harness_waits_longer():
    load = processor("E3-load-long", "E3 Stuck")["properties"]
    spec = edge.TRIALS["E3b"]

    assert load["OnTrigger Pause Time"] == edge.LONG_PAUSE == "60 mins"
    assert load["Ignore Interrupts When Paused"] == "true"
    assert (spec.load, spec.fix) == ("E3-load-long", "E3-fix")
    assert spec.deadline_minutes * 60 > 60 * 60 > lab.DEPLOY_DEADLINE


def test_e8_makes_the_batch_on_one_node_and_spreads_it():
    assert processor("E8-load", "E8 Source")["executionNode"] == "PRIMARY"
    assert connection("E8-load", "e8-held")["loadBalanceStrategy"] == "ROUND_ROBIN"
    assert edge.TRIALS["E8"].scale_to == 3


def processors_of(variant):
    return {p["name"]: p for _, _, p in iter_processors(build(variant))}


def changed(load, fix):
    before, after = processors_of(load), processors_of(fix)

    return sorted(name for name in before if before[name] != after[name])


def incoming(variant, name):
    return sorted(c["name"] for _, _, c in iter_connections(build(variant)) if c["destination"]["name"] == name)


def test_e10_routes_each_flowfile_down_one_branch():
    route = processor("E10-load", "E10 Route")["properties"]

    assert processor("E10-load", "E10 Tag")["properties"]["cdfx.branch"] == "${random():mod(2)}"
    assert (route["b"], route["c"]) == ("${cdfx.branch:equals('0')}", "${cdfx.branch:equals('1')}")
    assert relationships("RouteOnAttribute", route) == ("b", "c", "unmatched")
    assert incoming("E10-load", "E10 Join") == ["e10-bd", "e10-cd"]


def test_e10_fills_the_route_to_b_and_the_fix_restarts_only_b():
    assert connection("E10-load", "e10-ab")["backPressureObjectThreshold"] == edge.THRESHOLD
    assert connection("E10-load", "e10-ac")["backPressureObjectThreshold"] == 10000
    assert processor("E10-load", "E10 B")["schedulingPeriod"] == "1 day"
    assert processor("E10-fix", "E10 B")["schedulingPeriod"] == "0 sec"
    assert changed("E10-load", "E10-fix") == ["E10 B"]


def test_e11_splits_n_over_two_into_pairs_that_merge_with_default_bins():
    assert processor("E11-load", "E11 Source")["properties"]["Batch Size"] == "500"
    assert processor("E11-load", "E11 Source")["properties"]["generate-ff-custom-text"].splitlines() == ["1", "2"]
    assert processor("E11-load", "E11 Split")["properties"]["Line Split Count"] == "1"
    route = processor("E11-load", "E11 Route")["properties"]
    assert (route["b"], route["c"]) == ("${fragment.index:equals('1')}", "${fragment.index:equals('2')}")
    merger = processor("E11-load", "E11 Merge")
    assert merger["properties"]["Merge Strategy"] == "Defragment"
    assert merger["properties"]["Maximum number of Bins"] == "5" and "Max Bin Age" not in merger["properties"]
    assert merger["autoTerminatedRelationships"] == ["merged"]
    assert incoming("E11-load", "E11 Merge") == ["e11-bd", "e11-cd"]


@pytest.mark.parametrize("fix, only", [("E11-fix", "E11 B"), ("E11-fix-merge", "E11 Merge")])
def test_each_e11_fix_restarts_one_processor(fix, only):
    assert changed("E11-load", fix) == [only]


def test_e11_wants_an_even_n():
    with pytest.raises(ValueError, match="even"):
        build("E11-load", 999)


def test_e13_refused_fix_removes_the_queue_that_holds_the_batch():
    d = diff("E13")

    assert d["removed"] == ["connection e13-staged -> E13 Slow"]
    assert d["added"] == ["connection e13-staged-v2 -> E13 Slow"]


def test_e13_can_empty_so_stop_and_process_data_can_finish():
    # Every processor the batch reaches runs, and the last one drops it.
    for variant in ("E13-load", "E13-refused"):
        lane = {name: p for name, p in processors_of(variant).items() if name.startswith("E13")}

        assert {name: p["scheduledState"] for name, p in lane.items()} == dict.fromkeys(lane, "ENABLED")
        assert lane["E13 Out"]["autoTerminatedRelationships"] == ["success"]
        assert incoming(variant, "EXP Park") == []

    n = edge.DEFAULT_N
    assert 0.9 * edge.SEND_SECONDS <= n * seconds(processor("E13-load", "E13 Slow")["schedulingPeriod"]) \
        <= edge.SEND_SECONDS


def test_e13_retries_with_a_drain_that_outlasts_the_batch():
    spec = edge.TRIALS["E13"]

    assert (spec.strategy, spec.retry, spec.fix, spec.load) == (edge.ONLY, "STOP_AND_PROCESS_DATA", "E13-refused",
                                                                "E13-load")
    assert spec.drains and spec.gap_seconds == 60
    assert spec.wait_minutes * 60 > edge.SEND_SECONDS


@pytest.mark.parametrize("properties, expected", [
    ({"Routing Strategy": "Route to Property name", "x": "${a}", "w": "${b}"}, ("w", "x", "unmatched")),
    ({"x": "${a}"}, ("x", "unmatched")),
    ({"Routing Strategy": "Route to 'matched' if all match", "x": "${a}"}, ("matched", "unmatched")),
])
def test_route_on_attributes_relationships_follow_its_strategy(properties, expected):
    assert relationships("RouteOnAttribute", properties) == expected


def test_every_until_empty_is_a_connection_of_the_flow_after_the_fix():
    for spec in edge.TRIALS.values():
        if spec.until_empty:
            assert spec.until_empty in connections_of(build(spec.then or spec.fix or spec.load))


# ---------------------------------------------------------------------
# Verdicts
# ---------------------------------------------------------------------


def test_probes_tell_which_stages_restarted():
    before = [{"connections": {"e4-a-held": {"queued_count": 0}, "e4-b-held": {"queued_count": 0}}}]
    after = [{"connections": {"e4-a-held": {"queued_count": 1}, "e4-b-held": {"queued_count": 0}}}]
    found = lab.probes(edge.PROBES, before, after)

    assert found == {"e4-a-held": {"processor": "E4 Uses Tag", "moved": 1},
                     "e4-b-held": {"processor": "E4 Plain", "moved": 0}}

    record = {"live": True, "n": 1000, "applied": True, "after": [{"total": 1000}], "probes": found}
    assert lab.verdict(record) == "preserved (1000/1000); restarted: E4 Uses Tag; not restarted: E4 Plain"


def test_tallies_give_each_named_queue_before_and_after():
    before = [{"connections": {"e11-failed": {"queued_count": 0}, "e11-joined": {"queued_count": 300}}}]
    after = [{"connections": {"e11-failed": {"queued_count": 12}, "e11-joined": {"queued_count": 988}}}]
    found = lab.tallies(edge.TALLIES, before, after)

    assert found == {"e11-failed": [0, 12]}

    record = {"live": True, "n": 1000, "applied": True, "after": [{"total": 1000}], "tallies": found}
    assert lab.verdict(record) == "preserved (1000/1000); e11-failed 0 -> 12"


def test_tallies_skip_a_flow_without_them_and_show_a_missing_reading():
    assert lab.tallies(edge.TALLIES, [{"connections": {"exp-held": {"queued_count": 0}}}], []) == {}
    assert lab.tallies(("e10-held",), [], [{"connections": {"e10-held": {"queued_count": 1000.0}}}]) == \
        {"e10-held": [None, 1000]}


def test_probes_skip_a_flow_without_them():
    assert lab.probes(edge.PROBES, [{"connections": {"exp-held": {"queued_count": 0}}}], []) == {}


@pytest.mark.parametrize("total, text", [(1000, "preserved (1000/1000)"), (990, "LOST 10 of 1000"),
                                         (2000, "duplicated: 2000 for 1000"),
                                         (None, "not counted (no fresh KPI sample)")])
def test_count_text(total, text):
    assert lab.count_text(total, 1000) == text


def test_the_verdict_says_which_version_runs_after_two_swaps():
    record = {"live": True, "n": 1000, "applied": False, "then": "E9-fix", "runs": "E9-refused",
              "after": [{"total": 1000}], "redeploy": {"facts": {"state": "BAD_HEALTH",
                                                                 "detailed_state": "FAILED_TO_CHANGE_FLOW_VERSION"}}}

    assert lab.verdict(record) == ("change not applied (BAD_HEALTH FAILED_TO_CHANGE_FLOW_VERSION); "
                                   "preserved (1000/1000); the flow runs E9-refused")


BUSY = ("An error occurred: Cannot change flow version for deployed flow with ID [c7c3] in deployment with ID "
        "[8c34] at the moment.  Current valid actions: [VIEW_NIFI] (Status Code: 409; Error Code: CONFLICT; "
        "Service: dfworkload; Operation: changeFlowVersionInDeployment; Request ID: 4cf3;)")


def test_the_verdict_names_a_second_swap_the_api_turned_away():
    # E9 live: CDF answered the second swap at once with a 409; the first applied.
    record = {"live": True, "n": 1000, "applied": False, "then": "E9-fix-b", "runs": "E9-fix",
              "after": [{"total": 1000}],
              "redeploy": {"first": {"result": {}},
                           "second": {"result": {"error": "The CDP CLI returned an error.", "stderr": BUSY}},
                           "result": {"error": "The CDP CLI returned an error.", "stderr": BUSY}}}

    assert lab.verdict(record) == ("the second swap was rejected: 409: Cannot change flow version at the moment. "
                                   "Current valid actions: [VIEW_NIFI]; preserved (1000/1000); "
                                   "the flow runs E9-fix")


REFUSED = {"state": "BAD_HEALTH", "detailed_state": "FAILED_TO_CHANGE_FLOW_VERSION"}
APPLIED = {"state": "GOOD_HEALTH", "detailed_state": "GOOD_HEALTH"}


def test_the_verdict_gives_each_swap_when_the_second_waits_for_the_first():
    record = {"live": True, "n": 1000, "applied": False, "fix": "E9-refused", "then": "E9-fix", "then_waits": True,
              "runs": "E9-refused", "after": [{"total": 1000}],
              "then_runs": {"first": "load", "second": "E9-refused", "resend": "E9-fix"},
              "redeploy": {"first": {"result": {}, "facts": REFUSED}, "second": {"result": {}, "facts": APPLIED},
                           "resend": {"result": {}, "facts": APPLIED}}}

    assert lab.verdict(record) == (
        "first swap (E9-refused): BAD_HEALTH FAILED_TO_CHANGE_FLOW_VERSION, the flow runs load; "
        "second swap (E9-fix): GOOD_HEALTH, the flow runs E9-refused (not the version asked for); "
        "resend swap (E9-fix): GOOD_HEALTH, the flow runs E9-fix; preserved (1000/1000)")


def test_the_verdict_gives_a_waiting_second_swap_that_was_rejected():
    record = {"live": True, "n": 1000, "applied": False, "fix": "E9-refused", "then": "E9-fix", "then_waits": True,
              "after": [{"total": 1000}], "then_runs": {"first": "load", "second": "load"},
              "redeploy": {"first": {"result": {}, "facts": REFUSED},
                           "second": {"result": {"error": "The CDP CLI returned an error.", "stderr": BUSY}}}}

    assert lab.verdict(record) == (
        "first swap (E9-refused): BAD_HEALTH FAILED_TO_CHANGE_FLOW_VERSION, the flow runs load; "
        "second swap (E9-fix): rejected (409: Cannot change flow version at the moment. Current valid actions: "
        "[VIEW_NIFI]); preserved (1000/1000)")


def test_the_verdict_counts_again_after_the_scale_down():
    record = {"live": True, "n": 1000, "applied": True, "after": [{"total": 1000}],
              "scale_down": {"after": [{"total": 998}]}}

    assert lab.verdict(record) == "preserved (1000/1000); back at 1 node: LOST 2 of 1000"


# ---------------------------------------------------------------------
# Two swaps, against a fake tenant
# ---------------------------------------------------------------------


class TwoSwaps:
    """
    CDF takes each swap `takes` seconds after it is sent and logs its
    outcome; with `folds`, it logs one outcome for both.
    """

    def __init__(self, name, folds=False, takes=100):
        self.name, self.t, self.sent, self.folds, self.takes = name, 1_000_000.0, [], folds, takes

    def now(self):
        return self.t

    def sleep(self, seconds):
        self.t += seconds

    def argv(self, plane, args):
        return [plane] + [str(a) for a in args]

    def df(self, *args):
        self.sent.append((self.t, args[args.index("--flow-version-crn") + 1]))
        return {}

    def dfw(self, *args):
        self.sent.append((self.t, args[0]))
        return {}

    def deployment_facts(self, crn):
        return {"name": self.name, "node_count": 3}

    def outcomes(self):
        done = [(t + self.takes, v) for t, v in self.sent if self.t >= t + self.takes]

        return done[:1] if self.folds else done

    def flow_facts(self, deployment, flow):
        done = self.outcomes()

        if not self.sent:
            return {"state": "GOOD_HEALTH", "flow_version_crn": "<load>"}

        if len(done) < (1 if self.folds else len(self.sent)):
            return {"state": "UPDATING"}

        return {"state": "GOOD_HEALTH", "flow_version_crn": done[-1][1]}

    def deployment_events(self, deployment, max_items=20):
        if not self.sent:
            return []

        return ([{"name": "Change Flow Version Initiated", "firstOccurrence": self.sent[0][0] * 1000}]
                + [{"name": "Change Flow Version Completed", "firstOccurrence": t * 1000} for t, _ in self.outcomes()])

    def metric_charts(self, deployment, flow, system=True):
        return {"charts": []}


@pytest.fixture
def two_swaps(tmp_path, monkeypatch):
    def make(**options):
        monkeypatch.setattr(config, "OUT_DIR", str(tmp_path))
        the_lab = lab.Lab(edge, live=False)
        the_lab.live, the_lab.client = True, TwoSwaps(the_lab.name, **options)
        the_lab.state.update(deployment_crn="<deployment>", deployed_flow_crn="<flow>")

        return the_lab

    return make


def test_the_second_swap_goes_out_without_waiting_and_both_outcomes_are_awaited(two_swaps):
    the_lab = two_swaps()
    outcome = the_lab.change_twice("<a>", "<b>", edge.ONLY, 5)
    (first, a), (second, b) = the_lab.client.sent

    assert (a, b) == ("<a>", "<b>") and second - first == 5
    assert outcome["facts"]["flow_version_crn"] == "<b>"
    assert outcome["events"].count("Change Flow Version Completed") == 2


def test_one_outcome_for_two_swaps_ends_the_wait_after_the_grace(two_swaps):
    the_lab = two_swaps(folds=True)
    outcome = the_lab.change_twice("<a>", "<b>", edge.ONLY, 5)

    assert outcome["events"].count("Change Flow Version Completed") == 1
    assert lab.SECOND_OUTCOME_GRACE <= outcome["finished"] - outcome["started"] < lab.DEPLOY_DEADLINE


@pytest.mark.parametrize("deadline_minutes, completed", [(None, 0), (90, 1)])
def test_a_trials_deadline_outlasts_a_swap_that_takes_an_hour(two_swaps, deadline_minutes, completed):
    the_lab = two_swaps(takes=60 * 60)
    outcome = the_lab.change_version("<fix>", edge.ONLY, deadline_minutes=deadline_minutes)

    assert outcome["events"].count("Change Flow Version Completed") == completed


def test_run_trial_passes_the_trials_deadline_on(two_swaps, monkeypatch):
    the_lab = two_swaps()
    seen = {}
    monkeypatch.setattr(the_lab, "import_version", lambda path, variant, *a: f"<{variant}>")
    monkeypatch.setattr(the_lab, "ensure_kpis", lambda connections: None)
    monkeypatch.setattr(the_lab, "evidence", lambda: {})
    monkeypatch.setattr(the_lab, "settle", lambda connections, since, minutes, until=None, empty=None:
                        [{"total": 0 if until and until(0) else 1000, "connections": {}}])

    def change_version(version, strategy, wait_minutes=None, watch=None, deadline_minutes=None):
        seen[version] = deadline_minutes
        return {"facts": {"flow_version_crn": version}, "started": the_lab.now(), "finished": the_lab.now()}

    monkeypatch.setattr(the_lab, "change_version", change_version)
    lab.run_trial(the_lab, "E3b", 1000, lead=12, settle=12)

    assert seen == {"<E3-load-long>": None, "<E3-fix>": 90}


@pytest.mark.parametrize("trial, order", [
    ("E8", ["scale 3", "sleep 5", "swap", "wait", "scale 1", "wait"]),
    ("E8b", ["scale 3", "wait", "swap", "wait", "scale 1", "wait"]),
])
def test_a_scale_trial_swaps_after_the_gap_or_once_the_nodes_are_up(two_swaps, monkeypatch, trial, order):
    the_lab = two_swaps()
    done = []
    monkeypatch.setattr(the_lab, "import_version", lambda path, variant, *a: f"<{variant}>")
    monkeypatch.setattr(the_lab, "ensure_kpis", lambda connections: None)
    monkeypatch.setattr(the_lab, "evidence", lambda: {})
    monkeypatch.setattr(the_lab, "settle", lambda connections, since, minutes, until=None, empty=None:
                        [{"total": 0 if until and until(0) else 1000, "connections": {}}])

    def change_version(version, strategy, wait_minutes=None, watch=None, **_):
        if version == "<E8-fix>":
            done.append("swap")
        return {"facts": {"flow_version_crn": version}, "started": the_lab.now(), "finished": the_lab.now()}

    def scale(nodes):
        done.append(f"scale {nodes}")
        return {"nodes": nodes}

    def wait_for_deployment():
        done.append("wait")
        return "GOOD_HEALTH"

    def sleep(seconds):
        if done and done[-1].startswith("scale"):
            done.append(f"sleep {seconds}")

    monkeypatch.setattr(the_lab, "change_version", change_version)
    monkeypatch.setattr(the_lab, "scale", scale)
    monkeypatch.setattr(the_lab, "wait_for_deployment", wait_for_deployment)
    monkeypatch.setattr(the_lab, "sleep", sleep)
    lab.run_trial(the_lab, trial, 1000, lead=12, settle=12)

    assert done == order


def test_the_verdict_gives_cdfs_reason_for_a_swap_it_turned_away():
    # E8 live: the swap sent 5 s into a scale-up.
    stderr = ("An error occurred: UNAVAILABLE: Deployment 'cdfx-edge' is not in a state to allow new flow "
              "deployments (Status Code: 500; Error Code: UNKNOWN; Service: df; Operation: initiateFlowInDeployment;)")
    record = {"live": True, "n": 1000, "applied": False, "after": [{"total": 1000}],
              "redeploy": {"result": {"error": "The CDP CLI returned an error.", "stderr": stderr}}}

    assert lab.verdict(record) == ("change not applied (500: UNAVAILABLE: Deployment 'cdfx-edge' is not in a state "
                                   "to allow new flow deployments); preserved (1000/1000)")


@pytest.mark.parametrize("import_seconds", [0, 12])
def test_a_race_sends_the_redeploy_before_the_batch(two_swaps, monkeypatch, import_seconds):
    the_lab = two_swaps()
    sent = {}

    def import_version(path, variant, *a):
        the_lab.sleep(import_seconds)
        return f"<{variant}>"

    monkeypatch.setattr(the_lab, "import_version", import_version)
    monkeypatch.setattr(the_lab, "ensure_kpis", lambda connections: None)
    monkeypatch.setattr(the_lab, "evidence", lambda: {})
    monkeypatch.setattr(the_lab, "settle", lambda connections, since, minutes, until=None, empty=None:
                        [{"total": 0 if until and until(0) else 1000, "connections": {}}])

    def change_version(version, strategy, wait_minutes=None, watch=None, **_):
        sent[version] = the_lab.now()
        return {"facts": {"flow_version_crn": version}, "started": the_lab.now(), "finished": the_lab.now()}

    monkeypatch.setattr(the_lab, "change_version", change_version)
    started = the_lab.now()
    record = lab.run_trial(the_lab, "E7", 1000, lead=12, settle=12)

    assert record["fire"] - sent["<E7-fix>"] == record["sent_before_fire"] == 30
    assert record["fire"] == started + 12 * 60
    assert record["before"] == []
    assert record["verdict"] == "preserved (1000/1000)"


def scripted_swaps(the_lab, monkeypatch, second_runs):
    """
    change_version on `the_lab`, answered as E12 would be: the refused fix
    fails and the flow stays on the load version; the second swap ends on
    `second_runs` ("error" for an API rejection); a resend applies.
    """

    sent = []

    def change_version(version, strategy, wait_minutes=None, watch=None, **_):
        sent.append((the_lab.now(), version, strategy))
        the_lab.sleep(100)
        swaps = [v for _, v, _ in sent if v in ("<E9-refused>", "<E9-fix>")]

        if version == "<E9-refused>":
            result, facts = {}, dict(REFUSED, flow_version_crn="<load>")
        elif version == "<E9-fix>" and len(swaps) == 2 and second_runs == "error":
            result, facts = {"error": "The CDP CLI returned an error.", "stderr": BUSY}, {"flow_version_crn": "<load>"}
        elif version == "<E9-fix>" and len(swaps) == 2:
            result, facts = {}, dict(APPLIED, flow_version_crn=second_runs)
        else:
            result, facts = {}, dict(APPLIED, flow_version_crn=version)

        return {"result": result, "facts": facts, "started": sent[-1][0], "finished": the_lab.now()}

    monkeypatch.setattr(the_lab, "change_version", change_version)

    return sent


def test_the_second_swap_waits_for_the_first_ones_outcome_and_the_gap(two_swaps, monkeypatch):
    the_lab = two_swaps()
    sent = scripted_swaps(the_lab, monkeypatch, "<E9-fix>")
    outcome = the_lab.change_then("<E9-refused>", "<E9-fix>", ONLY, 60)
    (first, a, s1), (second, b, s2) = sent

    # The first took 100 s to fail; the second went out 60 s after that.
    assert (a, b, s1, s2) == ("<E9-refused>", "<E9-fix>", ONLY, ONLY) and second - first == 160
    assert "resend" not in outcome and outcome["facts"]["flow_version_crn"] == "<E9-fix>"


@pytest.mark.parametrize("second_runs, resent", [("<E9-refused>", True), ("<load>", True), ("<E9-fix>", False),
                                                 ("error", False)])
def test_the_second_swap_is_sent_again_only_when_it_ends_on_another_version(two_swaps, monkeypatch,
                                                                            second_runs, resent):
    the_lab = two_swaps()
    sent = scripted_swaps(the_lab, monkeypatch, second_runs)
    outcome = the_lab.change_then("<E9-refused>", "<E9-fix>", ONLY, 60)

    assert [v for _, v, _ in sent] == ["<E9-refused>", "<E9-fix>"] + (["<E9-fix>"] if resent else [])
    assert ("resend" in outcome) == resent
    assert outcome["finished"] == the_lab.now()


def test_a_half_applied_second_swap_is_not_sent_again(two_swaps, monkeypatch):
    the_lab = two_swaps()
    sent = scripted_swaps(the_lab, monkeypatch, "<load>")
    monkeypatch.setattr(the_lab, "flow_facts", lambda: {"valid_actions": ["RETRY_CHANGE_FLOW_VERSION"]})
    outcome = the_lab.change_then("<E9-refused>", "<E9-fix>", ONLY, 60)

    assert len(sent) == 2 and "resend" not in outcome


def test_e12_records_the_version_after_each_swap_and_reads_the_one_that_runs_last(two_swaps, monkeypatch):
    the_lab = two_swaps()
    read = []

    def import_version(path, variant, *a):
        the_lab.state["versions"][f"<{variant}>"] = {"variant": variant}
        return f"<{variant}>"

    monkeypatch.setattr(the_lab, "import_version", import_version)
    monkeypatch.setattr(the_lab, "ensure_kpis", lambda connections: None)
    monkeypatch.setattr(the_lab, "evidence", lambda: {})
    monkeypatch.setattr(the_lab, "running_connections", lambda facts: read.append(facts["flow_version_crn"]) or [])
    monkeypatch.setattr(the_lab, "settle", lambda connections, since, minutes, until=None, empty=None:
                        [{"total": 0 if until and until(0) else 1000, "connections": {}}])
    scripted_swaps(the_lab, monkeypatch, "<E9-refused>")
    record = lab.run_trial(the_lab, "E12", 1000, lead=12, settle=12)

    assert record["then_runs"] == {"first": "load", "second": "E9-refused", "resend": "E9-fix"}
    assert record["runs"] == "E9-refused" and not record["applied"]
    assert read == ["<E9-fix>"]
    assert record["verdict"].startswith("first swap (E9-refused): BAD_HEALTH FAILED_TO_CHANGE_FLOW_VERSION, "
                                        "the flow runs load; second swap (E9-fix): GOOD_HEALTH, the flow runs "
                                        "E9-refused (not the version asked for); resend swap (E9-fix)")


@pytest.mark.parametrize("suite, skips", [(edge, True), (redeploy_basic, False)])
def test_only_a_suite_with_local_listeners_skips_the_inbound_check(suite, skips, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "OUT_DIR", str(tmp_path))
    args = lab.Lab(suite, live=False)._change_args("<v>", ONLY)

    assert ("--ignore-deployment-inbound-configuration-checks" in args) == skips


ONLY = edge.ONLY
REJECTED = ("An error occurred: Flow has listen components but deployment has no inbound connection configured "
            "(Status Code: 409; Error Code: CONFLICT; Service: dfworkload; Operation: changeFlowVersionInDeployment;)")


def test_a_rejected_load_swap_aborts_with_cdfs_reason_and_is_not_stale(two_swaps, monkeypatch):
    the_lab = two_swaps()
    sent = []
    monkeypatch.setattr(the_lab, "import_version", lambda path, variant, *a: f"<{variant}>")

    def change_version(version, strategy, wait_minutes=None, watch=None, **_):
        sent.append(version)
        return {"result": {"error": "The CDP CLI returned an error.", "stderr": REJECTED},
                "facts": {"flow_version_crn": "<E1-fix>"}, "started": 0, "finished": 0}

    monkeypatch.setattr(the_lab, "change_version", change_version)
    record = lab.run_trial(the_lab, "E2", 1000, lead=12, settle=12)

    assert sent == ["<E2-load>"]
    assert "stale_load_swap" not in record
    assert record["verdict"] == ("aborted: CDF rejected the load swap (409: Flow has listen components but deployment "
                                 "has no inbound connection configured)")


def test_an_api_rejection_does_not_send_anyone_to_check_keys():
    from cdfx.cdp.client import hint_for

    assert "keys" not in hint_for(REJECTED, 255).lower() and "CDP_ACCESS_KEY_ID" not in hint_for(REJECTED, 255)


# ---------------------------------------------------------------------
# A refused swap, then a retry (E13)
# ---------------------------------------------------------------------


def scripted_retry(the_lab, monkeypatch, first="refused"):
    """
    change_version on `the_lab` answered as E12 was: the refused fix fails
    after 100 s and the flow stays on the load version (or, with `first`,
    "applied" or "rejected"). Every other write is recorded and taken; a
    retry applies the version that failed after 400 s, the queue going
    down while CDF waits.
    """

    sent, writes = [], []

    def change_version(version, strategy, wait_minutes=None, watch=None, **_):
        sent.append((the_lab.now(), version, strategy))
        the_lab.sleep(100)

        if version != "<E13-refused>":
            result, facts = {}, dict(APPLIED, flow_version_crn=version)
        elif first == "applied":
            result, facts = {}, dict(APPLIED, flow_version_crn=version)
        elif first == "rejected":
            result, facts = {"error": "The CDP CLI returned an error.", "stderr": BUSY}, {"flow_version_crn": "<E13-load>"}
        else:
            result, facts = {}, dict(REFUSED, flow_version_crn="<E13-load>")

        return {"result": result, "facts": facts, "started": sent[-1][0], "finished": the_lab.now()}

    def write(plane, args, what):
        writes.append((the_lab.now(), plane, [str(a) for a in args]))
        return {"crn": "<flow>"}

    def wait_for_change(started, watch, **_):
        # The first reading comes before a fresh sample, and the fix's new
        # connection has no count until it applies.
        during = [{"at": the_lab.now() + 60 * i,
                   "connections": {"e13-staged": {"queued_count": q}, "e13-staged-v2": {"queued_count": None}}}
                  for i, q in enumerate((None, 340, 40))]
        the_lab.sleep(400)

        return (dict(APPLIED, flow_version_crn="<E13-refused>"),
                ["Change Flow Version Initiated", "Change Flow Version Completed"], during)

    monkeypatch.setattr(the_lab, "change_version", change_version)
    monkeypatch.setattr(the_lab, "write", write)
    monkeypatch.setattr(the_lab, "_wait_for_change", wait_for_change)

    return sent, writes


@pytest.mark.parametrize("strategy, wait", [("STOP_AND_PROCESS_DATA", ["--wait-for-flow-to-stop-in-minutes", "15"]),
                                            ("STOP_AND_EMPTY_QUEUES", [])])
def test_a_refused_swap_is_retried_with_the_retry_strategy_after_the_gap(two_swaps, monkeypatch, strategy, wait):
    the_lab = two_swaps()
    sent, writes = scripted_retry(the_lab, monkeypatch)
    outcome = the_lab.change_retry("<E13-refused>", ONLY, strategy, 60, 15)
    (swapped, _, _), = sent
    (retried, plane, args), = writes

    # The swap took 100 s to fail; the retry went out 60 s after that.
    assert retried - swapped == 160 and plane == "df"
    assert args[0] == "retry-change-flow-version-in-deployment"
    assert args[args.index("--deployed-flow-crn") + 1] == "<flow>"
    # It names no version, and the inbound check flag is not one of its options.
    assert "--flow-version-crn" not in args and "--ignore-deployment-inbound-configuration-checks" not in args
    assert args[args.index("--strategy"):] == ["--strategy", strategy] + wait
    assert outcome["first"]["facts"]["flow_version_crn"] == "<E13-load>"
    assert outcome["facts"]["flow_version_crn"] == outcome["retry"]["facts"]["flow_version_crn"] == "<E13-refused>"
    assert outcome["finished"] == the_lab.now() and len(outcome["during"]) == 3


@pytest.mark.parametrize("first", ["applied", "rejected"])
def test_a_swap_that_applied_or_that_the_api_rejected_is_not_retried(two_swaps, monkeypatch, first):
    the_lab = two_swaps()
    _, writes = scripted_retry(the_lab, monkeypatch, first)
    outcome = the_lab.change_retry("<E13-refused>", ONLY, "STOP_AND_PROCESS_DATA", 60, 15)

    assert writes == [] and "retry" not in outcome


def test_e13_records_the_version_after_the_swap_and_the_retry(two_swaps, monkeypatch):
    the_lab = two_swaps()
    read = []

    def import_version(path, variant, *a):
        the_lab.state["versions"][f"<{variant}>"] = {"variant": variant}
        return f"<{variant}>"

    monkeypatch.setattr(the_lab, "import_version", import_version)
    monkeypatch.setattr(the_lab, "ensure_kpis", lambda connections: None)
    monkeypatch.setattr(the_lab, "evidence", lambda: {})
    monkeypatch.setattr(the_lab, "running_connections", lambda facts: read.append(facts["flow_version_crn"]) or [])
    monkeypatch.setattr(the_lab, "settle", lambda connections, since, minutes, until=None, empty=None, hold=True:
                        [{"total": 0 if until and until(0) else 1000, "connections": {}}])
    scripted_retry(the_lab, monkeypatch)
    record = lab.run_trial(the_lab, "E13", 1000, lead=12, settle=12)

    assert record["retry"] == "STOP_AND_PROCESS_DATA"
    assert record["retry_runs"] == {"first": "E13-load", "retry": "E13-refused"}
    assert record["runs"] == "E13-refused" and record["applied"]
    assert read == ["<E13-refused>"]
    assert record["verdict"] == (
        "swap (E13-refused, ONLY_RESTART_AFFECTED_COMPONENTS): BAD_HEALTH FAILED_TO_CHANGE_FLOW_VERSION, the flow "
        "runs E13-load; retry (STOP_AND_PROCESS_DATA, wait 15 min): GOOD_HEALTH, the flow runs E13-refused, took "
        "6.7 min; 340 of 1000 queued at the first reading after it went out; 40 of 1000 still queued at the last reading before CDF "
        "answered")


def test_the_verdict_says_when_no_retry_went_out():
    record = {"live": True, "n": 1000, "applied": True, "fix": "E13-refused", "strategy": ONLY,
              "retry": "STOP_AND_PROCESS_DATA", "drains": True, "retry_runs": {"first": "E13-refused"},
              "redeploy": {"first": {"result": {}, "facts": APPLIED}, "during": []}}

    assert lab.verdict(record) == ("swap (E13-refused, ONLY_RESTART_AFFECTED_COMPONENTS): GOOD_HEALTH, the flow runs "
                                   "E13-refused; no retry sent; no reading while CDF worked")


def test_queued_totals_skip_readings_short_of_a_count_and_connections_that_never_had_one():
    readings = [{"connections": {"a": {"queued_count": None}, "b": {"queued_count": None}}},
                {"connections": {"a": {"queued_count": 640.0}, "b": {"queued_count": None}, "c": {}}},
                {"error": "timed out"},
                {"connections": {"a": {"queued_count": None}, "b": {"queued_count": 3.0}}},
                {"connections": {"a": {"queued_count": 40.0}, "b": {"queued_count": 2.0}}}]

    assert lab.queued_totals(readings) == [42]
    assert lab.queued_totals(readings[:2]) == [640] and lab.queued_totals(readings[:1]) == []


def test_a_drain_verdict_shows_the_queue_leaving_at_the_flows_pace_afterwards():
    # E13 live: the retry failed in 37 s, before a fresh sample, and the
    # batch then left through E13 Out at 60 a minute.
    def reading(staged, out):
        return {"connections": {"e13-staged": {"queued_count": staged}, "e13-out": {"queued_count": out}}}

    record = {"live": True, "n": 1000, "drains": True, "redeploy": {"during": [reading(None, None)]},
              "after": [reading(None, None), reading(303.0, 279.0), reading(204.0, 318.0), reading(104.0, 358.0),
                        reading(4.0, 398.0), reading(0.0, 342.0), reading(0.0, 282.0)]}

    assert ("no reading while CDF worked; afterwards 582 -> 282 queued, at most 60 fewer from one reading "
            "to the next") in lab.verdict(record)

    # A delete shows as one big step.
    record["after"].append(reading(0.0, 0.0))
    assert "afterwards 582 -> 0 queued, at most 282 fewer" in lab.verdict(record)
