"""A dry run of every trial needs no tenant and prints the writes it would make."""

import importlib

import pytest

import run
from cdfx import config, lab
from suites import redeploy_basic

SUITES = [importlib.import_module(f"suites.{name}") for name in run.SUITES]


@pytest.fixture
def dry_lab(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "OUT_DIR", str(tmp_path))

    return lab.Lab(redeploy_basic, live=False)


@pytest.mark.parametrize("suite, trial", [(s, t) for s in SUITES for t in s.TRIALS],
                         ids=lambda p: getattr(p, "SUITE", p))
def test_every_trial_dry_runs(tmp_path, monkeypatch, suite, trial, capsys):
    monkeypatch.setattr(config, "OUT_DIR", str(tmp_path))
    record = lab.run_trial(lab.Lab(suite, live=False), trial, suite.DEFAULT_N, lead=12, settle=12)
    printed = capsys.readouterr().out
    spec = suite.TRIALS[trial]

    assert record["verdict"] == "dry run"
    assert "would run" in printed
    assert "[run]" not in printed

    if spec.wait_minutes:
        assert f"--wait-for-flow-to-stop-in-minutes {spec.wait_minutes}" in printed


@pytest.mark.parametrize("suite", SUITES, ids=lambda s: s.SUITE)
def test_only_the_last_trial_destroys_the_deployment(suite):
    last = [t for t, spec in suite.TRIALS.items() if spec.last]

    assert last in ([], [list(suite.TRIALS)[-1]])


@pytest.mark.parametrize("suite", SUITES, ids=lambda s: s.SUITE)
def test_the_wait_is_only_set_with_stop_and_process_data(suite):
    for spec in suite.TRIALS.values():
        if spec.wait_minutes is not None:
            # The swap's wait, or the retry's.
            assert "STOP_AND_PROCESS_DATA" in (spec.strategy, spec.retry)


@pytest.mark.parametrize("suite", SUITES, ids=lambda s: s.SUITE)
def test_every_trial_names_variants_its_suite_builds(suite):
    loads = getattr(suite, "LOADS", ("load",))

    for spec in suite.TRIALS.values():
        assert spec.load in loads
        assert spec.fix is None or spec.fix in suite.FIXES
        assert spec.then is None or spec.then in suite.FIXES


def test_the_wait_goes_only_with_stop_and_process_data(dry_lab, capsys):
    dry_lab.change_version("<v>", "STOP_AND_PROCESS_DATA", 1)
    dry_lab.change_version("<v>", "ONLY_RESTART_AFFECTED_COMPONENTS")
    first, second = [line for line in capsys.readouterr().out.splitlines() if "change-flow-version" in line]

    assert "--wait-for-flow-to-stop-in-minutes 1" in first
    assert "--wait-for-flow-to-stop-in-minutes" not in second


def test_live_needs_the_live_client(monkeypatch):
    monkeypatch.setattr(config, "MOCK", True)

    with pytest.raises(SystemExit, match="CDFX_DF_CLIENT=live"):
        lab.Lab(redeploy_basic, live=True)


def test_the_report_shows_a_stale_load_swap():
    record = {"verdict": "preserved (1000/1000)", "started": "20261203T004728Z",
              "stale_load_swap": {"facts": {"flow_version": 7}}, "load_swap": {"facts": {"flow_version": 8}}}

    assert "stale version: the load swap asked for v.8 and CDF applied v.7; sent again" in run.outcome("pdf1130", record)
    assert "stale" not in run.outcome("pdf1130", {"verdict": "preserved (1000/1000)", "started": "20261203T004728Z"})
