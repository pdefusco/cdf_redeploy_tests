"""A dry run of every trial needs no tenant and prints the writes it would make."""

import pytest

from cdfx import config, lab
from suites import redeploy_basic


@pytest.fixture
def dry_lab(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "OUT_DIR", str(tmp_path))

    return lab.Lab(redeploy_basic, live=False)


@pytest.mark.parametrize("trial", list(redeploy_basic.TRIALS))
def test_every_trial_dry_runs(dry_lab, trial, capsys):
    record = lab.run_trial(dry_lab, trial, 1000, lead=12, settle=12)
    printed = capsys.readouterr().out

    assert record["verdict"] == "dry run"
    assert "would run" in printed
    assert "[run]" not in printed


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
