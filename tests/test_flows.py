"""redeploy_basic: the flows build, pass the builder's checks, and change what each trial says they change."""

import time

import pytest

from cdfx.builder.lib import check
from cdfx.lab import connections_of, id_diff
from suites import redeploy_basic

FIRE = time.time() + 600


@pytest.mark.parametrize("variant", ("load",) + redeploy_basic.FIXES)
def test_every_variant_passes_the_checks(variant):
    assert check(redeploy_basic.build(variant, FIRE, 1000))["problems"] == []


def test_the_load_queues_the_batch_behind_broken():
    load = redeploy_basic.build("load", FIRE, 1000)

    assert connections_of(load) == ["exp-held", "exp-staged"]


def diff(fix):
    return id_diff(redeploy_basic.build("load", FIRE, 1000), redeploy_basic.build(fix, FIRE, 1000))


def test_f1_keeps_every_identifier():
    assert diff("F1")["removed"] == [] and diff("F1")["added"] == []


def test_f2_repoints_the_queued_connection():
    d = diff("F2")

    assert "connection exp-staged -> EXP Fixed (was EXP Broken)" in d["kept"]
    assert d["removed"] == []


def test_f3_replaces_only_the_queued_connection():
    d = diff("F3")

    assert d["removed"] == ["connection exp-staged -> EXP Broken"]
    assert d["added"] == ["connection exp-staged-v2 -> EXP Broken"]


def test_f4_replaces_every_queued_component():
    d = diff("F4")

    assert "processor EXP Broken" in d["removed"]
    assert "connection exp-staged -> EXP Broken" in d["removed"]
    assert d["kept"] == ["processor EXP Park", "processor EXP Source"]


def test_the_group_comment_does_not_change_between_variants():
    # A group change would put the whole group among the affected components.
    groups = {v: redeploy_basic.build(v, FIRE, 1000)["flowContents"]["processGroups"][0]["comments"]
              for v in ("load",) + redeploy_basic.FIXES}

    assert len(set(groups.values())) == 1


def test_t9_destroys_the_deployment_and_runs_last():
    assert [t for t, spec in redeploy_basic.TRIALS.items() if spec.last] == ["T9"] == list(redeploy_basic.TRIALS)[-1:]
