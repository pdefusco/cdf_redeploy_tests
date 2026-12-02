"""
redeploy_basic: what a redeploy does to FlowFiles already queued.

Round 1 of these trials ran on 2026-11-16 (environment pdf110526,
results/pdf110526/). The flows and trials are unchanged here so the
results compare.

One deployment, cdfx-redeploy_basic (EXTRA_SMALL x1), runs:

    EXP Source --[exp-staged]--> EXP Broken --[exp-held]--> EXP Park (DISABLED)

EXP Source fires N FlowFiles once, at a cron minute set when the trial's
load version is built (once a year: a restart never fires a cron
processor, so no redeploy can add data). EXP Broken runs once a day, so
the batch waits in exp-staged; that is the incident. EXP Park is
disabled, so whatever gets past Broken waits in exp-held. Nothing leaves
the flow, and the sum of queued_count over the running version's
connections must stay N through any redeploy that keeps the data.

Fixes (each built from the trial's load version, EXP Source unchanged):

    F1  EXP Broken's run schedule 1 day -> 0 sec; every identifier kept
    F2  exp-staged keeps its identifier but now ends at a new EXP Fixed
        (-> exp-held-2 -> EXP Park); EXP Broken is disabled
    F3  exp-staged is deleted; a new exp-staged-v2 (new identifier)
        feeds EXP Broken, fixed as in F1. Only the queued connection is new
    F4  EXP Broken, exp-staged and exp-held are deleted; EXP Rebuilt and
        its connections are added with new identifiers (a rebuilt flow)
"""

from cdfx import config
from cdfx.builder.common import generator, sink, stage
from cdfx.builder.lib import ProcessGroup, flow_definition
from cdfx.lab import Trial, cron_at

SUITE = "redeploy_basic"
NAME = f"{config.PREFIX}{SUITE}"

ONLY_RESTART = "ONLY_RESTART_AFFECTED_COMPONENTS"

TRIALS = {
    "T1": Trial("change", ONLY_RESTART, "F1",
                "A fix that only changes a processor's settings: is the queued batch kept?"),
    "T2": Trial("change", ONLY_RESTART, "F2",
                "A fix that repoints the queued connection to a new processor: is the batch kept?"),
    "T3": Trial("change", ONLY_RESTART, "F3",
                "A fix that deletes the queued connection: kept, dropped or refused?"),
    "T4": Trial("change", ONLY_RESTART, "F4",
                "A rebuilt flow, every queued component replaced: kept, dropped or refused?"),
    "T5": Trial("change", "STOP_AND_PROCESS_DATA", "F1",
                "The default strategy with a queue that cannot drain in the wait (5 min)."),
    "T6": Trial("change", "STOP_AND_PROCESS_DATA", "F3",
                "The default strategy with a fix that deletes the queued connection."),
    "T7": Trial("change", "STOP_AND_EMPTY_QUEUES", "F1",
                "STOP_AND_EMPTY_QUEUES: confirm it drops the queued batch."),
    "T8": Trial("restart", None, None,
                "restart-deployment with no flow change: is the batch kept?"),
    "T9": Trial("recreate", None, "F1",
                "Terminate and recreate the deployment: the batch is expected to be lost.", last=True),
}

FIXES = ("F1", "F2", "F3", "F4")

# Below the 10,000-object back pressure on every connection, so the
# source is never held back.
DEFAULT_N = 1000
MAX_N = 9999


def build(variant: str, fire: float, n: int) -> dict:
    """The flow definition for `variant` ("load" or a fix), batch at `fire`."""

    if variant not in ("load",) + FIXES:
        raise ValueError(f"unknown variant {variant!r}")

    root = ProcessGroup("exp-inflight", NAME,
                        comments="Queued-data redeploy test. Built by suites/redeploy_basic.py (cdf_redeploy_tests).")
    # The same comment in every variant: a group change would put the
    # whole group among the affected components.
    pg = root.group("EXP", "EXP Inflight", comments=f"{n} FlowFiles queued behind EXP Broken.")

    generator(pg, "EXP Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    sink(pg, "park", "EXP Park", scheduled_state="DISABLED")

    if variant == "F4":
        stage(pg, "rebuilt", "EXP Rebuilt", period="0 sec")
        pg.connect("gen", "rebuilt", ["success"], "exp-staged-rebuilt")
        pg.connect("rebuilt", "park", ["success"], "exp-held-rebuilt")

        return flow_definition(root)

    broken_period = "1 day" if variant in ("load", "F2") else "0 sec"
    stage(pg, "broken", "EXP Broken", period=broken_period,
          scheduled_state="DISABLED" if variant == "F2" else "ENABLED")
    pg.connect("broken", "park", ["success"], "exp-held")

    if variant == "F2":
        # Same name, so the same identifier: the connection is repointed.
        stage(pg, "fixed", "EXP Fixed", period="0 sec")
        pg.connect("gen", "fixed", ["success"], "exp-staged")
        pg.connect("fixed", "park", ["success"], "exp-held-2")

    elif variant == "F3":
        pg.connect("gen", "broken", ["success"], "exp-staged-v2")

    else:
        pg.connect("gen", "broken", ["success"], "exp-staged")

    return flow_definition(root)
