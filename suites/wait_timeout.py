"""
wait_timeout: what STOP_AND_PROCESS_DATA does when its wait runs out.

STOP_AND_PROCESS_DATA stops the sources, waits up to
--wait-for-flow-to-stop-in-minutes for the queues to drain, then swaps.
Nothing documents what happens when the queues are still full at the end
of the wait: the change could be refused, forced through with the queues
kept, forced through with them emptied, or left half-applied.

One deployment, cdfx-wait_timeout (EXTRA_SMALL x1), runs the flow of
redeploy_basic's F1, with one stage whose speed the variant sets:

    EXP Source --[exp-staged]--> EXP Stage --[exp-held]--> EXP Park (DISABLED)

EXP Source fires N FlowFiles once, at a cron minute. EXP Park is disabled,
so whatever gets past EXP Stage waits in exp-held, and the sum over both
connections stays N through any redeploy that keeps the data. Variants
differ only in EXP Stage's run schedule, so every identifier is the same
in all of them:

    load           1 day: the batch waits in exp-staged and cannot drain
    load-draining  N FlowFiles in DRAIN_SECONDS (10 min) whatever N is,
                   one per run: the batch drains into exp-held while CDF waits
    F1             0 sec: the fix, as in redeploy_basic

exp-held itself can never drain (its processor is disabled), and every
flow in this repo ends in held queues like it, because that is how the
data is counted. W2 tells whether CDF waits for queues like that too: if
it does, W2 runs into its 15 minutes as W1 runs into its one. The trial
record has the queue readings taken while CDF waits (redeploy.during) and
how long the swap took.
"""

from cdfx import config
from cdfx.builder.common import generator, sink, stage
from cdfx.builder.lib import ProcessGroup, flow_definition
from cdfx.lab import Trial, cron_at

SUITE = "wait_timeout"
NAME = f"{config.PREFIX}{SUITE}"

STOP = "STOP_AND_PROCESS_DATA"

# How long load-draining takes to move the whole batch: well inside W2's
# 15-minute wait, and long enough that most of it is still queued when the
# trial sends the swap (2-4 minutes after the batch).
DRAIN_SECONDS = 10 * 60

TRIALS = {
    "W1": Trial("change", STOP, "F1",
                "The wait runs out on a queue that cannot drain (wait 1 min): refused, forced through with "
                "the queue kept, forced through with it emptied, or left half-applied?",
                wait_minutes=1),
    "W2": Trial("change", STOP, "F1",
                "A queue that drains in 10 min, wait 15 min: does CDF swap once it is empty, or does it "
                "also wait for exp-held, which can never drain?",
                wait_minutes=15, load="load-draining"),
}

LOADS = ("load", "load-draining")
FIXES = ("F1",)

DEFAULT_N = 1000
MAX_N = 9999


def stage_period(variant: str, n: int) -> str:
    if variant == "load":
        return "1 day"

    if variant == "load-draining":
        # UpdateAttribute takes one FlowFile per run.
        return f"{max(1, DRAIN_SECONDS * 1000 // n)} millis"

    return "0 sec"


def build(variant: str, fire: float, n: int) -> dict:
    """The flow definition for `variant` (a load or a fix), batch at `fire`."""

    if variant not in LOADS + FIXES:
        raise ValueError(f"unknown variant {variant!r}")

    root = ProcessGroup("exp-wait", NAME,
                        comments="Wait-timeout redeploy test. Built by suites/wait_timeout.py (cdf_redeploy_tests).")
    # The same comment in every variant: a group change would put the
    # whole group among the affected components.
    pg = root.group("EXP", "EXP Wait", comments=f"{n} FlowFiles queued before EXP Stage.")

    generator(pg, "EXP Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    stage(pg, "stage", "EXP Stage", period=stage_period(variant, n))
    sink(pg, "park", "EXP Park", scheduled_state="DISABLED")
    pg.connect("gen", "stage", ["success"], "exp-staged")
    pg.connect("stage", "park", ["success"], "exp-held")

    return flow_definition(root)
