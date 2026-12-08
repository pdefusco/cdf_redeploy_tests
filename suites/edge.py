"""
edge: the cases round 1 did not reach, one small flow each.

One deployment, cdfx-edge (EXTRA_SMALL x1). Each trial loads its own flow
(its "load" variant) with STOP_AND_EMPTY_QUEUES, so whatever the trial
before left behind is cleared, then redeploys the way it tests. As in
every suite, a batch of N FlowFiles is generated once, at a cron minute,
and every flow ends in held queues (connections into EXP Park, which is
disabled), so the sum over the flow's queues is N for as long as nothing
is lost or duplicated.

    E1  back pressure. A queue limited to 100 FlowFiles fills, and the rest
        of the batch waits upstream of it:
          Source -[e1-staged]-> Mover -[e1-full, max 100]-> Broken (1 day) -[e1-held]-> Park
        The fix makes Broken run, so the redeploy restarts it while the
        queue is full.

    E2  a push source under back pressure. A sender posts the batch over
        HTTP, one FlowFile every SEND_SECONDS/N, to a receiver in the same
        flow (in the same pod, on localhost):
          Source -[e2-outbox]-> Sender ==HTTP==> Receiver -[e2-received, max 100]-> Park
        With e2-received full the receiver should answer 503, which the
        sender routes to e2-retry; refused connections go to e2-failure.
        Every relationship of the sender that keeps a FlowFile is a held
        queue, so outbox + received + retry + no-retry + failure is N.
        The fix changes the receiver, so the redeploy restarts it mid-send.
        Seen live: before the swap, 503s (Retry); after it, refused
        connections (Failure) until the send ended, all N kept. ListenHTTP
        starts its server in its first onTrigger, and NiFi does not trigger
        a processor whose output is under back pressure, so after a restart
        with e2-received full nothing listens.
    E6  the same flow on its own port, without the 100 limit; the fix changes
        the sender instead. A request in flight when the sender stops could
        be received and also kept by the sender (counted twice) or lost.

    E5  a stateful source. A writer puts each FlowFile in a file, and a
        lister (ListFile) lists them back into the flow, remembering in its
        state what it has listed:
          Source -[e5-staged]-> Name -[e5-named]-> Writer (PutFile) ==files==>
          Lister (ListFile) -[e5-listed]-> Count -[e5-held]-> Park
        E5's fix replaces the lister with one under a new identifier (a new
        processor to NiFi, with no state): if it lists every file again,
        the total doubles. E5b's fix only renames it, keeping the identifier.
        Seen live: E5 doubled (2000 for 1000); E5b kept N.

    E4  a parameter change, with no new flow version: two lanes of N/2, each
        held behind a stage that runs once a day; only "E4 Uses Tag" refers
        to the parameter #{tag}. A stage that runs once a day often moves
        one FlowFile when the batch lands (999 staged, 1 held in T1-T3, W1;
        not in T4), and one more each time it is started, since a started
        processor runs at once (T3's refused swap: 1 held -> 2). So the held
        queues' counts before and after the change show which stages it
        restarted (PROBES). Seen live: only E4 Uses Tag restarted.

    E3  a processor that will not stop: DebugFlow, holding its thread for
        15 minutes per FlowFile and ignoring NiFi's interrupt. The fix
        changes it, so the redeploy has to stop it. Seen live: the swap,
        sent 3.8 min into the pause, took 11.1 min, ending as the pause did
        (15 min): CDF waited for the thread, did not kill it, kept all N.
    E3b the same with a 60-minute pause, to see whether CDF gives up on a
        thread that outlasts its own patience (the harness waits 90 min).
        Seen live: CDF took the swap up 4.7 min into the pause and gave up
        15.1 min later: FAILED_TO_CHANGE_FLOW_VERSION, "Activity
        'ChangeFlowVersionActivities::waitForProcessGroupReplaceRequestTo
        Complete' timed out". So CDF waits about 15 min for NiFi (E3's
        11.1 min was inside it). Still on the load version, all N kept,
        the deployment itself GOOD_HEALTH.
        Afterwards (read-only watch, 2 min readings): between 22:18 and
        22:20 UTC, when the stuck thread would have ended, all N left
        e3-staged and reached e3-held, past a Stuck that on the load
        version holds each FlowFile 60 min. NiFi had finished the abandoned
        replace late: its UI showed Stuck's OnTrigger Pause Time at 0 sec,
        the fix's value. CDF still showed the load version and
        FAILED_TO_CHANGE_FLOW_VERSION, with no new event, at 23:25, over an
        hour later. A swap CDF marks failed is not cancelled in NiFi.

    E7  a race. The fix removes e7-moved, which is empty when the redeploy
        is sent: the batch fires 30 s (E7b: 10 s) later and fills it while
        CDF works on the swap.
          Source -[e7-staged]-> Mover -[e7-moved]-> Broken (1 day) -[e7-held]-> Park
        Seen live: the swap went out 18 s before the batch (the harness
        counted the 30 s from before the import), CDF took it up 13 s
        before the batch, and NiFi refused it 4 s after the batch fired:
        "the connection currently has data in the queue". Kept all N, still
        on the load version. NiFi checks the queues when it applies the
        flow, not when the swap is sent.
        E7b: sent 10 s before the batch, taken up 1.5 s before it, refused
        15 s after it, the same way; kept all N. Its load swap first applied
        E7's refused fix (the stale version again).

    E9  two redeploys 5 s apart, without waiting for the first, on the plain
        flow (the "load" variant):
          EXP Source -[exp-staged]-> EXP Broken (1 day) -[exp-held]-> EXP Park
        E9 sends two fixes that would both apply. E9b sends a fix NiFi must
        refuse (it removes exp-staged, which holds the batch) and then one
        that would apply: round 1 saw the swap after a refused one apply
        the refused version.
        Seen live (E9): the second swap went out 11 s after the first
        (5 s after the first call returned) and CDF answered it at once
        with a 409: "Cannot change flow version ... at the moment. Current
        valid actions: [VIEW_NIFI]". Not queued: rejected, and never
        applied. The first applied in 70 s; all N kept.
    E12 the stale version with the strategy a customer would use. Every
        swap after a failed one (8 of 8: NiFi refusals, drain timeouts and
        E3b's replace timeout) installed the failed version and reported it
        complete, but each of those was the harness's STOP_AND_EMPTY_QUEUES
        load swap. E12 sends E9b's refused fix, waits for CDF to log the
        failure, and 60 s later sends E9-fix, both with ONLY_RESTART. If
        CDF installs the refused version again, NiFi should refuse it
        again (exp-staged still holds the batch), so the second swap
        either applies E9-fix, fails the same way, or, if NiFi let it
        through, loses exp-staged and its FlowFiles. If it does not end
        on E9-fix, the harness sends it once more ("resend"); the verdict
        gives each swap's state and the version the flow ran after it.
        The next trial's load swap tells whether an ONLY_RESTART swap
        that applied cleared the stale version.
        Seen live: all three swaps failed the same way, BAD_HEALTH
        FAILED_TO_CHANGE_FLOW_VERSION, each with NiFi's refusal for
        removing exp-staged's connection while it holds data. E9-fix keeps
        every identifier, so that refusal can only come from E9-refused:
        the second swap (60 s after the first failed) and the resend both
        tried the refused version again. The flow stayed on load, all N
        were kept, and each attempt restarted EXP Broken (exp-held 1 -> 4).
        So with ONLY_RESTART the stale version does not get installed; it
        blocks every later swap, and the resend does not get past it.
        Afterwards, by hand: cancel-change-flow-version-in-deployment got a
        409, "Current valid actions: [RETRY_CHANGE_FLOW_VERSION, VIEW_NIFI]".
        A change is not among them, yet CDF took both E9-fix swaps up as
        changes ("Change Flow Version Initiated") and ran the refused
        version: it seems to run a change sent in this state as a retry of
        the failed one. A restart-deployment did not clear it either: the
        deployment was back at GOOD_HEALTH in ~2.5 min, the deployed flow
        still at FAILED_TO_CHANGE_FLOW_VERSION on load, all N kept (exp-held
        4 -> 5, as in T8). A retry-change-flow-version with ONLY_RESTART
        was logged as "Change Flow Version Initiated", like a change, and
        failed 6 s later with the same refusal; all N kept. A retry with
        STOP_AND_EMPTY_QUEUES then installed E9-refused in 21 s, GOOD_HEALTH
        "Change flow version is complete.", with the queues emptied and
        exp-staged gone: just what the stale STOP_AND_EMPTY_QUEUES load swaps
        did. That was the only way out found, and it costs the queued data.
    E13 a way out of E12's stuck state that keeps the data, through the
        DataFlow API alone. In E12 the one way out found was a retry with
        STOP_AND_EMPTY_QUEUES, which deletes what is queued. E13 retries
        with STOP_AND_PROCESS_DATA instead: CDF stops the source, waits for
        the flow to empty, then swaps. That only works if the flow can
        empty (a queue into a disabled processor never does: W1, W2), so
        here the batch leaves the flow:
          Source -[e13-staged]-> Slow -[e13-out]-> Out (enabled, drops what it gets)
        Slow moves N in SEND_SECONDS. The fix gives e13-staged a new
        identifier, so NiFi refuses the ONLY_RESTART swap while it holds
        data, as in E12. 60 s after CDF logs the failure, the harness sends
        retry-change-flow-version-in-deployment (it names no version: CDF
        retries the one that failed) with STOP_AND_PROCESS_DATA, wait 15
        min. If it applies, the flow runs the fix, and the batch went out
        through Out rather than being deleted. Nothing counts what Out got
        (a held count would block the drain), so the readings while CDF
        waits tell drained from deleted: e13-staged should fall at Slow's
        pace, N per 10 min, down to 0 before the retry completes. The
        verdict gives what was queued when the retry went out and at the
        last reading before CDF answered, and how the queues fell after.
        Seen live (2026-12-07): the load swap applied the version it asked
        for (v.39), so the STOP_AND_EMPTY_QUEUES retry that unstuck E12
        cleared the stale state. The swap to the fix (v.40), sent with 882
        queued, was refused as expected. The retry went out 60 s later
        and failed after 37 s without using its 15 min: BAD_HEALTH
        FAILED_TO_PREPARE_FOR_CHANGE_FLOW_VERSION, "NiFi still has 699
        queued flow file(s) ... but the flow is stopped and cannot process
        the queues", and "will not be retried". The queues say the flow was
        not stopped: e13-staged fell 803 -> 303 from 18:16 to 18:21 PST, at
        Slow's 100 a minute, and the total 882 -> 582, at Out's 60 a minute,
        right through the refusal and the retry. It then went on at 60 a
        minute to 0 at 18:31, so the batch left through Out and nothing was
        deleted. The flow was left on v.39, BAD_HEALTH, with nothing queued.
        What CDF counts as stopped is not known (the source, a cron batch,
        had already fired; Slow and Out kept running). Follow-up, by hand
        (out/logs/edge-E13-retry-only.log): once the queues were empty, a
        retry with ONLY_RESTART_AFFECTED_COMPONENTS (~18:40 PST) installed
        v.40, the version NiFi had refused, in under a minute: GOOD_HEALTH,
        "Change flow version is complete.". So after a refusal, waiting for
        the flow to empty on its own and then retrying gets the flow out
        through the API alone, with nothing deleted. Only a flow whose
        queues can empty can use it: E12's queue in front of a disabled
        processor never would.

    E8  a scale-up during the redeploy: the deployment is asked for 3 nodes
        and the swap sent 5 s later. The batch is made on the primary node
        and its held queue is load balanced (round robin), so FlowFiles
        spread to the new nodes; then the deployment goes back to 1 node,
        and the count is read again. Seen live: CDF refused the swap at
        once (500, "Deployment 'cdfx-edge' is not in a state to allow new
        flow deployments"), scaled to 3 in 144 s and back in 46 s; the
        fix never ran, so nothing spread, and all N were kept.
    E8b the same, but the swap waits for the 3 nodes: the fix then spreads
        the batch over them, and the scale-down has to move what the
        leaving nodes hold.
        Seen live: up to 3 nodes in ~110 s, the swap applied in 28 s, the
        fix moved the batch into e8-held over 10 min (the total read 988-989
        while it did, 1000 once it was done), and back to 1 node in ~84 s
        with all N on the one node left. The KPIs give only the total across
        nodes, so how the batch was spread is not read; round robin over 3
        nodes puts about 2/3 on the two that left.

    E10 a diamond: one route splits the flow into two branches that join
        again. Tag gives each FlowFile a random branch, Route sends it
        down that one (RouteOnAttribute, so N stays N):
          Source -[e10-staged]-> Tag -[e10-tagged]-> Route -[e10-ab, max 100]-> B (1 day) -[e10-bd]-> Join
                                                          -[e10-ac]-> C -[e10-cd]-> Join -[e10-held]-> Park
        NiFi does not run a processor while any of its outgoing queues is
        full, so once e10-ab holds 100, Route stops for both branches:
        about 100 should reach e10-held through C, and the rest wait in
        e10-tagged, the C half with them (the verdict gives both queues,
        before and after). The fix makes B run, so the swap restarts only
        B: everything should then flow on to e10-held.
        Seen live: before the swap e10-ab held 100, 110 had reached
        e10-held and 790 waited in e10-tagged, so the full A->B queue
        stopped the C branch too. The swap applied in 74 s and all 1000
        reached e10-held. Its load swap first applied E3b's timed-out fix
        (the stale version, four days after the failure).

    E11 a diamond that joins at a MergeContent. Each FlowFile from Source
        holds two lines; Split makes them two FlowFiles of one group
        (fragment.identifier, .index 1 and 2, .count 2), Route sends
        index 1 down B and index 2 down C, and Merge (Defragment) puts
        each pair back together:
          Source -[e11-staged]-> Split -[e11-split]-> Feed -[e11-fed]-> Route -[e11-to-b]-> B -[e11-bd]-> Merge
                                                                         -[e11-to-c]-> C -[e11-cd]-> Merge
          Merge: original -[e11-joined]-> Park, failure -[e11-failed]-> Park, merged is dropped
        Feed lets one FlowFile through every SEND_SECONDS/N, so the pairs
        arrive over 10 minutes and the swap lands mid-stream. Merge keeps
        NiFi's defaults: 5 bins, no bin age. The fix restarts only B; while
        it is down, each C half opens a bin of its own, and from the sixth
        on, the oldest bin leaves incomplete, to failure, and its B half,
        when it comes, starts a bin that cannot complete either. N stays
        N; e11-failed tells how many groups the restart broke: roughly
        two FlowFiles for each pair that came through while B was down,
        past the first five (a pair every 1.2 s at N=1000), so it also
        tells how long B was down. N must be even.
        Seen live: the swap went out with 296 of 1000 halves joined and
        applied in 82 s; all 1000 were joined in the end and e11-failed
        stayed 0. So B was down for less than about five pairs' worth of
        flow (~6 s): the 82 s are CDF's, not B's downtime.
    E11b the same diamond; the fix restarts Merge itself. NiFi holds the
        FlowFiles of an open bin in an uncommitted session, so a stop
        should hand them back to e11-bd and e11-cd, and the groups complete
        once it runs again: e11-failed should stay 0.
        Seen live: sent with 296 of 1000 halves joined, applied in 74 s;
        all 1000 joined in the end, e11-failed stayed 0. At this rate
        Merge holds only a bin or two at a time, so few halves were open
        when it stopped; none was lost or failed.

Each trial's record has the queue readings taken while CDF works
(redeploy.during). Every property key the suite sets (ListFile, PutFile,
DebugFlow, RouteOnAttribute, SplitText, MergeContent), ListenHTTP's 503s
and a writable /tmp have worked live (E2-E5, E10, E11).
"""

from cdfx import config
from cdfx.builder.common import debug_flow, generator, invoke_http, sink, stage
from cdfx.builder.lib import ProcessGroup, flow_definition, parameter_context
from cdfx.builder.processors import ROUTE_TO_PROPERTY
from cdfx.lab import Trial, cron_at

SUITE = "edge"
NAME = f"{config.PREFIX}{SUITE}"

ONLY = "ONLY_RESTART_AFFECTED_COMPONENTS"

# The parameter context every variant carries, so that E4 can change a
# value in place; CDF shows it as a parameter group of the same name.
CONTEXT = "cdfx-edge"
# Its values in every flow version, and at create-deployment, which wants
# a value for each parameter even though the flow definition gives one.
PARAMETERS = {CONTEXT: {"tag": "v1"}}
# E2 and E6 have ListenHTTP, a listen component; CDF refuses every swap to
# such a flow on a deployment with no inbound connection unless told to
# skip the check. Their senders post to localhost, so none is needed.
LOCAL_LISTENERS = True

# E2, E6, E8: how long the whole batch takes to send (or drain), whatever
# N is; the redeploy goes out a minute or two in.
SEND_SECONDS = 10 * 60
THRESHOLD = 100
PAUSE = "15 mins"
LONG_PAUSE = "60 mins"
# E2 and E6 listen on different ports, so E6's receiver never waits for
# E2's to let go of its port.
PORTS = {"e2": 19876, "e6": 19877}
FILES = "/tmp/cdfx-edge"

# E4's probes: a held queue out of a once-a-day stage -> that stage.
PROBES = {"e4-a-held": "E4 Uses Tag", "e4-b-held": "E4 Plain"}
# Queues whose counts before and after the redeploy go in the verdict:
# E10's stalled input and its output, E11's incomplete groups.
TALLIES = ("e10-tagged", "e10-held", "e11-failed")

TRIALS = {
    "E1": Trial("change", ONLY, "E1-fix",
                "Back pressure: e1-full is at its limit of 100 and 900 wait upstream when its consumer restarts. "
                "Is anything lost or duplicated?",
                load="E1-load", until_empty="e1-staged"),
    "E2": Trial("change", ONLY, "E2-fix",
                "A push source under back pressure: the HTTP receiver restarts mid-send with its queue full. "
                "Does the sender get 503s and keep the FlowFiles (Retry), or is data lost?",
                load="E2-load", until_empty="e2-outbox"),
    "E6": Trial("change", ONLY, "E6-fix",
                "An HTTP sender restarts mid-send: is a request in flight received and also kept by the sender "
                "(a duplicate), or lost?",
                load="E6-load", until_empty="e6-outbox"),
    "E5": Trial("change", ONLY, "E5-fix",
                "A stateful lister (ListFile) replaced by one with a new identifier: does it list every file "
                "again (2N)?",
                load="E5-load"),
    "E5b": Trial("change", ONLY, "E5-renamed",
                 "The same lister renamed, identifier kept: does it keep its state (N)?",
                 load="E5-load"),
    "E4": Trial("parameters", None, None,
                "A parameter value changed in place (update-flow-in-deployment): only the stage that uses it "
                "restarted, or every stage?",
                load="E4-load", parameters={CONTEXT: {"tag": "v2"}}),
    "E3": Trial("change", ONLY, "E3-fix",
                "A processor that will not stop (a 15-minute pause that ignores interrupts): does the swap wait, "
                "time out, or fail, and is the FlowFile it holds kept?",
                load="E3-load", until_empty="e3-staged"),
    "E3b": Trial("change", ONLY, "E3-fix",
                 "The same with a 60-minute pause: does CDF wait it out too, or time out (and then is the "
                 "FlowFile kept)?",
                 load="E3-load-long", until_empty="e3-staged", deadline_minutes=90),
    "E7": Trial("change", ONLY, "E7-fix",
                "Race: the fix removes a connection that is empty when the swap is sent and filled 30 s later, "
                "during the swap. Refused, or removed with the data in it?",
                load="E7-load", race_seconds=30),
    "E7b": Trial("change", ONLY, "E7-fix",
                 "The same race with the batch 10 s after the swap is sent.",
                 load="E7-load", race_seconds=10),
    "E9": Trial("change", ONLY, "E9-fix",
                "Two swaps 5 s apart, both valid: is the second queued, refused, or applied over the first? "
                "Which version runs at the end?",
                then="E9-fix-b"),
    "E9b": Trial("change", ONLY, "E9-refused",
                 "A swap NiFi refuses, then a valid one 5 s later: which version runs at the end? (Round 1: the "
                 "swap after a refusal applied the refused version.)",
                 then="E9-fix"),
    "E12": Trial("change", ONLY, "E9-refused",
                 "A swap NiFi refuses, then, once CDF has logged the failure, a valid one, both with "
                 "ONLY_RESTART_AFFECTED_COMPONENTS: does the second install the version asked for, or the refused "
                 "one (as every STOP_AND_EMPTY_QUEUES swap after a failure did)?",
                 then="E9-fix", then_waits=True, gap_seconds=60),
    "E13": Trial("change", ONLY, "E13-refused",
                 "A swap NiFi refuses (ONLY_RESTART_AFFECTED_COMPONENTS), which leaves the flow stuck as in E12; "
                 "then, through the API, a retry with STOP_AND_PROCESS_DATA on a flow that can empty: does it drain "
                 "the flow and apply, with nothing deleted?",
                 load="E13-load", drains=True, retry="STOP_AND_PROCESS_DATA", wait_minutes=15, gap_seconds=60),
    "E8": Trial("scale", ONLY, "E8-fix",
                "Scale 1 -> 3 nodes, swap 5 s later, then back to 1 node: are FlowFiles on the new nodes kept "
                "through the swap and through the scale-down?",
                load="E8-load", scale_to=3, until_empty="e8-staged"),
    "E8b": Trial("scale", ONLY, "E8-fix",
                 "Scale 1 -> 3 nodes and wait for them, then swap: the fix spreads the batch over the 3 nodes. Back "
                 "to 1 node: are the FlowFiles on the nodes that leave kept?",
                 load="E8-load", scale_to=3, scale_wait=True, until_empty="e8-staged"),
    "E10": Trial("change", ONLY, "E10-fix",
                 "A diamond (A splits to B and C, which join at D) with B stopped and its input full: does the "
                 "back pressure on A->B also stop the C branch, and does a swap that restarts only B free both, "
                 "with nothing lost?",
                 load="E10-load", until_empty="e10-tagged"),
    "E11": Trial("change", ONLY, "E11-fix",
                 "A diamond that joins at a MergeContent (Defragment, NiFi's default 5 bins), one half of each "
                 "pair down each branch: when the swap restarts only B, do the C halves that wait for theirs "
                 "push incomplete groups to failure?",
                 load="E11-load", until_empty="e11-split"),
    "E11b": Trial("change", ONLY, "E11-fix-merge",
                  "The same diamond, the swap restarts the MergeContent itself: are the half-full groups it "
                  "holds kept and completed, or lost or failed?",
                  load="E11-load", until_empty="e11-split"),
}

LOADS = ("load", "E1-load", "E2-load", "E6-load", "E5-load", "E4-load", "E3-load", "E3-load-long", "E7-load", "E8-load",
         "E10-load", "E11-load", "E13-load")
FIXES = ("E1-fix", "E2-fix", "E6-fix", "E5-fix", "E5-renamed", "E3-fix", "E7-fix", "E8-fix",
         "E9-fix", "E9-fix-b", "E9-refused", "E10-fix", "E11-fix", "E11-fix-merge", "E13-refused")

DEFAULT_N = 1000
MAX_N = 9999


def spread(n: int) -> str:
    """A once-per-run stage's schedule that moves N FlowFiles in SEND_SECONDS."""

    return f"{max(1, SEND_SECONDS * 1000 // n)} millis"


def touch(processor: dict) -> None:
    """A change with no effect on the data that makes the processor an affected component."""

    processor["penaltyDuration"] = "31 sec"


def back_pressure(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    generator(pg, "E1 Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    stage(pg, "mover", "E1 Mover", period="0 sec")
    stage(pg, "broken", "E1 Broken", period="0 sec" if variant == "E1-fix" else "1 day")
    pg.connect("gen", "mover", ["success"], "e1-staged")
    pg.connect("mover", "broken", ["success"], "e1-full", object_threshold=THRESHOLD)
    pg.connect("broken", "park", ["success"], "e1-held")


def push(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    lane = variant.split("-")[0].lower()
    title = lane.upper()
    port = PORTS[lane]

    generator(pg, f"{title} Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    sender = invoke_http(pg, "sender", f"{title} Sender", f"http://localhost:{port}/contentListener",
                         connect_timeout="5 secs", period=spread(n), auto_terminate=("Original", "Response"))
    receiver = pg.processor("receiver", f"{title} Receiver", "ListenHTTP",
                            {"Listening Port": str(port), "Base Path": "contentListener"}, period="0 sec")

    if variant == "E2-fix":
        touch(receiver)

    if variant == "E6-fix":
        touch(sender)

    pg.connect("gen", "sender", ["success"], f"{lane}-outbox")
    pg.connect("sender", "park", ["Retry"], f"{lane}-retry")
    pg.connect("sender", "park", ["No Retry"], f"{lane}-no-retry")
    pg.connect("sender", "park", ["Failure"], f"{lane}-failure")
    pg.connect("receiver", "park", ["success"], f"{lane}-received",
               object_threshold=THRESHOLD if lane == "e2" else 10000)


def listing(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    # A directory per batch, so a lister never meets an earlier trial's files.
    directory = f"{FILES}/e5-{int(fire)}"
    replaced = variant == "E5-fix"

    generator(pg, "E5 Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    name = stage(pg, "name", "E5 Name", period="0 sec")
    name["properties"]["filename"] = "${uuid}"
    pg.processor("writer", "E5 Writer", "PutFile", {
        "Directory": directory,
        "Conflict Resolution Strategy": "fail",
        "Create Missing Directories": "true",
    }, period="0 sec", auto_terminate=("success",))
    pg.processor("lister-v2" if replaced else "lister",
                 {"E5-fix": "E5 Lister v2", "E5-renamed": "E5 Lister (renamed)"}.get(variant, "E5 Lister"),
                 "ListFile", {"Input Directory": directory, "Minimum File Age": "0 sec"}, period="10 sec")
    stage(pg, "count", "E5 Count", period="0 sec")
    pg.connect("gen", "name", ["success"], "e5-staged")
    pg.connect("name", "writer", ["success"], "e5-named")
    pg.connect("writer", "park", ["failure"], "e5-write-failed")
    pg.connect("lister-v2" if replaced else "lister", "count", ["success"],
               "e5-listed-v2" if replaced else "e5-listed")
    pg.connect("count", "park", ["success"], "e5-held")


def parameters(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    generator(pg, "E4 Source A", key="gen-a", period=cron_at(fire), batch=n // 2, strategy="CRON_DRIVEN")
    generator(pg, "E4 Source B", key="gen-b", period=cron_at(fire), batch=n - n // 2, strategy="CRON_DRIVEN")
    tagged = stage(pg, "tag", "E4 Uses Tag", period="1 day")
    tagged["properties"]["cdfx.tag"] = "#{tag}"
    stage(pg, "plain", "E4 Plain", period="1 day")
    pg.connect("gen-a", "tag", ["success"], "e4-a-staged")
    pg.connect("tag", "park", ["success"], "e4-a-held")
    pg.connect("gen-b", "plain", ["success"], "e4-b-staged")
    pg.connect("plain", "park", ["success"], "e4-b-held")


def stuck(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    generator(pg, "E3 Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    holder = debug_flow(pg, "stuck", "E3 Stuck", successes=1, failures=0, period="0 sec")
    holder["properties"].update({
        "OnTrigger Pause Time": {"E3-fix": "0 sec", "E3-load-long": LONG_PAUSE}.get(variant, PAUSE),
        "Ignore Interrupts When Paused": "true",
    })
    pg.connect("gen", "stuck", ["success"], "e3-staged")
    pg.connect("stuck", "park", ["success"], "e3-held")
    pg.connect("stuck", "park", ["failure"], "e3-failed")


def race(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    generator(pg, "E7 Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    stage(pg, "mover", "E7 Mover", period="0 sec")
    stage(pg, "broken", "E7 Broken", period="1 day")
    pg.connect("gen", "mover", ["success"], "e7-staged")
    pg.connect("mover", "broken", ["success"], "e7-moved-v2" if variant == "E7-fix" else "e7-moved")
    pg.connect("broken", "park", ["success"], "e7-held")


def scaling(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    generator(pg, "E8 Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN", execution_node="PRIMARY")
    stage(pg, "broken", "E8 Broken", period=spread(n) if variant == "E8-fix" else "1 day")
    pg.connect("gen", "broken", ["success"], "e8-staged")
    pg.connect("broken", "park", ["success"], "e8-held", load_balance="ROUND_ROBIN")


def plain(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    generator(pg, "EXP Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    broken = stage(pg, "broken", "EXP Broken", period="0 sec" if variant in ("E9-fix", "E9-fix-b") else "1 day")

    if variant == "E9-fix-b":
        touch(broken)

    pg.connect("gen", "broken", ["success"], "exp-staged-v2" if variant == "E9-refused" else "exp-staged")
    pg.connect("broken", "park", ["success"], "exp-held")


def diamond(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    generator(pg, "E10 Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    # Each FlowFile draws its branch once, so Route sends it down exactly one.
    stage(pg, "tag", "E10 Tag", period="0 sec")["properties"]["cdfx.branch"] = "${random():mod(2)}"
    pg.processor("route", "E10 Route", "RouteOnAttribute", {
        "Routing Strategy": ROUTE_TO_PROPERTY,
        "b": "${cdfx.branch:equals('0')}",
        "c": "${cdfx.branch:equals('1')}",
    }, period="0 sec")
    stage(pg, "b", "E10 B", period="0 sec" if variant == "E10-fix" else "1 day")
    stage(pg, "c", "E10 C", period="0 sec")
    stage(pg, "join", "E10 Join", period="0 sec")
    pg.connect("gen", "tag", ["success"], "e10-staged")
    pg.connect("tag", "route", ["success"], "e10-tagged")
    pg.connect("route", "b", ["b"], "e10-ab", object_threshold=THRESHOLD)
    pg.connect("route", "c", ["c"], "e10-ac")
    pg.connect("route", "park", ["unmatched"], "e10-unmatched")
    pg.connect("b", "join", ["success"], "e10-bd")
    pg.connect("c", "join", ["success"], "e10-cd")
    pg.connect("join", "park", ["success"], "e10-held")


def merge(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    if n % 2:
        raise ValueError(f"E11 splits N/2 FlowFiles into pairs: N must be even, not {n}")

    generator(pg, "E11 Source", period=cron_at(fire), batch=n // 2, text="1\n2", strategy="CRON_DRIVEN")
    # Two lines -> two FlowFiles with fragment.identifier, .index (1, 2)
    # and .count (2): what MergeContent's Defragment puts back together.
    pg.processor("split", "E11 Split", "SplitText", {"Line Split Count": "1", "Header Line Count": "0"},
                 period="0 sec", auto_terminate=("original",))
    # One stage feeds both branches, so they keep pace with each other and a
    # branch that falls behind catches up as soon as it runs again.
    stage(pg, "feed", "E11 Feed", period=spread(n))
    pg.processor("route", "E11 Route", "RouteOnAttribute", {
        "Routing Strategy": ROUTE_TO_PROPERTY,
        "b": "${fragment.index:equals('1')}",
        "c": "${fragment.index:equals('2')}",
    }, period="0 sec")
    b = stage(pg, "b", "E11 B", period="0 sec")
    stage(pg, "c", "E11 C", period="0 sec")
    # NiFi's defaults: 5 bins, no bin age. A bin past the 5 is the oldest
    # one's cue to leave, and an incomplete group leaves to failure.
    merger = pg.processor("merge", "E11 Merge", "MergeContent", {
        "Merge Strategy": "Defragment",
        "Merge Format": "Binary Concatenation",
        "Maximum number of Bins": "5",
    }, period="0 sec", auto_terminate=("merged",))

    if variant == "E11-fix":
        touch(b)

    if variant == "E11-fix-merge":
        touch(merger)

    pg.connect("gen", "split", ["success"], "e11-staged")
    pg.connect("split", "park", ["failure"], "e11-split-failed")
    pg.connect("split", "feed", ["splits"], "e11-split")
    pg.connect("feed", "route", ["success"], "e11-fed")
    pg.connect("route", "b", ["b"], "e11-to-b")
    pg.connect("route", "c", ["c"], "e11-to-c")
    pg.connect("route", "park", ["unmatched"], "e11-unmatched")
    pg.connect("b", "merge", ["success"], "e11-bd")
    pg.connect("c", "merge", ["success"], "e11-cd")
    pg.connect("merge", "park", ["original"], "e11-joined")
    pg.connect("merge", "park", ["failure"], "e11-failed")


def drain(pg: ProcessGroup, variant: str, fire: float, n: int) -> None:
    generator(pg, "E13 Source", period=cron_at(fire), batch=n, strategy="CRON_DRIVEN")
    stage(pg, "slow", "E13 Slow", period=spread(n))
    # Enabled, so the batch leaves and STOP_AND_PROCESS_DATA can see 0.
    sink(pg, "out", "E13 Out")
    pg.connect("gen", "slow", ["success"], "e13-staged-v2" if variant == "E13-refused" else "e13-staged")
    pg.connect("slow", "out", ["success"], "e13-out")


LANES = {"E1": back_pressure, "E2": push, "E6": push, "E5": listing, "E4": parameters, "E3": stuck,
         "E7": race, "E8": scaling, "E9": plain, "E10": diamond, "E11": merge,
         "E13": drain}


def build(variant: str, fire: float, n: int) -> dict:
    """The flow definition for `variant` (a load or a fix), batch at `fire`."""

    if variant not in LOADS + FIXES:
        raise ValueError(f"unknown variant {variant!r}")

    root = ProcessGroup("exp-edge", NAME,
                        comments="Edge-case redeploy tests. Built by suites/edge.py (cdf_redeploy_tests).")
    # The same comment and context in every variant: a group change would
    # put the whole group among the affected components.
    pg = root.group("EXP", "EXP Edge", comments=f"{n} FlowFiles per batch, held in front of EXP Park.",
                    parameter_context=CONTEXT)
    sink(pg, "park", "EXP Park", scheduled_state="DISABLED")
    LANES["E9" if variant == "load" else variant.split("-")[0]](pg, variant, fire, n)

    return flow_definition(root, [parameter_context(CONTEXT, PARAMETERS[CONTEXT], "Edge tests: E4 changes tag in place.")])
