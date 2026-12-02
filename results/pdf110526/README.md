# Round 1: pdf110526, 2026-11-16

The first run of the `redeploy_basic` trials, made before this repo existed with
`experiments/inflight_redeploy.py` in cai_langgraph_nifi_self_healing_pipeline. The flows and trials are the same as
`suites/redeploy_basic.py`, but the deployment was called `nfh-exp-inflight` (now `cdfx-redeploy_basic`). The
environment and deployment have been torn down. The records were scrubbed on import: account ids, IPs, emails and
hosts were replaced.

Setup: one EXTRA_SMALL node, NiFi 2.6.0.4.12.0.2-1, and a batch of 1000 FlowFiles queued behind a stalled processor
(EXP Broken runs once a day) before each redeploy.

| Trial | What changed | Strategy | Result |
|---|---|---|---|
| T1 | EXP Broken's schedule, all ids kept | ONLY_RESTART_AFFECTED_COMPONENTS | Applied, 1000/1000 kept |
| T2 | The queued connection repointed to a new processor (same id) | ONLY_RESTART_AFFECTED_COMPONENTS | Applied, 1000/1000 kept |
| T3 | The queued connection deleted, a new one added | ONLY_RESTART_AFFECTED_COMPONENTS | **Refused by NiFi**, flow left on the old version, 1000/1000 kept |
| T4 | Every queued component replaced (rebuilt flow) | ONLY_RESTART_AFFECTED_COMPONENTS | **Refused by NiFi**, flow left on the old version, 1000/1000 kept |
| T5 | (setup swap only) | STOP_AND_EMPTY_QUEUES | Aborted: hit the stale-version bug below |

T6–T9 were not run.

## What we learned

1. **A fix that keeps the queued components' ids keeps the data** (T1, T2). That held even when the connection was
   pointed at a different processor.
2. **NiFi refuses a version that would delete a connection holding data** (T3, T4). It does not drop the data. The
   message reads: *"...the proposed flow does not contain a match for Connection[ID=...] and the connection currently
   has data in the queue."* CDF reports the flow as `BAD_HEALTH / FAILED_TO_CHANGE_FLOW_VERSION`. The old version keeps
   running with every FlowFile still queued.
3. **After a refused swap, the next swap applies the refused version.** It happened on T4's first attempt (asked for
   v.8, got v.7, the refused F3) and again on T5 (asked for v.11, got v.10, the refused F4). Both times CDF logged
   *Change Flow Version Completed*. The swap after that one landed correctly. The harness now checks which version is
   running and resends once (`stale_load_swap` in a record). Whether this repeats on pdf1130 is part of the T1–T4
   rerun.
4. **Don't wait on the flow state after a refused swap.** It reads `FAILED_TO_CHANGE_FLOW_VERSION` until CDF picks up
   the next swap, so a poll that waits for a steady state returns at once. The harness waits on deployment events
   (*Change Flow Version Initiated*, then *Completed* or *Failed*) instead.

T4's file is the rerun, which loaded correctly (v.9). The first attempt aborted on the stale-version bug, and its
record was not kept.
