"""
Tests in the catalogue that have no suite module yet. `run.py report`
lists them in TESTS.md as planned; each moves into its suite's TRIALS
once its flows are written and pass the offline tests.

Order of running: after redeploy_basic T1-T7, then W1, W2, E1, E2, E6,
E5, E4, E3, E7, E9, E8, and redeploy_basic T8, T9 last.
"""

PLANNED = {
    "wait_timeout": {
        "W1": ("What does CDF do when the wait runs out on a queue that cannot drain? "
               "Refused, forced (queue dropped), or left half-applied?",
               "STOP_AND_PROCESS_DATA, wait 1 min, batch held behind a stalled processor"),
        "W2": ("Is a long enough wait enough for a queue that can drain?",
               "STOP_AND_PROCESS_DATA, wait 15 min, queue that drains in ~2 min"),
    },
    "edge": {
        "E1": ("Back pressure during the restart: does an upstream generator stop, and does anything get lost?",
               "ONLY_RESTART, back pressure threshold 100, continuous generator; produced tee + delivered held queues"),
        "E2": ("Back pressure with a push source: does the sender see 503s and retry, or lose data?",
               "ONLY_RESTART, ListenHTTP fed by InvokeHTTP in the same pod; Retry / No Retry held queues"),
        "E6": ("Are FlowFiles duplicated when a sink is stopped mid-batch?",
               "ONLY_RESTART, DetectDuplicate on a sequence attribute, dupes to a held queue"),
        "E5": ("Does a renamed stateful processor (ListFile) lose its state and list everything again?",
               "ONLY_RESTART, the fix renames the lister (new identifier)"),
        "E4": ("A controller service or parameter change: how much of the flow is restarted?",
               "ONLY_RESTART, fix changes a parameter used by one processor"),
        "E3": ("A processor that will not stop (long-running thread): does the swap wait, time out, or fail?",
               "ONLY_RESTART, a processor holding its thread for minutes"),
        "E7": ("Race: a connection empty at submit time but filled during the swap, then removed by the fix.",
               "ONLY_RESTART, cron batch timed to land during the swap"),
        "E9": ("Two swaps a few seconds apart: is the second queued, refused, or applied over the first?",
               "ONLY_RESTART, back-to-back change-flow-version"),
        "E8": ("A scale event during the swap: are queued FlowFiles on the new node kept?",
               "auto-scaling deployment 1 -> 3 nodes, ONLY_RESTART"),
    },
}
