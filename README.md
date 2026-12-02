# cdf_redeploy_tests

What happens to the data already inside a NiFi flow when Cloudera DataFlow (CDF, public cloud) moves the flow to a
new version?

In CDF a flow can't be edited in place through the NiFi API. Every fix is a new flow version, and
`cdp df change-flow-version-in-deployment` swaps it in. Before relying on that, we need to know when queued data
survives the swap, when the swap is refused, and when data is lost or duplicated. This repo holds the tests, the
harness that runs them against a real CDF deployment, and every outcome.

- **[TESTS.md](TESTS.md)**: the catalogue, with each test's question, status and latest outcome.
- **[results/](results/)**: every run's record (scrubbed), with the flow definitions it used.
- **[results/pdf110526/README.md](results/pdf110526/README.md)**: what round 1 found.

## NiFi in two minutes

- A **FlowFile** is one piece of data (content plus attributes) moving through the flow.
- A **processor** does one job: generate, transform, route, send. It runs on a **schedule**: "0 sec" means as
  often as it can, and "1 day" means once a day.
- A **connection** links two processors and is also a **queue**. FlowFiles wait there until the next processor
  takes them. When a processor stops taking them (it is stopped, disabled, slow or failing), its incoming queue
  grows. A processor in that state is what we call **stalled**.
- **Back pressure**: a connection holds at most 10,000 FlowFiles or 1 GB by default. When it is full, NiFi stops
  scheduling the processor that feeds it, and the stall spreads upstream. A source that pulls data (one that reads
  files or polls a database) just waits. A source that has data pushed to it (ListenHTTP) starts refusing the
  sender.
- Every processor and connection has an **identifier**. When a new version of the flow comes in, NiFi matches
  components by identifier. Same id means the same component (kept, perhaps changed). A new id means a new
  component, and an id that disappears means a deleted one.

## What CDF offers for a version change

`change-flow-version-in-deployment --strategy`:

| Strategy | What it does | Queued data |
|---|---|---|
| `STOP_AND_PROCESS_DATA` (default) | Stops the sources, lets the queues drain for up to `--wait-for-flow-to-stop-in-minutes` (default 15), then swaps | What drains is processed. What happens when the wait runs out is test W1 |
| `STOP_AND_EMPTY_QUEUES` | Stops everything and empties every queue, then swaps | Dropped by design |
| `ONLY_RESTART_AFFECTED_COMPONENTS` | Swaps in place. Only components the new version changes are stopped and restarted | Kept in every queue whose connection survives (T1, T2) |

The wait option is accepted only with `STOP_AND_PROCESS_DATA`, and the CLI rejects it with the other two. The command
returns at once, and the swap runs in the background. There is no rollback or abort option: to go back, you swap in
the old version.

**Refused changes.** NiFi refuses a version that would delete a connection that still holds data (T3, T4). The flow
stays on the old version with every FlowFile still queued. CDF reports `BAD_HEALTH / FAILED_TO_CHANGE_FLOW_VERSION`.

## How the tests measure data

The only read path is CDF's own KPIs: queue counts per connection, read through `cdp dfworkload`. So every test
flow ends in **held queues**, connections into a disabled processor, where FlowFiles pile up to be counted. A batch
of N FlowFiles is generated once, at a cron minute, and nothing leaves the flow. Before the redeploy and after it,
the sum over the running version's queues must be N. Less is loss and more is duplication. Later suites add a
DetectDuplicate stage (duplicates go to a held queue) and held Retry / No Retry queues on an HTTP sender.

Each trial:
1. Swaps to a fresh **load** version with `STOP_AND_EMPTY_QUEUES`. This clears the previous trial and schedules the
   batch about 12 minutes ahead.
2. Waits until the KPIs show all N queued.
3. Redeploys the trial's way, reading the queues every 60 s while CDF works on it.
4. Reads the queues every 60 s until the total holds still, and records the verdict.

## Setup

Python 3.10 or newer (3.15 works):

```
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest -q          # offline: flows, dry runs, scrub check of results/
.venv/bin/python run.py build          # the flows each suite deploys, and which ids each fix changes
```

The harness runs the CDP CLI from the same interpreter (`cdfx/cdp/worker.py`), so cdpcli must be installed in the
venv, not just on the PATH.

### Enable DataFlow on the environment (once)

Tests run against `pdf1130-cdp-env` (CDP Sandbox). The workload API (`cdp dfworkload`) sits behind the DataFlow
load balancer. A public load balancer limited to your IP lets the laptop reach it:

```
MYIP=$(curl -4 -s https://ifconfig.me)          # -4: an IPv6 address here gives the wrong allowlist
ENV_CRN=$(cdp environments describe-environment --environment-name pdf1130-cdp-env | jq -r .environment.crn)
cdp environments describe-environment --environment-name pdf1130-cdp-env | jq -r '.environment.network.subnetIds[]'
cdp df enable-service --environment-crn "$ENV_CRN" \
  --min-k8s-node-count 3 --max-k8s-node-count 10 \
  --use-public-load-balancer \
  --cluster-subnets subnet-AAA subnet-BBB subnet-CCC \
  --load-balancer-subnets subnet-AAA subnet-BBB subnet-CCC \
  --load-balancer-authorized-ip-ranges "$MYIP/32" \
  --kube-api-authorized-ip-ranges "$MYIP/32"
cdp df list-services          # wait for GOOD_HEALTH, note the service CRN
```

Replace `subnet-AAA ...` with the ids the second command prints, written out one by one. Without both subnet
options the call fails with "Both Worker Node and Load Balancer subnets must be selected". Don't put the ids in a
variable: zsh passes `$SUBNETS` as one argument, and the call fails again.

If your IP changes, update the allowlist:

```
cdp df update-service --service-crn <service crn> \
  --min-k8s-node-count 3 --max-k8s-node-count 10 \
  --load-balancer-authorized-ip-ranges "$MYIP/32" \
  --kube-api-authorized-ip-ranges "$MYIP/32"
```

### Configure

```
cp .env.example .env          # fill in CDFX_SERVICE_CRN, CDFX_ENVIRONMENT_CRN, CDP_PROFILE
```

## Running

Everything is a **dry run** unless `--live` is passed: each write is printed as the `cdp` command it would run, and
nothing is read from the tenant.

```
.venv/bin/python run.py provision --suite redeploy_basic --live     # import the flow, create cdfx-redeploy_basic
.venv/bin/python run.py run --suite redeploy_basic --trial T1 --live
.venv/bin/python run.py report                                      # scrub into results/, regenerate TESTS.md
.venv/bin/python run.py teardown --suite redeploy_basic --live      # terminate the deployment, delete the flow
```

A trial takes 25–40 minutes. T9 terminates the deployment, so it must run last. Each suite has its own deployment
(`cdfx-<suite>`), which stays up (and bills) until `teardown`. For W1 and W2, use `--suite wait_timeout`, and for
the E tests, `--suite edge`.

## Safety

- The harness only touches deployments it created: names start with `CDFX_PREFIX` (default `cdfx-`), and every
  write checks the target's name first. `CDFX_DENYLIST` blocks specific deployments outright.
- This is a public repo. `.env`, `out/` (raw records, with the CDP account id in every CRN) and `state.json` are
  git-ignored. `report` writes only scrubbed copies under `results/`, replacing account ids, IPs, emails and tenant
  hostnames. `tests/test_scrub.py` fails if anything under `results/` still has one, so run `pytest` before every
  push.

## Layout

```
run.py              build | provision | run | report | teardown
cdfx/lab.py         the tenant side of a trial: import, swap, wait on events, read KPIs, verdict
cdfx/builder/       builds NiFi flow definitions in code (ids derived from names, so a rename is delete + add)
cdfx/cdp/           the CDP CLI client (one-shot calls for writes, long-lived workers for reads)
cdfx/kpi/           KPI payloads and chart reading
cdfx/scrub.py       what makes a record safe to publish
suites/             one module per test family: its flow variants and trials; planned.py lists the rest
results/<env>/      scrubbed records per environment and suite
tests/              offline tests
```

The harness was copied from `cai_langgraph_nifi_self_healing_pipeline` (the Sentinel self-healing app), which is the
reason for these tests: its fixes reach CDF as flow version swaps with `ONLY_RESTART_AFFECTED_COMPONENTS`.
