"""
The tenant side of every test: import flow versions, create the
deployment, swap versions, read queue counts, tear down.

A suite (suites/*.py) supplies the flows and the trials; this module
runs them the same way for every suite. Ported from
experiments/inflight_redeploy.py in cai_langgraph_nifi_self_healing_pipeline
(round 1, 2026-11-16), with the few helpers it took from
nifi_healer/provisioning.py copied in below.

Without `live` nothing is written to the tenant and nothing is read
from it either: every write is printed as the argv it would run, so a
dry run needs no credentials at all.
"""

import json
import os
import re
import time
from dataclasses import dataclass

from cdfx import config
from cdfx.builder.lib import check, iter_connections, iter_processors
from cdfx.cdp.client import STEADY_STATES, command_line, get_client, is_half_applied, require
from cdfx.kpi import metrics
from cdfx.kpi.kpi import Kpi

CLUSTER_SIZE = "EXTRA_SMALL"
NODES = 1

DEPLOY_DEADLINE = 45 * 60
KPI_DEADLINE = 10 * 60

# How long STOP_AND_PROCESS_DATA trials let CDF wait for queues to drain,
# unless the trial sets its own.
STOP_WAIT_MINUTES = 5

# Readings this far apart must agree before a total counts as settled;
# a chart bucket is ~72 s over LAST_THIRTY_MINUTES.
READ_EVERY_SECONDS = 60

# Two swaps sent back to back (edge E9): how long the flow must hold a
# steady state after the first outcome before the wait stops expecting
# the second.
SECOND_OUTCOME_GRACE = 5 * 60

# The scopes update-deployment --kpis owns. It takes only these, and
# update-flow-in-deployment --kpis only the others; each replaces its own
# list. Their metadata comes from different commands too.
DEPLOYMENT_SCOPES = ("NIFI_FLOW", "SYSTEM")


@dataclass(frozen=True)
class Trial:
    mechanism: str              # change | restart | recreate | parameters | scale
    strategy: str | None        # change-flow-version strategy, for "change" and "scale"
    fix: str | None             # the suite's variant to redeploy, if any
    question: str = ""          # what the trial answers, for TESTS.md
    wait_minutes: int | None = None   # STOP_AND_PROCESS_DATA only (the swap's, or the retry's); STOP_WAIT_MINUTES if unset
    last: bool = False          # destroys the deployment, so it must run last
    load: str = "load"          # the suite's variant the batch is loaded into
    race_seconds: int | None = None   # send the redeploy this long before the batch fires, not after it lands
    then: str | None = None     # a second fix, swapped in gap_seconds after the first without waiting
    then_waits: bool = False    # "then": send it gap_seconds after CDF logs the first swap's outcome
    gap_seconds: int = 5        # between the two swaps ("then"), or the scale and the swap ("scale")
    parameters: dict | None = None    # "parameters": {group: {name: value}}; each run makes the values unique
    scale_to: int | None = None # "scale": the node count asked for just before the swap
    scale_wait: bool = False    # "scale": swap once the new nodes are up, not gap_seconds after asking
    until_empty: str | None = None    # after the redeploy, read until this connection is empty too
    deadline_minutes: int | None = None   # how long to wait for the swap's outcome; DEPLOY_DEADLINE if unset
    drains: bool = False        # the batch leaves the flow, so count what is still queued, not against n
    retry: str | None = None    # "change": if the swap fails, retry it with this strategy gap_seconds after


def log(message: str = "") -> None:
    print(message, flush=True)


# ---------------------------------------------------------------------
# Flow definitions
# ---------------------------------------------------------------------


def cron_at(fire: float) -> str:
    """A Quartz expression firing at `fire`'s UTC minute, once a year."""

    tm = time.gmtime(fire)

    return f"0 {tm.tm_min} {tm.tm_hour} {tm.tm_mday} {tm.tm_mon} ?"


def connections_of(definition: dict) -> list:
    return sorted(c["name"] for _, _, c in iter_connections(definition) if c.get("name"))


def identities(definition: dict) -> dict:
    """{identifier: "processor EXP Broken" | "connection exp-staged -> EXP Broken"}"""

    found = {p["identifier"]: f"processor {p['name']}" for _, _, p in iter_processors(definition)}
    found.update((c["identifier"], f"connection {c['name']} -> {c['destination']['name']}")
                 for _, _, c in iter_connections(definition))

    return found


def id_diff(before: dict, after: dict) -> dict:
    a, b = identities(before), identities(after)

    return {
        "kept": sorted(f"{b[i]}" + (f" (was {a[i].split(' -> ')[-1]})" if a[i] != b[i] else "")
                       for i in a.keys() & b.keys()),
        "removed": sorted(a[i] for i in a.keys() - b.keys()),
        "added": sorted(b[i] for i in b.keys() - a.keys()),
    }


def write_definition(path: str, definition: dict) -> str:
    problems = check(definition)["problems"]

    if problems:
        raise SystemExit(f"{path}: the flow builder's checks failed:\n  - " + "\n  - ".join(problems))

    os.makedirs(os.path.dirname(path), exist_ok=True)

    with open(path, "w") as handle:
        json.dump(definition, handle, indent=2, sort_keys=True)
        handle.write("\n")

    return path


# ---------------------------------------------------------------------
# Helpers from nifi_healer/provisioning.py
# ---------------------------------------------------------------------


def version_crn(result: dict) -> str:
    return result.get("crn") or (result.get("flowVersion") or {}).get("crn") or ""


def parameter_groups(groups: dict) -> str:
    """{group: {parameter: value}} as the CLI's --parameter-groups JSON."""

    return json.dumps([{"name": group, "parameters": [{"name": k, "value": v} for k, v in sorted(values.items())]}
                       for group, values in sorted(groups.items())])


def component_ids(metadata: dict) -> dict:
    """{(scope, component name): componentId} from the KPI metadata."""

    found = {}

    for scope in (metadata.get("kpiMetaData") or {}).get("kpiScopes") or []:
        for group in scope.get("contextGroups") or []:
            for component in group.get("scopeComponents") or []:
                found[(scope.get("type"), component.get("name"))] = component.get("id")

    return found


def kpi_metadata(client, deployment: str, flow: str) -> dict:
    """
    Every KPI scope the deployment offers, as one kpiMetaData: the flow's
    (get-flow-configuration-metadata-in-deployment) and the deployment's
    (get-deployment-configuration-metadata).
    """

    flow_side = require(client.flow_configuration_metadata(deployment, flow),
                        "read the flow's KPI metadata")
    deployment_side = require(client.deployment_configuration_metadata(deployment),
                              "read the deployment's KPI metadata")
    scopes = list((flow_side.get("kpiMetaData") or {}).get("kpiScopes") or [])
    seen = {s.get("type") for s in scopes}
    scopes += [s for s in (deployment_side.get("kpiMetaData") or {}).get("kpiScopes") or []
               if s.get("type") not in seen]

    return {"kpiMetaData": {"kpiScopes": scopes}}


def merged_kpis(existing: list, ours: list) -> list:
    """
    The whole list to send: KPIs someone else configured, kept as read,
    then ours. A KPI that measures the same thing as one of ours is ours.
    """

    kept = [k for k in existing if not any(metrics.same_kpi(k, o) for o in ours)]

    for payload in ours:
        previous = next((k for k in existing if metrics.same_kpi(k, payload)), None)

        if previous and previous.get("id"):
            payload = dict(payload, id=previous["id"])

        kept.append(payload)

    return kept


def already_configured(existing: list, ours: list) -> bool:
    """Every one of ours is already configured as we would send it, so a re-run need not write."""

    def contains(read, sent) -> bool:
        if isinstance(sent, dict):
            return isinstance(read, dict) and all(k in read and contains(read[k], v) for k, v in sent.items())

        return read == sent

    for payload in ours:
        previous = next((k for k in existing if metrics.same_kpi(k, payload)), None)

        if previous is None or not contains(previous, {k: v for k, v in payload.items() if k != "id"}):
            return False

    return True


def wait_for_clean(client, read) -> None:
    """Poll a configuration read until its kpisDirty clears."""

    started = client.now()

    while client.now() - started < KPI_DEADLINE:
        configuration = read()

        if "error" not in configuration and not configuration.get("kpisDirty"):
            return

        client.sleep(10)

    raise SystemExit("kpisDirty did not clear within the deadline.")


def _listed(client, deployment: str) -> bool:
    return any(d.get("crn") == deployment for d in client.list_deployments())


def wait_for_gone(client, deployment: str) -> bool:
    started = client.now()

    while client.now() - started < 30 * 60:
        state = client.deployment_facts(deployment)["state"]

        # A failed read only counts as gone once the listing agrees, or a
        # transient API error would be reported as a finished teardown.
        if state == "TERMINATED" or (state == "UNKNOWN" and not _listed(client, deployment)):
            log("    terminated")
            return True

        client.sleep(20)

    log("    still terminating after 30 minutes; check the CDF UI")
    return False


# ---------------------------------------------------------------------
# The tenant
# ---------------------------------------------------------------------


class Lab:
    """
    Every call a suite's trials make. Writes run only when `live`; a dry
    run prints them, answers with placeholders, and never reads the
    tenant either, so it works with no credentials at all.

    Each suite has its own deployment and catalog flow, both named
    `<CDFX_PREFIX><suite.SUITE>`, and its own state under out/<suite>/.
    """

    def __init__(self, suite, live: bool):
        self.suite = suite
        self.name = f"{config.PREFIX}{suite.SUITE}"
        self.out_dir = os.path.join(config.OUT_DIR, suite.SUITE)
        self.flows_dir = os.path.join(self.out_dir, "flows")
        self.state_file = os.path.join(self.out_dir, "state.json")
        self.live = live

        if live:
            if config.MOCK:
                raise SystemExit("--live needs CDFX_DF_CLIENT=live.")

            if not (config.SERVICE_CRN and config.ENVIRONMENT_CRN):
                raise SystemExit("--live needs CDFX_SERVICE_CRN and CDFX_ENVIRONMENT_CRN.")

        self.state = self.read_state()
        self.client = get_client() if live else None

    # -- state ----------------------------------------------------------

    def read_state(self) -> dict:
        try:
            with open(self.state_file) as handle:
                return json.load(handle)

        except FileNotFoundError:
            return {"versions": {}}

    def write_state(self) -> None:
        os.makedirs(self.out_dir, exist_ok=True)
        temporary = self.state_file + ".tmp"

        with open(temporary, "w") as handle:
            json.dump(self.state, handle, indent=2, sort_keys=True)

        os.replace(temporary, self.state_file)

    # -- plumbing -----------------------------------------------------

    def now(self) -> float:
        return self.client.now() if self.live else time.time()

    def sleep(self, seconds: float) -> None:
        if self.live:
            self.client.sleep(seconds)

    @property
    def deployment(self) -> str:
        return self.state.get("deployment_crn") or "<deployment-crn>"

    @property
    def deployed_flow(self) -> str:
        return self.state.get("deployed_flow_crn") or "<deployed-flow-crn>"

    def guard(self, deployment: str = "") -> None:
        """Refuse a deployment that is not this suite's."""

        deployment = deployment or self.state.get("deployment_crn")

        if not (self.live and deployment):
            return

        if deployment in config.DENYLIST_DEPLOYMENT_CRNS:
            raise SystemExit(f"{deployment} is on CDFX_DENYLIST; refusing.")

        facts = self.client.deployment_facts(deployment)

        if facts.get("name") not in (None, self.name):
            raise SystemExit(f"{deployment} is named {facts.get('name')!r}, not {self.name!r}; refusing.")

    def write(self, plane: str, args: list, context: str) -> dict:
        """One mutating call. Returns the result, or an error dict; never exits."""

        argv = (self.client.argv(plane, args) if self.live
                else [plane] + [str(a) for a in args]
                + (["--environment-crn", config.ENVIRONMENT_CRN or "<environment-crn>"]
                   if plane == "dfworkload" else []))
        log(f"  [{'run' if self.live else 'would run'}] {command_line(argv)}")

        if not self.live:
            return {"dry_run": True, "argv": argv}

        self.guard()
        result = self.client.dfw(*args) if plane == "dfworkload" else self.client.df(*args)

        if "error" in result:
            log(f"  [error] {context}: {result.get('error')}")

            if result.get("stderr"):
                log("          " + result["stderr"].strip().replace("\n", "\n          "))

        return dict(result, argv=argv)

    # -- catalog ------------------------------------------------------

    def import_version(self, path: str, variant: str, connections: list, comments: str) -> str:
        """Import `path` as a version of the suite's flow; its CRN."""

        flow = self.state.get("flow_crn")
        description = f"Redeploy test suite {self.suite.SUITE} (cdf_redeploy_tests)."

        if flow:
            result = self.write("df", ["import-flow-definition-version", "--flow-crn", flow,
                                       "--file", path, "--comments", comments], "import a version")
            crn = version_crn(result) if self.live else f"<flow-version:{os.path.basename(path)}>"

        elif self.live:
            existing = next((f for f in self.client.list_flow_definitions(self.name)
                             if f.get("name") == self.name), None)

            if existing:
                log(f"  [import] {self.name} is already in the catalog; adopting it")
                self.state["flow_crn"] = existing["crn"]
                self.write_state()

                return self.import_version(path, variant, connections, comments)

            result = require(self.write("df", ["import-flow-definition", "--file", path, "--name", self.name,
                                               "--description", description, "--comments", comments],
                                        "import the flow"), "import the flow")
            self.state["flow_crn"] = result["crn"]
            crn = result["versions"][0]["crn"]

        else:
            self.write("df", ["import-flow-definition", "--file", path, "--name", self.name,
                              "--description", description, "--comments", comments], "import the flow")
            crn = f"<flow-version:{os.path.basename(path)}>"

        if self.live and not crn:
            raise SystemExit(f"the import of {path} returned no flow version CRN: {result}")

        self.state["versions"][crn] = {"variant": variant, "file": os.path.relpath(path, config.REPO_ROOT),
                                       "connections": connections}

        if self.live:
            self.write_state()

        return crn

    # -- deployment ---------------------------------------------------

    def create_deployment(self, flow_version: str) -> None:
        if self.live:
            # A terminated deployment can stay listed for a while (T9).
            existing = next((d for d in self.client.list_deployments() if d.get("name") == self.name
                             and (d.get("status") or {}).get("state") != "TERMINATED"), None)

            if existing:
                if (existing.get("service") or {}).get("crn") != config.SERVICE_CRN:
                    raise SystemExit(f"{self.name} exists in another service; refusing to adopt it.")

                log(f"  [deploy] {self.name} already exists; adopting it")
                self._record_deployment(existing["crn"])

                return

        # CDF wants a value for every parameter of the flow at creation,
        # even one the flow definition already gives (edge).
        parameters = getattr(self.suite, "PARAMETERS", None)
        result = self.write("df", [
            "create-deployment",
            "--service-crn", config.SERVICE_CRN or "<service-crn>",
            "--flow-version-crn", flow_version,
            "--deployment-name", self.name,
            "--cluster-size", json.dumps({"name": CLUSTER_SIZE}),
            "--static-node-count", NODES,
            "--cfm-nifi-version", config.NIFI_VERSION,
            "--auto-start-flow",
            *(["--parameter-groups", parameter_groups(parameters)] if parameters else []),
        ], "create the deployment")

        if not self.live:
            return

        crn = require(result, "create the deployment")["deploymentCrn"]
        log(f"  [deploy] {self.name} -> {crn}; waiting for it")
        state = self.client.wait_for_steady_state(crn, DEPLOY_DEADLINE)

        if state not in STEADY_STATES:
            raise SystemExit(f"{self.name} did not reach a steady state (last: {state}).")

        self._record_deployment(crn)

    def _record_deployment(self, crn: str) -> None:
        self.state.update(deployment_crn=crn, deployed_flow_crn=self.client.deployed_flow_crn(crn))
        self.write_state()

    def terminate(self) -> bool:
        deployment = self.state.get("deployment_crn")

        if not deployment and self.live:
            log("  [terminate] no deployment recorded")
            return True

        result = self.write("dfworkload", ["terminate-deployment", "--deployment-crn", self.deployment],
                            "terminate the deployment")

        if not self.live:
            return True

        if "error" in result:
            return False

        gone = wait_for_gone(self.client, deployment)

        if gone:
            self.state.pop("deployment_crn", None)
            self.state.pop("deployed_flow_crn", None)
            self.write_state()

        return gone

    # -- flow -----------------------------------------------------------

    def flow_facts(self) -> dict:
        if not self.live:
            return {"state": "DRY_RUN", "flow_version_crn": None}

        return self.client.flow_facts(self.deployment, self.deployed_flow)

    def change_version(self, flow_version: str, strategy: str, wait_minutes: int | None = None,
                       watch: list | None = None, deadline_minutes: int | None = None) -> dict:
        """
        Swap to `flow_version` and wait. The facts it ended on, with the CLI
        result; with `watch`, the queue counts on those connections while
        CDF works ("during").
        """

        self._refuse_half_applied()
        started = self.now()
        result = self.write("df", self._change_args(flow_version, strategy, wait_minutes),
                            f"change the flow version ({strategy})")

        if not self.live:
            return {"result": result, "facts": {"state": "DRY_RUN", "flow_version_crn": flow_version},
                    "started": started, "finished": started}

        if "error" in result:
            # The facts after a refused swap say what the flow is running now.
            return {"result": result, "facts": self.flow_facts(), "started": started, "finished": self.now()}

        log("  [wait] for the version change")
        facts, events, during = self._wait_for_change(started, watch or [],
                                                      seconds=deadline_minutes * 60 if deadline_minutes else None)
        log(f"  [wait] {facts.get('state')} {facts.get('detailed_state') or ''} {facts.get('message') or ''}".rstrip())

        if facts.get("flow_version_crn") != flow_version:
            log(f"  [wait] the flow runs {facts.get('flow_version_crn')}, not {flow_version}")

        return {"result": result, "facts": facts, "events": events, "during": during,
                "started": started, "finished": self.now()}

    def change_twice(self, first: str, second: str, strategy: str, gap_seconds: float,
                     watch: list | None = None) -> dict:
        """
        Send a swap to `first`, then one to `second` `gap_seconds` later,
        without waiting for the first in between, and wait for CDF to log
        an outcome for each swap it accepted. CDF may refuse the second
        call while the first runs; that refusal is part of the answer.
        """

        self._refuse_half_applied()
        started = self.now()
        first_result = self.write("df", self._change_args(first, strategy), f"change the flow version ({strategy}), 1 of 2")
        self.sleep(gap_seconds)
        second_started = self.now()
        second_result = self.write("df", self._change_args(second, strategy), f"change the flow version ({strategy}), 2 of 2")
        swaps = {"first": {"result": first_result, "started": started},
                 "second": {"result": second_result, "started": second_started}}

        if not self.live:
            return dict(swaps, result=second_result, facts={"state": "DRY_RUN", "flow_version_crn": second},
                        started=started, finished=started)

        accepted = sum("error" not in r for r in (first_result, second_result))

        if not accepted:
            return dict(swaps, result=second_result, facts=self.flow_facts(), started=started, finished=self.now())

        log(f"  [wait] for {accepted} version change{'s' if accepted > 1 else ''}")
        facts, events, during = self._wait_for_change(started, watch or [], outcomes=accepted)
        log(f"  [wait] {facts.get('state')} {facts.get('detailed_state') or ''} {facts.get('message') or ''}".rstrip())

        return dict(swaps, result=second_result, facts=facts, events=events, during=during,
                    started=started, finished=self.now())

    def change_then(self, first: str, second: str, strategy: str, gap_seconds: float,
                    watch: list | None = None) -> dict:
        """
        Swap to `first` and wait for its outcome, then `gap_seconds` later
        swap to `second` and wait again. After a failed swap, CDF's next one
        applied the failed version and reported it complete (the stale
        version, 7 of 7 times), so if the second swap ends on any version
        but `second`, it is sent once more ("resend").
        """

        one = self.change_version(first, strategy, watch=watch)
        self.sleep(gap_seconds)
        two = self.change_version(second, strategy, watch=watch)
        outcome = {"first": one, "second": two, "result": two["result"], "facts": two["facts"],
                   "events": (one.get("events") or []) + (two.get("events") or []),
                   "during": (one.get("during") or []) + (two.get("during") or []),
                   "started": one["started"], "finished": two["finished"]}

        if not self.live or "error" in two["result"] or two["facts"].get("flow_version_crn") == second:
            return outcome

        # A resend into a half-applied change would stop the harness and lose the record.
        if is_half_applied(self.flow_facts()):
            log("  [then] the second swap is half-applied; not sending it again")
            return outcome

        log("  [then] the second swap did not apply; sending it again")
        outcome["resend"] = self.change_version(second, strategy, watch=watch)
        outcome["during"] += outcome["resend"].get("during") or []
        outcome["finished"] = outcome["resend"]["finished"]

        return outcome

    def change_retry(self, flow_version: str, strategy: str, retry_strategy: str, gap_seconds: float,
                     wait_minutes: int | None = None, watch: list | None = None) -> dict:
        """
        Swap to `flow_version` and wait for its outcome; if the flow does
        not end on it, retry the swap `gap_seconds` later with
        `retry_strategy` and wait again. A retry names no version: CDF
        retries the one that failed. After a refused ONLY_RESTART swap,
        every later swap re-sent the refused version (E12), so a retry is
        the way out to test.
        """

        one = self.change_version(flow_version, strategy, watch=watch)
        outcome = {"first": one, "result": one["result"], "facts": one["facts"],
                   "events": one.get("events") or [], "during": one.get("during") or [],
                   "started": one["started"], "finished": one["finished"]}

        if self.live and ("error" in one["result"] or one["facts"].get("flow_version_crn") == flow_version):
            return outcome

        self.sleep(gap_seconds)
        started = self.now()
        wait = ["--wait-for-flow-to-stop-in-minutes", wait_minutes or STOP_WAIT_MINUTES] \
            if retry_strategy == "STOP_AND_PROCESS_DATA" else []
        # No --ignore-deployment-inbound-configuration-checks: the retry
        # command has no such option.
        result = self.write("df", ["retry-change-flow-version-in-deployment",
                                   "--service-crn", config.SERVICE_CRN or "<service-crn>",
                                   "--deployment-crn", self.deployment,
                                   "--deployed-flow-crn", self.deployed_flow,
                                   "--strategy", retry_strategy, *wait],
                            f"retry the version change ({retry_strategy})")

        if not self.live:
            two = {"result": result, "facts": {"state": "DRY_RUN", "flow_version_crn": flow_version},
                   "started": started, "finished": started}

        elif "error" in result:
            two = {"result": result, "facts": self.flow_facts(), "started": started, "finished": self.now()}

        else:
            log("  [wait] for the retry")
            facts, events, during = self._wait_for_change(started, watch or [])
            log(f"  [wait] {facts.get('state')} {facts.get('detailed_state') or ''} {facts.get('message') or ''}".rstrip())
            two = {"result": result, "facts": facts, "events": events, "during": during,
                   "started": started, "finished": self.now()}

        return dict(outcome, retry=two, result=two["result"], facts=two["facts"],
                    events=outcome["events"] + (two.get("events") or []),
                    during=outcome["during"] + (two.get("during") or []), finished=two["finished"])

    def _refuse_half_applied(self) -> None:
        facts = self.flow_facts()

        if self.live and is_half_applied(facts):
            raise SystemExit(f"the deployed flow is half-way through a version change ({facts.get('detailed_state')}). "
                             "Retry or cancel it (retry-/cancel-change-flow-version-in-deployment, or the CDF UI) "
                             "before the next trial.")

    def _change_args(self, flow_version: str, strategy: str, wait_minutes: int | None = None) -> list:
        args = [
            "change-flow-version-in-deployment",
            "--service-crn", config.SERVICE_CRN or "<service-crn>",
            "--deployment-crn", self.deployment,
            "--deployed-flow-crn", self.deployed_flow,
            "--flow-version-crn", flow_version,
            "--strategy", strategy,
        ]

        if strategy == "STOP_AND_PROCESS_DATA":
            # Only valid with this strategy: the CLI refuses it with the others.
            args += ["--wait-for-flow-to-stop-in-minutes", wait_minutes or STOP_WAIT_MINUTES]

        if getattr(self.suite, "LOCAL_LISTENERS", False):
            # CDF refuses a flow with a listen component (ListenHTTP) on a
            # deployment with no inbound connection; the suite's listeners
            # only take traffic from the same pod, on localhost.
            args += ["--ignore-deployment-inbound-configuration-checks"]

        return args

    def _wait_for_change(self, started: float, watch: list, outcomes: int = 1, seconds: float | None = None) -> tuple:
        """
        (facts, [event names], [readings]) once CDF logs `outcomes`
        outcomes for swaps sent from `started` on. Waits on deployment
        events, not on the flow's state: after a failed swap the flow keeps
        reading FAILED_TO_CHANGE_FLOW_VERSION until CDF takes up the next
        one, so a state poll returns on its first read (round 1, T4's load
        swap: "failed" 17 s in, then completed).

        Short of `outcomes`, it settles for fewer once the flow has held a
        steady state for SECOND_OUTCOME_GRACE: CDF may fold two swaps into
        one, and then the second outcome never comes.
        """

        since = (started - 5) * 1000
        deadline = started + (seconds or DEPLOY_DEADLINE)
        during, last_read, steady_since = [], 0.0, None

        while True:
            if watch and self.now() - last_read >= READ_EVERY_SECONDS:
                last_read = self.now()
                during.append(self._reading(watch, started))
            events = sorted((e for e in self.client.deployment_events(self.deployment, max_items=20)
                             if (e.get("firstOccurrence") or 0) >= since),
                            key=lambda e: e.get("firstOccurrence") or 0)
            initiated = next((e["firstOccurrence"] for e in events
                              if e.get("name") == "Change Flow Version Initiated"), None)
            logged = [e for e in events if initiated is not None and e["firstOccurrence"] >= initiated
                      and e.get("name") in ("Change Flow Version Completed", "Failed to Change Flow Version")]
            facts = self.flow_facts()
            steady = facts.get("state") in STEADY_STATES or is_half_applied(facts)
            steady_since = (steady_since or self.now()) if logged and steady else None

            if steady_since is not None and (len(logged) >= outcomes
                                             or self.now() - steady_since >= SECOND_OUTCOME_GRACE):
                if len(logged) < outcomes:
                    log(f"  [wait] {len(logged)} of {outcomes} outcomes logged; the flow has held still since")

                return facts, [e.get("name") for e in events], during

            if self.now() > deadline:
                log("  [wait] no outcome logged before the deadline")
                return facts, [e.get("name") for e in events], during

            self.client.sleep(20)

    def _reading(self, connections: list, since: float) -> dict:
        """One reading of `connections` while a swap runs; a failed read is recorded, not raised."""

        try:
            reading = self.gauges(connections, since)

        except Exception as error:  # noqa: BLE001 - a missed reading must not end the wait
            return {"at": self.now(), "error": repr(error)}

        log("  [during] " + "  ".join(f"{c}={r['queued_count']}" for c, r in reading.items()))

        return {"at": self.now(), "connections": reading}

    def restart(self) -> dict:
        started = self.now()
        result = self.write("dfworkload", ["restart-deployment", "--deployment-crn", self.deployment],
                            "restart the deployment")

        if not self.live or "error" in result:
            return {"result": result, "facts": self.flow_facts(), "started": started, "finished": self.now()}

        # describe-deployment can still read GOOD_HEALTH for a moment
        # before the restart shows; give it time to start.
        self.sleep(60)
        state = self.client.wait_for_steady_state(self.deployment, DEPLOY_DEADLINE)

        return {"result": result, "facts": dict(self.flow_facts(), deployment_state=state),
                "started": started, "finished": self.now()}

    def set_parameters(self, groups: dict) -> dict:
        """
        New values for parameters in place, with no new flow version
        (update-flow-in-deployment --parameter-groups), and wait for it.
        `groups` is {group: {parameter: value}}; each group is sent whole.
        """

        started = self.now()
        configuration = (require(self.client.flow_configuration(self.deployment, self.deployed_flow),
                                 "read the flow configuration")
                         if self.live else {"configurationVersion": "<configuration-version>"})
        result = self.write("dfworkload", [
            "update-flow-in-deployment", "--deployment-crn", self.deployment, "--deployed-flow-crn", self.deployed_flow,
            "--configuration-version", configuration.get("configurationVersion"),
            "--parameter-groups", parameter_groups(groups),
        ], "update the parameters")

        if not self.live or "error" in result:
            return {"result": result, "facts": self.flow_facts(), "started": started, "finished": self.now()}

        state = self.wait_for_deployment()
        events = [e.get("name") for e in self.client.deployment_events(self.deployment, max_items=20)
                  if (e.get("firstOccurrence") or 0) >= (started - 5) * 1000]

        return {"result": result, "facts": dict(self.flow_facts(), deployment_state=state), "events": events,
                "parameter_groups": (self.client.flow_configuration(self.deployment, self.deployed_flow)
                                     .get("parameterGroups")),
                "started": started, "finished": self.now()}

    def scale(self, nodes: int) -> dict:
        """Ask for a static node count (update-deployment); returns at once, as CDF does."""

        started = self.now()
        configuration = (require(self.client.deployment_configuration(self.deployment),
                                 "read the deployment configuration")
                         if self.live else {"configurationVersion": "<configuration-version>"})
        result = self.write("dfworkload", [
            "update-deployment", "--deployment-crn", self.deployment,
            "--configuration-version", configuration.get("configurationVersion"),
            "--static-node-count", nodes,
        ], f"scale to {nodes} node{'s' if nodes > 1 else ''}")

        return {"result": result, "nodes": nodes, "started": started}

    def wait_for_deployment(self) -> str:
        """The deployment's state once it is steady again after a change."""

        if not self.live:
            return "DRY_RUN"

        # describe-deployment can still read GOOD_HEALTH for a moment
        # before the change shows.
        self.sleep(60)

        return self.client.wait_for_steady_state(self.deployment, DEPLOY_DEADLINE)

    def running_connections(self, facts: dict) -> list:
        """The connections of the version the flow runs now."""

        version = (facts or {}).get("flow_version_crn") or self.flow_facts().get("flow_version_crn")

        return (self.state["versions"].get(version) or {}).get("connections") or []

    # -- KPIs -----------------------------------------------------------

    def ensure_kpis(self, connections: list) -> None:
        """
        queued_count and queued_bytes KPIs on `connections`. Existing KPIs
        on components still in the flow are kept (merged_kpis); KPIs on
        components a swap removed are dropped, or the write is refused.
        """

        if not self.live:
            log(f"  [kpis] would configure queued_count, queued_bytes on {', '.join(connections)}")
            return

        deployment, flow = self.deployment, self.deployed_flow

        for attempt in range(6):
            ids = component_ids(kpi_metadata(self.client, deployment, flow))
            missing = [c for c in connections if ("NIFI_CONNECTION", c) not in ids]

            if not missing:
                break

            # The metadata can lag a version change by a minute or two.
            log(f"  [kpis] no metadata yet for {', '.join(missing)}; retrying")
            self.client.sleep(30)

        else:
            raise SystemExit(f"no KPI metadata for {', '.join(missing)} after 3 minutes.")

        ours = [metrics.kpi_payload(Kpi("EXP", "connection", c, logical, alert=False),
                                    ids[("NIFI_CONNECTION", c)])
                for c in connections for logical in ("queued_count", "queued_bytes")]
        read = lambda: self.client.flow_configuration(deployment, flow)  # noqa: E731
        configuration = require(read(), "read the flow configuration")
        present = set(ids.values())
        existing = [k for k in configuration.get("kpis") or []
                    if k.get("metricComponentType") not in DEPLOYMENT_SCOPES
                    and (not k.get("componentId") or k.get("componentId") in present)]

        if already_configured(existing, ours) and len(existing) == len(configuration.get("kpis") or []):
            log("  [kpis] already configured")
            return

        require(self.write("dfworkload", [
            "update-flow-in-deployment", "--deployment-crn", deployment, "--deployed-flow-crn", flow,
            "--configuration-version", configuration.get("configurationVersion"),
            "--kpis", json.dumps(merged_kpis(existing, ours)),
        ], "configure KPIs"), "configure KPIs")
        log("  [kpis] waiting for kpisDirty=false")
        wait_for_clean(self.client, read)

    def gauges(self, connections: list, since: float) -> dict:
        """{connection: {"queued_count", "queued_bytes", "at"}}; None for no sample newer than `since`."""

        charts = self.client.metric_charts(self.deployment, self.deployed_flow, system=False)["charts"]
        out = {}

        for name in connections:
            row = {}

            for logical in ("queued_count", "queued_bytes"):
                sample = metrics.latest_sample(metrics.find_chart(charts, "connection", name, logical))
                fresh = sample is not None and sample[0] >= since
                row[logical] = sample[1] if fresh else None
                row.setdefault("at", sample[0] if sample else None)

            out[name] = row

        return out

    def settle(self, connections: list, since: float, minutes: float, until=None, empty: str | None = None,
               hold: bool = True) -> list:
        """
        Read the gauges every minute until two readings in a row give the
        same total (unless not `hold`, for a flow that drains as it is
        read), and `until(total)` holds, when given, and `empty` reads 0,
        when given; or until `minutes` pass.
        """

        if not self.live:
            log(f"  [read] would read queued_count on {', '.join(connections)} until it holds still")
            return []

        readings, started = [], self.now()

        while True:
            reading = self.gauges(connections, since)
            counts = [row["queued_count"] for row in reading.values()]
            total = None if not counts or None in counts else round(sum(counts))
            readings.append({"at": self.now(), "total": total, "connections": reading})
            log(f"  [read] total {total if total is not None else '(no fresh sample)'}  "
                + "  ".join(f"{c}={r['queued_count']}" for c, r in reading.items()))

            steady = not hold or (len(readings) > 1 and total is not None and total == readings[-2]["total"])
            drained = empty is None or (reading.get(empty) or {}).get("queued_count") == 0

            if steady and drained and (until is None or until(total)):
                return readings

            if self.now() - started > minutes * 60:
                log("  [read] did not settle in time")
                return readings

            self.client.sleep(READ_EVERY_SECONDS)

    def evidence(self) -> dict:
        if not self.live:
            return {}

        return {"events": self.client.deployment_events(self.deployment, max_items=50),
                "alerts": self.client.active_alerts(self.deployment),
                "deployment": self.client.deployment_facts(self.deployment)}


# ---------------------------------------------------------------------
# A trial
# ---------------------------------------------------------------------


def run_trial(lab: Lab, trial: str, n: int, lead: float, settle: float) -> dict:
    """
    One trial of `lab.suite`:

    1. Load: swap to a fresh load version whose batch of `n` fires in
       `lead` minutes, with STOP_AND_EMPTY_QUEUES so the trial before
       leaves nothing behind.
    2. Fill: wait for the batch and for the KPIs to show all of it.
    3. Redeploy the trial's way.
    4. Read the queues on whichever version runs, until the total holds.
    """

    suite = lab.suite
    spec = suite.TRIALS[trial]
    # A dry run overwrites its flows; a live one keeps each, as imported.
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) if lab.live else "dry-run"
    record = {"suite": suite.SUITE, "trial": trial, "mechanism": spec.mechanism, "strategy": spec.strategy,
              "fix": spec.fix, "wait_minutes": spec.wait_minutes, "load": spec.load, "n": n, "started": stamp,
              "then": spec.then, "then_waits": spec.then_waits, "race_seconds": spec.race_seconds, "scale_to": spec.scale_to, "drains": spec.drains, "retry": spec.retry,
              "live": lab.live, "environment": config.ENV_LABEL, "nifi_version": config.NIFI_VERSION}
    log(f"\n=== {suite.SUITE} {trial}: {spec.mechanism} {spec.strategy or ''} {spec.fix or ''} ===")

    if lab.live and not lab.state.get("deployment_crn"):
        raise SystemExit("no deployment recorded; run `provision --live` first.")

    # 1. Load.
    fire = lab.now() + lead * 60
    load = suite.build(spec.load, fire, n)
    path = write_definition(os.path.join(lab.flows_dir, f"{trial}-{stamp}-{spec.load}.json"), load)
    load_version = lab.import_version(path, spec.load, connections_of(load),
                                      f"{trial} {spec.load}: {n} at {cron_at(fire)}")
    swap = lab.change_version(load_version, "STOP_AND_EMPTY_QUEUES")

    # After a refused swap, CDF's next one applied the refused version and
    # reported it complete (round 1, T4 and T5); the one after that landed.
    # A swap the CLI rejected outright was never taken up: nothing stale.
    if lab.live and "error" not in swap.get("result", {}) and swap["facts"].get("flow_version_crn") != load_version:
        record["stale_load_swap"] = swap
        log("  [load] CDF applied an earlier version; sending the load swap again")
        swap = lab.change_version(load_version, "STOP_AND_EMPTY_QUEUES")

    record.update(fire=fire, cron=cron_at(fire), load_version=load_version, load_swap=swap)

    if lab.live and "error" in swap.get("result", {}):
        record["verdict"] = f"aborted: CDF rejected the load swap ({cli_reason(swap['result'])})"
        return record

    if lab.live and swap["facts"].get("flow_version_crn") != load_version:
        record["verdict"] = (f"aborted: the load version did not apply (the flow runs "
                             f"{swap['facts'].get('flow_version_crn')}, {swap['facts'].get('detailed_state')})")
        return record

    lab.ensure_kpis(connections_of(load))

    # The redeploy goes out once the batch is counted, or, for a race,
    # race_seconds before the batch fires.
    race = spec.race_seconds is not None
    due = fire - spec.race_seconds if race else fire

    # Empty before the batch, read only until a minute before it is due.
    record["empty"] = lab.settle(connections_of(load), lab.now(), max(0.0, (due - lab.now() - 60) / 60),
                                 until=lambda total: total == 0)

    if lab.live and lab.now() > due:
        record["verdict"] = (f"aborted: the load swap finished after {'the race start' if race else 'the batch minute'}; "
                             f"rerun with --lead above {lead}")
        return record

    if lab.live and (not record["empty"] or record["empty"][-1]["total"] != 0):
        record["verdict"] = "aborted: the queues were not empty before the batch (see record.empty)"
        return record

    # 2. Fill, or for a race, wait for the moment to redeploy.
    if race:
        if lab.live:
            log(f"  [race] batch of {n} due at {time.strftime('%H:%M:%S', time.gmtime(fire))} UTC; "
                f"redeploying {spec.race_seconds} s before it")

        record["before"] = []

    else:
        if lab.live:
            log(f"  [fill] batch of {n} due at {time.strftime('%H:%M', time.gmtime(fire))} UTC")
            lab.sleep(max(0.0, fire - lab.now()) + 30)

        # A batch that drains as it lands never reads N, nor the same twice:
        # it is in once it shows.
        if spec.drains:
            record["before"] = lab.settle(connections_of(load), fire + 60, settle, hold=False,
                                          until=lambda total: bool(total))
        else:
            record["before"] = lab.settle(connections_of(load), fire + 60, settle, until=lambda total: total == n)

        shown = (record["before"] or [{}])[-1].get("total")

        if lab.live and not (shown if spec.drains else shown == n):
            record["verdict"] = "aborted: the batch never showed in full (is the NiFi clock UTC? see record.before)"
            return record

    # 3. Redeploy.
    versions = {}
    watch = connections_of(load)

    for role, variant in (("fix", spec.fix), ("then", spec.then)):
        if not variant:
            continue

        definition = suite.build(variant, fire, n)
        record["id_diff" if role == "fix" else "then_id_diff"] = id_diff(load, definition)
        path = write_definition(os.path.join(lab.flows_dir, f"{trial}-{stamp}-{variant}.json"), definition)
        versions[role] = lab.import_version(path, variant, connections_of(definition), f"{trial} {role} {variant}")
        record[f"{role}_version"] = versions[role]
        watch = sorted(set(watch) | set(connections_of(definition)))

    fix_version, then_version = versions.get("fix", ""), versions.get("then", "")

    # A race's clock starts at the swap, not at the import before it (E7's
    # first run waited, then imported for 12 s: the swap went out 18 s
    # before the batch, not 30).
    if race and lab.live:
        lab.sleep(max(0.0, due - lab.now()))
        record["sent_before_fire"] = round(fire - lab.now(), 1)

    if spec.mechanism == "change" and spec.retry:
        outcome = lab.change_retry(fix_version, spec.strategy, spec.retry, spec.gap_seconds, spec.wait_minutes,
                                   watch=watch)

    elif spec.mechanism == "change" and spec.then and spec.then_waits:
        outcome = lab.change_then(fix_version, then_version, spec.strategy, spec.gap_seconds, watch=watch)

    elif spec.mechanism == "change" and spec.then:
        outcome = lab.change_twice(fix_version, then_version, spec.strategy, spec.gap_seconds, watch=watch)

    elif spec.mechanism == "change":
        outcome = lab.change_version(fix_version, spec.strategy, spec.wait_minutes, watch=watch,
                                     deadline_minutes=spec.deadline_minutes)

    elif spec.mechanism == "parameters":
        # Unique per run, so a rerun still changes the value.
        record["parameters"] = {group: {k: f"{v}-{stamp}" for k, v in values.items()}
                                for group, values in spec.parameters.items()}
        outcome = lab.set_parameters(record["parameters"])

    elif spec.mechanism == "scale":
        scaled = lab.scale(spec.scale_to)

        # CDF refuses a swap while it scales (E8: 500, "not in a state to
        # allow new flow deployments").
        if spec.scale_wait:
            scaled["deployment_state"] = lab.wait_for_deployment()
        else:
            lab.sleep(spec.gap_seconds)
        outcome = lab.change_version(fix_version, spec.strategy, spec.wait_minutes, watch=watch,
                                     deadline_minutes=spec.deadline_minutes)
        outcome.update(scale=scaled, deployment_state=lab.wait_for_deployment(),
                       nodes=lab.client.deployment_facts(lab.deployment).get("node_count") if lab.live else None)

    elif spec.mechanism == "restart":
        outcome = lab.restart()

    else:
        started = lab.now()

        if not lab.terminate():
            record["verdict"] = "aborted: the deployment did not terminate"
            return record

        lab.create_deployment(fix_version)
        outcome = {"facts": lab.flow_facts(), "started": started, "finished": lab.now(),
                   "deployment_crn": lab.state.get("deployment_crn")}

    record["redeploy"] = outcome
    facts = outcome["facts"]
    record["applied"] = ((facts.get("flow_version_crn") == (then_version or fix_version)) if spec.fix
                         else "error" not in (outcome.get("result") or {}))
    def variant_of(facts: dict) -> str | None:
        return (lab.state["versions"].get(facts.get("flow_version_crn")) or {}).get("variant")

    record["runs"] = variant_of(facts)

    if spec.then_waits:
        record["then_runs"] = {which: variant_of(outcome[which].get("facts") or {})
                               for which in ("first", "second", "resend") if outcome.get(which)}
        # What runs now: the resend's version, if the second swap needed one.
        facts = (outcome.get("resend") or outcome)["facts"]

    if spec.retry:
        record["retry_runs"] = {which: variant_of(outcome[which].get("facts") or {})
                                for which in ("first", "retry") if outcome.get(which)}

    # 4. Read what is left.
    connections = (lab.running_connections(facts) if lab.live
                   else connections_of(suite.build(spec.then or spec.fix or spec.load, fire, n)))
    lab.ensure_kpis(connections)
    record["after"] = lab.settle(connections, outcome["finished"] + 60, settle,
                                 until=(lambda total: total == n) if race else None,
                                 empty=spec.until_empty if spec.until_empty in connections else None)
    record["probes"] = probes(getattr(suite, "PROBES", {}), record["before"], record["after"])
    record["tallies"] = tallies(getattr(suite, "TALLIES", ()), record["before"], record["after"])

    if spec.mechanism == "scale":
        # Back to the suite's size, with the data still queued: nodes that
        # leave hand their FlowFiles to the ones that stay.
        down = lab.scale(NODES)
        state = lab.wait_for_deployment()
        lab.ensure_kpis(connections)
        record["scale_down"] = dict(down, deployment_state=state,
                                    after=lab.settle(connections, lab.now() + 60, settle))

    record["evidence"] = lab.evidence()
    record["verdict"] = verdict(record)
    log(f"  [verdict] {record['verdict']}")

    return record


def probes(stages: dict, before: list, after: list) -> dict:
    """
    {connection: {"processor", "moved"}} for each probe the flow has: a
    connection out of a processor scheduled once a day. A timer-driven
    processor runs once as soon as it is started, so a restart moves
    exactly one FlowFile into its probe, and the probe tells which
    processors a redeploy restarted.
    """

    first = ((before or [{}])[-1].get("connections") or {})
    last = ((after or [{}])[-1].get("connections") or {})
    out = {}

    for connection, processor in stages.items():
        counts = [(reading.get(connection) or {}).get("queued_count") for reading in (first, last)]

        if None not in counts:
            out[connection] = {"processor": processor, "moved": round(counts[1] - counts[0])}

    return out


def tallies(names, before: list, after: list) -> dict:
    """
    {connection: [count before the redeploy, count after]} for each of
    `names` the flow has: queues whose counts say more than the total,
    such as where incomplete groups went.
    """

    first = ((before or [{}])[-1].get("connections") or {})
    last = ((after or [{}])[-1].get("connections") or {})
    def count(reading, connection):
        value = (reading.get(connection) or {}).get("queued_count")

        return None if value is None else round(value)

    return {c: [count(first, c), count(last, c)] for c in names if c in first or c in last}


def queued_totals(readings: list) -> list:
    """
    The total queued at each reading taken while CDF worked, from the
    readings that have a count for every connection that ever had one: a
    connection the redeploy adds has none until it applies, and a reading
    before the first fresh sample has none at all.
    """

    readings = [r.get("connections") or {} for r in readings or []]
    known = {c for r in readings for c, v in r.items() if (v or {}).get("queued_count") is not None}

    return [round(sum(r[c]["queued_count"] for c in known)) for r in readings
            if known and all((r.get(c) or {}).get("queued_count") is not None for c in known)]


def count_text(total, n: int) -> str:
    if total is None:
        return "not counted (no fresh KPI sample)"

    if total == n:
        return f"preserved ({total}/{n})"

    if total < n:
        return f"LOST {n - total} of {n}"

    return f"duplicated: {total} for {n}"


def cli_reason(result: dict) -> str:
    """CDF's own words for a write the CLI returned an error for, without the IDs and the request details."""

    reason = (result.get("stderr") or result.get("error") or "").removeprefix("An error occurred: ")
    reason = re.sub(r" for deployed flow with ID \[[^]]*\] in deployment with ID \[[^]]*\]", "", reason)
    code = re.search(r"Status Code: (\d+)", reason)

    return (f"{code.group(1)}: " if code else "") + " ".join(reason.split(" (Status Code")[0].split())


def swap_text(swap: dict, runs: str | None, asked: str | None) -> str:
    """One swap's outcome: rejected, or the state it ended in and the version the flow runs."""

    result = swap.get("result") or {}

    if "error" in result:
        return f"rejected ({cli_reason(result)})"

    facts = swap.get("facts") or {}
    state = " ".join(dict.fromkeys(s for s in (facts.get("state"), facts.get("detailed_state")) if s))
    text = f"{state}, the flow runs {runs or 'a version this suite did not import'}"

    # Reported healthy on another version: the stale version.
    if runs != asked and facts.get("state") == "GOOD_HEALTH":
        text += " (not the version asked for)"

    return text


def verdict(record: dict) -> str:
    if not record.get("live"):
        return "dry run"

    n = record["n"]
    counted = count_text((record.get("after") or [{}])[-1].get("total"), n)
    redeploy = record.get("redeploy") or {}

    # The batch was meant to leave: what counts is how much was still in
    # the flow when CDF answered, and that it then left at the flow's own
    # pace: a queue emptied by a delete drops in one step.
    if record.get("drains"):
        totals = queued_totals(redeploy.get("during"))
        counted = (f"{totals[-1]} of {n} still queued at the last reading before CDF answered" if totals
                   else "no reading while CDF worked")
        after = queued_totals(record.get("after"))

        if len(after) > 1:
            drop = max(a - b for a, b in zip(after, after[1:]))
            counted += f"; afterwards {after[0]} -> {after[-1]} queued, at most {drop} fewer from one reading to the next"

    # How long CDF took against the wait it was given is the point of a
    # STOP_AND_PROCESS_DATA trial.
    if (record.get("strategy") == "STOP_AND_PROCESS_DATA"
            and None not in (redeploy.get("started"), redeploy.get("finished"))):
        took = (redeploy["finished"] - redeploy["started"]) / 60
        counted += f"; the swap took {took:.1f} min (wait {record.get('wait_minutes') or STOP_WAIT_MINUTES})"

    if record.get("probes"):
        moved = record["probes"].values()
        restarted = [p["processor"] for p in moved if p["moved"] >= 1]
        quiet = [p["processor"] for p in moved if p["moved"] < 1]
        counted += f"; restarted: {', '.join(restarted) or 'none'}; not restarted: {', '.join(quiet) or 'none'}"

    for connection, counts in (record.get("tallies") or {}).items():
        counted += f"; {connection} {' -> '.join('?' if c is None else str(c) for c in counts)}"

    # The swap, then the retry: whether the retry got the flow onto the
    # fix, how long CDF took, and (for a batch that leaves) how much was
    # queued when the retry went out, so the drain shows against the end.
    if record.get("retry"):
        runs, fix = record.get("retry_runs") or {}, record.get("fix")
        swaps = [f"swap ({fix}, {record.get('strategy')}): {swap_text(redeploy['first'], runs.get('first'), fix)}"]
        retry = redeploy.get("retry")

        if not retry:
            swaps.append("no retry sent")
            return "; ".join(swaps + [counted])

        how = record["retry"] + (f", wait {record.get('wait_minutes') or STOP_WAIT_MINUTES} min"
                                 if record["retry"] == "STOP_AND_PROCESS_DATA" else "")
        text = f"retry ({how}): {swap_text(retry, runs.get('retry'), fix)}"

        if None not in (retry.get("started"), retry.get("finished")):
            text += f", took {(retry['finished'] - retry['started']) / 60:.1f} min"

        totals = queued_totals(retry.get("during"))

        if record.get("drains") and totals:
            text += f"; {totals[0]} of {n} queued at the first reading after it went out"

        return "; ".join(swaps + [text, counted])

    # Each swap in turn, since the second's version is the question.
    if record.get("then_waits"):
        runs = record.get("then_runs") or {}
        swaps = [f"{which} swap ({asked}): {swap_text(redeploy[which], runs.get(which), asked)}"
                 for which, asked in (("first", record.get("fix")), ("second", record.get("then")),
                                      ("resend", record.get("then")))
                 if redeploy.get(which)]

        return "; ".join(swaps + [counted])

    if record.get("then"):
        counted += f"; the flow runs {record.get('runs') or 'a version this suite did not import'}"
        # One swap the API turned away leaves the other's outcome to say
        # what happened, which "the flow runs" does.
        rejected = [f"the {which} swap was rejected: {cli_reason(redeploy[which]['result'])}"
                    for which in ("first", "second")
                    if "error" in ((redeploy.get(which) or {}).get("result") or {})]

        if rejected:
            return "; ".join(rejected + [counted])

    if record.get("scale_down"):
        down = record["scale_down"]
        counted += f"; back at {NODES} node: {count_text((down.get('after') or [{}])[-1].get('total'), n)}"

    if not record.get("applied"):
        facts = redeploy.get("facts") or {}
        result = redeploy.get("result") or {}
        why = cli_reason(result) if "error" in result else \
            f"{facts.get('state')} {facts.get('detailed_state') or ''}".strip()

        return f"change not applied ({why}); {counted}"

    return counted
