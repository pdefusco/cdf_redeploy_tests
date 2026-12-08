#!/usr/bin/env python3
"""
CDF redeploy tests: what a flow version change does to queued data.

    python run.py build     [--suite S]
    python run.py provision  --suite S [--live]
    python run.py run        --suite S --trial T1 [--trial T2 ...] [--live]
    python run.py run        --suite S --all [--live]
    python run.py report
    python run.py teardown   --suite S [--live]

Without --live nothing is written to the tenant: every write is printed
as the argv it would run. --live needs CDFX_DF_CLIENT=live,
CDFX_SERVICE_CRN and CDFX_ENVIRONMENT_CRN (see .env.example).

Raw records go to out/<suite>/records/ (never committed). `report`
copies them, scrubbed, to results/<CDFX_ENV_LABEL>/<suite>/ and writes
TESTS.md from everything under results/.
"""

import argparse
import glob
import importlib
import json
import os
import re
import sys
import time

from cdfx import config
from cdfx.lab import Lab, connections_of, cron_at, id_diff, log, run_trial, write_definition
from cdfx.scrub import write_scrubbed
from suites.planned import PLANNED

SUITES = ("redeploy_basic", "wait_timeout", "edge")

# Minutes from building a load version to its batch: time to import it,
# swap to it and see the queues empty. Too short, and the swap finishes
# after the cron minute, which then comes round only next year (the
# trial says so and stops).
DEFAULT_LEAD_MINUTES = 12

# How long the KPIs get to settle after a redeploy.
DEFAULT_SETTLE_MINUTES = 12

TESTS_FILE = os.path.join(config.REPO_ROOT, "TESTS.md")

# Results from before this repo, kept for comparison (results/pdf110526/).
ROUND_LABELS = {"pdf110526": "round 1, pdf110526"}


def load_suite(name: str):
    if name not in SUITES:
        raise SystemExit(f"unknown suite {name!r}; known: {', '.join(SUITES)}")

    return importlib.import_module(f"suites.{name}")


def records_dir(suite) -> str:
    return os.path.join(config.OUT_DIR, suite.SUITE, "records")


# ---------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------


def command_build(args) -> int:
    """Build every variant once and show which identifiers each fix keeps."""

    for name in ([args.suite] if args.suite else SUITES):
        suite = load_suite(name)
        flows = os.path.join(config.OUT_DIR, suite.SUITE, "flows")
        n = args.n or suite.DEFAULT_N
        fire = time.time() + args.lead * 60
        base = suite.build("load", fire, n)
        write_definition(os.path.join(flows, "preview-load.json"), base)
        log(f"[{suite.SUITE}] load: {', '.join(connections_of(base))}  (batch of {n} at {cron_at(fire)} UTC)")

        # Other variants a trial can load its batch into, against "load".
        for other in getattr(suite, "LOADS", ("load",))[1:]:
            definition = suite.build(other, fire, n)
            write_definition(os.path.join(flows, f"preview-{other}.json"), definition)
            diff = id_diff(base, definition)
            log(f"\n{other}: {', '.join(connections_of(definition))}  "
                f"(identifiers: {len(diff['kept'])} kept, {len(diff['removed'])} removed, {len(diff['added'])} added)")

        # Each fix against the load its trials put the batch in.
        against = {}

        for spec in suite.TRIALS.values():
            for fix in (spec.fix, spec.then):
                if fix:
                    against.setdefault(fix, spec.load)

        for fix in suite.FIXES:
            definition = suite.build(fix, fire, n)
            write_definition(os.path.join(flows, f"preview-{fix}.json"), definition)
            load = against.get(fix, "load")
            diff = id_diff(suite.build(load, fire, n), definition)
            log(f"\n{fix} (against {load}): {', '.join(connections_of(definition))}")

            for key in ("kept", "removed", "added"):
                for line in diff[key]:
                    log(f"  {key:8} {line}")

        log(f"\nwritten to {os.path.relpath(flows, config.REPO_ROOT)}/preview-*.json\n")

    return 0


def command_provision(args) -> int:
    suite = load_suite(args.suite)
    lab = Lab(suite, args.live)
    log(f"provision {lab.name} (NiFi {config.NIFI_VERSION})")

    # A batch time already past: the first deployment holds no data
    # until a trial loads it.
    definition = suite.build("load", time.time() - 120, args.n or suite.DEFAULT_N)
    path = write_definition(os.path.join(lab.flows_dir, "provision-load.json"), definition)
    version = lab.import_version(path, "load", connections_of(definition), "baseline: no batch scheduled")
    lab.create_deployment(version)
    lab.ensure_kpis(connections_of(definition))

    if args.live:
        log(f"  [deploy] {lab.deployment}\n           deployed flow {lab.deployed_flow}")

    return 0


def command_run(args) -> int:
    suite = load_suite(args.suite)
    trials = list(suite.TRIALS) if args.all else (args.trial or [])

    if not trials:
        raise SystemExit("name a trial (--trial T1, repeatable) or pass --all.")

    unknown = [t for t in trials if t not in suite.TRIALS]

    if unknown:
        raise SystemExit(f"{suite.SUITE} has no trial {', '.join(unknown)}; it has {', '.join(suite.TRIALS)}.")

    for trial in trials[:-1]:
        if suite.TRIALS[trial].last:
            raise SystemExit(f"{trial} destroys the deployment; run it last.")

    n = args.n or suite.DEFAULT_N

    if n > suite.MAX_N:
        raise SystemExit(f"--n must stay at or below {suite.MAX_N} for {suite.SUITE}.")

    lab = Lab(suite, args.live)

    for trial in trials:
        record = run_trial(lab, trial, n, args.lead, args.settle)

        if args.live:
            os.makedirs(records_dir(suite), exist_ok=True)

            with open(os.path.join(records_dir(suite), f"{trial}-{record['started']}.json"), "w") as handle:
                json.dump(record, handle, indent=2, sort_keys=True, default=str)

        if record["verdict"].startswith("aborted"):
            log(f"  [stop] {record['verdict']}")

            if args.live:
                command_report(args)

            return 1

    if args.live:
        command_report(args)

    return 0


def command_teardown(args) -> int:
    suite = load_suite(args.suite)
    lab = Lab(suite, args.live)
    log(f"teardown {lab.name}")

    if not lab.terminate():
        log("  the deployment is not gone; not deleting the flow")
        return 1

    flow = lab.state.get("flow_crn") or ("" if args.live else "<flow-crn>")

    if not flow:
        log("  [teardown] no flow recorded")
        return 0

    if args.live:
        match = next((f for f in lab.client.list_flow_definitions(lab.name) if f.get("crn") == flow), None)

        if match and match.get("name") != lab.name:
            raise SystemExit(f"{flow} is named {match.get('name')!r}, not {lab.name!r}; refusing to delete it.")

        if not match:
            log(f"  [teardown] {flow} is not in the catalog")
            return 0

    result = lab.write("df", ["delete-flow", "--flow-crn", flow], "delete the flow")

    if args.live and "error" not in result:
        lab.state = {"versions": {}}
        lab.write_state()

    return 0


# ---------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------


def export_records() -> list:
    """Copy every raw record under out/, scrubbed, to results/; the paths written."""

    written = []

    for path in sorted(glob.glob(os.path.join(config.OUT_DIR, "*", "records", "*.json"))):
        suite = path.split(os.sep)[-3]

        with open(path) as handle:
            record = json.load(handle)

        target = os.path.join(config.RESULTS_DIR, record.get("environment") or config.ENV_LABEL, suite,
                              os.path.basename(path))
        written.append(write_scrubbed(target, record))

        # The flow definitions the trial imported, for anyone re-running it.
        for flow in glob.glob(os.path.join(config.OUT_DIR, suite, "flows",
                                           f"{record['trial']}-{record['started']}-*.json")):
            with open(flow) as handle:
                write_scrubbed(os.path.join(os.path.dirname(target), "flows", os.path.basename(flow)),
                               json.load(handle))

    return written


def results() -> dict:
    """{suite: {trial: [(environment, record), ...] oldest first}} from results/."""

    found = {}

    for path in sorted(glob.glob(os.path.join(config.RESULTS_DIR, "*", "*", "*.json"))):
        environment, suite = path.split(os.sep)[-3:-1]

        with open(path) as handle:
            record = json.load(handle)

        found.setdefault(suite, {}).setdefault(record["trial"], []).append((environment, record))

    for trials in found.values():
        for runs in trials.values():
            runs.sort(key=lambda run: run[1].get("started") or "")

    return found


def total(readings) -> object:
    return (readings or [{}])[-1].get("total")


def outcome(environment: str, record: dict) -> str:
    facts = (record.get("redeploy") or {}).get("facts") or {}
    end = " ".join(dict.fromkeys(s for s in (facts.get("state"), facts.get("detailed_state")) if s))
    started = record.get("started") or ""
    # A flow version CRN reads as its version number.
    verdict = re.sub(r"crn:cdp:df:[^:]+:[^:]+:flow:[^/\s]+/(v\.\d+)", r"\1", str(record.get("verdict")))
    parts = [f"**{verdict}**", f"before {total(record.get('before'))}, after {total(record.get('after'))}"]

    if end:
        parts.append(f"CDF: {end}")

    # The swap that loads the batch, right after a refused one, applied an
    # earlier version than it asked for (round 1's stale-version bug).
    stale = ((record.get("stale_load_swap") or {}).get("facts") or {}).get("flow_version")
    asked = ((record.get("load_swap") or {}).get("facts") or {}).get("flow_version")

    if stale is not None:
        parts.append(f"stale version: the load swap asked for v.{asked} and CDF applied v.{stale}; sent again")

    return f"{'; '.join(parts)} ({ROUND_LABELS.get(environment, environment)}, " \
           f"{started[:4]}-{started[4:6]}-{started[6:8]})"


def command_report(args) -> int:
    written = export_records()
    found = results()
    lines = [
        "# Test catalogue",
        "",
        "Generated by `python run.py report` from results/. Do not edit by hand; the questions live in",
        "suites/*.py and suites/planned.py.",
        "",
        "Status: **not run**, **ran** (latest outcome shown, every run under results/), **planned** (no suite yet).",
        "",
    ]

    for name in SUITES:
        suite = load_suite(name)
        lines += [f"## {suite.SUITE}", "", (suite.__doc__ or "").strip().split("\n\n")[0].split(": ", 1)[-1], "",
                  "| Id | Question | Redeploy | Fix | Status | Latest outcome | Runs |",
                  "|---|---|---|---|---|---|---|"]

        for trial, spec in suite.TRIALS.items():
            runs = found.get(suite.SUITE, {}).get(trial, [])
            how = spec.mechanism + (f" {spec.strategy}" if spec.strategy else "")

            if spec.wait_minutes and not spec.retry:
                how += f" (wait {spec.wait_minutes} min)"

            if spec.retry:
                how += f", retried with {spec.retry}" + (f" (wait {spec.wait_minutes} min)" if spec.wait_minutes else "") \
                       + f" {spec.gap_seconds} s after it fails"

            if spec.then and spec.then_waits:
                how += f", then {spec.then} {spec.gap_seconds} s after the first's outcome"

            elif spec.then:
                how += f", then {spec.then} {spec.gap_seconds} s later"

            if spec.race_seconds is not None:
                how += f", sent {spec.race_seconds} s before the batch"

            if spec.parameters:
                how += ": " + ", ".join(f"{k} in {group}" for group, values in spec.parameters.items()
                                        for k in values)

            if spec.scale_to:
                how += f", scaled to {spec.scale_to} nodes {spec.gap_seconds} s before"

            if spec.load != "load":
                how += f", batch in {spec.load}"

            latest = outcome(*runs[-1]) if runs else ""
            lines.append(f"| {trial} | {spec.question} | {how} | {spec.fix or '-'} | "
                         f"{'ran' if runs else 'not run'} | {latest} | {len(runs)} |")

        lines.append("")

    for name, tests in PLANNED.items():
        lines += [f"## {name} (planned)", "", "| Id | Question | Setup | Status |", "|---|---|---|---|"]
        lines += [f"| {test} | {question} | {setup} | planned |" for test, (question, setup) in tests.items()]
        lines.append("")

    with open(TESTS_FILE, "w") as handle:
        handle.write("\n".join(lines))

    for path in written:
        log(f"  [report] {os.path.relpath(path, config.REPO_ROOT)}")

    log(f"  [report] {os.path.relpath(TESTS_FILE, config.REPO_ROOT)}")

    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    def add(name, function, help_text, suite_required=True):
        command = sub.add_parser(name, help=help_text)
        command.set_defaults(function=function)
        command.add_argument("--suite", choices=SUITES, required=suite_required, help="the test suite")
        command.add_argument("--live", action="store_true", help="write to the tenant (default: dry run)")
        command.add_argument("--n", type=int, help="FlowFiles per batch (default: the suite's)")
        command.add_argument("--lead", type=float, default=DEFAULT_LEAD_MINUTES,
                             help=f"minutes from building a load version to its batch (default {DEFAULT_LEAD_MINUTES})")
        command.add_argument("--settle", type=float, default=DEFAULT_SETTLE_MINUTES,
                             help=f"minutes the KPIs get to settle (default {DEFAULT_SETTLE_MINUTES})")

        return command

    add("build", command_build, "build the flows and show the identifier changes per fix", suite_required=False)
    add("provision", command_provision, "import the suite's flow and create its deployment")
    run = add("run", command_run, "run trials")
    run.add_argument("--trial", action="append", help="this trial (repeatable)")
    run.add_argument("--all", action="store_true", help="every trial of the suite, in order")
    add("report", command_report, "scrub records into results/ and write TESTS.md", suite_required=False)
    add("teardown", command_teardown, "terminate the suite's deployment and delete its flow")

    args = parser.parse_args()

    return args.function(args)


if __name__ == "__main__":
    sys.exit(main())
