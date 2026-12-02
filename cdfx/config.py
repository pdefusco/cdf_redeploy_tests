"""
Configuration for the redeploy tests.

Everything is read from the environment, after .env in the repo root
fills in what is not already set (see .env.example). Variables
are prefixed `CDFX_`. Without CDFX_DF_CLIENT=live the harness can only
dry-run: every write is printed as the argv it would run and nothing
reads the tenant.

Trimmed from config.py in cai_langgraph_nifi_self_healing_pipeline,
keeping only what the harness reads.
"""

import os
import sys


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))

    except ValueError:
        return default


def _list(name: str) -> tuple:
    return tuple(
        item.strip()
        for item in os.environ.get(name, "").split(",")
        if item.strip()
    )


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load_dotenv(path: str) -> None:
    """KEY=VALUE lines from `path` into the environment; what is already set wins."""

    try:
        with open(path) as handle:
            lines = handle.read().splitlines()

    except FileNotFoundError:
        return

    for line in lines:
        line = line.strip()

        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        os.environ.setdefault(key.removeprefix("export ").strip(), value.strip().strip("'\""))


# Pytest reads only the defaults, so a local .env cannot turn a test live.
if "pytest" not in sys.modules:
    _load_dotenv(os.path.join(REPO_ROOT, ".env"))

# Raw run output: CRNs, state, every flow definition imported. Never
# committed; `run.py report` writes scrubbed copies under results/.
OUT_DIR = os.path.join(REPO_ROOT, "out")
RESULTS_DIR = os.path.join(REPO_ROOT, "results")

DF_CLIENT = os.environ.get("CDFX_DF_CLIENT", "dry").strip().lower()
MOCK = DF_CLIENT != "live"

SERVICE_CRN = os.environ.get("CDFX_SERVICE_CRN", "")
ENVIRONMENT_CRN = os.environ.get("CDFX_ENVIRONMENT_CRN", "")

# Names the results folder: results/<ENV_LABEL>/<suite>/.
ENV_LABEL = os.environ.get("CDFX_ENV_LABEL", "pdf1130")

# Every deployment and catalog flow the harness creates starts with this.
PREFIX = os.environ.get("CDFX_PREFIX", "cdfx-")

# The NiFi runtime the deployments run, and the bundle version the flow
# builder writes into every processor.
NIFI_VERSION = os.environ.get("CDFX_NIFI_VERSION", "2.6.0.4.12.0.2-1")

# Deployments the harness must never touch, whatever its state says.
DENYLIST_DEPLOYMENT_CRNS = _list("CDFX_DENYLIST")

CDP_TIMEOUT_SECONDS = _int("CDFX_CDP_TIMEOUT", 120)

# Only for flow definitions over 64 KiB, which the public API cuts short;
# the harness's flows are far smaller.
CDP_CONSOLE_URL = os.environ.get(
    "CDFX_CDP_CONSOLE_URL", "https://console.us-west-1.cdp.cloudera.com"
).rstrip("/")

# Long-lived CLI processes for reads (cdp/worker.py). 0 runs every call
# in its own process.
CDP_WORKERS = max(0, _int("CDFX_CDP_WORKERS", 6))

METRICS_TIME_PERIOD = os.environ.get("CDFX_METRICS_TIME_PERIOD", "LAST_THIRTY_MINUTES")

# Corrections to the metric table (kpi/metrics.py), if a tenant names a
# metric differently. Absent by default.
METRIC_OVERRIDES_FILE = os.path.join(OUT_DIR, "metric_overrides.json")
