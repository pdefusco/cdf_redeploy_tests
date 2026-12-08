"""Every write the harness sends names an operation the installed CDP CLI has, under the plane it is sent to."""

import functools
import os
import re
import subprocess
import sys

import pytest

from cdfx import config, lab
from suites import redeploy_basic

CDP = os.path.join(os.path.dirname(sys.executable), "cdp")
WRITE = re.compile(r'self\.write\("(\w+)",\s*(?:\[\s*"([a-z-]+)"|self\.(_change_args))')


@functools.cache
def operations(plane):
    """The CLI's own list of `plane` operations, from the usage it prints for an unknown one (offline)."""

    usage = subprocess.run([CDP, plane, "no-such-operation"], capture_output=True, text=True).stderr

    return set(re.search(r"\{([a-z,-]+)\}", usage).group(1).split(","))


def writes():
    with open(lab.__file__) as handle:
        found = WRITE.findall(handle.read())

    return sorted({(plane, operation or "change-flow-version-in-deployment") for plane, operation, _ in found})


def test_the_harness_writes_were_found():
    assert ("df", "create-deployment") in writes() and ("dfworkload", "restart-deployment") in writes()
    assert ("df", "retry-change-flow-version-in-deployment") in writes()


@pytest.mark.skipif(not os.path.exists(CDP), reason="the CDP CLI is not installed next to this python")
@pytest.mark.parametrize("plane, operation", writes())
def test_the_cli_has_the_operation(plane, operation):
    assert operation in operations(plane)


def test_change_args_starts_with_the_operation_assumed_above(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "OUT_DIR", str(tmp_path))

    assert lab.Lab(redeploy_basic, live=False)._change_args("<v>", "<strategy>")[0] == \
        "change-flow-version-in-deployment"
