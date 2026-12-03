"""Nothing under results/ may carry an account id, IP address, email or tenant hostname."""

import glob
import json
import os

import pytest

from cdfx import config
from cdfx.scrub import leaks, scrub, scrub_text

ACCOUNT = "0123abcd-4567-89ab-cdef-0123456789ab"


def test_the_account_id_goes_and_the_rest_of_the_crn_stays():
    crn = f"crn:cdp:df:us-west-1:{ACCOUNT}:flow:cdfx-redeploy_basic/v.3"

    assert scrub_text(crn) == "crn:cdp:df:us-west-1:<account>:flow:cdfx-redeploy_basic/v.3"


def test_a_users_crn_loses_the_account_and_the_user():
    # restart-deployment answers with the deployment's creatorCrn.
    crn = f"crn:altus:iam:us-west-1:{ACCOUNT}:user:11d25580-5c57-498d-0000-0123456789ab"

    assert scrub_text(crn) == "crn:altus:iam:us-west-1:<account>:user:<user>"
    assert leaks(crn) and not leaks(scrub_text(crn))


def test_this_clones_account_id_goes_wherever_it_appears(monkeypatch):
    monkeypatch.setenv("CDFX_ENVIRONMENT_CRN", f"crn:cdp:environments:us-west-1:{ACCOUNT}:environment:e")
    text = f"a shape no rule knows: account/{ACCOUNT}/x"

    assert leaks(text) == [ACCOUNT]
    assert scrub_text(text) == "a shape no rule knows: account/<account>/x"


def test_cdfs_username_fields_go():
    # update-deployment answers with lastUpdatedByUsername; the flow facts carry deployedByUsername.
    value = {"deploymentConfiguration": {"lastUpdatedByUsername": "someone", "name": "cdfx-edge"},
             "deployedByUsername": "someone", "stderr": '{"lastUpdatedByUsername": "someone"}'}
    scrubbed = scrub(value)

    assert scrubbed == {"deploymentConfiguration": {"lastUpdatedByUsername": "<user>", "name": "cdfx-edge"},
                        "deployedByUsername": "<user>", "stderr": '{"lastUpdatedByUsername": "<user>"}'}
    assert leaks(json.dumps(value)) and not leaks(json.dumps(scrubbed))


def test_ips_emails_and_hosts_go():
    text = "from 10.1.22.3 by someone@example.com at nifi-0.abc.dfx.cloudera.site"

    assert scrub_text(text) == "from <ip> by <email> at <host>"


def test_nifi_versions_stay():
    assert scrub_text("2.6.0.4.12.0.2-1 and 1.2.3.4-5") == "2.6.0.4.12.0.2-1 and 1.2.3.4-5"


def test_keys_and_nested_values_are_scrubbed():
    value = {f"crn:cdp:df:us-west-1:{ACCOUNT}:x": [{"ip": "192.168.0.1"}]}

    assert scrub(value) == {"crn:cdp:df:us-west-1:<account>:x": [{"ip": "<ip>"}]}


FILES = sorted(glob.glob(os.path.join(config.RESULTS_DIR, "**", "*.*"), recursive=True))


@pytest.mark.parametrize("path", FILES, ids=[os.path.relpath(p, config.RESULTS_DIR) for p in FILES])
def test_results_are_clean(path):
    with open(path) as handle:
        assert leaks(handle.read()) == []
