"""
Make a run record safe for a public repo.

Raw records (out/) carry the CDP account id inside every CRN, and the
deployment events and facts can carry hostnames, IP addresses and the
user's email. `scrub` replaces them; `leaks` finds any that are left,
and tests/test_scrub.py runs it over everything under results/.

    crn:cdp:df:us-west-1:<36-char account id>:...   -> crn:cdp:df:us-west-1:<account>:...
    crn:altus:iam:us-west-1:<account>:user:<id>      -> crn:altus:iam:us-west-1:<account>:user:<user>
    "deployedByUsername": "someone"                  -> "deployedByUsername": "<user>"
    10.1.2.3                                         -> <ip>
    someone@example.com                              -> <email>
    *.cloudera.site, *.amazonaws.com                 -> <host>

NiFi versions such as 2.6.0.4.12.0.2-1 have more than four parts and are
left alone. The account id in this clone's own CRNs (the environment and
.env) is replaced wherever it appears, whatever the CRN shape. Anything else to hide goes in CDFX_SCRUB_EXTRA (comma
separated), each replaced by <redacted>.
"""

import json
import os
import re

UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
# Any partition: CDF's own CRNs are crn:cdp:..., a user's (creatorCrn) crn:altus:iam:...
ACCOUNT = re.compile(rf"(crn:[a-z]+:[a-z0-9-]+:[a-z0-9-]*:)({UUID})")
USER = re.compile(rf"(crn:[a-z]+:iam:[a-z0-9-]*:[^:\s\"]+:user:){UUID}")
IP = re.compile(r"(?<![\w.])\d{1,3}(?:\.\d{1,3}){3}(?![\w.-])")
EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
# CDF's *Username fields (deployedByUsername, lastUpdatedByUsername), as
# a value under that key or as JSON inside a string (a CLI error's text).
USERNAME_KEY = re.compile(r"\w*user_?name", re.IGNORECASE)
USERNAME = re.compile(r'("\w*[Uu]ser_?[Nn]ame\\?"\s*:\s*\\?")(?!<user>)([^"\\]+)')
HOST = re.compile(r"\b[\w-]+(?:\.[\w-]+)*\.(?:cloudera\.site|amazonaws\.com|cloudera\.com\.internal)\b")


def _accounts() -> set:
    """The account ids in this clone's own CRNs. Pytest leaves .env out of the environment, so read it too."""

    text = " ".join(os.environ.get(name, "") for name in ("CDFX_SERVICE_CRN", "CDFX_ENVIRONMENT_CRN"))
    dotenv = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env")

    if os.path.exists(dotenv):
        with open(dotenv) as handle:
            text += handle.read()

    return {m.group(2) for m in ACCOUNT.finditer(text)}


def _extra() -> tuple:
    return tuple(item.strip() for item in os.environ.get("CDFX_SCRUB_EXTRA", "").split(",") if item.strip())


def scrub_text(text: str) -> str:
    text = USER.sub(r"\1<user>", text)
    text = USERNAME.sub(r"\1<user>", text)
    text = ACCOUNT.sub(r"\1<account>", text)

    for account in _accounts():
        text = text.replace(account, "<account>")

    text = EMAIL.sub("<email>", text)
    text = HOST.sub("<host>", text)
    text = IP.sub("<ip>", text)

    for item in _extra():
        text = text.replace(item, "<redacted>")

    return text


def scrub(value):
    """`value` (any JSON) with every string scrubbed, keys included."""

    if isinstance(value, dict):
        return {scrub_text(k): "<user>" if USERNAME_KEY.fullmatch(k) and isinstance(v, str) and v else scrub(v)
                for k, v in value.items()}

    if isinstance(value, list):
        return [scrub(v) for v in value]

    if isinstance(value, str):
        return scrub_text(value)

    return value


def leaks(text: str) -> list:
    """What in `text` scrub would still replace; [] when it is clean."""

    found = [m.group(0) for pattern in (ACCOUNT, USER, USERNAME, EMAIL, HOST, IP) for m in pattern.finditer(text)]

    return found + [item for item in _extra() + tuple(_accounts()) if item in text]


def write_scrubbed(path: str, value) -> str:
    os.makedirs(os.path.dirname(path), exist_ok=True)

    with open(path, "w") as handle:
        json.dump(scrub(value), handle, indent=2, sort_keys=True, default=str)
        handle.write("\n")

    return path
