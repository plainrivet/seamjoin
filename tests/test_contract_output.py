"""A failing live contract test prints no live value and no token in its failure report: six kinds
of failure, run with --tb=long -l -vv -rA. No network to HubSpot: a probe next to a copy of tests/contract/conftest.py loads the
contract module, fakes or breaks its requests, and its whole output is searched for marks. The
marks come from the environment, not the probe's source: pytest prints a failing test's source."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

CONTRACT = Path(__file__).parent / "contract"
MARKS = {"MARK_ID": "mark-value-id", "MARK_EMAIL": "mark-value-email", "MARK_TOKEN": "mark-token"}

PROBE = f"""
import importlib.util
import os

spec = importlib.util.spec_from_file_location("live", {str(CONTRACT / "test_hubspot_live.py")!r})
live = importlib.util.module_from_spec(spec)
spec.loader.exec_module(live)
TOKEN = os.environ["MARK_TOKEN"]
ITEM = {{"id": os.environ["MARK_ID"], "properties": {{"email": os.environ["MARK_EMAIL"]}}}}
real_fetch = live.fetch


def fake(base, token, method, path, body=None, status=200):
    if base == live.LIVE_BASE:
        return status, {{"results": [ITEM]}}
    return 200, {{"results": [{{"id": "1", "properties": {{"email": "x", "extra": "y"}}}}]}}


def test_shapes_differ():
    live.fetch = fake
    got, emu = live.compare(TOKEN, "http://emulator", "GET", "/p")
    live.assert_same_shape(got, emu)


def test_status_differs():
    live.fetch = lambda *a, **k: fake(*a, status=401) if a[0] == live.LIVE_BASE else fake(*a)
    live.compare(TOKEN, "http://emulator", "GET", "/p")


def test_network_error_with_the_token_in_headers():
    live.fetch = real_fetch
    live.LIVE_BASE = "http://127.0.0.1:9"
    live.compare(TOKEN, "http://127.0.0.1:9", "GET", "/p")


def test_type_error_on_a_raw_answer():
    answer = ITEM
    answer["properties"]["email"] + 1


def test_printed_then_failed():
    print(ITEM)
    raise ValueError("boom")


def test_assert_on_a_raw_value_with_a_message():
    assert ITEM["id"] == "x", "id differs"


def test_assert_without_a_message():
    answer = ITEM
    assert answer == {{}}
"""

CASES = [
    ("test_shapes_differ", "AssertionError: $.results[0].properties: keys only in emulator"),
    ("test_status_differs", "AssertionError: status differs: live 401, emulator 200"),
    ("test_network_error_with_the_token_in_headers", "URLError"),
    ("test_type_error_on_a_raw_answer", "TypeError"),
    ("test_printed_then_failed", "ValueError"),
    ("test_assert_on_a_raw_value_with_a_message", "AssertionError: id differs"),
    ("test_assert_without_a_message", "AssertionError"),
]


@pytest.mark.parametrize(("test", "reason"), CASES)
def test_a_failure_prints_no_value_and_no_token(test: str, reason: str, tmp_path: Path) -> None:
    shutil.copy(CONTRACT / "conftest.py", tmp_path / "conftest.py")
    (tmp_path / "test_probe.py").write_text(PROBE)
    out = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "--tb=long", "-l", "-vv",
         "-rA", "test_probe.py", "-k", test],
        check=False, capture_output=True, text=True, cwd=tmp_path, timeout=60,
        env=os.environ | MARKS,
    )  # fmt: skip
    text = out.stdout + out.stderr
    assert "1 failed" in text, text[-300:]  # the probe did fail: there was a report to print
    assert reason in text  # what failed is still said
    assert [m for m in MARKS.values() if m in text] == []
