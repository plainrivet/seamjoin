"""Failure reports of the tests marked `live` or `eval` carry no live value, no token and no key.

pytest prints the arguments of every frame in a failing stack, library frames included (the
request headers with the token or the API key), and locals with -l. tests/conftest.py imports the
hook below: a report of such a test keeps only the exception type
and the first line of its message (the tests write those messages: key paths and type names), and
drops captured output. Measured by tests/test_contract_output.py with --tb=long -l -vv -rA.

Not covered (outside the failure report): the warnings summary, --full-trace on Ctrl-C, --pdb,
-s (output is not captured), --junitxml, and --noconftest. Run these tests without them (the eval
run prints its table only, so -s is fine there).
"""

from collections.abc import Generator
from typing import Any

import pytest


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(
    item: pytest.Item, call: pytest.CallInfo[None]
) -> Generator[None, Any, Any]:
    report = yield
    if not (item.get_closest_marker("live") or item.get_closest_marker("eval")):
        return report
    if report.failed and call.excinfo is not None:
        exc = call.excinfo.value
        first = (str(exc).splitlines() or [""])[0] if isinstance(exc, AssertionError) else ""
        first = "" if first.startswith("assert ") else first  # no message: pytest's own repr
        report.longrepr = f"{type(exc).__name__}: {first}".rstrip(": ")
    report.sections = []
    return report
