import importlib.util
from email.message import Message
from pathlib import Path

import pytest

SPEC = importlib.util.spec_from_file_location(
    "check_licenses", Path(__file__).parents[1] / "scripts" / "check_licenses.py"
)
assert SPEC and SPEC.loader
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

APACHE = "License :: OSI Approved :: Apache Software License"
GPL = "License :: OSI Approved :: GNU General Public License v3 (GPLv3)"


class Fake:
    def __init__(self, name: str, **fields: str | list[str]) -> None:
        self.metadata = Message()
        self.metadata["Name"] = name
        for key, value in fields.items():
            for item in value if isinstance(value, list) else [value]:
                self.metadata[key.replace("_", "-")] = item


PASS = [
    (Fake("a", License_Expression="MIT OR Apache-2.0"), {"MIT"}),
    (Fake("b", License_Expression="(GPL-3.0 OR MIT)"), {"MIT"}),
    (Fake("c", License_Expression="MIT AND BSD-3-Clause"), {"MIT", "BSD"}),
    (Fake("d", License=" mit "), {"MIT"}),
    (Fake("e", License="Apache   2.0"), {"Apache-2.0"}),
    (Fake("f", License="Apache v2", Classifier=[APACHE]), {"Apache-2.0"}),
    (Fake("g", Classifier=[APACHE]), {"Apache-2.0"}),
    (Fake("g2", Classifier=["Programming Language :: Python :: 3", APACHE]), {"Apache-2.0"}),
    (Fake("h", License="MPL 2.0"), {"MPL-2.0"}),
    (Fake("i", License="MIT " + "x" * 197), set()),  # 201 chars: licence text, no classifier
    (Fake("j", License="M" * 201, Classifier=[APACHE]), {"Apache-2.0"}),
]
STOP = [
    Fake("k", License_Expression="MIT AND GPL-3.0"),
    Fake("l", License_Expression="LGPL-3.0-only"),
    Fake("m", License="MITRE"),
    Fake("n", License="MIT/GPL"),
    Fake("o", License="MIT", Classifier=[APACHE, GPL]),
    Fake("p", License="GPL-3.0", Classifier=[APACHE]),
    Fake("q"),
]


@pytest.mark.parametrize(("dist", "expected"), PASS)
def test_resolves(dist: Fake, expected: set[str]) -> None:
    assert check.licences(dist) == expected


def test_name_length_boundary() -> None:
    assert check.licences(Fake("r", License="MIT" + " " * 197)) == {"MIT"}  # 200 chars: a name


@pytest.mark.parametrize("dist", STOP)
def test_stops(dist: Fake) -> None:
    assert check.licences(dist) == set()


def run(monkeypatch: pytest.MonkeyPatch, *dists: Fake) -> int:
    monkeypatch.setattr(check, "distributions", lambda: list(dists))
    return int(check.main())


def test_unknown_stops_and_is_named(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(monkeypatch, Fake("Zed", License="MIT"), Fake("bad", License="GPL-3.0")) == 1
    out, err = capsys.readouterr()
    assert out.splitlines()[:2] == [f"{'bad':40} UNKNOWN", f"{'Zed':40} MIT"]
    assert "not in the allowed list: bad" in err


def test_all_allowed(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    # five names: an unsorted set would print in this order by chance about once in 120 runs
    expr = "PSF-2.0 AND MIT AND ISC AND BSD-3-Clause AND Apache-2.0"
    assert run(monkeypatch, Fake("ok", License_Expression=expr)) == 0
    assert capsys.readouterr().out.splitlines()[0] == f"{'ok':40} Apache-2.0, BSD, ISC, MIT, PSF"


def test_lgpl_only_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    assert run(monkeypatch, Fake("psycopg2-binary", License="LGPL with exceptions")) == 0
    assert run(monkeypatch, Fake("psycopg", License_Expression="LGPL-3.0-only")) == 1


def test_lgpl_name_keeps_its_own_licence(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(monkeypatch, Fake("psycopg2-binary", License="MIT")) == 0
    assert capsys.readouterr().out.splitlines()[0].endswith(" MIT")
