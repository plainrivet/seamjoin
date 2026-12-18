"""Licence gate for dependencies.

Judges the distributions installed in the current environment, so run it right after
`uv sync --locked` (the environment then equals uv.lock). A distribution passes when its licence
resolves to names in ALLOWED, or when it is listed in LGPL_BY_NAME. Anything else exits 1.

Run: uv sync --locked && uv run python scripts/check_licenses.py
"""

import re
import sys
from importlib.metadata import Distribution, distributions

# Canonical name -> spellings seen in License-Expression, License and classifiers (normalised).
ALLOWED = {
    "Apache-2.0": {
        "APACHE-2.0",
        "APACHE 2.0",
        "APACHE V2",
        "APACHE LICENSE 2.0",
        "APACHE SOFTWARE LICENSE",
    },
    "MIT": {"MIT", "MIT LICENSE", "MIT-0"},
    "BSD": {"BSD", "BSD LICENSE", "BSD-2-CLAUSE", "BSD-3-CLAUSE"},
    "ISC": {"ISC", "ISC LICENSE (ISCL)"},
    "PSF": {"PSF", "PSF-2.0", "PYTHON SOFTWARE FOUNDATION LICENSE"},
    "MPL-2.0": {"MPL-2.0", "MPL 2.0", "MOZILLA PUBLIC LICENSE 2.0 (MPL 2.0)"},
}

# LGPL only by name: psycopg2-binary is the driver
# dlt[postgres] requires.
LGPL_BY_NAME = ("psycopg2-binary",)

# A licence name or SPDX expression fits in one short line; a longer License field is the
# pasted licence text, which says nothing we can match, so classifiers decide.
MAX_NAME_LEN = 200


def canonical(term: str) -> str | None:
    norm = " ".join(term.strip().upper().split())
    return next((name for name, spellings in ALLOWED.items() if norm in spellings), None)


def expression_allows(expr: str) -> set[str] | None:
    """SPDX-like: OR picks any alternative, AND needs every term. None if no alternative passes."""
    for alternative in re.split(r"\s+OR\s+", expr.replace("(", " ").replace(")", " ")):
        names = [canonical(t) for t in re.split(r"\s+AND\s+", alternative.strip())]
        if names and all(names):
            return {n for n in names if n}
    return None


def licences(dist: Distribution) -> set[str]:
    meta = dist.metadata
    classifiers = [
        c.split("::")[-1] for c in meta.get_all("Classifier") or [] if c.startswith("License ::")
    ]
    if any(canonical(c) is None for c in classifiers):
        return set()  # one unknown licence classifier is enough to stop
    found = {name for c in classifiers if (name := canonical(c))}
    expr = meta.get("License-Expression") or meta.get("License") or ""
    if expr and len(expr) <= MAX_NAME_LEN:
        allowed = expression_allows(expr)
        if allowed is None:
            return set()
        found |= allowed
    return found


def main() -> int:
    bad = []
    for dist in sorted(distributions(), key=lambda d: d.metadata["Name"].lower()):
        names = licences(dist)
        if not names and dist.metadata["Name"] in LGPL_BY_NAME:
            names = {"LGPL (allowed by name)"}
        print(f"{dist.metadata['Name']:40} {', '.join(sorted(names)) or 'UNKNOWN'}")
        if not names:
            bad.append(dist.metadata["Name"])
    if bad:
        print(f"\nnot in the allowed list: {', '.join(bad)}", file=sys.stderr)
        return 1
    print("\nall licences allowed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
