"""Connectors and the MCP server do not import each other, and no connector imports another.

The server names no connector itself; seamjoin.questions, which it loads the question files with,
asks the registry which objects the configured ones have.

Every import is resolved to full module names: `from seamjoin import connectors` counts as
seamjoin.connectors, relative imports are resolved against the file's package. Imports by name at
run time (importlib, __import__) are refused outright in both packages: they would hide one.
"""

import ast
from pathlib import Path

SRC = Path(__file__).parent.parent / "src"
PKG = SRC / "seamjoin"


def imports(package: str) -> set[str]:
    found = set()
    for path in (PKG / package).rglob("*.py"):
        found |= file_imports(path)
    return found


def file_imports(path: Path) -> set[str]:
    found = set()
    parts = list(path.relative_to(SRC).with_suffix("").parts)
    here = parts[:-1]  # the package, for a module and for an __init__ alike
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ImportFrom):
            base = here[: len(here) - node.level + 1] if node.level else []
            mod = ".".join(base + ([node.module] if node.module else []))
            found.add(mod)
            found.update(f"{mod}.{a.name}" for a in node.names)
        elif isinstance(node, ast.Import):
            found.update(a.name for a in node.names)
        elif isinstance(node, ast.Name) and node.id == "__import__":
            found.add("__import__")
    return found


def test_connectors_do_not_import_the_server() -> None:
    got = imports("connectors")
    assert not {m for m in got if m.startswith("seamjoin.mcp")}
    assert not {m for m in got if m.startswith(("importlib", "__import__"))}


def test_the_server_does_not_import_connectors_or_sync() -> None:
    bad = ("seamjoin.connectors", "seamjoin.sync", "seamjoin.roles", "seamjoin.layers", "dlt")
    got = imports("mcp")
    assert not {m for m in got if m.startswith(bad)}
    assert not {m for m in got if m.startswith(("importlib", "__import__"))}


def test_no_connector_imports_another() -> None:
    connectors = [p.name for p in (PKG / "connectors").iterdir() if (p / "__init__.py").exists()]
    assert connectors  # the walk found the packages it checks
    for name in connectors:
        got = imports(f"connectors/{name}")
        assert not {
            m
            for m in got
            if m == "seamjoin.connectors"  # the package, then .other by attribute
            or (m.startswith("seamjoin.connectors.") and m.split(".")[2] != name)
        }, name


def test_the_core_imports_no_concrete_connector() -> None:
    # The core reaches connectors only through the registry, seamjoin.connectors: a new connector
    # changes the registry, not these files.
    connectors = {p.name for p in (PKG / "connectors").iterdir() if (p / "__init__.py").exists()}
    assert "hubspot" in connectors  # the walk found the packages it checks
    for name in ("sync.py", "config.py", "layers/__init__.py", "cli.py"):
        got = file_imports(PKG / name)
        assert not {
            m for m in got if m.startswith("seamjoin.connectors.") and m.split(".")[2] in connectors
        }, name
        # an import by name would hide one (importlib.resources reads files: allowed)
        assert not got & {"importlib", "importlib.import_module", "__import__"}, name
