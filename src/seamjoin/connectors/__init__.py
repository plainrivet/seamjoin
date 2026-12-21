"""Connectors. Each is a package with NAME, `objects(settings)` (the names its meta rows and
a question's [[sources]] use),
`check` (its settings, before the sync writes anything), `sync` and a `core.sql`; none imports
another. A deployment uses those whose NAME is a section of its seamjoin.toml."""

from types import ModuleType
from typing import Any

from seamjoin.config import ConfigError
from seamjoin.connectors import hubspot, postgres

CONNECTORS: tuple[ModuleType, ...] = (hubspot, postgres)


def configured(settings: dict[str, Any]) -> list[ModuleType]:
    found = [c for c in CONNECTORS if c.NAME in settings]
    if not found:
        names = ", ".join(f"[{c.NAME}]" for c in CONNECTORS)
        raise ConfigError(f"seamjoin.toml configures no source: expected one of {names}")
    return found
