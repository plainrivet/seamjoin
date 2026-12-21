"""The [postgres] section of seamjoin.toml: where the client's database is and which tables to read.

    [postgres]
    url_env = "NAME_OF_THE_VARIABLE_HOLDING_THE_URL"

    [postgres.visits]            # a table in the source's search path
    key = "id"                   # its primary key: one column
    changed = "changed_at"       # when a row last changed: timestamptz, not null
    columns = ["client_name"]    # read into raw besides the two above

Names are lowercase letters and digits joined by single underscores, starting with a letter: dlt
rewrites others in `raw` (a trailing or doubled underscore, anything else outside the pattern), and
reconciliation would look for a table that is not there. tests/test_postgres_connector.py runs
dlt's own normaliser over every name of up to six characters of `a`, `b`, `1` and `_` that the
pattern accepts, and over names of the longest length. A table may not be called `sync`: meta
uses that object for a refused sync.

Choose a key that is not personal data (a number or a uuid, not an email): `meta.sync_runs` keeps
the first 20 keys of rows a sync found lost, also after the row is deleted.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from seamjoin.config import Config, ConfigError

NAME = "postgres"
TABLE_KEYS = {"key", "changed", "columns"}
IDENTIFIER = re.compile(
    r"(?=.{1,54}$)[a-z][0-9a-z]*(?:_[0-9a-z]+)*", re.ASCII
)  # with `postgres_`: <= 63
REFUSED_TABLE = "sync"


@dataclass(frozen=True)
class Table:
    name: str
    key: str
    changed: str
    read: tuple[str, ...]  # key, changed, then the configured columns, each once

    @property
    def raw(self) -> str:
        return f"{NAME}_{self.name}"  # the prefix keeps a client's `deals` apart from HubSpot's


def _name(value: Any, where: str) -> str:
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ConfigError(
            f"seamjoin.toml: {where} must be lowercase letters and digits, joined by single"
            " underscores (up to 54 characters, starting with a letter)"
        )
    return value


def objects(settings: Mapping[str, Any]) -> tuple[str, ...]:
    """The tables of seamjoin.toml, by name; `settings` below checks them."""
    section = settings[NAME]
    return tuple(n for n in section if n != "url_env") if isinstance(section, dict) else ()


def settings(config: Config) -> tuple[str, tuple[Table, ...]]:
    """The source's URL (from the variable the file names) and its tables; ConfigError names
    what is wrong, and never shows the URL."""
    section = config.settings[NAME]
    if not isinstance(section, dict):
        raise ConfigError("seamjoin.toml: [postgres] must be a table")
    variable = section.get("url_env")
    if not isinstance(variable, str) or not variable.strip():
        raise ConfigError("seamjoin.toml: [postgres] needs url_env, the name of a variable")
    url = config.env.get(variable.strip(), "").strip()
    if not url:
        raise ConfigError(f"missing setting: {variable.strip()}")
    tables = []
    for name in objects(config.settings):
        got = section[name]
        _name(name, f"the table name [postgres.{name}]")
        if name == REFUSED_TABLE:
            raise ConfigError(
                "seamjoin.toml: [postgres.sync]: `sync` is meta's name for a refused sync"
            )
        if not isinstance(got, dict):
            raise ConfigError(f"seamjoin.toml: [postgres.{name}] must be a table")
        unknown = sorted(set(got) - TABLE_KEYS)
        if unknown or not TABLE_KEYS <= set(got):
            raise ConfigError(
                f"seamjoin.toml: [postgres.{name}] takes key, changed and columns"
                + (f"; unknown: {', '.join(unknown)}" if unknown else "")
            )
        columns = got["columns"]
        if not isinstance(columns, list):
            raise ConfigError(f"seamjoin.toml: [postgres.{name}] columns must be a list")
        key = _name(got["key"], f"[postgres.{name}] key")
        changed = _name(got["changed"], f"[postgres.{name}] changed")
        extra = [_name(c, f"[postgres.{name}] column {c!r}") for c in columns]
        read = tuple(dict.fromkeys([key, changed, *extra]))
        tables.append(Table(name, key, changed, read))
    if not tables:
        raise ConfigError("seamjoin.toml: [postgres] lists no table")
    return url, tuple(tables)
