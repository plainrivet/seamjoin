"""Configuration. `load` takes the environment as an argument; it does not read os.environ."""

from collections.abc import Mapping
from dataclasses import dataclass

REQUIRED = ("SEAMJOIN_DB_URL",)


class ConfigError(Exception):
    """A required setting is missing or empty; the message names it."""


@dataclass(frozen=True)
class Config:
    db_url: str


def load(env: Mapping[str, str]) -> Config:
    missing = [name for name in REQUIRED if not env.get(name, "").strip()]
    if missing:
        raise ConfigError(f"missing setting: {', '.join(missing)}")
    return Config(db_url=env["SEAMJOIN_DB_URL"].strip())
