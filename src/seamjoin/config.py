"""Configuration. `load` takes the environment as an argument; it does not read os.environ."""

from collections.abc import Mapping
from dataclasses import dataclass, field

REQUIRED = ("SEAMJOIN_DB_URL", "SEAMJOIN_HUBSPOT_TOKEN")
HUBSPOT_API = "https://api.hubapi.com"


class ConfigError(Exception):
    """A required setting is missing or empty; the message names it."""


@dataclass(frozen=True)
class Config:
    # Both carry a secret (the database password, the token): left out of repr, so printing or
    # logging a Config does not show them.
    db_url: str = field(repr=False)
    hubspot_token: str = field(repr=False)
    hubspot_base_url: str = HUBSPOT_API
    # Where dlt keeps its working files; None means dlt's default (~/.dlt/pipelines).
    pipelines_dir: str | None = None


def load(env: Mapping[str, str]) -> Config:
    missing = [name for name in REQUIRED if not env.get(name, "").strip()]
    if missing:
        raise ConfigError(f"missing setting: {', '.join(missing)}")
    return Config(
        db_url=env["SEAMJOIN_DB_URL"].strip(),
        hubspot_token=env["SEAMJOIN_HUBSPOT_TOKEN"].strip(),
        hubspot_base_url=env.get("SEAMJOIN_HUBSPOT_BASE_URL", "").strip().rstrip("/")
        or HUBSPOT_API,
        pipelines_dir=env.get("SEAMJOIN_PIPELINES_DIR", "").strip() or None,
    )
