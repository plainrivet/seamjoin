"""Configuration shared by every source. `load` takes the environment as an argument; it does
not read os.environ.

A deployment is the client's own folder: `seamjoin.toml` (which sources, their fields; secrets
only as the names of environment variables), `translate/*.sql`, and a `.env` that its
`.gitignore` excludes. The core is the same for every client and reads the folder it is given.
"""

import hashlib
import re
import tomllib
import zoneinfo
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg2  # type: ignore[import-untyped]
from psycopg2.extensions import parse_dsn  # type: ignore[import-untyped]

FOLDER = "SEAMJOIN_DEPLOYMENT"
NO_FOLDER = f"no deployment folder: pass --deployment <folder> or set {FOLDER}"


class ConfigError(Exception):
    """A setting is missing or wrong; the message names it."""


class SyncError(Exception):
    """The sync cannot go on, or cannot trust what a source answered. The message says what and
    where and never quotes a row; the command prints it as one line."""


def read_text(path: Path) -> str:
    """A file of the deployment folder."""
    try:
        return path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        raise ConfigError(f"{path} is not UTF-8 text: save it as UTF-8") from None
    except OSError:
        raise ConfigError(f"cannot read {path}") from None


@dataclass(frozen=True)
class Config:
    # The database URL carries its password and env the sources' secrets: left out of repr, so
    # printing or logging a Config does not show them.
    db_url: str = field(repr=False)
    deployment: Path
    settings: dict[str, Any]  # seamjoin.toml as read
    # SEAMJOIN_* and the variables seamjoin.toml names (a source's secret, by `*_env` keys)
    env: Mapping[str, str] = field(repr=False)
    # Where dlt keeps its working files; None means dlt's default (~/.dlt/pipelines).
    pipelines_dir: str | None = None


def folder(env: Mapping[str, str]) -> Path:
    name = env.get(FOLDER, "").strip()
    if not name:
        raise ConfigError(NO_FOLDER)
    return Path(name)


ENV_LINE = re.compile(r"(?:export\s+)?([A-Za-z_]\w*)\s*=\s*(.*)", re.ASCII)


def add_env_file(env: MutableMapping[str, str]) -> None:
    """Sets the variables of `<folder>/.env` that `env` lacks or has empty: a variable set in the
    environment wins. Lines: NAME=value or export NAME=value; a quoted value is taken up to its
    closing quote, an unquoted one ends before ` #`; blank lines and lines starting with # are skipped.
    Any other line is an error naming its number (not its text: it may hold a secret)."""
    path = folder(env) / ".env"
    if not path.is_file():
        return
    for number, line in enumerate(read_text(path).splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = ENV_LINE.fullmatch(line)
        if not match:
            raise ConfigError(f"{path} line {number}: not NAME=value")
        name, value = match.groups()
        end = value.find(value[0], 1) if value[:1] in ("'", '"') else -1
        if end > 0:  # quoted: up to the closing quote, a comment after it ignored
            value = value[1:end]
        else:
            value = re.sub(r"\s+#.*", "", value).strip()
        if not env.get(name, "").strip():
            env[name] = value


def named(settings: Any) -> set[str]:
    """Names of variables the settings point to: every string value of a key ending in `_env`."""
    if isinstance(settings, dict):
        found = {v for k, v in settings.items() if k.endswith("_env") and isinstance(v, str)}
        return found.union(*(named(v) for v in settings.values()))
    return set()


def place(url: str) -> str:
    """Which database a Postgres URL means, as a short mark that shows none of its parts."""
    db = parse_dsn(url)
    text = f"{db.get('host')}:{db.get('port')}/{db.get('dbname')}"
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def variable(section: Mapping[str, Any], key: str, where: str) -> str:
    """The variable's name under `key` of a section of seamjoin.toml. Anything else is not shown:
    it may be the key or the URL itself, written there by mistake."""
    name = section.get(key)
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_]\w*", name.strip(), re.ASCII):
        raise ConfigError(
            f"seamjoin.toml: {where} needs {key}, the name of a variable (the value itself goes"
            " into .env, not here)"
        )
    return name.strip()


def timezone(settings: dict[str, Any]) -> str:
    """The business time zone: the top-level `timezone` of seamjoin.toml, an IANA name such as
    Europe/Kyiv, required (no default: UTC is a choice for the deployment to make). The MCP
    server counts days in it. Checked here against this machine's zone database only; the sync
    checks it against Postgres's (seamjoin.layers.check_questions), and a name only the server
    knows fails there. A key written after a [table] header belongs to that table, so a missing
    top-level key says where it goes."""
    name = settings.get("timezone")
    if name is None:
        raise ConfigError(
            "seamjoin.toml: timezone is missing: write it as a line before the first [table], "
            'such as timezone = "Europe/Kyiv" (after a [table] header it belongs to that table)'
        )
    try:
        if not isinstance(name, str):
            raise TypeError
        zoneinfo.ZoneInfo(name)  # refuses anything but a zone file's name: no space, no option
    except (TypeError, LookupError, ValueError, OSError):  # not found, malformed, a directory
        raise ConfigError(f"seamjoin.toml: timezone {name!r} is not a known zone name") from None
    return name


STALE_AFTER = "stale_after_hours"


def stale_after(settings: dict[str, Any]) -> timedelta | None:
    """The top-level `stale_after_hours` of seamjoin.toml: how old the data may be before every
    answer and `status` say so. Optional; without it nothing tells that syncs stopped running."""
    if any(isinstance(v, dict) and STALE_AFTER in v for v in settings.values()):
        raise ConfigError(f"seamjoin.toml: write {STALE_AFTER} before the first [table]")
    hours = settings.get(STALE_AFTER)
    if hours is None:
        return None
    if type(hours) is not int or not 1 <= hours <= 8760:
        raise ConfigError(
            f"seamjoin.toml: {STALE_AFTER} {hours!r} must be a whole number of hours, 1 to 8760"
        )
    return timedelta(hours=hours)


@dataclass(frozen=True)
class Phones:
    """How the deployment's people write phone numbers without `+`; the rules that use it are at
    the top of layers/match.sql."""

    country_code: str
    trunk_prefix: str
    national_digits: tuple[int, ...]


PHONES = (
    '[phones] with country_code = "380", trunk_prefix = "0" and national_digits = [9]'
    " (these are Ukraine's: write your country's)"
)


def phones(settings: dict[str, Any]) -> Phones | None:
    """The [phones] section of seamjoin.toml, required (no default: a wrong country matches nobody
    and warns of nothing) when both sources are configured; None otherwise, as only the matching
    of people reads it. The two texts are put into the SQL of a view: ASCII digits only."""
    if not {"hubspot", "postgres"} <= settings.keys():
        return None
    got = settings.get("phones")
    if not isinstance(got, dict) or got.keys() != Phones.__dataclass_fields__.keys():
        raise ConfigError(f"seamjoin.toml: matching people by phone needs a section {PHONES}")
    code, trunk, lengths = got["country_code"], got["trunk_prefix"], got["national_digits"]
    if not isinstance(code, str) or not re.fullmatch(r"[1-9][0-9]{0,2}", code):
        raise ConfigError(
            f"seamjoin.toml: [phones] country_code {code!r} must be one to three digits in quotes,"
            ' without + or 0 in front, such as "380"'
        )
    if not isinstance(trunk, str) or not re.fullmatch(r"[0-9]{0,3}", trunk) or trunk == code:
        raise ConfigError(
            f"seamjoin.toml: [phones] trunk_prefix {trunk!r} must be up to three digits in quotes,"
            ' such as "0", and not the country code: "" where numbers have none (the United States)'
        )
    if (
        not isinstance(lengths, list)
        or not lengths
        or not all(type(n) is int and 8 <= len(code) + n <= 15 for n in lengths)
    ):
        raise ConfigError(
            f"seamjoin.toml: [phones] national_digits {lengths!r} must list how many digits follow"
            " the country code, such as [9] or [9, 10]: 8 to 15 together with it"
        )
    return Phones(code, trunk, tuple(sorted(set(lengths))))


def read_settings(deployment: Path) -> dict[str, Any]:
    """The folder's seamjoin.toml as read. The MCP server reads it too, and has no SEAMJOIN_DB_URL."""
    toml = deployment / "seamjoin.toml"
    try:
        settings = tomllib.loads(read_text(toml))
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(f"{toml}: {e}") from None
    timezone(settings)
    phones(settings)
    stale_after(settings)
    return settings


def load(env: Mapping[str, str]) -> Config:
    deployment = folder(env)
    if not env.get("SEAMJOIN_DB_URL", "").strip():
        raise ConfigError("missing setting: SEAMJOIN_DB_URL")
    try:
        parse_dsn(env["SEAMJOIN_DB_URL"].strip())
    except psycopg2.Error:  # its text may quote a piece of the password
        raise ConfigError(
            "SEAMJOIN_DB_URL is not a valid Postgres URL (in a password, write % as %25, / as %2F, @ as %40)"
        ) from None
    settings = read_settings(deployment)
    names = named(settings)
    return Config(
        db_url=env["SEAMJOIN_DB_URL"].strip(),
        deployment=deployment,
        settings=settings,
        # only what the deployment names and seamjoin's own variables, not the whole environment
        env={k: v for k, v in env.items() if k.startswith("SEAMJOIN_") or k in names},
        pipelines_dir=env.get("SEAMJOIN_PIPELINES_DIR", "").strip() or None,
    )
