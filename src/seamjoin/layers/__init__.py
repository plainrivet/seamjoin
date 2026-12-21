"""The `core` and `business` layers: views over `raw` and `meta`.

Built in this order: each configured connector's `core.sql`, then the deployment's
`translate/*.sql` by file name, then `match.sql` (which links people between the sources and
reads `core.people` and `core.visits`: it is built only for a deployment that configures both
HubSpot and Postgres, so a deployment with one source builds as before), then `business.sql`.
Translate files may create views in `core` only: any other relation they create is an error
naming it. The sync rebuilds the layers only
when any of that SQL changed (a new seamjoin version, an edited file in the deployment): the
hash of every name and text is kept in meta.layers. Views read `raw` live, so a sync that
changes no SQL needs no lock on them, and a reader that holds a transaction open does not stop
it. A rebuild drops and recreates the views in one transaction (a failed rebuild leaves the old
views) and waits for readers at most LOCK_TIMEOUT, then fails the sync with Postgres's lock
error. Not under that timeout: the change dlt makes to a `raw` table when a field is added to
seamjoin.toml (ALTER TABLE, during the load), which waits for readers as long as Postgres lets
it. Grants to the MCP role come from the default privileges set up in `seamjoin.roles`, so
recreated views keep them.
"""

import hashlib
from importlib.resources import files
from typing import Any

import psycopg2  # type: ignore[import-untyped]

from seamjoin.config import Config, ConfigError
from seamjoin.connectors import configured
from seamjoin.meta import ensure_schema

SCHEMAS = ("core", "business")
LOCK_TIMEOUT = "30s"  # an estimate: stale-deals reads take milliseconds


def sql_texts(config: Config) -> dict[str, str]:
    """Name to SQL, in build order."""
    texts = {c.NAME: files(c).joinpath("core.sql").read_text() for c in configured(config.settings)}
    for path in sorted((config.deployment / "translate").glob("*.sql")):
        texts[f"translate/{path.name}"] = path.read_text()
    if {"hubspot", "postgres"} <= {c.NAME for c in configured(config.settings)}:
        texts["match"] = files(__package__).joinpath("match.sql").read_text()
    texts["business"] = files(__package__).joinpath("business.sql").read_text()
    return texts


def build(conn: Any, texts: dict[str, str]) -> bool:
    """Rebuild when the SQL changed; True if it did."""
    digest = hashlib.sha256("\0".join(f"{n}\0{t}" for n, t in texts.items()).encode()).hexdigest()
    with conn.cursor() as cur:
        ensure_schema(cur, "meta")
        cur.execute("CREATE TABLE IF NOT EXISTS meta.layers (sql_sha256 text NOT NULL)")
        cur.execute("SELECT sql_sha256 FROM meta.layers")
        if cur.fetchone() == (digest,):
            conn.commit()
            return False
        cur.execute("SET LOCAL lock_timeout = %s", (LOCK_TIMEOUT,))
        for schema in reversed(SCHEMAS):  # business depends on core
            cur.execute(
                "SELECT table_name FROM information_schema.views WHERE table_schema = %s",
                (schema,),
            )
            for (name,) in cur.fetchall():
                cur.execute(f'DROP VIEW IF EXISTS {schema}."{name}" CASCADE')
        for schema in SCHEMAS:
            ensure_schema(cur, schema)
        for name, text in texts.items():
            before = _relations(cur) if name.startswith("translate/") else None
            try:
                cur.execute(text)
            except psycopg2.ProgrammingError as e:
                if name != "match":
                    raise
                raise ConfigError(
                    "matching people needs a view core.visits (visit_id, phone text, email text)"
                    f" from the deployment's translate/*.sql: {str(e).splitlines()[0]}"
                ) from e
            if before is not None:
                wrong = sorted(
                    f"{schema}.{rel}"
                    for schema, rel, kind in _relations(cur) - before
                    if schema != "core" or kind != "v"
                )
                if wrong:
                    raise ConfigError(f"{name} may create views in core only; it created {wrong}")
        cur.execute("DELETE FROM meta.layers")
        cur.execute("INSERT INTO meta.layers VALUES (%s)", (digest,))
    conn.commit()
    return True


def _relations(cur: Any) -> set[tuple[str, str, str]]:
    """(schema, name, kind) of every relation outside Postgres's own schemas."""
    cur.execute(
        "SELECT n.nspname, c.relname, c.relkind::text FROM pg_class c"
        " JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')"
        " AND n.nspname NOT LIKE 'pg\\_toast%' AND n.nspname NOT LIKE 'pg\\_temp%'"
    )
    return set(cur.fetchall())
