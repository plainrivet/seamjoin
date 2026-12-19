"""The `core` and `business` layers: views over `raw` and `meta`.

The sync rebuilds them only when their SQL changed (a new seamjoin version): the
SQL's hash is kept in meta.layers. Views read `raw` live, so a sync that changes no SQL needs no
lock on them, and a reader that holds a transaction open does not stop it. A rebuild drops and
recreates the views in one transaction (a failed rebuild leaves the old views) and waits for
readers at most LOCK_TIMEOUT, then fails the sync with Postgres's lock error. Grants to the MCP
role come from the default privileges set up in `seamjoin.roles`, so recreated views keep them.
"""

import hashlib
from importlib.resources import files
from typing import Any

from seamjoin.meta import ensure_schema

SCHEMAS = ("core", "business")
LOCK_TIMEOUT = "30s"  # an estimate: stale-deals reads take milliseconds


def sql_texts() -> dict[str, str]:
    return {s: files(__package__).joinpath(f"{s}.sql").read_text() for s in SCHEMAS}


def build(conn: Any, texts: dict[str, str] | None = None) -> bool:
    """Rebuild when the SQL changed; True if it did."""
    texts = texts or sql_texts()
    digest = hashlib.sha256("".join(texts[s] for s in SCHEMAS).encode()).hexdigest()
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
            cur.execute(texts[schema])
        cur.execute("DELETE FROM meta.layers")
        cur.execute("INSERT INTO meta.layers VALUES (%s)", (digest,))
    conn.commit()
    return True
