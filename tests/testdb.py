"""One fresh database and one pair of roles per pytest session.

Tests drop and recreate schemas and roles; with one shared database, two pytest runs at once broke
each other. Roles belong to the whole Postgres cluster, not to a database, so their names carry the
session's suffix too: a shared role would have its password reset, or be dropped, by the other run.
The server comes from SEAMJOIN_TEST_DB_URL (its database part is replaced), default: the
`docker compose` Postgres. The session fixture `test_database` (conftest) creates and drops it.
"""

import os
import secrets
from urllib.parse import urlsplit, urlunsplit

SERVER_URL = os.environ.get(
    "SEAMJOIN_TEST_DB_URL", "postgresql://seamjoin:seamjoin_local@127.0.0.1:56432/seamjoin"
)
SUFFIX = f"{os.getpid()}_{secrets.token_hex(3)}"
DB = f"seamjoin_t_{SUFFIX}"
SYNC = f"seamjoin_sync_t_{SUFFIX}"
MCP = f"seamjoin_mcp_t_{SUFFIX}"
_server = urlsplit(SERVER_URL)
HOST = _server.hostname or "127.0.0.1"
PORT = _server.port or 5432


def _with_db(url: str, db: str) -> str:
    return urlunsplit(urlsplit(url)._replace(path=f"/{db}"))


MAINTENANCE_URL = SERVER_URL  # the database CREATE/DROP DATABASE runs from
ADMIN_URL = _with_db(SERVER_URL, DB)


def url(role: str, password: str, port: int = PORT) -> str:
    return f"postgresql://{role}:{password}@{HOST}:{port}/{DB}"


# Locks that other connections hold on relations of seamjoin's schemas; the mark of a running sync
# (sync.LOCK) is held on purpose.
HELD = """
SELECT l.relation::regclass::text, l.mode FROM pg_locks l
JOIN pg_class c ON c.oid = l.relation JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND l.pid <> pg_backend_pid() AND n.nspname IN ('raw', 'raw_staging', 'core', 'business', 'meta')
  AND l.relation <> 'meta.sync_lock'::regclass
"""
