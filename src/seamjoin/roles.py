"""Database roles, run once by the database owner: python -m seamjoin.roles

- seamjoin_sync: owns the schemas raw, raw_staging (dlt's merge staging), meta, core, business;
  writes raw and meta, rebuilds core and business.
- seamjoin_mcp: of seamjoin's data, reads rows of business only. The business views run with
  their owner's rights (Postgres default), so they read core and raw for it. Not a member of
  any role, so no SET ROLE; statement_timeout as a role default.

Access is checked by Postgres alone: seamjoin has no access checks in Python.
What seamjoin_mcp can still do, as any role (tried by hand; the MCP server runs only its
own fixed queries, so these need the role's password, not a crafted question): change its own
password and its own settings, statement_timeout included; create temp tables and large objects;
take advisory locks; see table names and row-count statistics in pg_catalog. Revoking PUBLIC's
rights would change every other role in the client's database.
"""

import os
import sys
from contextlib import closing
from typing import Any

import psycopg2  # type: ignore[import-untyped]
from psycopg2 import sql

from seamjoin.pgerrors import reason

SYNC, MCP = "seamjoin_sync", "seamjoin_mcp"
SCHEMAS = ("raw", "raw_staging", "meta", "core", "business")
MCP_STATEMENT_TIMEOUT = "5s"  # an estimate: the query on the demo data runs in milliseconds


def setup(
    admin: Any, sync_password: str, mcp_password: str, *, sync: str = SYNC, mcp: str = MCP
) -> None:
    """`sync` and `mcp` name the roles; other names only for tests, which run one pair each."""
    with admin.cursor() as cur:
        for role, password in ((sync, sync_password), (mcp, mcp_password)):
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
            verb = "ALTER" if cur.fetchone() else "CREATE"
            cur.execute(
                sql.SQL(
                    verb + " ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {}"
                ).format(sql.Identifier(role), sql.Literal(password))
            )
        for schema in SCHEMAS:
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
            cur.execute(
                sql.SQL("ALTER SCHEMA {} OWNER TO {}").format(
                    sql.Identifier(schema), sql.Identifier(sync)
                )
            )
        cur.execute(sql.SQL("GRANT USAGE ON SCHEMA business TO {}").format(sql.Identifier(mcp)))
        cur.execute(
            sql.SQL(
                "ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA business GRANT SELECT ON TABLES TO {}"
            ).format(sql.Identifier(sync), sql.Identifier(mcp))
        )
        cur.execute(
            sql.SQL("ALTER ROLE {} SET statement_timeout = {}").format(
                sql.Identifier(mcp), sql.Literal(MCP_STATEMENT_TIMEOUT)
            )
        )
    admin.commit()


def main() -> int:
    url = os.environ["SEAMJOIN_ADMIN_DB_URL"]
    passwords = os.environ["SEAMJOIN_SYNC_PASSWORD"], os.environ["SEAMJOIN_MCP_PASSWORD"]
    try:
        with closing(psycopg2.connect(url)) as admin:
            setup(admin, *passwords)
    except psycopg2.Error as e:  # its own text can quote a piece of a password
        print(f"SEAMJOIN_ADMIN_DB_URL: {reason(e)}", file=sys.stderr)
        return 1
    print(f"roles {SYNC} and {MCP} ready")
    return 0


if __name__ == "__main__":
    sys.exit(main())
