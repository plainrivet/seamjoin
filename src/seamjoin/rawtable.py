"""The check of a table in `raw` against the config, run by each connector before it reads anything."""

from collections.abc import Mapping
from typing import Any

from seamjoin.config import SyncError

# dlt's type -> what Postgres reports for the column dlt creates
RAW_TYPES = {
    "text": "character varying",
    "bigint": "bigint",
    "bool": "boolean",
    "date": "date",
    "timestamp": "timestamp with time zone",
    "double": "double precision",
}
HELD = """
SELECT a.attname, format_type(a.atttypid, NULL), a.attnotnull FROM pg_attribute a
WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
AND a.attname NOT LIKE '\\_dlt\\_%%'
"""
RECOVERY = (
    "to read it again from the start, stop syncing, then in seamjoin's database run: DROP TABLE"
    " raw.{raw} CASCADE; DROP TABLE IF EXISTS raw_staging.{raw}; DELETE FROM meta.layers;"
    " DELETE FROM raw._dlt_pipeline_state WHERE pipeline_name = 'seamjoin_{name}';"
    " DELETE FROM raw._dlt_version WHERE schema_name = 'seamjoin_{name}'; DELETE FROM raw_staging._dlt_version"
    " WHERE schema_name = 'seamjoin_{name}', and sync (every table of this"
    " connector is then read again; until that sync succeeds the views over raw.{raw}"
    " are gone). Putting seamjoin.toml back as it was also works"
)


def check_raw(
    conn: Any, connector: str, where: str, raw: str, key: str, types: Mapping[str, str]
) -> None:
    """`raw.<raw>`, if it exists, has the key and the column types (dlt's names) the config now
    asks for. dlt does not stop on a change of either: a new key left a load package that every
    later sync failed on, and a changed column type was stored in the old column without a word
    (seen with dlt 1.33). Not-null columns of the raw table are its key (dlt's own aside)."""
    with conn.cursor() as cur:
        cur.execute(HELD, (f'raw."{raw}"',))
        held = {name: (kind, notnull) for name, kind, notnull in cur.fetchall()}
    conn.commit()  # no transaction stays open while the load runs
    recovery = RECOVERY.format(raw=raw, name=connector)
    keys = sorted(c for c, (_, notnull) in held.items() if notnull)
    if held and keys != [key]:
        raise SyncError(
            f"{where}: key {key} in seamjoin.toml, but raw.{raw} is keyed by {', '.join(keys)};"
            f" {recovery}"
        )
    for c, kind in ((c, held[c][0]) for c in types if c in held):
        if kind != RAW_TYPES[types[c]]:
            raise SyncError(
                f"{where}: column {c} is read as {types[c]} but raw.{raw} holds it as {kind};"
                f" {recovery}"
            )
