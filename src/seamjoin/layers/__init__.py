"""The `core` and `business` layers: views over `raw` and `meta`.

Built in this order: each configured connector's `core.sql`, then the deployment's
`translate/*.sql` by file name, then `match.sql` (which links people between the sources and
reads `core.people` and `core.visits`: it is built only for a deployment that configures both
HubSpot and Postgres), then each configured connector's `business.sql` if it has one, then
business.freshness (seamjoin.meta.LATEST and the fingerprint of the definitions), then the views of
`questions/*.sql` by file name (the part before the marker, see seamjoin.questions). Translate files
may create views in `core` only, question files in `business` only: any other relation or function
they create is an error naming it, and so is changing or dropping one built before the file, a
connector's core view included. Not checked: rights (GRANT) a file gives; the files' author is
trusted with the database. After the build, on every sync, `check_questions` runs each question's
SELECT once (see seamjoin.questions). The sync rebuilds the layers only
when any of that SQL changed (a new seamjoin version, any edit in the deployment: the fingerprint is
a part of the SQL): the hash of every name and text is kept in meta.layers. Views read `raw` live,
so a sync that changes no SQL needs no lock on them, and a reader that holds a transaction open does
not stop it. The rebuild, the check of the questions and the row that says both went well are one
transaction, which the sync commits: whichever fails, the old views stay. So a file that commits or
rolls back is refused (`RUN`). A rebuild waits for readers at most LOCK_TIMEOUT, then fails the
sync with Postgres's lock error. Not under that timeout: the change dlt makes to a `raw` table when
a field is added to seamjoin.toml (ALTER TABLE, during the load), which waits for readers as long as
Postgres lets it. Grants to the MCP role come from the default privileges set up in
`seamjoin.roles`, so recreated views keep them.
"""

import hashlib
from datetime import UTC, datetime
from importlib.resources import files
from typing import Any

import psycopg2  # type: ignore[import-untyped]

from seamjoin import questions
from seamjoin.config import Config, ConfigError, Phones, phones, read_text, timezone
from seamjoin.connectors import configured
from seamjoin.meta import LATEST, ensure_schema
from seamjoin.pgerrors import reason
from seamjoin.questions import AS_OF

SCHEMAS = ("core", "business")
LOCK_TIMEOUT = "30s"  # an estimate: stale-deals reads take milliseconds
# Files whose views are checked after they run: the only schema each may create views in.
VIEW_SCHEMA = {"translate/": "core", "questions/": "business"}
# A file runs inside a block, where Postgres refuses BEGIN, COMMIT and ROLLBACK.
RUN = "DO $seamjoin$ BEGIN EXECUTE %s; END $seamjoin$"


def sql_texts(config: Config) -> dict[str, str]:
    """Name to SQL, in build order."""
    texts = {c.NAME: files(c).joinpath("core.sql").read_text() for c in configured(config.settings)}
    for path in sorted((config.deployment / "translate").glob("*.sql")):
        texts[f"translate/{path.name}"] = read_text(path)
    if (rules := phones(config.settings)) is not None:  # both sources are configured
        texts["match"] = match_sql(rules)
    for c in configured(config.settings):  # views over one source, for a deployment that has it
        if (own := files(c).joinpath("business.sql")).is_file():
            texts[f"{c.NAME}/business"] = own.read_text()
    built_from = questions.fingerprint(config.deployment, config.settings)
    texts["business"] = (
        f"CREATE VIEW business.freshness AS SELECT l.*, '{built_from}'::text AS definitions"
        f" FROM ({LATEST}) l;"
    )
    for q in questions.load(config.deployment, config.settings):
        if q.views:
            texts[f"questions/{q.name}.sql"] = q.views
    return texts


def match_sql(rules: Phones) -> str:
    """match.sql after the view it reads the country's phone rules from; config.phones has checked
    that they are digits."""
    lengths = "|".join(f"[0-9]{{{n}}}" for n in rules.national_digits)
    return (
        f"CREATE VIEW core.phone_rules AS SELECT '{rules.country_code}'::text AS country_code,"
        f" '{rules.trunk_prefix}'::text AS trunk_prefix, '({lengths})'::text AS national;\n"
        + files(__package__).joinpath("match.sql").read_text()
    )


def digest_of(texts: dict[str, str]) -> str:
    return hashlib.sha256("\0".join(f"{n}\0{t}" for n, t in texts.items()).encode()).hexdigest()


def built(cur: Any, config: Config) -> bool:
    """Whether the views in the database are those of the folder's files as they are now."""
    cur.execute("SELECT to_regclass('meta.layers') IS NOT NULL")
    if not cur.fetchone()[0]:
        return False
    cur.execute("SELECT sql_sha256 FROM meta.layers")
    return bool(cur.fetchone() == (digest_of(sql_texts(config)),))


def build(conn: Any, texts: dict[str, str]) -> bool:
    """Rebuild when the SQL changed; True if it did. The caller commits."""
    digest = digest_of(texts)
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS meta.layers (sql_sha256 text NOT NULL)")
        cur.execute("SELECT sql_sha256 FROM meta.layers")
        if cur.fetchone() == (digest,):
            return False
        cur.execute("SET LOCAL lock_timeout = %s", (LOCK_TIMEOUT,))
        for schema in reversed(SCHEMAS):  # business depends on core
            cur.execute(
                "SELECT table_name FROM information_schema.views WHERE table_schema = %s",
                (schema,),
            )
            # freshness first: an answer reads it before its question's view, and the other way
            # round the two would wait for each other
            for (name,) in sorted(cur.fetchall(), key=lambda row: row != ("freshness",)):
                cur.execute(f'DROP VIEW IF EXISTS {schema}."{name}" CASCADE')
        for schema in SCHEMAS:
            ensure_schema(cur, schema)
        for name, text in texts.items():
            only = next((s for prefix, s in VIEW_SCHEMA.items() if name.startswith(prefix)), None)
            before = _relations(cur) if only else None
            try:
                cur.execute(RUN, (text,))
            except psycopg2.Error as e:
                if name.startswith(("questions/", "translate/")):
                    why = reason(e)
                    if "transaction command" in why:
                        why = (
                            "BEGIN, COMMIT and ROLLBACK may not be in it: one transaction runs all"
                        )
                    raise ConfigError(f"{name}: {why}") from None
                if name != "match" or not isinstance(e, psycopg2.ProgrammingError):
                    raise
                raise ConfigError(
                    "matching people needs a view core.visits (visit_id, phone text, email text)"
                    f" from the deployment's translate/*.sql: {reason(e)}"
                ) from None
            if before is not None:
                after = _relations(cur)
                lost = sorted(
                    f"{key[0]}.{key[1]}" for key, d in before.items() if after.get(key) != d
                )
                if lost:
                    raise ConfigError(
                        f"{name} changed or dropped {lost}, which existed before it ran"
                    )
                wrong = sorted(
                    f"{schema}.{rel}"
                    for schema, rel, kind in after.keys() - before.keys()
                    if schema != only or kind != "v"
                )
                if wrong:
                    raise ConfigError(f"{name} may create views in {only} only; it created {wrong}")
        cur.execute("DELETE FROM meta.layers")
        cur.execute("INSERT INTO meta.layers VALUES (%s)", (digest,))
    return True


def _relations(cur: Any) -> dict[tuple[str, str, str], str]:
    """(schema, name, kind) of every relation and function outside Postgres's own schemas, to its
    definition (a view's SELECT, a function's body; empty for anything else). Functions, because one that runs with
    its owner's rights would let the MCP role read everything."""
    cur.execute(
        "SELECT n.nspname, c.relname, c.relkind::text,"
        " CASE WHEN c.relkind IN ('v', 'm') THEN pg_get_viewdef(c.oid) ELSE '' END"
        " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')"
        " AND n.nspname NOT LIKE 'pg\\_toast%' AND n.nspname NOT LIKE 'pg\\_temp%'"
        " UNION ALL SELECT n.nspname,"
        " p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')', 'function', p.prosecdef::text || p.prosrc"
        " FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace"
        " WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')"
    )
    return {(s, r, k): d for s, r, k, d in cur.fetchall()}


# A view of a question's SELECT, made and rolled back: Postgres records every table and view it
# names, at any depth (what a view of `business` reads in turn is that view's own).
PROBE = "core.seamjoin_probe"
READS = """
SELECT DISTINCT n.nspname || '.' || c.relname
FROM pg_rewrite r
JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
JOIN pg_class c ON d.refclassid = 'pg_class'::regclass AND c.oid = d.refobjid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE r.ev_class = %s::regclass AND c.oid <> r.ev_class
  AND n.nspname NOT IN ('business', 'pg_catalog', 'information_schema')
ORDER BY 1
"""


def check_questions(conn: Any, config: Config) -> None:
    """Every question's SELECT, on every sync after the layers are built: run with the default
    parameters and the time now, as `LIMIT 0`, then undone up to a savepoint (LIMIT 0 plans
    the query and runs none of it: a failure at run time is not found). A
    database error, a column that is not a declared field (extra, missing, repeated), or a table or
    view outside `business` is a ConfigError naming the file and, for an error, its reason. The
    sync role sees more than the MCP role and does not know its name, so it cannot ask Postgres
    what that role may read: READS lists what the SELECT names instead. Not found here: a right
    taken from the MCP role on `business` itself, a function it may not run."""
    zone = timezone(config.settings)
    for q in questions.load(config.deployment, config.settings):
        args = {AS_OF: datetime.now(UTC)} | {n: p.default for n, p in q.spec.parameters.items()}
        try:
            with conn.cursor() as cur:
                cur.execute("SAVEPOINT question")
                try:  # the server's session zone: one Postgres lacks makes every tool fail
                    cur.execute("SELECT set_config('timezone', %s, true)", (zone,))
                except psycopg2.errors.InvalidParameterValue:
                    raise ConfigError(
                        f"seamjoin.toml: timezone {zone!r} is not a zone name Postgres knows"
                    ) from None
                cur.execute(f"SELECT * FROM ({q.select}\n) q LIMIT 0", args)
                got = [d.name for d in cur.description]
                cur.execute(f"CREATE VIEW {PROBE} AS SELECT 1 FROM ({q.select}\n) q", args)
                cur.execute(READS, (PROBE,))
                outside = [name for (name,) in cur.fetchall()]
        except ConfigError:
            raise
        except Exception as e:  # noqa: BLE001 - named with its file and raised
            why = reason(e) if isinstance(e, psycopg2.Error) else str(e).splitlines()[0]
            raise ConfigError(f"questions/{q.name}.sql: {why}") from None
        finally:
            with conn.cursor() as cur:
                cur.execute("ROLLBACK TO SAVEPOINT question")
        if outside:
            raise ConfigError(
                f"questions/{q.name}.sql: its SELECT reads {', '.join(outside)}; a question may"
                " read only business: put a view of it in the part before the marker"
            )
        declared = [f.name for f in q.spec.output.fields]
        for name in sorted(set(got)):
            problem = (
                f"returns {name} twice" if got.count(name) > 1
                else f"returns {name}, which questions/{q.name}.toml does not declare"
                if name not in declared else ""
            )  # fmt: skip
            if problem:
                raise ConfigError(f"questions/{q.name}.sql: {problem}")
        for name in declared:
            if name not in got:
                raise ConfigError(
                    f"questions/{q.name}.toml: declares {name}, which its SELECT does not return"
                )
