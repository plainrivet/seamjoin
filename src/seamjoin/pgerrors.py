"""What may be said about a Postgres error: its text often quotes the value it refused."""

import psycopg2  # type: ignore[import-untyped]

# Codes whose text names tables, roles or limits but no value of a row. Classes: connection,
# unsupported, resources, object state, operator action; then: no right, already exists, in use.
QUOTES_NO_VALUE = ("08", "0A", "53", "55", "57", "42501", "42P07", "2BP01")
# Wrong statement, unknown schema: the text quotes the statement, not a value, when Postgres points
# at a place in it, or in a file the sync has it run. Without one the error came from the data (a
# value cast to a table's name).
ABOUT_THE_STATEMENT = ("42", "3F")


def reason(e: psycopg2.Error) -> str:
    """The first line of Postgres's text when it cannot hold a row's value; otherwise the error's
    type, code and the names Postgres gives. A trigger of the client's own can still put a value
    under any code."""
    code, d = e.pgcode, e.diag
    if code is None:  # the client library's text: it may quote a piece of a password
        lost = isinstance(e, psycopg2.OperationalError)
        return type(e).__name__ + (": no connection to the server, or it was lost" if lost else "")
    if code.startswith(QUOTES_NO_VALUE) or (
        code.startswith(ABOUT_THE_STATEMENT) and (d.statement_position or d.internal_position)
    ):
        return str(e).strip().splitlines()[0]
    names = (("code", code), ("table", d.table_name), ("column", d.column_name),
             ("constraint", d.constraint_name))  # fmt: skip
    return ", ".join([type(e).__name__, *(f"{k} {v}" for k, v in names if v)])
