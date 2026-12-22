"""Questions: the deployment's `questions/<name>.sql` and `questions/<name>.toml`.

Each pair becomes one MCP tool (seamjoin.mcp.server); the engine adds freshness, warnings, text
cleaning, errors and the audit line, so a file cannot leave them out. There is no row cap.

<name>.sql: `CREATE VIEW business.<x>` statements the sync builds (they may be none), one line
`-- answer`, then exactly one SELECT, run by the MCP role. It binds `%(as_of)s` (the data time;
use it or not) and the parameters the .toml declares, as values (a literal percent sign is
written `%%`; a parameter is not named like a Python keyword; no comment after a final `;`).
<name>.toml: `description` (the tool's description, word for word), `[parameters.<name>]`
(integer: default, min, max, description), `[[sources]]` (source, object: where freshness comes
from; name, noun: how a warning calls them), `[output]` (rows: the list's name, item: its model's
name, `[[output.fields]]` in answer order: name, type text | integer | time | text_list, nullable,
client_text, description; optional `[[output.groups]]`: name, item, by, count) - the SELECT's
columns must be exactly the fields.

The answer has no row cap: a SELECT must LIMIT itself. A source the SELECT reads but the .toml
does not list gets no freshness and no warning, and nothing detects it.

Loading needs no database: it checks the toml (a model below; the first error is one line naming
file and place), the pair, the name, the one marker and that the SELECT's parameters are the
declared ones. The SQL itself is Postgres's to read: the sync runs every SELECT with the default
parameters with `LIMIT 0` in a rolled-back transaction on every run (seamjoin.layers.check_questions).
An edited file needs a sync, which applies its view part, and then a restart of the server, which
reads the files once as it starts. While the server and the views come from different files
(`fingerprint`), every answer says so; if the SELECT needs a view that is not built, the tool says
to run the sync. A file may not replace or drop a view that was built before it (the sync refuses,
naming file and view).
Limits: a parameter is a bound integer, so where a column name or an ORDER BY position stands it
is a constant that nothing here detects. The sync refuses a SELECT that names a table or view
outside `business`; a file edited after the sync is caught only by the check at each call.

Whoever writes the folder's files is trusted like an administrator of seamjoin's database: their
views, and the sync's check of their SELECT, run with the sync role, which may read and change
everything of seamjoin's. The checks here catch mistakes, not intent; the read-only role bounds
only what the server runs for the model.
"""

import hashlib
import json
import keyword
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    ValidationInfo,
    model_validator,
)

from seamjoin.config import ConfigError, read_text
from seamjoin.connectors import configured

DIR, MARKER, AS_OF = "questions", "-- answer", "as_of"
DESCRIBE = "describe"  # the server's own tool: no question file may take the name
ANSWER_FIELDS = ("warning", "data_as_of")
Word = Annotated[str, StringConstraints(pattern=r"^[a-z]+(?:_[a-z]+)*$")]
ModelName = Annotated[str, StringConstraints(pattern=r"^[A-Z][a-z]+(?:[A-Z][a-z]+)*$")]
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class Param(_Strict):
    type: Literal["integer"]
    default: int
    min: int
    max: int
    description: Text

    @model_validator(mode="after")
    def _in_range(self) -> "Param":
        if not self.min <= self.default <= self.max:
            raise ValueError("default must lie between min and max")
        return self


class Source(_Strict):
    source: Word
    object: str  # one of the connector's own names
    name: Text  # how a warning calls the source: "HubSpot"
    noun: Text  # one record of the object: "deal"


class Column(_Strict):
    name: Word
    type: Literal["text", "integer", "time", "text_list"]
    nullable: bool = False
    client_text: bool = False
    description: Text | None = None

    @model_validator(mode="after")
    def _text_only(self) -> "Column":
        if self.client_text and self.type not in ("text", "text_list"):
            raise ValueError("client_text is for text and text_list only")
        return self


class Group(_Strict):
    name: Word  # the answer's list of counts
    item: ModelName
    by: Annotated[list[Word], Field(min_length=1)]
    count: Word


class Output(_Strict):
    rows: Word
    item: ModelName
    fields: Annotated[list[Column], Field(min_length=1)]
    groups: list[Group] = []


class Spec(_Strict):
    description: Text
    parameters: dict[Word, Param] = {}
    sources: Annotated[list[Source], Field(min_length=1)]
    output: Output

    @model_validator(mode="after")
    def _across(self, info: ValidationInfo) -> "Spec":
        known: set[tuple[str, str]] = (info.context or {}).get("objects", set())
        pairs = [(s.source, s.object) for s in self.sources]
        for source, obj in pairs:
            if (source, obj) not in known:
                raise ValueError(f"seamjoin.toml configures no object {source}.{obj}")
        for name in self.parameters:
            if keyword.iskeyword(name):  # the tool's function takes it as an argument name
                raise ValueError(f"parameter {name!r} is a Python keyword: pick another name")
        out = self.output
        names = [c.name for c in out.fields]
        lists = [out.rows, *(g.name for g in out.groups)]
        for label, seen in (
            ("source", pairs), ("field", names), ("list", lists),
            ("model", [out.item, *(g.item for g in out.groups)]),
            ("answer name", [*lists, *self.parameters, *ANSWER_FIELDS, AS_OF]),
        ):  # fmt: skip
            if len(set(seen)) != len(seen):
                raise ValueError(f"two {label}s share a name")
        kinds = {c.name: c.type for c in out.fields}
        for g in out.groups:
            for b in g.by:
                if kinds.get(b, "text_list") == "text_list":
                    raise ValueError(f"{g.name}: {b!r} is not a declared field to group by")
            if g.count in g.by:
                raise ValueError(f"{g.name}: count {g.count!r} is also in by")
        return self


@dataclass(frozen=True)
class Question:
    name: str
    spec: Spec
    views: str  # SQL the sync runs, "" when none
    select: str  # SQL the MCP role runs, without a trailing semicolon


def load(deployment: Path, settings: dict[str, Any]) -> list[Question]:
    """Every question of the folder, by name; ConfigError names the file. No folder: none."""
    folder = deployment / DIR
    names = (
        {p.stem for p in folder.iterdir() if p.suffix in (".sql", ".toml")}
        if folder.is_dir()
        else set()
    )
    if not names:
        return []
    objects = {(c.NAME, obj) for c in configured(settings) for obj in c.objects(settings)}
    found = [_question(folder, name, objects) for name in sorted(names)]
    called: dict[tuple[str, ...], str] = {}
    for q in found:  # one source has one name in every warning, in `describe`, in the introduction
        for s in q.spec.sources:
            for key, word in (((s.source,), s.name), ((s.source, s.object), s.noun)):
                if called.setdefault(key, word) != word:
                    raise ConfigError(
                        f"{DIR}/{q.name}.toml: calls {'.'.join(key)} {word!r}, another question "
                        f"calls it {called[key]!r}"
                    )
    return found


def fingerprint(deployment: Path, settings: dict[str, Any]) -> str:
    """One hash of the files that decide the views and the answers: seamjoin's own .sql files
    (not the SQL written in its Python), seamjoin.toml as read, translate/*.sql and the question files. The sync leaves it in business.freshness with
    the views it builds; the server compares it with that of the files it started with."""
    found = hashlib.sha256(json.dumps(settings, sort_keys=True, default=str).encode())
    for folder, names in (
        (Path(__file__).parent, "**/*.sql"),
        (deployment / "translate", "*.sql"),
        (deployment / DIR, "*.sql"),
        (deployment / DIR, "*.toml"),
    ):
        for path in sorted(folder.glob(names)):
            found.update(f"\0{path.name}\0{read_text(path)}".encode())
    return found.hexdigest()


def _question(folder: Path, name: str, objects: set[tuple[str, str]]) -> Question:
    sql_path, toml_path = (folder / f"{name}{s}" for s in (".sql", ".toml"))
    for path, other in ((sql_path, toml_path), (toml_path, sql_path)):
        if not path.is_file():
            raise ConfigError(f"{DIR}/{other.name}: no {path.name} beside it")
    here = f"{DIR}/{name}"
    if not re.fullmatch(r"[a-z]+(?:_[a-z]+)*", name):
        raise ConfigError(f"{here}.toml: the name must be words: a-z and single _")
    if name == DESCRIBE:
        raise ConfigError(f"{here}.toml: the name {DESCRIBE} is the tool that lists the questions")
    try:
        spec = Spec.model_validate(
            tomllib.loads(read_text(toml_path)), context={"objects": objects}
        )
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(f"{here}.toml: {e}") from None
    except ValidationError as e:
        first = e.errors()[0]
        where = ".".join(str(p) for p in first["loc"])
        message = first["msg"].removeprefix("Value error, ")
        raise ConfigError(f"{here}.toml: {where + ': ' if where else ''}{message}") from None
    lines = read_text(sql_path).splitlines()
    marks = [i for i, line in enumerate(lines) if line.strip() == MARKER]
    if len(marks) != 1:
        raise ConfigError(f"{here}.sql: needs exactly one line {MARKER!r} (found {len(marks)})")
    views = "\n".join(lines[: marks[0]]).strip()
    select = "\n".join(lines[marks[0] + 1 :]).strip().rstrip(";").rstrip()
    used = set(re.findall(r"%\((\w*)\)s", select)) - {AS_OF}
    declared = set(spec.parameters)
    if used - declared:
        raise ConfigError(f"{here}.sql: uses parameter {min(used - declared)!r}, not declared")
    if declared - used:
        raise ConfigError(f"{here}.toml: declares parameter {min(declared - used)!r}, unused")
    return Question(name, spec, views + "\n" if re.sub(r"--.*", "", views).strip() else "", select)
