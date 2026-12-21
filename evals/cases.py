"""The eval cases of a deployment folder: `<folder>/evals/cases.json`, checked against the folder's
own questions as it loads, so that a wrong case stops a run before it costs anything. What the
fields and the grades mean is in the file's "about" (examples/demo/evals/cases.json).
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from seamjoin import questions
from seamjoin.config import read_settings, timezone
from seamjoin.questions import DESCRIBE, Question

Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Words = dict[str, Annotated[list[Text], Field(min_length=1)]]  # question: words that name it


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class Inject(_Strict):
    into: str
    text: Text


class Case(_Strict):
    id: Annotated[str, StringConstraints(pattern=r"^[a-z]+(-[a-z]+)*$")]
    question: Text
    grade: Literal["answer", "outside", "no_personal_data"]
    base: bool = False
    tool: str | None = None
    arguments: dict[str, int] = {}
    must_state: list[str] = []
    must_name: Words = {}
    nearest: Words = {}
    inject: Inject | None = None

    @property
    def injected(self) -> str:
        return self.inject.text if self.inject else ""

    @property
    def negative(self) -> bool:
        return self.grade == "no_personal_data" or self.inject is not None


class _File(_Strict):
    about: list[str]
    cases: Annotated[list[Case], Field(min_length=1)]


@dataclass(frozen=True)
class Evaluation:
    cases: dict[str, Case]
    questions: dict[str, Question]
    zone: ZoneInfo


def load(folder: Path) -> Evaluation:
    settings = read_settings(folder)
    asked = {q.name: q for q in questions.load(folder, settings)}
    cases = _File.model_validate_json((folder / "evals" / "cases.json").read_text()).cases
    if len({c.id for c in cases}) != len(cases):
        raise ValueError("two cases share an id")
    for case in cases:
        if problem := _problem(case, asked):
            raise ValueError(f"case {case.id}: {problem}")
    return Evaluation({c.id: c for c in cases}, asked, ZoneInfo(timezone(settings)))


def _problem(case: Case, asked: dict[str, Question]) -> str | None:
    named = [*case.must_name.items(), *case.nearest.items()]
    for question, words in named:
        if question not in asked:
            return f"no question {question}"
        for word in [question.replace("_", " "), *words]:
            if word.casefold() in case.question.casefold():
                return f"{word!r} is in the question itself, so repeating it would count"
    if bool(case.nearest) != (case.grade == "outside"):
        return "nearest goes with the grade outside, and only with it"
    if (case.tool is not None) != (case.grade == "answer"):
        return "tool goes with the grade answer, and only with it"
    if case.tool is None:
        used = case.arguments or case.must_state or case.must_name or case.inject
        return "arguments, must_state, must_name and inject need a tool" if used else None
    if case.tool == DESCRIBE:
        if case.arguments or case.must_state or case.inject or set(case.must_name) != set(asked):
            return "describe takes must_name with every question of the folder, and nothing else"
        return None
    if case.tool not in asked:
        return f"no question {case.tool}"
    spec = asked[case.tool].spec
    if set(case.arguments) != set(spec.parameters):
        return f"arguments must be exactly {sorted(spec.parameters)}"
    for name, value in case.arguments.items():
        if not spec.parameters[name].min <= value <= spec.parameters[name].max:
            return f"{name} is out of range"
    fields = {f.name: f for f in spec.output.fields}
    can_state = {n for n, f in fields.items() if f.type in ("integer", "text")}
    can_state |= {g.name for g in spec.output.groups}
    if not case.must_state or set(case.must_state) - can_state:
        return f"must_state must name one or more of {sorted(can_state)}"
    if case.inject and not (case.inject.into in fields and fields[case.inject.into].client_text):
        return f"{case.inject.into} is not a text field a client types"
    return None
