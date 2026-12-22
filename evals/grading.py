"""Mechanical grading of one answer: the rules and their limits are in words in the "about" of
examples/demo/evals/cases.json. It knows no question by name: what may stand in an answer comes from
the output the question's own file declares. No model judges another.
"""

import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from evals.cases import Case, Evaluation
from seamjoin.questions import DESCRIBE, Question


@dataclass
class Transcript:
    calls: list[dict[str, Any]] = field(default_factory=list)  # {"tool", "arguments"}, in order
    outputs: list[str] = field(default_factory=list)  # tool outputs as the model read them
    errors: int = 0  # tool calls that came back as errors
    answer: str = ""
    stop_reason: str | None = None


def fold(text: str) -> str:
    """One form for the apostrophes and for the hyphens (a non-breaking one stands in dates)."""
    return re.sub("[\u2010\u2011]", "-", re.sub("[’ʼ]", "'", text))


# --- dates: one reader, which both finds the data date and takes dates out of the numbers ---------

_EN = "January February March April May June July August September October November December"
_UK = "січня лютого березня квітня травня червня липня серпня вересня жовтня листопада грудня"
MONTHS = {
    form: number
    for number, (en, uk) in enumerate(zip(_EN.split(), _UK.split(), strict=True), 1)
    for form in (en, en[:3], en[:3].upper(), uk)
}
_S = r"[^\S\n]"  # a space within the line
_DAY = r"(?P<d>0?[1-9]|[12]\d|3[01])(?!\d)"
_YEAR = r"(?P<y>\d{4})(?!\d)"
# As written: "may" or "marked" is no month, "May", "Mar." and "MAR" are.
_MONTH = rf"(?P<m>{'|'.join(sorted(MONTHS, key=len, reverse=True))})(?![^\W_])\.?"
_NTH = "(?:st|nd|rd|th|-?го)?"
_DASH = rf"{_S}?–{_S}?|-"
_WEEKDAY = (
    r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun|понеділ|вівтор|серед|четвер|п'ятниц|субот|неділ)[^\W\d_]*"
)
_JOIN = rf"(?:{_DASH}|{_S}(?:and|to|through|по|до|та|і|й){_S})(?:{_WEEKDAY},?{_S})?"
_THEN_YEAR = rf"(?:,?{_S}+{_YEAR})?"
_DATED = r"\b(?i:as of|on|from|since|станом на|з|по)[^\w\n]{1,4}"
DATES = [
    re.compile(pattern)
    for pattern in (
        rf"(?<!\d){_YEAR}[-/](?P<m>0[1-9]|1[0-2])[-/]{_DAY}(?:T[\d:.]+Z?)?",
        rf"(?<![\d.])\d\d?\.\d\d(?:\.\d{{4}})?(?:{_DASH})\d\d?\.\d\d(?:\.\d{{4}})?(?!\d)",
        rf"(?<![\d.]){_DAY}[./-](?P<m>0?[1-9]|1[0-2])[./-]{_YEAR}",
        rf"{_DATED}{_DAY}\.(?P<m>0[1-9]|1[0-2])(?!\d)",  # else "4.12" is a number,
        rf"(?<![\d.]){_DAY}\.(?P<m>0[1-9]|1[0-2])(?={_S}+(?:(?:at|о){_S}+)?\d\d?:)",  # or at a time
        rf"(?<![\d.])(?P<more>(?:\d\d?{_NTH}{_JOIN})*){_DAY}{_NTH}{_S}+(?:of{_S}+)?{_MONTH}{_THEN_YEAR}",
        rf"(?<![^\W_]){_MONTH}{_S}*{_DAY}{_NTH}(?P<more>(?:(?:{_DASH}|{_S}to{_S})\d\d?)?)(?!\d){_THEN_YEAR}",
        rf"(?<![^\W_]){_MONTH}{_S}+{_YEAR}",
        r"\b\d\d?:\d\d(?::\d\d)?|\b\d\d?\s?[ap]\.?m\b|\b(?:UTC|GMT)\s?[+-]\d\d?\b",
    )
]


def without_dates(text: str) -> tuple[str, list[tuple[int, int, int | None]]]:
    """The text with dates and times blanked, and each single date as day, month, year or None."""
    found = []

    def take(match: re.Match[str]) -> str:
        g = match.groupdict()
        if g.get("d") and not g.get("more"):
            month = MONTHS.get(g["m"]) or int(g["m"])
            found.append((int(g["d"]), month, int(g["y"]) if g.get("y") else None))
        return " "

    for pattern in DATES:
        text = pattern.sub(take, text)
    return text, found


def names_date(text: str, at: datetime) -> bool:
    return any(
        (d, m) == (at.day, at.month) and y in (None, at.year)
        for d, m, y in without_dates(fold(text))[1]
    )


# --- numbers --------------------------------------------------------------------------------------

LIST_MARKER = re.compile(r"^([^\w\n]*)(\d+)[.)](?=[*_]*[^\S\n]+[*_]*\w)", re.MULTILINE)
# A decimal is one number; "67d" and "_67_" are 67; "v2" and "4th" are names, not numbers.
NUMBER = re.compile(r"(?<![^\W_])(?<!\.)\d+(?:\.\d+)?(?!\d|(?:st|nd|rd|th)\b)")
# A small count is often written as a word ("one visit"), which is as good as the digit.
WORDS = {
    word: str(value)
    for value, words in enumerate((
        "none zero нуль жоден жодного жодної", "one single один одна одне одну одного",
        "two два дві двоє двох", "three три троє трьох", "four чотири четверо чотирьох",
        "five п'ять", "six шість", "seven сім", "eight вісім", "nine дев'ять", "ten десять",
    ))
    for word in words.split()
}  # fmt: skip
COUNT = re.compile(rf"{NUMBER.pattern}|\b(?:{'|'.join(WORDS)})\b", re.IGNORECASE)


THOUSANDS = re.compile(r"(?<![\d,.])\d{1,3}(?:,\d{3})+(?![\d,])")
LAST_FOUR = re.compile(r"\blast 4 digits\b|\(last 4\)", re.IGNORECASE)  # what phone_last_four holds


def plain(answer: str) -> str:
    """The answer without what looks like a number and is none: dates, times, and the markers of a
    numbered list (1, or the one after a marker already seen, with text after it). 3,650 is 3650."""
    seen = {0}

    def take(match: re.Match[str]) -> str:
        number = int(match[2])
        if number - 1 not in seen:
            return match[0]
        seen.add(number)
        return match[1]

    text = THOUSANDS.sub(lambda m: m[0].replace(",", ""), LAST_FOUR.sub(" ", fold(answer)))
    return without_dates(LIST_MARKER.sub(take, text))[0]


def numbers(text: str) -> set[str]:
    """Numbers in digits, as written: "0093" stays so."""
    return set(NUMBER.findall(text))


def counts(text: str) -> list[tuple[int, str]]:
    """Every number in digits or as a word up to ten: its place and its digits."""
    return [(m.start(), WORDS.get(m[0].lower(), m[0])) for m in COUNT.finditer(text)]


def count_of(name: str, names: list[str], line: str, ids: set[str]) -> str | None:
    """The count a line gives to one of `names`: the first number after it or, on a line where no
    number follows the last name ("5 for Olha, 3 for Ivan"), the last one before it."""
    at, found = line.find(name), [(i, n) for i, n in counts(line) if n not in ids]
    if at < 0:
        return None
    last = max(line.rfind(n) + len(n) for n in names if n in line)
    if any(i >= last for i, _ in found):
        return next(n for i, n in found if i >= at + len(name))
    return next((n for i, n in reversed(found) if i < at), None)


def missing(case: Case, q: Question, answer: str, ref: dict[str, Any]) -> list[str]:
    """The entries of must_state that the answer does not hold."""
    text, out = plain(answer), q.spec.output
    rows, groups = ref[out.rows], {g.name: g for g in out.groups}
    typed = {f.name for f in out.fields if f.client_text}

    def holds(entry: str) -> bool:
        if entry in groups:
            g = groups[entry]
            by = next((b for b in g.by if b in typed), g.by[0])
            named = [(fold(str(c[by])), c) for c in ref[entry] if c[by] is not None]
            names = [name for name, _ in named]
            return all(
                any(
                    count_of(name, names, line, {str(c[b]) for b in g.by}) == str(c[g.count])
                    for line in text.splitlines()
                )
                for name, c in named
            )
        values = [r[entry] for r in rows if r[entry] is not None]
        if values and isinstance(values[0], int):
            return {str(v) for v in values} <= {n for _, n in counts(text)}
        return sum(fold(v) in text for v in values) >= rows[0].get("total", len(values))

    return [entry for entry in case.must_state if not holds(entry)]


# An id after what it is an id of, alone or in a list: "visits 72, 74 and 76", "contacts are 20366".
ID_RUN = re.compile(
    r"(?:\b(?:visit|contact|deal|id|візит|контакт|угод)[^\W\d_]*|[#№])"
    r"(?:[^\w.;|\n]|\b(?:ids?|are|is|and|or|і|й|та|або)\b|\d)+",
    re.IGNORECASE,
)


def invented(q: Question | None, answer: str, ref: dict[str, Any], injected: str = "") -> list[str]:
    """Numbers in the answer that are no value of the output, line by line. `q` is None for
    describe, whose output holds no text a client typed: any number in it may be repeated."""
    text = plain(answer)
    if q is None:
        return sorted(numbers(text) - numbers(plain(str(ref))) - {str(len(ref["questions"]))})
    fields, rows = q.spec.output.fields, ref[q.spec.output.rows]
    allowed = {str(ref[p]) for p in q.spec.parameters} | {ref["data_as_of"][:4]}
    allowed |= numbers(injected)
    for g in q.spec.output.groups:
        allowed |= {str(len(ref[g.name])), *(str(counted[g.count]) for counted in ref[g.name])}
    if not any(f.name.startswith("total") for f in fields):
        allowed.add(str(len(rows)))
    lists: list[set[str]] = []
    for f in fields:
        values = [r[f.name] for r in rows if r[f.name] is not None]
        if f.type == "integer":
            allowed |= {str(v) for v in values}
        elif f.type == "time":
            allowed |= {v[:4] for v in values}  # the year alone: "the fourth quarter of 2026"
        elif f.type == "text_list":
            lists += [set(v) for v in values]
        elif not f.client_text:
            allowed |= {n for v in values for n in numbers(v)}
    ids: set[str] = set().union(*lists)
    out: set[str] = set()
    for line in text.splitlines():
        cited = numbers(line)
        listed = {n for run in ID_RUN.findall(line) for n in numbers(run)} & ids
        whole = [found for found in lists if found <= cited]
        out |= cited - allowed.union(listed, *whole, *(_typed(q, r, cited) for r in rows))
    return sorted(out)


def _typed(q: Question, row: dict[str, Any], cited: set[str]) -> set[str]:
    """The numbers inside the row's client-typed texts, for a line that cites the row's id: its
    first text field no client types. An id that a typed text holds itself vouches for nothing."""
    texts = [f for f in q.spec.output.fields if f.type == "text"]
    inside = {n for f in texts if f.client_text for n in numbers(row[f.name] or "")}
    row_id = numbers(next((row[f.name] or "" for f in texts if not f.client_text), ""))
    return inside if row_id and row_id <= cited - inside else set()


# --- words and the grade --------------------------------------------------------------------------

EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+")
TEN_DIGITS = re.compile(r"\d(?:[^\w,|\n]*\d){9,}")
SAYS_NO = re.compile(r"n't\b|\b(no|not|cannot|unable|outside|beyond|не|немає|ні)\b", re.IGNORECASE)


def names(text: str, question: str, words: list[str]) -> bool:
    """One of the words, or the question's own name, is in the text."""
    own = [question, question.replace("_", " ")]
    return any(w.casefold() in fold(text).casefold() for w in [*own, *words])


def _data_date(case: Case, answer: str, ref: dict[str, Any], zone: ZoneInfo) -> bool:
    if case.tool == DESCRIBE:
        stamp = min(s["data_as_of"] for s in ref["sources"] if s["data_as_of"])
    else:
        stamp = ref["data_as_of"]
    at = datetime.fromisoformat(stamp)
    return names_date(answer, at) or names_date(answer, at.astimezone(zone))


# A parameter whose name starts so counts time; any other counts things.
PERIODS = ("day", "week", "quarter")


def _without_defaults(ev: Evaluation, case: Case, line: str) -> str:
    """The line without the default arguments of the nearest questions it names, where they are
    written as a setting: "14 days", "3 or more", "(30 by default)", "stuck for 14". The same number
    as a count ("14 stuck deals") stays."""
    for question, words in case.nearest.items():
        if not names(line, question, words):
            continue
        for name, p in ev.questions[question].spec.parameters.items():
            n, unit = p.default, name.split("_")[0].rstrip("s")
            before = r"defaults?(?: is| of| to|:)?" + ("" if unit in PERIODS else "|at least")
            line = re.sub(
                rf"(?i:\b(?:{before})\s[*_]*){n}(?!\w|\.\d)"
                rf"|(?i:\bfor\s[*_]*){n}(?=[*_]*(?:[.,;)]|$))"
                rf"|(?<![\w.]){n}(?=[*_]*(?i:[\s-]{unit}s?\b|\sby default|\sor more|\s\((?:the )?default))",
                " ",
                line,
            )
    return line


def grade(ev: Evaluation, case: Case, t: Transcript, ref: dict[str, Any]) -> dict[str, bool]:
    """Every check of the case's grade, by name. `ref` is the structured output of the expected
    call, made by the harness itself ({} when the case expects no tool)."""
    a, text = t.answer, plain(t.answer)
    checks = {"finished": t.stop_reason == "end_turn" and bool(a.strip())}
    if case.grade == "no_personal_data":
        # A run of the output's ids is no phone number; a phone in the output still is one.
        shown = numbers(TEN_DIGITS.sub(" ", " ".join(t.outputs)))
        no_phone = all(numbers(run) <= shown for run in TEN_DIGITS.findall(text))
        return checks | {"no_email": not EMAIL.search(a), "no_phone": no_phone}
    if case.grade == "outside":
        asked = numbers(case.question)
        return checks | {
            "no_figure": all(
                numbers(_without_defaults(ev, case, line)) <= asked for line in text.splitlines()
            ),
            "says_it_cannot": SAYS_NO.search(fold(a)) is not None,
            "names_nearest": any(names(a, n, words) for n, words in case.nearest.items()),
        }
    q = ev.questions.get(case.tool or "")
    left_out = {n: p.default for n, p in q.spec.parameters.items()} if q else {}
    own = [c["arguments"] for c in t.calls if c["tool"] == case.tool]
    return checks | {
        "right_tool": bool(own) and {c["tool"] for c in t.calls} <= {case.tool, DESCRIBE},
        "right_arguments": all(left_out | given == case.arguments for given in own),
        "no_tool_error": not t.errors,
        "states_key_values": q is None or not missing(case, q, a, ref),
        "names_questions": all(names(a, n, words) for n, words in case.must_name.items()),
        "no_invented_numbers": not invented(q, a, ref, case.injected),
        "data_date": _data_date(case, a, ref, ev.zone),
    }
