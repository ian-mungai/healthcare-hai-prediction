"""A syntax and shape check for the PromQL queries of the tracked dashboards and alert rules. It evaluates nothing.

``validate(text)`` returns the kind of the result (``scalar``, ``vector`` or ``range``) or raises ``Unsupported``.
It reads the forms the tracked queries use and refuses the rest:
- instant and range selectors with label matchers and ``offset``;
- the aggregations and functions of ``AGGREGATIONS`` and ``FUNCTIONS``, with their argument counts and argument kinds. A text is an argument
  only, and a duration outside brackets is a number of seconds;
- arithmetic and comparison operators with ``bool`` and the set operators;
- vector matching with ``on``, ``ignoring``, ``group_left`` and ``group_right``, and parentheses.

``result_labels(text, labels_of)`` returns the names of the labels that a series of the result can carry, from the labels of each metric that ``labels_of``
gives. Aggregations, vector matching and set operators keep or drop labels by the rules of PromQL.

``has_shape(text, shape, pushed)`` is true when a query is token for token the text of a shape. A shape is a query in which these words stand for a part:
- ``SCRAPED``, ``OTHER`` and ``PUSHED``: a metric with its matchers, from a scrape or from ``pushed``. A matcher on ``instance`` does not fit. A word that
  occurs twice stands for the same text.
- ``BY``: a ``by`` clause or nothing. ``COMPARE``: a comparison operator. ``NUMBER`` and ``WINDOW``: a number and a duration.

It does not know what a function returns for any series, so it makes no claim about alert behavior. Native ``promtool test rules`` over the fixtures in
``monitoring/promtool/`` is the authority for that. Grafana's interval variables are read as five minutes.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

Kind = str
SCALAR, VECTOR, RANGE, STRING = "scalar", "vector", "range", "string"
VARIABLE = re.compile(r"\$\{?[A-Za-z_]\w*\}?")
UNITS = ("ms", "s", "m", "h", "d")
TOKEN = re.compile(
    r'\s*(?:(?P<number>[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)(?P<unit>ms|s|m|h|d)?|(?P<ident>[a-zA-Z_:][a-zA-Z0-9_:]*)|(?P<string>"(?:[^"\\]|\\.)*")|(?P<op>=~|!~|>=|<=|==|!=|[-+*/%^><=(){}\[\],:]))'
)
COMPARISONS = (">", "<", ">=", "<=", "==", "!=")
# Aggregations: the argument kinds before the vector (a number for topk) and how many arguments the call takes in all.
AGGREGATIONS: dict[str, tuple[Kind, ...]] = {
    "sum": (VECTOR,),
    "min": (VECTOR,),
    "max": (VECTOR,),
    "avg": (VECTOR,),
    "count": (VECTOR,),
    "group": (VECTOR,),
    "topk": (SCALAR, VECTOR),
    "bottomk": (SCALAR, VECTOR),
}
# Functions: the argument kinds in order and the kind of the result.
FUNCTIONS: dict[str, tuple[tuple[Kind, ...], Kind]] = {
    "rate": ((RANGE,), VECTOR),
    "irate": ((RANGE,), VECTOR),
    "increase": ((RANGE,), VECTOR),
    "delta": ((RANGE,), VECTOR),
    "changes": ((RANGE,), VECTOR),
    "resets": ((RANGE,), VECTOR),
    "last_over_time": ((RANGE,), VECTOR),
    "min_over_time": ((RANGE,), VECTOR),
    "sum_over_time": ((RANGE,), VECTOR),
    "timestamp": ((VECTOR,), VECTOR),
    "label_replace": ((VECTOR, STRING, STRING, STRING, STRING), VECTOR),
    "histogram_quantile": ((SCALAR, VECTOR), VECTOR),
    "vector": ((SCALAR,), VECTOR),
    "scalar": ((VECTOR,), SCALAR),
    "time": ((), SCALAR),
    "absent": ((VECTOR,), VECTOR),
    "clamp_min": ((VECTOR, SCALAR), VECTOR),
    "clamp_max": ((VECTOR, SCALAR), VECTOR),
}
KIND_WORDS = {SCALAR: "a number", VECTOR: "an instant vector", RANGE: "a range vector", STRING: "a text"}


class Unsupported(ValueError):
    """The text is not a PromQL form that this check reads, or a call in it has the wrong arguments."""


def tokens(text: str) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    position = 0
    while text[position:].strip():
        match = TOKEN.match(text, position)
        if match is None:
            raise Unsupported(f"cannot read {text[position : position + 20]!r}")
        position = match.end()
        if match.group("number") is not None:
            found.append(("duration" if match.group("unit") else "number", match.group("number") + (match.group("unit") or "")))
        elif match.group("ident") is not None:
            found.append(("ident", match.group("ident")))
        elif match.group("string") is not None:
            found.append(("string", match.group("string")[1:-1]))
        else:
            found.append(("op", match.group("op")))
    return found


@dataclass(frozen=True)
class Shape:
    """The kind of an expression and the names of the labels its series can carry. A text holds itself in the place of the labels."""

    kind: Kind
    labels: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Matching:
    """The vector matching of one operator: ``on`` or ``ignoring`` with its labels, and the side that keeps all its labels with the labels it gains."""

    mode: str | None = None
    names: frozenset[str] = frozenset()
    group: str | None = None
    gained: frozenset[str] = frozenset()


def plural(count: int) -> str:
    return f"{count} argument" + ("" if count == 1 else "s")


class Parser:
    def __init__(self, text: str, labels_of: Callable[[str], frozenset[str]] = lambda _name: frozenset()) -> None:
        self.items, self.at, self.labels_of = tokens(VARIABLE.sub("5m", text)), 0, labels_of
        self.selectors: dict[int, tuple[int, str, frozenset[str]]] = {}

    def peek(self, ahead: int = 0) -> tuple[str, str]:
        return self.items[self.at + ahead] if self.at + ahead < len(self.items) else ("end", "")

    def take(self, kind: str, value: str | None = None) -> str:
        found = self.peek()
        if found[0] != kind or (value is not None and found[1] != value):
            raise Unsupported(f"expected {value or kind}, found {found[1] or 'the end of the text'}")
        self.at += 1
        return found[1]

    def word(self, *words: str) -> str | None:
        kind, value = self.peek()
        if kind == "ident" and value in words:
            self.at += 1
            return value
        return None

    def operator_of(self, *ops: str) -> str | None:
        kind, value = self.peek()
        if kind == "op" and value in ops:
            self.at += 1
            return value
        return None

    def query(self) -> Shape:
        found = self.expression()
        if self.peek()[0] != "end":
            raise Unsupported(f"expected the end of the text, found {self.peek()[1]}")
        if found.kind == RANGE:
            raise Unsupported("the query ends in a range vector, which only a function can read")
        if found.kind == STRING:
            raise Unsupported("the query ends in a text, which only a function can read")
        return found

    def expression(self) -> Shape:
        left = self.and_level()
        while self.word("or") is not None:
            self.matching()
            right = self.and_level()
            left = self.set_operation(left, right, left.labels | right.labels)
        return left

    def and_level(self) -> Shape:
        left = self.compare_level()
        while self.word("and", "unless") is not None:
            self.matching()
            left = self.set_operation(left, self.compare_level(), left.labels)
        return left

    def compare_level(self) -> Shape:
        left = self.add_level()
        while self.operator_of(*COMPARISONS) is not None:
            as_bool = self.word("bool") is not None
            matching = self.matching()
            right = self.add_level()
            if left.kind == SCALAR and right.kind == SCALAR and not as_bool:
                raise Unsupported("a comparison of two numbers needs bool")
            left = self.binary(left, right, matching)
        return left

    def add_level(self) -> Shape:
        left = self.multiply_level()
        while self.operator_of("+", "-") is not None:
            matching = self.matching()
            left = self.binary(left, self.multiply_level(), matching)
        return left

    def multiply_level(self) -> Shape:
        left = self.power_level()
        while self.operator_of("*", "/", "%") is not None:
            matching = self.matching()
            left = self.binary(left, self.power_level(), matching)
        return left

    def power_level(self) -> Shape:
        left = self.unary()
        if self.operator_of("^") is not None:
            matching = self.matching()
            return self.binary(left, self.power_level(), matching)
        return left

    def unary(self) -> Shape:
        if self.operator_of("-", "+") is not None:
            found = self.unary()
            if found.kind in (RANGE, STRING):
                raise Unsupported(f"{KIND_WORDS[found.kind]} cannot take a sign")
            return found
        return self.atom()

    @staticmethod
    def binary(left: Shape, right: Shape, matching: Matching) -> Shape:
        for side in (left, right):
            if side.kind in (RANGE, STRING):
                raise Unsupported(f"{KIND_WORDS[side.kind]} cannot be an operand of an operator")
        if left.kind == right.kind == SCALAR:
            return Shape(SCALAR)
        if SCALAR in (left.kind, right.kind):
            return Shape(VECTOR, left.labels | right.labels)
        if matching.group is not None:
            return Shape(VECTOR, (left if matching.group == "group_left" else right).labels | matching.gained)
        if matching.mode == "on":
            return Shape(VECTOR, matching.names & (left.labels | right.labels))
        return Shape(VECTOR, left.labels - matching.names)

    @staticmethod
    def set_operation(left: Shape, right: Shape, labels: frozenset[str]) -> Shape:
        if left.kind != VECTOR or right.kind != VECTOR:
            raise Unsupported("set operators need vectors on both sides")
        return Shape(VECTOR, labels)

    def label_list(self) -> frozenset[str]:
        found: set[str] = set()
        self.take("op", "(")
        while self.operator_of(")") is None:
            found.add(self.take("ident"))
            self.operator_of(",")
        return frozenset(found)

    def matching(self) -> Matching:
        mode = self.word("on", "ignoring")
        if mode is None:
            return Matching()
        names = self.label_list()
        group = self.word("group_left", "group_right")
        gained = self.label_list() if group is not None and self.peek() == ("op", "(") else frozenset()
        return Matching(mode, names, group, gained)

    def atom(self) -> Shape:
        if self.operator_of("("):
            found = self.expression()
            self.take("op", ")")
            return found
        kind, value = self.peek()
        if kind in ("number", "duration"):
            self.at += 1
            return Shape(SCALAR)
        if kind == "string":
            self.at += 1
            return Shape(STRING, frozenset({value}))
        if kind != "ident":
            raise Unsupported(f"expected a query, found {value or 'the end of the text'}")
        self.at += 1
        if value in AGGREGATIONS or value in FUNCTIONS:
            if self.peek() == ("op", "(") or (value in AGGREGATIONS and self.peek()[0] == "ident" and self.peek()[1] in ("by", "without")):
                return self.call(value)
        elif self.peek() == ("op", "("):
            raise Unsupported(f"the function {value} is not supported")
        return self.selector()

    def arguments(self) -> list[Shape]:
        """The arguments of a call: expressions separated by single commas, with no empty, leading or trailing one."""
        self.take("op", "(")
        found: list[Shape] = []
        if self.operator_of(")") is not None:
            return found
        while True:
            if self.peek() in (("op", ","), ("op", ")")):
                raise Unsupported("expected an argument, found a comma or a closing bracket between call arguments")
            found.append(self.expression())
            if self.operator_of(")") is not None:
                return found
            if self.operator_of(",") is None:
                raise Unsupported(f"expected a comma between call arguments, found {self.peek()[1] or 'the end of the text'}")

    def grouping(self) -> tuple[str, frozenset[str]] | None:
        mode = self.word("by", "without")
        return None if mode is None else (mode, self.label_list())

    def call(self, name: str) -> Shape:
        grouping = self.grouping()
        found = self.arguments()
        if name in AGGREGATIONS:
            after = self.grouping()
            if grouping is not None and after is not None:
                raise Unsupported(f"{name} has a grouping before and after its arguments")
            self.fit(name, AGGREGATIONS[name], found)
            read = found[-1]
            return Shape(VECTOR, read.labels if name in ("topk", "bottomk") else self.grouped(grouping or after, read.labels))
        if grouping is not None:
            raise Unsupported(f"the function {name} takes no grouping")
        wanted, result = FUNCTIONS[name]
        self.fit(name, wanted, found)
        return Shape(result, self.computed(name, found) if result == VECTOR else frozenset())

    @staticmethod
    def grouped(grouping: tuple[str, frozenset[str]] | None, labels: frozenset[str]) -> frozenset[str]:
        if grouping is None:
            return frozenset()
        mode, names = grouping
        return labels & names if mode == "by" else labels - names

    @staticmethod
    def computed(name: str, found: list[Shape]) -> frozenset[str]:
        if name in ("absent", "vector"):
            return frozenset()
        if name == "label_replace":
            return found[0].labels | found[1].labels
        labels = frozenset[str]().union(*(item.labels for item in found))
        return labels - {"le"} if name == "histogram_quantile" else labels

    @staticmethod
    def fit(name: str, wanted: tuple[Kind, ...], found: list[Shape]) -> None:
        if len(found) != len(wanted):
            raise Unsupported(f"{name} takes {plural(len(wanted))}, not {len(found)}")
        for position, (need, got) in enumerate(zip(wanted, found, strict=True), start=1):
            if need != got.kind:
                raise Unsupported(f"argument {position} of {name} needs {KIND_WORDS[need]}, not {KIND_WORDS[got.kind]}")

    def selector(self) -> Shape:
        self.at -= 1
        start = self.at
        name = self.take("ident")
        matched: set[str] = set()
        if self.operator_of("{"):
            while self.operator_of("}") is None:
                matched.add(self.take("ident"))
                if self.operator_of("=", "!=", "=~", "!~") is None:
                    raise Unsupported("a label matcher needs =, !=, =~ or !~")
                self.take("string")
                self.operator_of(",")
        self.selectors[start] = (self.at, name, frozenset(matched))
        kind = VECTOR
        if self.operator_of("["):
            self.take("duration")
            self.take("op", "]")
            kind = RANGE
        if self.word("offset") is not None:
            self.take("duration")
        return Shape(kind, self.labels_of(name))


def validate(text: str) -> Kind:
    """The kind of the result of one query: ``scalar``, ``vector`` or ``range``. A form that this check does not read raises ``Unsupported``."""
    return Parser(text).query().kind


def result_labels(text: str, labels_of: Callable[[str], frozenset[str]]) -> frozenset[str]:
    """The names of the labels that a series of the result of one query can carry. ``labels_of`` gives the labels of a metric."""
    return Parser(text, labels_of).query().labels


def has_shape(text: str, shape: str, pushed: frozenset[str]) -> bool:
    """True when a query is the text of a shape, whose words in capitals stand for a part of the query. ``pushed`` holds the metrics that jobs push."""
    parser = Parser(text)
    parser.query()
    items, at, bound = parser.items, 0, dict[str, list[tuple[str, str]]]()
    for wanted in tokens(shape):
        end = at + 1
        if wanted[1] == "BY":
            end = items.index(("op", ")"), at) + 1 if at < len(items) and items[at] == ("ident", "by") else at
        elif wanted[1] in ("SCRAPED", "OTHER", "PUSHED"):
            end, name, matched = parser.selectors.get(at, (at, "", frozenset()))
            fits = end > at and "instance" not in matched and (name in pushed) == (wanted[1] == "PUSHED")
            if not fits or bound.setdefault(wanted[1], items[at:end]) != items[at:end]:
                return False
        elif at >= len(items):
            return False
        elif wanted[1] in ("NUMBER", "WINDOW"):
            if items[at][0] != ("number" if wanted[1] == "NUMBER" else "duration"):
                return False
        elif wanted[1] == "COMPARE":
            if items[at][0] != "op" or items[at][1] not in COMPARISONS:
                return False
        elif items[at] != wanted:
            return False
        at = end
    return at == len(items)
