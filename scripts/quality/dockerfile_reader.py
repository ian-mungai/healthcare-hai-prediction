"""Read the instructions of a Dockerfile the way Docker's parser reads them. Every check that reads Dockerfile instructions uses this module.

Docker's rules, as this module applies them. A line ends at a line feed. A line that starts with ``#``, after any whitespace, is a comment, also inside a
continued instruction. A line continues when it ends in the escape character and optional spaces or tabs, unless that character is itself escaped. The next
line joins it with nothing between them and keeps its indentation, so a keyword or a digest may be split. A line that holds only whitespace is skipped inside
a continued instruction. The escape character is a backslash unless the parser directives at the top of the file set it to a backtick.

Parser directives are read in one place, ``parser_directives``, as Docker's parser reads them (moby/buildkit, frontend/dockerfile/parser/directives.go): a byte
order mark at the start of the file is removed, then each line loses its leading whitespace, the comment sign and the whitespace after it, and what is left is
``name = value`` with any whitespace around the equals sign and a name in any letter case. The first line that is not a known directive ends them.

A syntax directive hands the file to another parser and a heredoc body is not instructions, so ``instructions`` refuses a file that has either.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

DEFAULT_ESCAPE = "\\"
# Docker separates the words of an instruction by these characters only.
SPACE = " \t\v\f\r"
WORDS = re.compile(f"[{SPACE}]+")
# What Go's unicode.IsSpace removes; Docker trims it before it looks for a comment or an empty line.
TRIMMED = "\t\n\v\f\r \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
# The text after the comment sign and its whitespace, as Docker matches it: Go's ``\s`` is these five characters.
DIRECTIVE = re.compile(r"([a-zA-Z][a-zA-Z0-9]*)[\t\n\f\r ]*=[\t\n\f\r ]*(.+?)[\t\n\f\r ]*")
DIRECTIVES = ("check", "escape", "syntax")


class DockerfileError(ValueError):
    """A Dockerfile that this module does not read. ``reason`` completes the sentence "the Dockerfile ..." and ``line`` is the line it is about."""

    def __init__(self, line: int, reason: str) -> None:
        super().__init__(f"line {line}: the Dockerfile {reason}")
        self.line = line
        self.reason = reason


@dataclass(frozen=True)
class Instruction:
    """One instruction: its first line number, its keyword in upper case and the joined text after the keyword. ``terminated`` is false when the file ends
    inside the instruction's continuation."""

    line: int
    keyword: str
    body: str
    terminated: bool = True

    @property
    def words(self) -> list[str]:
        """The words after the keyword, split on Docker's whitespace."""
        return split_words(self.body)


def split_words(text: str) -> list[str]:
    stripped = text.strip(SPACE)
    return WORDS.split(stripped) if stripped else []


def lines_of(text: str) -> list[str]:
    return [line.rstrip("\r") for line in text.removeprefix("\ufeff").split("\n")]


def parser_directives(text: str) -> dict[str, tuple[int, str]]:
    """The parser directives of the file by lower-case name, each with its line number and its value. Docker reads them only at the top: the first line that is
    not a known directive ends them. Raises ``DockerfileError`` for a directive that is given twice."""
    found: dict[str, tuple[int, str]] = {}
    for number, line in enumerate(lines_of(text), 1):
        bare = line.lstrip(TRIMMED)
        match = DIRECTIVE.fullmatch(bare[1:].lstrip(TRIMMED)) if bare.startswith("#") else None
        name = match.group(1).lower() if match else ""
        if match is None or name not in DIRECTIVES:
            break
        if name in found:
            raise DockerfileError(number, f"repeats the {name} parser directive")
        found[name] = (number, match.group(2))
    return found


def escape_character(text: str) -> str:
    """The escape character of the file. Raises ``DockerfileError`` for a syntax directive, because another parser then reads the file, and for an escape
    directive that is neither a backslash nor a backtick."""
    directives = parser_directives(text)
    if "syntax" in directives:
        raise DockerfileError(directives["syntax"][0], "has a syntax parser directive, which hands the file to another parser")
    line, escape = directives.get("escape", (0, DEFAULT_ESCAPE))
    if escape not in (DEFAULT_ESCAPE, "`"):
        raise DockerfileError(line, "has an escape parser directive that is neither a backslash nor a backtick")
    return escape


def instruction(line: int, text: str, terminated: bool) -> Instruction:
    if "<<" in text:
        raise DockerfileError(line, "has a heredoc, which this check does not read")
    keyword, *rest = WORDS.split(text.strip(TRIMMED), maxsplit=1)
    return Instruction(line, keyword.upper(), rest[0] if rest else "", terminated)


def instructions(text: str) -> list[Instruction]:
    """Every instruction of the Dockerfile ``text``, in order. Raises ``DockerfileError`` for a heredoc and a directive ``escape_character`` refuses."""
    escape = re.escape(escape_character(text))
    continuation = re.compile(rf"(?:(?<=[^{escape}])|^){escape}[ \t]*\Z")
    found: list[Instruction] = []
    joined: str | None = None
    start = 0
    for number, line in enumerate(lines_of(text), 1):
        bare = line.lstrip(TRIMMED)
        if not bare or bare.startswith("#"):
            continue
        if joined is None:
            joined, start, line = "", number, bare
        ending = continuation.search(line)
        if ending:
            joined += line[: ending.start()]
            continue
        found.append(instruction(start, joined + line, True))
        joined = None
    if joined is not None and joined.strip(TRIMMED):
        found.append(instruction(start, joined, False))
    return found
