"""The layouts that the cases of every check that reads a Dockerfile run against.

Docker reads one instruction the same way however it is laid out, so a check must report the same result for each layout. The callers are the cases of
``scripts.orchestration.offline_checks``, ``scripts.quality.container_mounts``, ``scripts.quality.model_code_cases``, ``scripts.quality.lint_sources`` and
``scripts.infrastructure.push_images``. A layout that is added here runs against all of them.
"""

from __future__ import annotations

from collections.abc import Callable

Layout = Callable[[str, str], str]


def split_in_first_word(keyword: str, rest: str) -> str:
    cut = len(rest.split(" ")[0]) - 2
    return f"{keyword} {rest[:cut]}\\\n{rest[cut:]}"


# Each layout takes an instruction as its keyword and the single-spaced text after it, and returns the same instruction written another way.
LAYOUTS: dict[str, Layout] = {
    "a blank line inside a split keyword": lambda keyword, rest: f"{keyword[:2]}\\\n\n{keyword[2:]} {rest}",
    "a blank line after a continued keyword": lambda keyword, rest: f"{keyword} \\\n \t\n  {rest}",
    "a comment inside a split keyword": lambda keyword, rest: f"{keyword[:2]}\\\n# a comment\n{keyword[2:]} {rest}",
    "a comment after a continued keyword": lambda keyword, rest: f"{keyword} \\\n  # a comment that ends in a backslash \\\n  {rest}",
    "tabs": lambda keyword, rest: "\t".join([keyword, *rest.split(" ")]),
    "lower case": lambda keyword, rest: f"{keyword.lower()} {rest}",
    "leading spaces": lambda keyword, rest: f"   {keyword} {rest}",
    "a split keyword": lambda keyword, rest: f"{keyword[:2]}\\\n{keyword[2:]} {rest}",
    "a split after the keyword": lambda keyword, rest: f"{keyword} \\\n  {rest}",
    # The first word of a pinned FROM is the image with its digest, so this splits the digest.
    "a split inside the first word": split_in_first_word,
    "a split inside the last word": lambda keyword, rest: f"{keyword} {rest[:-2]}\\\n{rest[-2:]}",
    "trailing spaces after the backslash": lambda keyword, rest: f"{keyword} \\ \t\n  {rest}",
}

# A backslash that is itself escaped continues nothing, so the line after this one is an instruction of its own.
ESCAPED_BACKSLASH = "RUN echo a\\\\\n"

# Text before the first instruction that makes every check refuse the file. A syntax directive hands the file to another parser, so no check here reads it as
# Docker would. Docker removes a byte order mark and the whitespace around the comment sign and the name before it reads a directive, in any letter case.
REFUSED_STARTS: dict[str, str] = {
    "a syntax directive": "# syntax=example/frontend:1\n",
    "a syntax directive in upper case without spaces": "#SYNTAX=example/frontend:1\n",
    "a syntax directive after a byte order mark": "\ufeff# syntax=example/frontend:1\n",
    "a syntax directive after an escape directive": "# escape=`\n# syntax=example/frontend:1\n",
    "a syntax directive behind a vertical tab and a form feed": "\v#\f syntax = example/frontend:1\n",
}


def written(text: str, layout: str) -> str:
    """``text`` with each FROM and COPY instruction that stands on one line written in the named layout."""
    lines = []
    for line in text.split("\n"):
        keyword, _, rest = line.partition(" ")
        lines.append(LAYOUTS[layout](keyword, rest) if keyword in ("FROM", "COPY") and rest else line)
    return "\n".join(lines)
