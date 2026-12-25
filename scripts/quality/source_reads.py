"""Read a Python module as Python does, in the encoding it declares, and find the tracked files it names: the paths its strings, ``/`` joins and f-strings
build.

The checks of scripts/quality that parse modules read them here. The file search is used by the CI-groups end-to-end suite (the reader scans) and by
scripts/quality/launcher_inputs.py (the files the launcher suite reads).
"""

from __future__ import annotations

import ast
import codecs
import io
import re
import tokenize
from pathlib import Path

LINE_END = re.compile(r"\r\n|\r|\n")
# A coding declaration of a line (PEP 263).
CODING = re.compile(rb"[ \t\f]*#.*?coding[:=][ \t]*[-\w.]+")


class UnreadableSource(ValueError):
    """Python itself cannot read the file as source: its byte order mark, coding declaration and bytes disagree, the declared encoding is unknown or the text
    does not parse. The message names the file, when the reader knows it, and the ``line`` that Python cannot read."""

    def __init__(self, problem: str, line: int = 1, path: str = "") -> None:
        super().__init__(f"{path}:{line}: {problem}" if path else problem)
        self.problem, self.line = problem, line


def line_at(data: bytes, position: int) -> int:
    """The number of the line that holds the byte at ``position``."""
    return len(re.findall(rb"\r\n|\r|\n", data[:position])) + 1


def declaration_line(data: bytes) -> int:
    """The line of the coding declaration of the source ``data``: the second when only that one declares an encoding, else the first."""
    lines = data.removeprefix(codecs.BOM_UTF8).splitlines()[:2]
    return 2 if len(lines) == 2 and CODING.match(lines[1]) and not CODING.match(lines[0]) else 1


def declared_encoding(data: bytes) -> str:
    """The encoding CPython gives the source ``data`` (PEP 263): a byte order mark or a coding declaration in one of the first two lines, else UTF-8."""
    body = data.removeprefix(codecs.BOM_UTF8)
    # CPython ends a line at a lone CR too and reads the declaration without decoding the rest of its line; ``tokenize`` does neither.
    head = b"\n".join(line.decode("ascii", "replace").encode("ascii", "replace") for line in body.splitlines()[:2])
    return tokenize.detect_encoding(io.BytesIO(data[: len(data) - len(body)] + head).readline)[0]


def source_bytes(path: Path) -> bytes:
    """The bytes of the Python module at ``path``, for CPython to parse as an import does. Refused when they do not decode with the encoding they declare.
    The error names no value of the file."""
    data = path.read_bytes()
    source_text(data)
    return data


def source_text(data: bytes, path: str = "") -> str:
    """The text of the Python source ``data`` in the encoding it declares. Refused like ``source_bytes``."""
    try:
        return data.decode(declared_encoding(data))
    except (SyntaxError, LookupError, ValueError) as error:
        line = line_at(error.object, error.start) if isinstance(error, UnicodeDecodeError) else declaration_line(data)
        raise UnreadableSource("cannot be read as Python source", line, path) from error


def source_tree(data: bytes, path: str) -> ast.Module:
    """The syntax tree of the Python source ``data`` of the file ``path``. Refused when Python cannot read or parse it."""
    source_text(data, path)
    try:
        return ast.parse(data, filename=path)
    except SyntaxError as error:
        # Python gives no line for a null byte.
        line = error.lineno or (line_at(data, data.index(b"\0")) if b"\0" in data else 1)
        raise UnreadableSource(f"does not parse: {error.msg}", line, path) from error


def source_lines(text: str) -> list[str]:
    """The lines of Python source text, numbered as a syntax tree numbers them: only CR, LF and CRLF end one (``str.splitlines`` ends more)."""
    return LINE_END.split(text)


def fills_template(template: list[str | None], path: str, names: set[str]) -> bool:
    """True when ``path`` is the f-string ``template`` (constant parts, ``None`` per placeholder) with each placeholder replaced by a string of ``names``."""

    def from_part(index: int, position: int) -> bool:
        if index == len(template):
            return position == len(path)
        part = template[index]
        if part is not None:
            return path.startswith(part, position) and from_part(index + 1, position + len(part))
        return any(path[position:end] in names and from_part(index + 1, end) for end in range(position + 1, len(path) + 1))

    return from_part(0, 0)


def source_inputs(source: str, tracked: set[str], rooted: bool = False) -> dict[str, str]:
    """Every tracked file that a string anywhere in ``source`` names, with the first text that names it (see ``source_reads``)."""
    return {path: next(iter(texts)) for path, texts in source_reads(source, tracked, rooted).items()}


def source_reads(source: str, tracked: set[str], rooted: bool = False) -> dict[str, dict[str, list[int]]]:
    """Every tracked file that a string anywhere in ``source`` names, in module-level constants and inside functions alike, with every text that names it
    (sorted, f-strings last) and the lines where that text occurs.
    A string constant, or a ``/`` join of strings (``Path(..)``, names assigned a join anywhere in the module), names a file or the files in a folder when it
    holds a slash; a join that is only created (the receiver of ``mkdir``, ``write_text``, ``write_bytes``, ``touch`` or ``unlink``) is not read. An f-string
    names every tracked file it matches when each placeholder is replaced by a string constant of the module (``f"dbt/models/{folder}/{name}.sql"``).
    Docstrings and one-component names are not read as paths, unless ``rooted`` is set: then a join that starts at ``ROOT`` or ``REPO_ROOT``
    (``ROOT / "docker-compose.yaml"``, ``ROOT / "dbt"``) and a string equal to a tracked file of the repository root also name their files. The source is
    read, not imported."""
    tree = ast.parse(source)
    in_fstring = {id(part) for node in ast.walk(tree) if isinstance(node, ast.JoinedStr) for part in node.values}
    docstrings = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)}
    constant_lines: dict[str, set[int]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in in_fstring and id(node) not in docstrings:
            constant_lines.setdefault(node.value, set()).add(node.lineno)
    strings = set(constant_lines)
    join_lines: dict[str, set[int]] = {}
    created = {
        id(node.func.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in {"mkdir", "write_text", "write_bytes", "touch", "unlink"}
    }
    known = {"ROOT": "", "REPO_ROOT": ""}
    roots = {"ROOT", "REPO_ROOT"}
    rooted_names: set[str] = set()
    rooted_variables: set[str] = set()

    def operand(node: ast.expr) -> str | None:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.Name):
            return known.get(node.id)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "Path" and len(node.args) == 1:
            return operand(node.args[0])
        return None

    def joined(top: ast.BinOp) -> list[str]:
        parts: list[str | None] = []
        node: ast.expr = top
        while isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
            parts.append(operand(node.right))
            node = node.left
        parts.append(operand(node))
        starts_at_root = isinstance(node, ast.Name) and (node.id in roots or node.id in rooted_variables)
        runs: list[str] = []
        run: list[str] = []
        first = True
        for part in [*reversed(parts), None]:
            if part is None:
                if len(run) > 1:
                    runs.append("/".join(piece.strip("/") for piece in run if piece.strip("/")))
                    if first and starts_at_root:
                        rooted_names.add(runs[-1])
                run = []
                first = False
            else:
                run.append(part)
        return runs

    assigned = [
        (node.targets[0].id, node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name) and node.targets[0].id not in known
    ]
    for _ in range(3):
        for name, value in assigned:
            if isinstance(value, ast.BinOp) and isinstance(value.op, ast.Div):
                if len(runs := joined(value)) == 1:
                    known[name] = runs[0]
                    if runs[0] in rooted_names:
                        rooted_variables.add(name)
            elif (text := operand(value)) is not None:
                known[name] = text
    inner = {id(node.left) for node in ast.walk(tree) if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div)}
    names = set(strings)
    for node in ast.walk(tree):
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div) and id(node) not in inner and id(node) not in created:
            for text in joined(node):
                names.add(text)
                join_lines.setdefault(text, set()).add(node.lineno)
    templates: dict[str, tuple[list[str | None], set[int]]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            template = [part.value if isinstance(part, ast.Constant) and isinstance(part.value, str) else None for part in node.values]
            text = 'f"' + "{}".join(part or "" for part in template) + '"'
            templates.setdefault(text, (template, set()))[1].add(node.lineno)
    if rooted:
        names.update(name for name in strings if "/" not in name and name in tracked)
    found: dict[str, dict[str, list[int]]] = {}
    for path in sorted(tracked):
        for text in sorted(names):
            base = text.strip("/")
            if ("/" in base or (rooted and (base in rooted_names or base in tracked))) and (path == base or path.startswith(f"{base}/")):
                # A one-component constant names nothing by itself: only its rooted joins (and a root file's own name) read.
                where = join_lines.get(text, set()) | (constant_lines.get(text, set()) if "/" in base or base in tracked else set())
                found.setdefault(path, {})[text] = sorted(where)
        for text, (template, where) in templates.items():
            if None in template and any(template) and fills_template(template, path, strings):
                found.setdefault(path, {}).setdefault(text, sorted(where))
    return found
