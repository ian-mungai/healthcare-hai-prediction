"""Run cases against a source file with one change in memory, to prove that a case notices the behaviour that the change removes.

``mutated`` makes Python read ``path`` with ``old`` replaced by ``new`` for every import inside the ``with`` block (the cases import the DAG runtime and the DAG
files afresh, so each import sees the change) and never writes a file. The text to replace must occur exactly once, so a mutant that stops matching its source
fails at once instead of passing as an unchanged run. The saved bytecode of the file is refused while the change is on, so the changed text is compiled, and
no bytecode is saved while it is on, so the compiled change is never read as the file.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import sys
from collections.abc import Callable, Iterator
from importlib.machinery import SourceFileLoader
from pathlib import Path
from time import monotonic
from types import ModuleType
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
PACKAGES = ("orchestration", "scripts")  # the packages of this repository that the cases import


def project_modules() -> tuple[dict[str, Any], dict[tuple[str, str], ModuleType]]:
    """The loaded modules of ``PACKAGES`` by name, and the modules that each loaded package holds as attributes, by package and attribute."""
    loaded = {name: module for name, module in sys.modules.items() if name.split(".")[0] in PACKAGES}
    packages = {name: vars(module) for name, module in loaded.items() if hasattr(module, "__path__")}
    return loaded, {(name, key): value for name, held in packages.items() for key, value in held.items() if isinstance(value, ModuleType)}


@contextlib.contextmanager
def mutated(path: str, old: str, new: str) -> Iterator[None]:
    """Every read of the file ``path`` (relative to the repository) sees its text with the one occurrence of ``old`` replaced by ``new``: an import, a run by
    ``runpy`` (the DAG files). A module that the process holds is reloaded in place and again after; one that only a package holds, as an attribute, is taken
    off the package for the block (the cases import the DAG runtime that way). A module of this repository that is read while the change is on may hold it,
    also when it only imports the changed one: after the block the loaded modules and the attributes of the packages are the ones of before."""
    target = ROOT / path
    text = target.read_text()
    if text.count(old) != 1:
        raise ValueError(f"{path} holds {text.count(old)} copies of the text to change, not one: {old[:80]!r}")
    changed = text.replace(old, new)
    original_data: Callable[..., bytes] = SourceFileLoader.get_data
    original_open: Callable[[Any], Any] = io.open_code

    def get_data(self: SourceFileLoader, name: str) -> bytes:
        if Path(name).resolve() == target.resolve():
            return changed.encode()
        if name.endswith(".pyc") and Path(name).name.split(".")[0] == target.stem:
            raise OSError("the saved bytecode is not used while a mutant is on")
        data: bytes = original_data(self, name)
        return data

    def open_code(name: Any) -> Any:
        if Path(str(name)).resolve() == target.resolve():
            return io.BytesIO(changed.encode())
        return original_open(name)

    name = path.removesuffix(".py").replace("/", ".")
    package, _, child = name.rpartition(".")
    module = sys.modules.get(name)
    parent = sys.modules.get(package) if package else None
    loaded, held = project_modules()
    try:
        with (
            mock.patch.object(SourceFileLoader, "get_data", get_data),
            mock.patch.object(io, "open_code", open_code),
            mock.patch.object(sys, "dont_write_bytecode", True),
        ):
            if module is not None:
                importlib.reload(module)
            elif (package, child) in held:
                delattr(parent, child)  # ``from package import module`` reads this attribute before it imports anything: a stale one would hide the change
            yield
    finally:
        now_loaded, now_held = project_modules()
        for new in now_loaded.keys() - loaded.keys():
            del sys.modules[new]
        for new_package, new_child in now_held.keys() - held.keys():
            delattr(now_loaded[new_package], new_child)
        sys.modules.update(loaded)
        for (old_package, old_child), old_module in held.items():
            setattr(loaded[old_package], old_child, old_module)
        if module is not None:
            importlib.reload(module)


def failing(cases: dict[str, Callable[[], Any]]) -> list[str]:
    """The names of the cases that fail (any exception) when run now, in order."""
    broken = []
    for name, case in cases.items():
        try:
            case()
        except BaseException:
            broken.append(name)
    return broken


def timed_order(cases: dict[str, Callable[[], Any]]) -> tuple[list[str], dict[str, Callable[[], Any]]]:
    """The names of the cases that fail when run now, and the same cases with the quickest of this run first."""
    broken, seconds = [], {}
    for name, case in cases.items():
        began = monotonic()
        broken += failing({name: case})
        seconds[name] = monotonic() - began
    return broken, {name: cases[name] for name in sorted(cases, key=seconds.__getitem__)}


def first_failing(cases: dict[str, Callable[[], Any]]) -> list[str]:
    """The name of the first case that fails when run now, in order, or an empty list. The cases after it do not run."""
    for name, case in cases.items():
        if failing({name: case}):
            return [name]
    return []
