"""Run an entry point of the repository as its command does: ``python -m tests.flag_entry whole_command|parse_only MODULE WORDS...``.

``parse_only`` ends the program after an accepted command line, so a case that expects a refusal starts no work when the refusal is missing."""

from __future__ import annotations

import argparse
import importlib.util
import runpy
import sys
from typing import Any, NoReturn
from unittest import mock

# Libraries that only a container of the entry point holds: a stand-in module is enough, because the command line is read before any work.
STAND_INS = (
    "great_expectations",
    "great_expectations.execution_engine",
    "great_expectations.expectations",
    "openpyxl",
    "pypdf",
    "pypdf.errors",
    "xlrd",
    "xlrd.biffh",
)
READ = argparse.ArgumentParser.parse_args


def parse_only(*words: Any, **named: Any) -> NoReturn:
    READ(*words, **named)
    raise SystemExit("the command line was accepted")


def main() -> None:
    absent = [name for name in STAND_INS if importlib.util.find_spec(name.partition(".")[0]) is None]
    sys.modules.update((name, mock.MagicMock(__path__=[], __spec__=None)) for name in absent)
    stop, *words = sys.argv[1:]
    with mock.patch.object(argparse.ArgumentParser, "parse_args", parse_only if stop == "parse_only" else READ):
        sys.argv = words
        runpy.run_module(words[0], run_name="__main__", alter_sys=True)


if __name__ == "__main__":
    main()
