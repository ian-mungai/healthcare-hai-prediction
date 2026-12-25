"""The argparse action of a flag that selects work (standard library only, because containers run it too).

argparse keeps the last value of a repeated flag, so a run or a check of two named parts would cover one and report a pass. A flag that selects work either
takes every value (``action="append"`` or ``"extend"``) or refuses a repeat with this action.
"""

from __future__ import annotations

import argparse


class Once(argparse.Action):
    """Store the value of an option that the command line gives at most once."""

    given_to: argparse.Namespace | None = None

    def __call__(self, parser: argparse.ArgumentParser, namespace: argparse.Namespace, values: object, *_: object) -> None:
        if self.given_to is namespace:
            raise argparse.ArgumentError(self, "given more than once")
        self.given_to = namespace
        setattr(namespace, self.dest, values)
