"""Move a checkout from folder environments to linked ones: the one upgrade script, tested on a scratch copy of the layout.

Run it from the checkout's root with the configured builder, a bare interpreter. It never needs the checkout's own ``.venv`` or any installed package:
it and the one module it imports (``python_version``) use only the standard library.

    <builder> -m scripts.quality.upgrade_environments                 (dry run: names each step, changes nothing)
    <builder> -m scripts.quality.upgrade_environments --apply         (renames each real folder aside)
    <builder> -m scripts.quality.upgrade_environments --root <folder> [--apply]

Before design 2 ``.venv`` and each ``.tools/<tool>`` environment was a real folder. Now each is a link to a folder built at its final path
(``scripts/install.sh`` and the tool installers make them). The upgrade renames each real folder aside, to ``<name>.retired`` beside it, so the install
can put a link in its place: ``.venv`` and every tool environment of ``config/quality_tools.json`` (the ``sqlfluff`` and ``dvc`` environments, each lint
tool the manifest names and the leftover ``yamllint`` environment, which the host lock replaced by a module in ``.venv``). It skips a name that is absent or
already a link (a replay changes nothing and never moves a new link aside), refuses a name that is a file, refuses when a backup name is taken, when
``.tools`` or ``.venvs`` (if it exists) is a file or a link instead of a real folder of the checkout (before any rename) and refuses in a linked worktree,
whose folders belong to the owner checkout. It never deletes and prints no command that deletes: the ``.retired`` folders stay where they are,
named and listed, until the owner decides what to do with them. Next: ``bash scripts/install.sh``, then ``.venv/bin/python -m scripts.quality.check_tools``.
"""

from __future__ import annotations

import argparse
import os
import shlex
import sys
from pathlib import Path

from scripts.quality.python_version import linked_worktree, tool_environments, tool_manifest

RETIRED = ".retired"
LEFTOVER_INSTALLER = "requirements.txt"  # a manifest tool the host lock installs into .venv: any private environment of it is a leftover


def environments(root: Path) -> list[str]:
    """The paths, from ``root``, that are environments: ``.venv`` and ``.tools/<name>`` of every tool that has (or had) its own environment."""
    tools = tool_manifest(root)
    names = [*tool_environments(tools), *(name for name, entry in tools.items() if entry.get("installer") == LEFTOVER_INSTALLER)]
    return [".venv", *(f".tools/{name}" for name in dict.fromkeys(names))]


def plan(root: Path) -> tuple[list[tuple[str, str]], list[str]]:
    """The renames to make as (path, backup) and the problems that stop the run, from the state of ``root`` now."""
    steps, problems = [], []
    for parent in (".tools", ".venvs"):
        if os.path.lexists(root / parent) and ((root / parent).is_symlink() or not (root / parent).is_dir()):
            shape = "a link" if (root / parent).is_symlink() else "not a folder"
            problems.append(f"{parent} is {shape}, not a real folder of this checkout, so no environment under it is renamed; look at it and fix it yourself")
    for name in environments(root):
        path, backup = root / name, root / f"{name}{RETIRED}"
        if path.is_symlink():
            continue
        if os.path.lexists(path) and not path.is_dir():
            problems.append(f"{name} is not a folder or a link, so it is left as it is; move it away yourself")
        elif path.is_dir() and os.path.lexists(backup):
            problems.append(f"{name}{RETIRED} already exists, so {name} is not moved onto it; look at it, remove or rename it, and run again")
        elif path.is_dir():
            steps.append((name, f"{name}{RETIRED}"))
    return steps, problems


def build_parser() -> argparse.ArgumentParser:
    """The options of this command."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="the checkout to upgrade (default: the current folder)")
    parser.add_argument("--apply", action="store_true", help="rename each real folder aside (without it nothing changes)")
    return parser


def main() -> int:
    """Show the plan, and with ``--apply`` carry it out; every refusal comes before the first rename."""
    arguments = build_parser().parse_args()
    root = arguments.root.resolve()
    if linked_worktree(root):
        sys.stderr.write("upgrade: this is a linked worktree, whose environments belong to the owner checkout; run the upgrade there\n")
        return 1
    steps, problems = plan(root)
    for name in environments(root):
        state = "already a link" if (root / name).is_symlink() else "absent" if not os.path.lexists(root / name) else "a folder"
        sys.stdout.write(f"upgrade: {name}: {state}\n")
    if problems:
        sys.stderr.writelines(f"upgrade: {problem}\n" for problem in problems)
        sys.stderr.write("upgrade: nothing was renamed\n")
        return 1
    for name, backup in steps:
        sys.stdout.write(f"upgrade: {'rename' if arguments.apply else 'would rename'} {name} to {backup}\n")
        if arguments.apply:
            os.rename(root / name, root / backup)
            if os.path.lexists(root / name) or not (root / backup).is_dir():
                sys.stderr.write(f"upgrade: {name} was not moved to {backup}; stopped\n")
                return 1
    if not arguments.apply:
        sys.stdout.write("upgrade: dry run, nothing changed; add --apply to rename\n")
        return 0
    sys.stdout.write("upgrade: next run bash scripts/install.sh in this checkout, then check that .venv/bin/python -m scripts.quality.check_tools passes\n")
    if steps:
        sys.stdout.write("upgrade: the retired folders stay where they are (this script never deletes):\n")
        sys.stdout.writelines(f"  kept {shlex.quote(str(root / backup))}\n" for _, backup in steps)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
