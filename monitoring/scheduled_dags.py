"""The DAGs that have a schedule in production, read from the DAG files of the checkout this module is in.

The host state exporter accepts and expects exactly these DAGs in the DAG list of Airflow, and ``host_session start`` expects them in what the exporter says.
A DAG file that gives its DAG another ``schedule`` than ``None`` puts it in the set, so there is no second list to keep. The set is what production has: the
same files leave the schedule out elsewhere (``orchestration/ingestion_schedule.py``).
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

DAGS = Path(__file__).resolve().parents[1] / "dags"
DAG_ID = re.compile(r"[A-Za-z0-9_.-]{1,250}")


def scheduled_dags(folder: Path = DAGS) -> tuple[str, ...]:
    """The sorted IDs of the DAGs whose file gives them a schedule. A file without a DAG call, a DAG with an option by position or an expanded one (``**``),
    a scheduled DAG without a literal ID and a folder without a scheduled DAG raise ValueError, because each could hide a DAG that has a schedule."""
    found: set[str] = set()
    for path in sorted(folder.glob("*.py")):
        try:
            nodes = list(ast.walk(ast.parse(path.read_text(encoding="utf-8"))))
        except (OSError, SyntaxError) as error:
            raise ValueError(f"the DAG file {path.name} cannot be read ({type(error).__name__})") from None
        calls = [node for node in nodes if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "DAG"]
        if not calls:
            raise ValueError(f"the DAG file {path.name} defines no DAG")
        for call in calls:
            if call.args or any(keyword.arg is None for keyword in call.keywords):
                raise ValueError(f"the DAG file {path.name} gives a DAG an option by position or an expanded one, so its schedule cannot be read")
            options = {keyword.arg: keyword.value for keyword in call.keywords}
            schedule, name = (options.get(key, ast.Constant(None)) for key in ("schedule", "dag_id"))
            if isinstance(schedule, ast.Constant) and schedule.value is None:
                continue
            if not isinstance(name, ast.Constant) or not isinstance(name.value, str) or not DAG_ID.fullmatch(name.value):
                raise ValueError(f"the DAG file {path.name} gives a schedule to a DAG without a literal dag_id")
            found.add(name.value)
    if not found:
        raise ValueError("no DAG file gives a DAG a schedule")
    return tuple(sorted(found))
