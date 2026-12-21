"""Task driver of the ``source_objects`` ECS job that the direct launch starts.

    python -m scripts.lakehouse.source_objects_run inventory --run <bronze run ID>

It runs the startup check of the ``source_objects`` row (the bronze catalog, under the bronze image and role), derives the engine limits of the task and runs
``scripts.lakehouse.source_objects`` in this process. A failure is reported under the phase ``inventory`` and exits 1.
"""

from __future__ import annotations

import sys
from collections.abc import Sequence

from scripts import phase_failure, resource_peaks
from scripts.infrastructure import startup_check
from scripts.lakehouse import source_objects, task_capacity


def main(argv: Sequence[str] | None = None) -> int:
    try:
        startup_check.check_phase("source_objects", source_objects.PHASE)
        task_capacity.apply()
        code = source_objects.main(argv)
    except Exception as error:
        sys.stderr.write(f"source_objects_run: the inventory task failed: {type(error).__name__}: {error}\n")
        phase_failure.emit_error(source_objects.PHASE, error)
        return 1
    if code:
        phase_failure.emit_error(source_objects.PHASE, source_objects.InventoryError("the inventory job failed; its own message is above"))
    return code


if __name__ == "__main__":
    resource_peaks.recorded(main)
