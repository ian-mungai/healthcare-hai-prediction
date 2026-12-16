"""The check of every reader of a sealed run. It only checks: it starts no program. The step program runs it (``task_step.py`` target ``sealed_read``).

The quality and analytics images have no shell, so the launcher starts a reader as ``python -I /opt/hai/task_step.py sealed_read -- CHECKER SEALED DIGEST MARKER
READER...`` (``Renderer.sealed_reader``). The step program calls ``check`` to run CHECKER (the mounted ``provenance.py``) as ``consume`` for the SEALED file
against the expected digest and marker. The check prints its result as the first line of standard error. Only when ``check`` returns 0 does the step program
start the reader, so a failed check stops the container with the check's status before any reader starts. The step program is also the only program that
starts and watches a child, so this file holds no process start and no signal handling.
"""

import runpy
import sys


def check(script: str, sealed: str, digest: str, marker: str) -> int:
    """Run ``script`` as ``consume`` for the sealed file and return its status: 0 when the digest and the marker are the expected ones."""
    saved = sys.argv
    sys.argv = [script, "consume", "--sealed", sealed, "--expected-sha256", digest, "--expected-marker", marker, "--print-result"]
    status = 0
    try:
        runpy.run_path(script, run_name="__main__")
    except SystemExit as ended:
        if isinstance(ended.code, int):
            status = ended.code
        elif ended.code is not None:
            sys.stderr.write(f"{ended.code}\n")
            status = 1
    finally:
        sys.argv = saved
    sys.stdout.flush()
    sys.stderr.flush()
    return status
