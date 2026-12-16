#!/opt/venv/bin/python
"""Start the DuckDB UI with the bronze tables attached read-only, behind the loopback relay. Runs until the container stops.

New cells default to the in-memory database: the UI switches to each default database's "main" schema, which the
Iceberg catalog does not have, so query bronze tables by full name (lakehouse.bronze.<table>).
The hardened runtime image has no shell, so this program starts the relay and the DuckDB shell itself. The shell reads from a pipe that stays open, so it never
reaches the end of its input. When either program ends, both are stopped and the exit code is that of the first one that ended. When Docker sends TERM or INT,
the loop that waits for the programs sees it within ``POLL_SECONDS``, stops both and exits with 128 plus the signal number. A program that ignores TERM gets
KILL after ``STOP_SECONDS``.
``scripts.process.run_command`` cannot start them: it closes standard input, captures the output and needs a deadline, and the image does not hold it.
"""

from __future__ import annotations

import os
import signal
import sys
import time
import types

RELAY = ["/opt/venv/bin/python", "/opt/analytics/ui_relay.py"]
SHELL = ["/opt/venv/bin/duckdb", "-init", "/opt/analytics/bronze.sql", "-cmd", "USE memory; LOAD ui; CALL start_ui_server();"]
STOP_SECONDS = 5.0
POLL_SECONDS = 0.05


def stop(running: set[int]) -> None:
    """Ask each program that was not reaped to end, then kill and reap the ones that remain after ``STOP_SECONDS``."""
    for pid in running:
        os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + STOP_SECONDS
    while running and time.monotonic() < deadline:
        running -= {pid for pid in running if os.waitpid(pid, os.WNOHANG)[0]}
        time.sleep(POLL_SECONDS)
    for pid in running:
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)


def main() -> int:
    running: set[int] = set()
    signals: list[int] = []

    def request_stop(signum: int, frame: types.FrameType | None) -> None:
        signals.append(signum)

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    unwritten_input, held_open = os.pipe()
    status = 0
    try:
        # Python ignores SIGPIPE; the programs get its default back.
        running.add(os.posix_spawn(RELAY[0], RELAY, os.environ, setsigdef=[signal.SIGPIPE]))
        input_actions = [(os.POSIX_SPAWN_DUP2, unwritten_input, 0)]
        running.add(os.posix_spawn(SHELL[0], SHELL, os.environ, file_actions=input_actions, setsigdef=[signal.SIGPIPE]))
        ended = False
        while not ended and not signals:
            for pid in tuple(running):
                done, state = os.waitpid(pid, os.WNOHANG)
                if done:
                    running.discard(pid)
                    status, ended = state, True
                    break
            else:
                time.sleep(POLL_SECONDS)
    finally:
        stop(running)
        os.close(unwritten_input)
        os.close(held_open)
    if signals:
        return 128 + signals[0]
    code = os.waitstatus_to_exitcode(status)
    return code if code >= 0 else 128 - code


if __name__ == "__main__":
    sys.exit(main())
