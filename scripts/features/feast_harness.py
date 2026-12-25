"""The small harness of the Feast cases: a checker that records named verdicts, the case runner and the JSON report (no values, only names and verdicts)."""

from __future__ import annotations

import contextlib
import json
import sys
import threading
import time
import traceback
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast
from unittest import mock

from scripts.features.publication_reads import REPO_ROOT, ReadError

REPORT_ROOT = REPO_ROOT / "data/e2e/feast_cases"


def fake_module(name: str, **attributes: Any) -> ModuleType:
    """A stand-in module with the given attributes, for ``unittest.mock.patch.dict(sys.modules, ...)``."""
    module = ModuleType(name)
    for key, value in attributes.items():
        setattr(module, key, value)
    return module


@dataclass
class Checker:
    """The checks of one case: a name and a verdict each; the names say what a failure means."""

    results: list[tuple[str, bool]] = field(default_factory=list)

    def check(self, name: str, condition: bool) -> None:
        self.results.append((name, bool(condition)))

    def refused(self, name: str, call: Callable[..., object], contains: str, *arguments: Any, **options: Any) -> str:
        """Record whether ``call(*arguments, **options)`` raised a ReadError whose message holds ``contains``; returns the message ('' when none)."""
        try:
            call(*arguments, **options)
        except ReadError as error:
            self.results.append((name, contains in str(error)))
            return str(error)
        except Exception as error:
            self.results.append((f"{name} (raised {type(error).__name__} instead of a refusal)", False))
            return ""
        self.results.append((f"{name} (nothing was refused)", False))
        return ""


STOP_SECONDS = 5.0


def stop_worker(c: Checker, label: str, worker: threading.Thread, abort: Callable[[], None], timeout: float) -> None:
    """Join a client worker for ``timeout`` seconds, then close what it waits on and join again.

    A worker that is still running at the deadline fails the first check. ``abort`` closes the connections the worker waits on, so it ends with an error;
    the second check fails only if it is still running ``STOP_SECONDS`` later. A thread cannot be cancelled, so only these two checks make that visible.
    """
    worker.join(timeout=timeout)
    ended = not worker.is_alive()
    if not ended:
        abort()
        worker.join(timeout=STOP_SECONDS)
    c.check(f"{label} ends within {timeout:g} s", ended)
    c.check(f"{label} is stopped", not worker.is_alive())


def settle_threads(c: Checker, label: str, before: set[threading.Thread], timeout: float = STOP_SECONDS) -> None:
    """Join every thread started since ``before`` for ``timeout`` seconds in all; the check fails, naming them, for each one still running."""
    deadline = time.monotonic() + timeout
    for thread in set(threading.enumerate()) - before:
        thread.join(max(0.0, deadline - time.monotonic()))
    alive = sorted(thread.name for thread in set(threading.enumerate()) - before)
    c.check(f"{label} leaves no thread running" + (f" ({', '.join(alive)} still runs)" if alive else ""), not alive)


@contextlib.contextmanager
def thread_crashes() -> Iterator[list[tuple[str, str]]]:
    """Keep the end of each thread that an exception ends while the block runs, whoever started the thread and whether something joins it or not: a line with
    the name of the thread, and the traceback. ``SystemExit`` counts as well, which Python passes over in a thread."""
    found: list[tuple[str, str]] = []

    def keep(crash: threading.ExceptHookArgs) -> None:
        error = cast(BaseException, crash.exc_value)
        name = "without a name" if crash.thread is None else crash.thread.name
        found.append((f"the thread {name} ended with an unexpected {site(error)}", "".join(traceback.format_exception(error))))

    with mock.patch.object(threading, "excepthook", keep):
        yield found


def site(error: BaseException) -> str:
    """The type of the error and the innermost project frame that it came from."""
    frames = traceback.extract_tb(error.__traceback__)
    own = [frame for frame in frames if "scripts/features/" in frame.filename]
    frame = (own or frames)[-1]
    return f"{type(error).__name__} at {Path(frame.filename).name}:{frame.lineno}"


def run_cases(cases: dict[str, tuple[Callable[[Checker], None], str]], selected: Sequence[str], *, watch_threads: bool = False) -> dict[str, Any]:
    """Run the selected cases (all when none is named); an unexpected exception fails the case, names the innermost project frame and keeps its traceback.

    With ``watch_threads`` an exception that ends a thread fails the case that runs then, and so does a ``SystemExit`` of the case itself. A thread that
    crashes after its case ended fails the next case, under the name of the thread."""
    if not watch_threads:
        return run_selected(cases, selected, Exception, [])
    with thread_crashes() as crashed:
        return run_selected(cases, selected, (Exception, SystemExit), crashed)


def run_selected(
    cases: dict[str, tuple[Callable[[Checker], None], str]],
    selected: Sequence[str],
    unexpected: type[Exception] | tuple[type[BaseException], ...],
    crashed: list[tuple[str, str]],
) -> dict[str, Any]:
    names = list(selected) or list(cases)
    unknown = [name for name in names if name not in cases]
    if unknown:
        raise SystemExit(f"unknown cases: {', '.join(unknown)}; known: {', '.join(cases)}")
    results = []
    for name in names:
        function, modes = cases[name]
        checker = Checker()
        started = time.monotonic()
        details = ""
        try:
            function(checker)
        except unexpected as error:
            checker.results.append((f"the case ended with an unexpected {site(error)}", False))
            # Local evidence only: the cases hold no secrets, and the full traceback is the only way to find the cause of a failure inside an image run.
            details = traceback.format_exc()
            sys.stderr.write(f"--- traceback of case {name}\n{details}")
        while crashed:
            crash, trace = crashed.pop(0)
            checker.results.append((crash, False))
            details += trace
            sys.stderr.write(f"--- traceback of a thread in case {name}\n{trace}")
        failed = [check for check, passed in checker.results if not passed]
        results.append(
            {
                "case": name,
                "failure_modes": modes.split(),
                "verdict": "pass" if checker.results and not failed else "fail",
                "checks": len(checker.results),
                "failed": failed,
                "seconds": round(time.monotonic() - started, 3),
                **({"traceback": details} if details else {}),
            }
        )
    return {"cases": results, "verdict": "pass" if all(item["verdict"] == "pass" for item in results) else "fail"}


def write_report(part: str, report: dict[str, Any], report_dir: Path | None) -> Path:
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    folder = report_dir if report_dir is not None else REPORT_ROOT / stamp
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"report_{part}.json"
    path.write_text(json.dumps({"part": part, "generated_at": stamp, **report}, indent=2, sort_keys=True) + "\n")
    return path


@contextlib.contextmanager
def fake_redis_modules(calls: list[dict[str, Any]]) -> Iterator[None]:
    """Replace ``redis``, ``redis.retry`` and ``redis.backoff`` by recorders of how a client is built (the real module is only in the image)."""

    def build_client(**options: Any) -> Any:
        calls.append(options)
        return SimpleNamespace(**options)

    modules = {
        "redis": fake_module("redis", Redis=build_client),
        "redis.retry": fake_module("redis.retry", Retry=lambda backoff, retries: SimpleNamespace(backoff=backoff, retries=retries)),
        "redis.backoff": fake_module("redis.backoff", NoBackoff=lambda: SimpleNamespace(kind="no backoff")),
    }
    with mock.patch.dict(sys.modules, modules):
        yield
