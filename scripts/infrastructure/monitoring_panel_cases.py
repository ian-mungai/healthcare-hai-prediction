"""Cases for the panel data check: a stand-in Prometheus on loopback answers each query, and each planted defect must be reported with its own message.

The stand-in answers ``/api/v1/query`` with a sample, an empty vector, a NaN sample, an error status or after a delay, chosen per expression. No AWS service is
contacted and no container starts. Every stand-in server is closed before its case returns.
"""

from __future__ import annotations

import json
import tempfile
import threading
import time
from collections.abc import Callable, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from scripts.infrastructure import monitoring_panels

REPO_ROOT = Path(__file__).resolve().parents[2]
SAMPLE = "1"


class StandIn:
    """A loopback Prometheus. ``modes`` maps an exact expression to ``empty``, ``nan``, ``error`` or ``slow``, or to a list of the label sets that it answers.
    Any other expression returns one sample."""

    def __init__(self, modes: Mapping[str, Any] | None = None, delay: float = 0.0) -> None:
        self.modes = dict(modes or {})
        self.delay = delay
        self.queries: list[str] = []
        self.times: list[str] = []
        stand_in = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                parsed = urlparse(self.path)
                expression = parse_qs(parsed.query).get("query", [""])[0]
                stand_in.queries.append(expression)
                stand_in.times.append(parse_qs(parsed.query).get("time", [""])[0])
                mode = stand_in.modes.get(expression, "sample")
                body: dict[str, Any]
                if mode == "slow":
                    time.sleep(stand_in.delay)
                if parsed.path != "/api/v1/query" or mode == "error":
                    body = {"status": "error", "errorType": "bad_data", "error": "parse error"}
                elif isinstance(mode, list):
                    result = [{"metric": labels, "value": [0, SAMPLE]} for labels in mode]
                    body = {"status": "success", "data": {"resultType": "vector", "result": result}}
                elif mode == "empty":
                    body = {"status": "success", "data": {"resultType": "vector", "result": []}}
                else:
                    value = "NaN" if mode == "nan" else SAMPLE
                    body = {"status": "success", "data": {"resultType": "vector", "result": [{"metric": {}, "value": [0, value]}]}}
                payload = json.dumps(body).encode()
                self.send_response(200 if body["status"] == "success" else 400)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def __enter__(self) -> StandIn:
        self.thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)


def tree(scratch: Path, panels: list[dict[str, Any]], allowed: object | None = None) -> Path:
    """A scratch repository root with one dashboard holding ``panels`` and, when given, the allowance file."""
    folder = scratch / "monitoring/grafana/dashboards"
    folder.mkdir(parents=True)
    (folder / "demo.json").write_text(json.dumps({"uid": "demo", "title": "Demo", "panels": panels}), encoding="utf-8")
    if allowed is not None:
        (scratch / monitoring_panels.ALLOWED).write_text(json.dumps(allowed), encoding="utf-8")
    return scratch


def panel(title: str, *expressions: str, kind: str = "timeseries") -> dict[str, Any]:
    return {"type": kind, "title": title, "targets": [{"refId": chr(65 + index), "expr": expression} for index, expression in enumerate(expressions)]}


PANELS = [panel("Up", "up"), panel("Rate", "rate(hai_x_total[$__rate_interval])"), {"type": "row", "title": "Row", "panels": []}]


def run(root: Path, stand_in: StandIn, **options: Any) -> list[str]:
    return monitoring_panels.check(root, stand_in.url, **options)


def committed_dashboards_pass_except_the_allowed_empty_ones(root: Path) -> dict[str, bool]:
    """Every committed panel target is queried, and the tracked allowance file is valid when the server answers every expression."""
    allowed = {(entry["dashboard"], entry["panel"]) for entry in json.loads((root / monitoring_panels.ALLOWED).read_text(encoding="utf-8"))["allowed"]}
    found = monitoring_panels.panels(root)
    empty = {monitoring_panels.resolved(target.expression): "empty" for target in found if (target.dashboard, target.title) in allowed}
    with StandIn(empty) as stand_in:
        problems = monitoring_panels.check(root, stand_in.url)
    return {
        "every allowed panel names a real panel of a committed dashboard": allowed <= {(target.dashboard, target.title) for target in found},
        "the committed dashboards have no problem": problems == [],
        "every committed target was queried": len(stand_in.queries) >= len(found) > 0,
    }


def every_panel_has_data(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn() as stand_in:
        problems = run(tree(Path(scratch), PANELS), stand_in)
    return {"no problem when every query returns a sample": problems == [], "the row panel is not queried": len(stand_in.queries) == 2}


def empty_result_is_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"up": "empty"}) as stand_in:
        problems = run(tree(Path(scratch), PANELS), stand_in)
    return {
        "the empty panel is named with its dashboard and expression": any("demo.json" in p and "'Up'" in p and "no data" in p and "up" in p for p in problems),
        "the other panel is not": len(problems) == 1,
    }


def nan_result_is_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"up": "nan"}) as stand_in:
        problems = run(tree(Path(scratch), PANELS), stand_in)
    return {"a NaN sample counts as no data": any("'Up'" in p and "no data" in p for p in problems)}


def second_target_empty_is_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"b_metric": "empty"}) as stand_in:
        problems = run(tree(Path(scratch), [panel("Pair", "a_metric", "b_metric")]), stand_in)
    return {"each target of a panel must have data": len(problems) == 1 and "b_metric" in problems[0] and "target B" in problems[0]}


def grafana_interval_variables_are_replaced(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn() as stand_in:
        problems = run(tree(Path(scratch), PANELS), stand_in)
    return {
        "the rate interval is sent as five minutes": "rate(hai_x_total[5m])" in stand_in.queries,
        "no problem is reported for the variable": problems == [],
    }


def other_variable_is_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn() as stand_in:
        problems = run(tree(Path(scratch), [panel("Var", 'up{job="$job"}')]), stand_in)
    return {"an unresolved dashboard variable is reported": any("$job" in p and "variable" in p for p in problems), "it is not sent": stand_in.queries == []}


def server_error_is_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"up": "error"}) as stand_in:
        problems = run(tree(Path(scratch), PANELS), stand_in)
    return {"a query Prometheus refuses names the panel and the error": any("'Up'" in p and "bad_data" in p for p in problems)}


def unreachable_prometheus_is_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch:
        with StandIn() as stand_in:
            url = stand_in.url
        problems = monitoring_panels.check(tree(Path(scratch), PANELS), url, request_timeout=2.0)
    return {"a closed port is one problem naming the server": len(problems) == 1 and "unreachable" in problems[0] and url in problems[0]}


def deadline_is_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"up": "slow"}, delay=1.5) as stand_in:
        started = time.monotonic()
        problems = run(tree(Path(scratch), [panel("Slow", "up"), panel("After", "other")]), stand_in, request_timeout=5.0, deadline=1.0)
        elapsed = time.monotonic() - started
    return {
        "the deadline is reported with the panels left unchecked": any("deadline" in p and "0 of 2" in p for p in problems),
        "the check ends soon after the deadline": elapsed < 4.0,
    }


def allowed_empty_panel_passes_with_its_reason(root: Path) -> dict[str, bool]:
    allowed = {"allowed": [{"dashboard": "demo.json", "panel": "Up", "reason": "no traffic before the first prediction"}]}
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"up": "empty"}) as stand_in:
        problems = run(tree(Path(scratch), PANELS, allowed), stand_in)
    return {"a reviewed empty panel is not a problem": problems == []}


def allowance_for_a_missing_panel_is_reported(root: Path) -> dict[str, bool]:
    allowed = {"allowed": [{"dashboard": "demo.json", "panel": "Gone", "reason": "was removed"}]}
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn() as stand_in:
        problems = run(tree(Path(scratch), PANELS, allowed), stand_in)
    return {"an allowance that matches no panel is reported": any("Gone" in p and "no panel" in p for p in problems)}


def allowance_for_a_panel_with_data_is_reported(root: Path) -> dict[str, bool]:
    allowed = {"allowed": [{"dashboard": "demo.json", "panel": "Up", "reason": "no traffic"}]}
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn() as stand_in:
        problems = run(tree(Path(scratch), PANELS, allowed), stand_in)
    return {"a stale allowance is reported so the list stays honest": any("'Up'" in p and "has data" in p and "remove" in p for p in problems)}


def allowance_without_a_reason_is_reported(root: Path) -> dict[str, bool]:
    allowed = {"allowed": [{"dashboard": "demo.json", "panel": "Up", "reason": " "}]}
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"up": "empty"}) as stand_in:
        problems = run(tree(Path(scratch), PANELS, allowed), stand_in)
    return {"an allowance needs a reason": any("reason" in p for p in problems), "the panel still counts as empty": any("no data" in p for p in problems)}


def allowance_file_is_not_valid_is_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn() as stand_in:
        problems = run(tree(Path(scratch), PANELS, ["not", "an", "object"]), stand_in)
    return {"a malformed allowance file is reported": any(monitoring_panels.ALLOWED in p for p in problems)}


def dashboards_without_targets_are_reported(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn() as stand_in:
        problems = run(tree(Path(scratch), [{"type": "row", "title": "Row", "panels": []}]), stand_in)
    return {"no panel to check is a problem, not a pass": any("no panel" in p for p in problems)}


def command_exit_codes(root: Path) -> dict[str, bool]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch:
        folder = tree(Path(scratch), PANELS)
        with StandIn({"up": "empty"}) as stand_in:
            empty = monitoring_panels.main(["--url", stand_in.url, "--root", str(folder), "--no-report"])
            stand_in.modes.clear()
            full = monitoring_panels.main(["--url", stand_in.url, "--root", str(folder), "--no-report"])
            url = stand_in.url
        dead = monitoring_panels.main(["--url", url, "--root", str(folder), "--no-report", "--request-timeout", "2"])
    return {"an empty panel exits 1": empty == 1, "a full set exits 0": full == 0, "an unreachable server exits 2": dead == 2}


def scoped_entries(scope: list[str]) -> dict[str, Any]:
    """The allowance of a promote panel: all targets empty on a host that has run nothing, and the named targets empty beside a populated one."""
    base = {"dashboard": "demo.json", "panel": "Promote"}
    return {
        "allowed": [
            {**base, "reason": "Empty until the first run.", "when_panel_empty": True},
            {**base, "reason": "These lines stay empty beside a populated latest result.", "targets": scope},
        ]
    }


PROMOTE = [panel("Promote", "result_metric", "attempt_metric", "last_metric")]


def scoped_allowance_rejects_an_empty_latest_attempt(root: Path) -> dict[str, bool]:
    """The result is populated and the last reported line is empty: fine. The latest attempt line is empty beside a populated result: rejected."""
    allowed = scoped_entries(["A", "C"])
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"last_metric": "empty"}) as stand_in:
        beside = run(tree(Path(scratch), PROMOTE, allowed), stand_in)
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"attempt_metric": "empty", "last_metric": "empty"}) as stand_in:
        missing = run(tree(Path(scratch), PROMOTE, allowed), stand_in)
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"result_metric": "empty"}) as stand_in:
        refused = run(tree(Path(scratch), PROMOTE, allowed), stand_in)
    return {
        "an empty last reported line beside a populated result passes": beside == [],
        "an empty latest attempt line beside a populated result is rejected": len(missing) == 1 and "target B has no data" in missing[0],
        "an empty result beside a populated latest attempt passes": refused == [],
    }


def scoped_allowance_lets_a_host_without_runs_pass(root: Path) -> dict[str, bool]:
    allowed = scoped_entries(["A", "C"])
    modes = {"result_metric": "empty", "attempt_metric": "empty", "last_metric": "empty"}
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn(modes) as stand_in:
        problems = run(tree(Path(scratch), PROMOTE, allowed), stand_in)
    return {"every target empty passes on the whole-panel entry": problems == []}


def duplicate_allowance_is_reported(root: Path) -> dict[str, bool]:
    entry = {"dashboard": "demo.json", "panel": "Up", "reason": "no traffic"}
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn({"up": "empty"}) as stand_in:
        problems = run(tree(Path(scratch), PANELS, {"allowed": [entry, {**entry, "reason": "another reason"}]}), stand_in)
    return {"a second allowance with the same scope is reported, not allowed to overwrite the first": any("twice" in p and "'Up'" in p for p in problems)}


def committed_allowance_has_no_duplicate_scope(root: Path) -> dict[str, bool]:
    entries = json.loads((root / monitoring_panels.ALLOWED).read_text(encoding="utf-8"))["allowed"]
    keys = [(e["dashboard"], e["panel"], tuple(e.get("targets", [])), bool(e.get("when_panel_empty"))) for e in entries]
    return {"no two entries share a panel and a scope": len(keys) == len(set(keys))}


def committed_promote_panels_reject_an_empty_latest_attempt(root: Path) -> dict[str, bool]:
    """On the committed canary panel, an empty last reported line passes and an empty latest finished attempt line is rejected."""
    found = [t for t in monitoring_panels.panels(root) if t.dashboard == "hai_models.json" and t.title == "Canary decision, by HAI type"]
    by_ref = {t.ref: monitoring_panels.resolved(t.expression) for t in found}
    with StandIn({by_ref["D"]: "empty"}) as stand_in:
        beside = [p for p in monitoring_panels.check(root, stand_in.url) if "Canary" in p]
    with StandIn({by_ref["C"]: "empty"}) as stand_in:
        missing = [p for p in monitoring_panels.check(root, stand_in.url) if "Canary" in p]
    return {
        "the canary panel has the result, the attempt and the last reported targets": sorted(by_ref) == ["A", "C", "D"],
        "an empty last reported line passes": beside == [],
        "an empty latest finished attempt line is rejected": len(missing) == 1 and "target C has no data" in missing[0],
    }


ATTEMPT: dict[str, Any] = {
    "dashboard": "demo.json",
    "panel": "Promote",
    "targets": ["A", "C"],
    "reason": "These lines stay empty beside a populated attempt line.",
}
WHOLE: dict[str, Any] = {"dashboard": "demo.json", "panel": "Promote", "when_panel_empty": True, "reason": "Empty until the first run."}


def attempt_rules(extra: dict[str, Any] | None = None) -> dict[str, Any]:
    """The allowance of a promote panel whose B line is the latest finished attempt, which needs the A line for every succeeded type."""
    return {"allowed": [WHOLE, {**ATTEMPT, "attempt": "B", "needs": ["A"], **(extra or {})}]}


def answers(a: list[dict[str, str]] | str, b: list[dict[str, str]] | str, c: list[dict[str, str]] | str = "empty") -> dict[str, Any]:
    return {"result_metric": a, "attempt_metric": b, "last_metric": c}


def problems_of(allowed: object, modes: dict[str, Any]) -> list[str]:
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn(modes) as stand_in:
        return run(tree(Path(scratch), PROMOTE, allowed), stand_in)


def a_succeeded_attempt_needs_its_result(root: Path) -> dict[str, bool]:
    """Each HAI type with a succeeded attempt must show its result; a refused attempt may show none."""
    won = {"job_type": "HAI_2", "outcome": "succeeded"}
    refused = {"job_type": "HAI_2", "outcome": "failed"}
    both = [{"job_type": "HAI_1", "outcome": "succeeded"}, won]
    gap = problems_of(attempt_rules(), answers("empty", [won]))
    other_type = problems_of(attempt_rules(), answers([{"hai_type": "HAI_1"}], [won]))
    return {
        "a succeeded attempt with no result is rejected": len(gap) == 1 and "HAI_2" in gap[0],
        "a result of another HAI type does not satisfy it": len(other_type) == 1 and "HAI_2" in other_type[0],
        "a result of the same type satisfies it": problems_of(attempt_rules(), answers([{"hai_type": "HAI_2"}], [won])) == [],
        "a refused attempt may show no result": problems_of(attempt_rules(), answers("empty", [refused])) == [],
        "every succeeded type is judged": len(problems_of(attempt_rules(), answers([{"hai_type": "HAI_1"}], both))) == 1,
    }


def recurring_allowances_are_not_stale_in_a_mixed_state(root: Path) -> dict[str, bool]:
    """One snapshot with a result for one type and a retained line for another has data in every target and keeps both recurring entries."""
    modes = answers(
        [{"hai_type": "HAI_2"}], [{"job_type": "HAI_1", "outcome": "failed"}, {"job_type": "HAI_2", "outcome": "succeeded"}], [{"hai_type": "HAI_1"}]
    )
    return {"a whole-panel entry that holds only while the panel is empty is not stale": problems_of(attempt_rules(), modes) == []}


def a_malformed_allowance_is_rejected_and_widens_nothing(root: Path) -> dict[str, bool]:
    modes = answers("empty", [{"job_type": "HAI_1", "outcome": "failed"}], "empty")
    found = {}
    broken: dict[str, dict[str, Any]] = {
        "a text where the targets belong": {"targets": "A,C"},
        "an empty target list": {"targets": []},
        "a target that is no text": {"targets": ["A", 3]},
        "a text where the flag belongs": {"when_panel_empty": "yes"},
        "an unknown key": {"scope": "A"},
        "a target the panel lacks": {"targets": ["A", "Z"]},
        "an attempt that names nothing": {"attempt": "", "needs": ["A"]},
        "an attempt that is blank": {"attempt": " ", "needs": ["A"]},
        "an attempt that the panel lacks": {"attempt": "Z", "needs": ["A"]},
        "a needed result that the panel lacks": {"attempt": "B", "needs": ["Z"]},
    }
    for name, extra in broken.items():
        problems = problems_of({"allowed": [WHOLE, {**ATTEMPT, **extra}]}, modes)
        found[f"{name} is reported"] = any("allowance for 'Promote'" in p for p in problems)
        found[f"{name} widens nothing"] = any("target A has no data" in p for p in problems)
    return found


def a_redundant_scope_is_reported(root: Path) -> dict[str, bool]:
    modes = answers([{"hai_type": "HAI_1"}], [{"job_type": "HAI_1", "outcome": "succeeded"}], "empty")
    redundant = problems_of({"allowed": [WHOLE, ATTEMPT, {**ATTEMPT, "targets": ["A"]}]}, modes)
    distinct = problems_of({"allowed": [WHOLE, ATTEMPT, {**ATTEMPT, "targets": ["B"]}]}, modes)
    return {
        "a scope inside another scope is reported": any("redundant" in p for p in redundant),
        "a scope with another target is not": not any("redundant" in p for p in distinct),
    }


def a_succeeded_attempt_without_its_result_is_not_allowed_in_the_report(root: Path) -> dict[str, bool]:
    modes = answers("empty", [{"job_type": "HAI_1", "outcome": "succeeded"}], "empty")
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn(modes) as stand_in:
        folder = tree(Path(scratch), PROMOTE, attempt_rules())
        problems, _, report = monitoring_panels.run_check(folder, stand_in.url, 5.0, 30.0)
    allowed = {item["ref"]: item["allowed"] for item in report["targets"]}
    return {
        "the check rejects the missing result": any("HAI_1" in p for p in problems),
        "the report does not mark the required result allowed": allowed["A"] is False,
        "the report marks the last reported line allowed": allowed["C"] is True,
    }


def every_target_of_a_run_is_asked_at_one_moment(root: Path) -> dict[str, bool]:
    """A scrape between two queries must not give one target a newer snapshot than another."""
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn() as stand_in:
        run(tree(Path(scratch), PROMOTE + PANELS), stand_in)
    return {
        "every query carries an evaluation time": len(stand_in.times) == len(stand_in.queries) >= 4 and all(stand_in.times),
        "the time is the same for every query": len(set(stand_in.times)) == 1,
        "the time is a number": all(float(value) > 0 for value in stand_in.times),
    }


def the_report_allows_only_what_the_check_allows(root: Path) -> dict[str, bool]:
    modes = answers([{"hai_type": "HAI_1"}], "empty", "empty")
    with tempfile.TemporaryDirectory(prefix="panel_case_") as scratch, StandIn(modes) as stand_in:
        folder = tree(Path(scratch), PROMOTE, {"allowed": [WHOLE, ATTEMPT]})
        _, _, report = monitoring_panels.run_check(folder, stand_in.url, 5.0, 30.0)
    allowed = {item["ref"]: item["allowed"] for item in report["targets"]}
    return {"the target that the check rejects is not marked allowed": allowed == {"A": True, "B": False, "C": True}}


CASES: dict[str, Callable[[Path], dict[str, bool]]] = {
    "panel_committed_dashboards_pass_except_the_allowed_empty_ones": committed_dashboards_pass_except_the_allowed_empty_ones,
    "panel_every_panel_has_data": every_panel_has_data,
    "panel_empty_result_is_reported": empty_result_is_reported,
    "panel_nan_result_is_reported": nan_result_is_reported,
    "panel_second_target_empty_is_reported": second_target_empty_is_reported,
    "panel_grafana_interval_variables_are_replaced": grafana_interval_variables_are_replaced,
    "panel_other_variable_is_reported": other_variable_is_reported,
    "panel_server_error_is_reported": server_error_is_reported,
    "panel_unreachable_prometheus_is_reported": unreachable_prometheus_is_reported,
    "panel_deadline_is_reported": deadline_is_reported,
    "panel_allowed_empty_panel_passes_with_its_reason": allowed_empty_panel_passes_with_its_reason,
    "panel_allowance_for_a_missing_panel_is_reported": allowance_for_a_missing_panel_is_reported,
    "panel_allowance_for_a_panel_with_data_is_reported": allowance_for_a_panel_with_data_is_reported,
    "panel_allowance_without_a_reason_is_reported": allowance_without_a_reason_is_reported,
    "panel_a_succeeded_attempt_needs_its_result": a_succeeded_attempt_needs_its_result,
    "panel_recurring_allowances_are_not_stale_in_a_mixed_state": recurring_allowances_are_not_stale_in_a_mixed_state,
    "panel_a_malformed_allowance_is_rejected_and_widens_nothing": a_malformed_allowance_is_rejected_and_widens_nothing,
    "panel_a_redundant_scope_is_reported": a_redundant_scope_is_reported,
    "panel_a_succeeded_attempt_without_its_result_is_not_allowed_in_the_report": a_succeeded_attempt_without_its_result_is_not_allowed_in_the_report,
    "panel_every_target_of_a_run_is_asked_at_one_moment": every_target_of_a_run_is_asked_at_one_moment,
    "panel_the_report_allows_only_what_the_check_allows": the_report_allows_only_what_the_check_allows,
    "panel_scoped_allowance_rejects_an_empty_latest_attempt": scoped_allowance_rejects_an_empty_latest_attempt,
    "panel_scoped_allowance_lets_a_host_without_runs_pass": scoped_allowance_lets_a_host_without_runs_pass,
    "panel_duplicate_allowance_is_reported": duplicate_allowance_is_reported,
    "panel_committed_allowance_has_no_duplicate_scope": committed_allowance_has_no_duplicate_scope,
    "panel_committed_promote_panels_reject_an_empty_latest_attempt": committed_promote_panels_reject_an_empty_latest_attempt,
    "panel_allowance_file_is_not_valid_is_reported": allowance_file_is_not_valid_is_reported,
    "panel_dashboards_without_targets_are_reported": dashboards_without_targets_are_reported,
    "panel_command_exit_codes": command_exit_codes,
}
