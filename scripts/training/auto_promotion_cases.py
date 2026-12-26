"""Synthetic cases for automatic promotion: the plan from a research record, the canary checks, the release of held online data and the owner notice."""

from __future__ import annotations

import hashlib
import io
import json
import math
import os
from collections import Counter
from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from orchestration import training_contract
from scripts.training import auto_promotion
from scripts.training.lane_b_cases import Cases, require

RUN = "promote_clabsi_1234abcd"
VERSION = "4"
STABLE = "9"
RESEARCH_RUN = "research_1234abcd"
DEPLOYMENT = "canary_deploy_clabsi_1234abcd"  # the canary deployment of RESEARCH_RUN for HAI_1, written out so that the cases do not derive it as the code does


def canary_side(key: str, hai_type: str = "HAI_1", deployment_id: str = DEPLOYMENT) -> bool:
    """True when the hospital-window falls in the 10 percent share of the canary: its hash is one of the first 1,000 of 10,000 buckets."""
    ccn, year = key.split(":")
    return int.from_bytes(hashlib.sha256(f"{deployment_id}|{hai_type}|{ccn}|{year}".encode()).digest()[:8], "big") % 10_000 < 1_000


def sided_rows(canary: int, stable: int) -> dict[str, float]:
    """Synthetic offline predictions of ``canary`` hospital-windows of the canary's share and ``stable`` of the other one."""
    keys = [f"{index:06d}:2023" for index in range(20 * (canary + stable))]
    chosen = [key for key in keys if canary_side(key)][:canary] + [key for key in keys if not canary_side(key)][:stable]
    return {key: 0.5 + index / 1000 for index, key in enumerate(chosen)}


OFFLINE = sided_rows(40, 60)
RESEARCH: dict[str, Any] = {
    "schema": 1,
    "hai_type": "HAI_1",
    "base_run": "features_5678abcd",
    "runs": {"m2": RUN},
    "promotion": {
        "registered_model": "hai_model_HAI_1",
        "candidates": [],
        "challenger": {"model": "m2", "version": VERSION, "verdict": "pass", "source_run": "mlrun4"},
        "production_version": STABLE,
        "challenger_predictions": OFFLINE,
    },
}


class ModelApi:
    """The model API as the replay sees it, on a clock of its own. It splits the record's rows as a 10 percent canary of ``RESEARCH_RUN`` does.

    ``hook`` answers or changes the state before a request is answered, and ``alter`` changes an answer the way a faulty API would."""

    def __init__(self, record: dict[str, Any]) -> None:
        promotion = record["promotion"]
        self.offline: dict[str, float] = promotion["challenger_predictions"]
        self.hai_type, self.version = record["hai_type"], str(promotion["challenger"]["version"])
        self.served = {"deployment_id": DEPLOYMENT, "stable": promotion["production_version"], "candidate": self.version}
        self.now, self.up, self.canary_live = 0.0, True, True
        self.sent: list[str] = []
        self.opened: list[tuple[str, str]] = []
        self.hook: Callable[[int], tuple[int, Any] | None] = lambda number: None
        self.alter: Callable[[dict[str, Any]], dict[str, Any]] = lambda body: body

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def health(self, timeout: float) -> dict[str, Any]:
        if not self.up:
            raise ConnectionRefusedError("synthetic")
        return {self.hai_type: dict(self.served)}

    def send(self, payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], dict[str, Any]]:
        self.now += 0.05
        if not self.up:
            raise ConnectionRefusedError("synthetic")
        key = f"{payload['ccn']}:{payload['window_year']}"
        if key not in self.offline:
            return 404, {}, {"error": "hospital_window_not_found"}
        self.sent.append(key)
        found = self.hook(len(self.sent))
        if found is not None:
            return found[0], {}, found[1]
        if self.canary_live and canary_side(key, self.hai_type):
            side = {"served_by": "canary", "prediction": self.offline[key], "model_version": self.version}
        else:
            side = {"served_by": "stable", "prediction": 0.9, "model_version": self.served["stable"]}
        return 200, {}, self.alter({**payload, **side, "fallback": False})

    def clients(self, url: str, key: str) -> tuple[Any, Any]:
        self.opened.append((url, key))
        return self.send, self.health


def replayed(record: dict[str, Any], prepare: Callable[[ModelApi], None] = lambda api: None) -> dict[str, Any]:
    """The report that the automatic replay of the canary phase writes for the record against the stand-in API, as it reads back from the store."""
    from scripts.serving import replay

    api = ModelApi(record)
    prepare(api)
    report = replay.automatic(
        api.send,
        api.health,
        research_run=RESEARCH_RUN,
        hai_type=record["hai_type"],
        candidate_version=str(record["promotion"]["challenger"]["version"]),
        stable_version=record["promotion"]["production_version"],
        deployment_id=DEPLOYMENT,
        offline=record["promotion"]["challenger_predictions"],
        clock=api.monotonic,
        sleep=api.sleep,
    )
    return dict(json.loads(json.dumps(report)))


REPORT = replayed(RESEARCH)
ROWS: list[dict[str, Any]] = REPORT["rows"]


def with_offline(offline: Any, **promotion: Any) -> dict[str, Any]:
    """The research record with other offline predictions of its challenger."""
    return {**RESEARCH, "promotion": {**RESEARCH["promotion"], "challenger_predictions": offline, **promotion}}


def with_rows(rows: list[Any]) -> dict[str, Any]:
    """The passing report with these rows and, when each prediction is a number, the totals that the replay writes for them."""
    from scripts.serving import replay

    counts = {"200": len(rows)}
    report = {**REPORT, "requests": len(rows), "statuses": counts, "attempt_statuses": counts, "rows": rows}
    if any(not isinstance(row, dict) or not ROWS[0].keys() <= row.keys() or math.isnan(replay.number(row["prediction"])) for row in rows):
        return report
    return {**report, **replay.summary("HAI_1", Counter(counts), Counter(counts), rows, [])}


def changed(side: str, /, **fields: Any) -> dict[str, Any]:
    """The passing report with other values in the first row that the side answered, and the totals that follow from them."""
    first = next(index for index, row in enumerate(ROWS) if row["served_by"] == side)
    return with_rows([{**row, **fields} if index == first else row for index, row in enumerate(ROWS)])


def timed(side: str, seconds: Any) -> dict[str, Any]:
    """The passing report with another time of the first request that the side answered, in its attempt and in its total."""
    return changed(side, attempts=[{"status": 200, "seconds": seconds}], elapsed_seconds=seconds)


def registry_of(record: dict[str, Any]) -> SimpleNamespace:
    """A tracking store that holds the record's challenger as the training run registered it; ``tags`` keeps what a judgment writes."""
    challenger = record["promotion"]["challenger"]
    registered = {"model": challenger["model"], "hai_type": record["hai_type"], "base_run": record["base_run"], "source_run_id": challenger["source_run"]}
    version = SimpleNamespace(version=challenger["version"], run_id=challenger["source_run"], tags=registered)
    store = SimpleNamespace(tags={})
    store.set_model_version_tag = lambda name, number, key, value: store.tags.setdefault(number, {}).__setitem__(key, value)
    store.search_model_versions = lambda filter_string="": [version]
    store.get_run = lambda run_id: SimpleNamespace(data=SimpleNamespace(tags={"run_id": RUN}))
    return store


def judged(report: dict[str, Any], record: dict[str, Any] = RESEARCH) -> dict[str, Any]:
    """The decision of the canary phase for a stored report. A hold must leave no tag and a pass must leave them."""
    store = registry_of(record)
    decision: dict[str, Any] = auto_promotion.record_canary(store, record, report, RESEARCH_RUN)
    require(bool(store.tags) == (decision["decision"] == "promote"), f"the tags {store.tags} do not follow the decision {decision}")
    return decision


def refusal(report: dict[str, Any], record: dict[str, Any] = RESEARCH) -> str:
    """The name of the refusal of a stored report, or the decision when it was judged. A refusal must leave no tag."""
    store = registry_of(record)
    try:
        return str(auto_promotion.record_canary(store, record, report, RESEARCH_RUN)["decision"])
    except auto_promotion.CandidateRefused as error:
        require(not store.tags, f"a refused report left tags: {store.tags}")
        return error.code


def _first(served_by: str) -> str:
    """The row key of the first row that the side answered."""
    row = next(row for row in ROWS if row["served_by"] == served_by)
    return f"{row['ccn']}:{row['window_year']}"


def _version(row: dict[str, Any], served_by: str, version: str) -> dict[str, Any]:
    """The row, with another version when the side answered it."""
    return {**row, "model_version": version} if row["served_by"] == served_by else row


def raises(call: Any, message: str) -> None:
    """Require the call to refuse with a message that names the cause."""
    try:
        call()
    except (auto_promotion.PlanRefused, ValueError, RuntimeError) as error:
        require(message in str(error), f"the refusal names another cause: {error}")
    else:
        raise ValueError("the invalid input was accepted")


def command(arguments: list[str]) -> tuple[int, str, str]:
    """Run the command line and return its exit code, standard output and standard error."""
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = auto_promotion.main(arguments)
    return code, out.getvalue(), err.getvalue()


def auto_promotion_cases(cases: Cases, folder: Path) -> None:
    """Plan, judge, release and notify without a service."""
    folder.mkdir(parents=True)

    def plans_canary_and_promotion() -> None:
        result = auto_promotion.plan(RESEARCH)
        require(result["canary"] == {"hai_type": "HAI_1", "deploy_mode": "canary"}, f"canary: {result.get('canary')}")
        require(result["promotion"] == {"hai_type": "HAI_1", "model_version": "4", "promotion_mode": "promote"}, f"promotion: {result.get('promotion')}")

    def plans_nothing_without_a_challenger() -> None:
        record = {**RESEARCH, "promotion": {**RESEARCH["promotion"], "challenger": None}}
        require(auto_promotion.plan(record) == {"hai_type": "HAI_1", "challenger": None}, "a type without a challenger got a plan")

    def refuses_ineligible_challengers() -> None:
        for challenger in ({"model": "m3", "version": "4", "verdict": "pass"}, {"model": "m2", "version": "4", "verdict": "fail:minimum_improvement"}):
            raises(
                lambda challenger=challenger: auto_promotion.plan({**RESEARCH, "promotion": {**RESEARCH["promotion"], "challenger": challenger}}),
                "challenger",
            )
        won = RESEARCH["promotion"]["challenger"]
        for verdict, production in (("pass", {"production_version": None}), ("pass", {}), ("pass_baseline", {"production_version": STABLE})):
            promotion = {key: value for key, value in RESEARCH["promotion"].items() if key != "production_version"}
            record = {**RESEARCH, "promotion": {**promotion, **production, "challenger": {**won, "verdict": verdict}}}
            raises(lambda record=record: auto_promotion.plan(record), f"{verdict} cannot stand beside")
        first = {**RESEARCH["promotion"], "production_version": None, "challenger": {**won, "verdict": "pass_baseline"}}
        require(auto_promotion.plan({**RESEARCH, "promotion": first})["challenger"]["verdict"] == "pass_baseline", "a first champion was refused")

    def canary_passes() -> None:
        require(judged(REPORT) == {"decision": "promote", "failed": []}, f"a clean canary was held: {judged(REPORT)}")

    def canary_holds() -> None:
        for name, report, failed in (
            ("a failed request", {**REPORT, "statuses": {"200": 99, "500": 1}}, ["requests_answered"]),
            ("a slow answer", timed("canary", 5.5), ["within_time_limit"]),
            ("another version as the canary", changed("canary", model_version="5"), ["canary_version"]),
            ("a prediction off by 2e-6", changed("canary", prediction=OFFLINE[_first("canary")] * (1 + 2e-6)), ["predictions_match_offline"]),
            ("a row that fell back", changed("stable", fallback=True), ["no_fallback"]),
            ("a total of 200 answers that is no whole number", {**REPORT, "statuses": {"200": 100.0}}, ["requests_answered"]),
            ("a split that its rows do not have", {**REPORT, "served_by": {"stable": 50, "canary": 50}}, ["requests_answered"]),
            ("versions that its rows do not name", {**REPORT, "model_versions": {VERSION: 100}}, ["requests_answered"]),
            ("a comparison that was not made", {**REPORT, "comparison": {**REPORT["comparison"], "status": "insufficient"}}, ["both_sides_compared"]),
            ("a request that no answer came for", {**REPORT, "unanswered": [{"ccn": "000001"}]}, ["requests_answered"]),
        ):
            require(judged(report) == {"decision": "hold", "failed": failed}, f"{name}: {judged(report)}")
        within = changed("canary", prediction=OFFLINE[_first("canary")] * (1 + 5e-7))
        require(judged(within)["decision"] == "promote", f"a difference of 5e-7 held the canary: {judged(within)}")
        for side, count in (("stable", 60.5), ("canary", 30.5), ("canary", 41), ("stable", 60.0)):
            comparison = {**REPORT["comparison"], side: {**REPORT["comparison"][side], "count": count}}
            found = judged({**REPORT, "comparison": comparison})
            require(found == {"decision": "hold", "failed": ["both_sides_compared"]}, f"a {side} count of {count!r} passed: {found}")
        require(judged(timed("canary", 5.0))["decision"] == "promote", "an answer at exactly the time limit was held")
        for canary, stable in ((29, 60), (40, 29)):
            thin = with_offline(sided_rows(canary, stable))
            report = replayed(thin)
            require(judged(report, thin) == {"decision": "hold", "failed": ["both_sides_compared"]}, f"{canary} and {stable} rows: {judged(report, thin)}")
            claimed = {**report, "comparison": REPORT["comparison"]}
            require(judged(claimed, thin)["failed"] == ["both_sides_compared"], f"{canary} and {stable} rows passed on a comparison that says ok")
        for reason in auto_promotion.STOP_NAMES:
            partial = judged({**REPORT, "stopped": reason})
            require(partial == {"decision": "hold", "failed": ["replay_incomplete"]}, f"a replay that stopped was judged on its rows: {partial}")
        silent = {key: value for key, value in REPORT.items() if key != "stopped"}
        require(judged(silent) == {"decision": "hold", "failed": ["replay_incomplete"]}, "a report that does not say whether it stopped passed")

    def canary_holds_rows_that_are_not_the_chosen_ones() -> None:
        """The rows must be the ones this research run's replay had to send, in its order, whatever the report's own counts say."""
        part = with_offline(dict(list(OFFLINE.items())[:35] + list(OFFLINE.items())[-35:]))
        shorter = replayed(part)
        require(judged(shorter, part)["decision"] == "promote", "the smaller replay does not pass for its own record")
        require(judged(shorter) == {"decision": "hold", "failed": ["rows_complete"]}, f"70 of 100 rows passed: {judged(shorter)}")
        other_window, other_type = changed("stable", window_year=2022), changed("stable", hai_type="HAI_2")
        for name, rows in (
            ("a row twice in place of another", [*ROWS[:-1], ROWS[0]]),
            ("another order", [ROWS[1], ROWS[0], *ROWS[2:]]),
            ("one row more", [*ROWS, ROWS[0]]),
            ("one row less", ROWS[:-1]),
            ("an entry that is no row", [*ROWS, "x"]),
            ("the window of another year", other_window["rows"]),
            ("a row of another type", other_type["rows"]),
            ("a year that is no whole number", [{**ROWS[0], "window_year": 2023.0}, *ROWS[1:]]),
        ):
            found = judged(with_rows(rows))
            require(found == {"decision": "hold", "failed": ["rows_complete"]}, f"{name} passed: {found}")
        filler: Any
        for filler in (None, "x", 7, []):
            for index in (0, len(ROWS) - 1):
                rest = [*ROWS[:index], *ROWS[index + 1 :]]
                for rows in ([*rest, filler], [*rest[:index], filler, *rest[index:]]):
                    found = judged(with_rows(rows))
                    require(found == {"decision": "hold", "failed": ["rows_complete"]}, f"{filler!r} in place of row {index} passed: {found}")

    def canary_holds_a_row_that_the_replay_does_not_write() -> None:
        """A row that is not exactly one the replay writes for its hospital-window holds the canary, whatever else the report says."""
        took = ROWS[0]["elapsed_seconds"]
        once = {"status": 200, "seconds": took}
        for name, fields in (
            ("a request that was retried", {"attempts": [{"status": 429, "seconds": took}, once]}),
            ("two attempts that answered 200", {"attempts": [once, once]}),
            ("an attempt of 6 seconds in a total of less", {"attempts": [{"status": 200, "seconds": 6.0}]}),
            ("a total of 6 seconds for a shorter attempt", {"elapsed_seconds": 6.0}),
            ("a negative time", {"attempts": [{"status": 200, "seconds": -1.0}], "elapsed_seconds": -1.0}),
            ("an attempt with a fault", {"attempts": [{**once, "error": "TimeoutError"}]}),
            ("an attempt whose status is text", {"attempts": [{"status": "200", "seconds": took}]}),
            ("no attempt", {"attempts": []}),
            ("a side that does not exist", {"served_by": "other"}),
            ("a version that is a number", {"model_version": 4}),
            ("no word on the fallback", {"fallback": None}),
            ("a field more", {"note": "x"}),
            ("a hospital number that has no bytes", {"ccn": "\ud800"}),
        ):
            for side in ("stable", "canary"):
                found = judged(changed(side, **fields))
                require(found == {"decision": "hold", "failed": ["rows_complete"]}, f"{name}, {side}: {found}")
        for missing in ROWS[0]:
            found = judged(with_rows([{key: value for key, value in ROWS[0].items() if key != missing}, *ROWS[1:]]))
            require(found == {"decision": "hold", "failed": ["rows_complete"]}, f"a row without {missing}: {found}")

    def a_report_holds_no_text_of_the_api() -> None:
        """Whatever the API answers, the stored report holds only values that the job sent or knew, and the word ``other`` for a value that differs."""
        planted = "synthetic-key-0123456789"

        def names_a_version(api: ModelApi) -> None:
            api.alter = lambda body: {**body, "model_version": planted, "note": planted}

        def names_a_deployment(api: ModelApi) -> None:
            def end(sent: int) -> None:
                if sent == len(OFFLINE):
                    api.served = {**api.served, "deployment_id": planted}

            api.hook = end

        def names_a_window(api: ModelApi) -> None:
            api.alter = lambda body: {**body, "ccn": planted}

        def fails_with_text(api: ModelApi) -> None:
            api.hook = lambda sent: (500, {"error": planted}) if sent == 3 else None

        for name, prepare, failed in (
            ("version", names_a_version, ["canary_version", "stable_version"]),
            ("deployment", names_a_deployment, ["replay_incomplete"]),
            ("window", names_a_window, ["replay_incomplete"]),
            ("error", fails_with_text, ["replay_incomplete"]),
        ):
            report = replayed(RESEARCH, prepare)
            require(planted not in json.dumps(report), f"the report holds the {name} that the API answered")
            require(judged(report) == {"decision": "hold", "failed": failed}, f"{name}: {judged(report)}")
        require({row["model_version"] for row in replayed(RESEARCH, names_a_version)["rows"]} == {"other"}, "another version is not stored as other")
        require(replayed(RESEARCH, names_a_deployment)["deployment_id_after"] == "other", "another deployment is not stored as other")

    def canary_holds_whenever_the_canary_ends_early() -> None:
        """The last row belongs to the canary, so a canary that ends before any request of the replay is held, however few rows are left."""
        require(ROWS[-1]["served_by"] == "canary", "the last row does not belong to the canary")
        for number in range(1, len(ROWS) + 1):

            def ends(api: ModelApi, number: int = number) -> None:
                def end(sent: int) -> None:
                    api.canary_live = sent < number

                api.hook = end

            found = judged(replayed(RESEARCH, ends))
            require(found["decision"] == "hold" and "split_followed" in found["failed"], f"a canary that ended before request {number} passed: {found}")

    def canary_result_names_known_reasons_only() -> None:
        """A stored report with another value as its reason is a hold that can be stored and told to the owner."""
        value: Any
        for value in ("other", 7, float("nan"), [], {"a": 1}, True, ""):
            report = {**REPORT, "stopped": value}
            result = auto_promotion.canary_result(RESEARCH_RUN, RESEARCH, report, judged(report))
            require(result["decision"] == "hold" and result["stopped"] == "unknown", f"the reason {value!r} is stored as {result['stopped']!r}")
            require("names no known reason" in auto_promotion.notice_detail(RESEARCH, result, "held"), f"the notice does not say so for {value!r}")

    def canary_holds_answers_of_the_wrong_side_or_version() -> None:
        """Each row must come from the side that the canary's share gives its hospital-window and name that side's version."""
        for name, report, failed in (
            ("stable rows of another version", with_rows([_version(row, "stable", "1") for row in ROWS]), ["stable_version"]),
            ("one stable row of another version", changed("stable", model_version="1"), ["stable_version"]),
            ("one stable row of the challenger", changed("stable", model_version=VERSION), ["stable_version"]),
            ("a canary row that stable answered", changed("canary", served_by="stable", model_version=STABLE), ["split_followed"]),
        ):
            require(judged(report) == {"decision": "hold", "failed": failed}, f"{name}: {judged(report)}")
        first = _first("stable")
        found = judged(changed("stable", served_by="canary", model_version=VERSION, prediction=OFFLINE[first]))
        require(found == {"decision": "hold", "failed": ["split_followed"]}, f"a stable row that the canary answered: {found}")

    def record_refuses_a_report_of_another_canary() -> None:
        """A report that names another replay than the one this research run had to make is refused by name, with no tag."""
        for name, values, code in (
            ("schema", (1, 3, "2", 2.0, True), "replay_schema_differs"),
            ("hai_type", ("HAI_2",), "replay_type_differs"),
            ("research_run", ("research_0000aaaa",), "replay_run_differs"),
            ("candidate_version", ("77", 4), "replay_version_differs"),
            ("stable_version", ("1", 9), "replay_version_differs"),
            ("deployment_id", ("canary_deploy_clabsi_0000aaaa",), "replay_deployment_differs"),
            ("deployment_id_after", ("canary_deploy_clabsi_0000aaaa", "other"), "replay_deployment_differs"),
        ):
            for value in (*values, None):
                require(refusal({**REPORT, name: value}) == code, f"{name} {value!r}: {refusal({**REPORT, name: value})}, not {code}")
            missing = {key: value for key, value in REPORT.items() if key != name}
            require(refusal(missing) == code, f"no {name}: {refusal(missing)}, not {code}")
        gone = {**REPORT, "stopped": "deployment_changed", "deployment_id_after": None}
        require(refusal(gone) == "hold", f"a replay that stopped because the deployment changed is a hold: {refusal(gone)}")

    def the_local_diagnostic_never_certifies() -> None:
        """A report of the diagnostic replay, with the names of a real run written into it, is refused."""
        from scripts.serving import replay

        api = ModelApi(RESEARCH)
        corpus = [(row["ccn"], row["window_year"]) for row in ROWS]
        report = replay.run(api.send, corpus, "HAI_1", clock=api.monotonic, sleep=api.sleep, deadline_seconds=900.0)
        require(refusal(report) == "replay_schema_differs", f"a diagnostic report was judged: {refusal(report)}")
        named = {**report, "research_run": RESEARCH_RUN, "candidate_version": VERSION}
        require(refusal(named) == "replay_schema_differs", f"a diagnostic report with the names of a run was judged: {refusal(named)}")

    def canary_holds_values_that_are_no_numbers() -> None:
        """A stored value of another kind fails the check that reads it, and never ends the phase with an error."""
        values: tuple[Any, ...] = (None, "0.5", True, float("nan"), float("inf"), 10**400, -(10**400), 1.5e308, [], {})
        for value in values:
            for side in ("canary", "stable"):
                for report in (changed(side, prediction=value), changed(side, elapsed_seconds=value), timed(side, value), changed(side, attempts=value)):
                    found = judged(report)
                    require(found == {"decision": "hold", "failed": ["rows_complete"]}, f"a {side} row with {str(value)[:20]}: {found}")
            offline = with_offline({**OFFLINE, _first("canary"): value})
            require(judged(REPORT, offline)["failed"] == ["predictions_match_offline"], f"an offline prediction {str(value)[:20]} passed")
        for name in ("rows", "statuses", "attempt_statuses", "comparison", "unanswered", "requests", "served_by", "model_versions"):
            for other in (None, "x", 7, [7], 10**400):
                require(judged({**REPORT, name: other})["decision"] == "hold", f"{name} {str(other)[:20]} did not hold the canary")

    def record_binds_the_result_to_the_candidate() -> None:
        store = registry_of(RESEARCH)
        done = auto_promotion.record_canary(store, RESEARCH, REPORT, RESEARCH_RUN)
        require(done["decision"] == "promote", f"a clean canary was held: {done}")
        require(
            store.tags["4"] == {"canary_verdict": "promote", "canary_version": "4", "canary_run": "mlrun4"},
            f"the result is not bound to the version and its run: {store.tags}",
        )
        result = auto_promotion.canary_result(RESEARCH_RUN, RESEARCH, REPORT, done)
        require(result["counts"] == {"requests": 100, "stable": 60, "canary": 40} and result["stopped"] is None, f"the stored result: {result}")
        claimed = auto_promotion.canary_result(RESEARCH_RUN, RESEARCH, {**REPORT, "requests": 7, "served_by": {"stable": 9}}, done)
        require(claimed["counts"] == result["counts"], f"the counts follow the report's own summary, not its rows: {claimed}")
        other = changed("canary", attempts=[])
        unread = auto_promotion.canary_result(RESEARCH_RUN, RESEARCH, other, judged(other))
        require(unread["counts"] is None, f"rows that are not the replay's are counted as answers: {unread}")
        notice = auto_promotion.notice_detail(RESEARCH, unread, "held")
        require("rows_complete" in notice and "It sent" not in notice, f"the notice counts rows that are not the replay's: {notice}")
        bare = auto_promotion.canary_result(RESEARCH_RUN, RESEARCH, {}, {"decision": "hold", "failed": ["replay_incomplete"]})
        require(bare["counts"] == {"requests": 0, "stable": 0, "canary": 0}, f"a report without rows: {bare}")

    def schema_comparison() -> None:
        promoted, online = {"feature_list_sha256": "a" * 64}, {"feature_list_sha256": "a" * 64}
        require(not auto_promotion.schema_changed(promoted, online), "the same feature schema was reported as changed")
        require(auto_promotion.schema_changed(promoted, {"feature_list_sha256": "b" * 64}), "another feature schema was not reported")
        require(auto_promotion.schema_changed(promoted, None), "a model with no online predecessor needs its online data")

    def release_calls_the_feast_command() -> None:
        calls: list[tuple[str, list[str]]] = []

        def stand_in(program: str, args: list[str], **_: Any) -> Any:
            calls.append((program, args))
            return SimpleNamespace(returncode=0, stderr="", stdout='{"feature_set": "m2", "outcome": "not_held", "run_id": "' + RUN + '"}\n')

        with mock.patch.object(auto_promotion, "run_command", side_effect=stand_in):
            outcome = auto_promotion.release("m2", RUN)
        require(len(calls) == 1 and calls[0][1] == ["-m", "scripts.features.online_release", "--model", "m2", "--features-run", RUN], f"calls: {calls}")
        require(outcome == "not_held", f"the release outcome was not returned: {outcome}")
        with mock.patch.object(auto_promotion, "run_command", side_effect=stand_in):
            code, out, _ = command(["release", "--model", "m2", "--features-run", RUN])
        require(code == 0 and json.loads(out) == {"features_run": RUN, "outcome": "not_held", "released": "m2"}, f"release command: {code} {out}")

    def release_failure_is_visible() -> None:
        def failing(program: str, args: list[str], **_: Any) -> Any:
            return SimpleNamespace(returncode=3, stderr="no held run")

        with mock.patch.object(auto_promotion, "run_command", side_effect=failing):
            raises(lambda: auto_promotion.release("m2", RUN), "exit code 3")
            raises(lambda: auto_promotion.release("m7", RUN), "release needs")
            raises(lambda: auto_promotion.release("m2", "latest"), "release needs")

    def notice_reaches_the_topic() -> None:
        sent: list[dict[str, Any]] = []

        def publish(**kwargs: Any) -> dict[str, str]:
            sent.append(kwargs)
            return {"MessageId": "m-1"}

        client = SimpleNamespace(publish=publish)
        require(
            auto_promotion.notify(client, "arn:aws:sns:example-region:example-account:alerts", "HAI_1", "promoted", "m2 version 4", final=True) == "m-1",
            "no message ID",
        )
        require(sent[0]["Subject"] == "Model promoted for CLABSI (HAI_1)" and "m2 version 4" in sent[0]["Message"], f"notice: {sent}")
        raises(lambda: auto_promotion.notify(client, "arn", "HAI_1", "approved", "x", final=True), "outcome")
        require(len(sent) == 1, "a refused notice was sent")

    def notice_says_what_happened() -> None:
        """Each outcome has its own words: promoted means promoted and rolled out, and a promotion whose release or rollout failed never reads as promoted. The
        chain wrote the deployment record and does not ask the API after the rollout, so no text says which version the API serves."""
        canary = {"failed": ["within_time_limit"]}
        unknown = {**RESEARCH, "promotion": {key: value for key, value in RESEARCH["promotion"].items() if key != "production_version"}}
        said = {outcome: auto_promotion.notice_detail(unknown, canary, outcome) for outcome in training_contract.PROMOTION_OUTCOMES}
        record_text = "the deployment record names it alone. After the rollout, the chain did not ask the API which version it serves."
        require(said["promoted"].endswith(record_text), f"promoted: {said['promoted']}")
        require("not finished" in said["promoted_not_rolled_out"] and "earlier deployment" in said["promoted_not_rolled_out"], f"not rolled out: {said}")
        table = json.loads((auto_promotion.job_inputs.ROOT / "config/orchestration/ecs_broker_jobs.json").read_bytes())
        lifetime = f"at most {table['jobs']['serve']['canary_ttl_hours']} hours after"
        for outcome in training_contract.PROMOTION_OUTCOMES:
            text = auto_promotion.promotion_notice("HAI_1", outcome, said[outcome], final=True)[1]
            canary_left = outcome in ("promoted_not_rolled_out", "promotion_unfinished", "held_canary_not_ended")
            require((lifetime in text) is canary_left, f"{outcome}: only an outcome that can leave a canary names its longest lifetime: {text}")
            waiting = auto_promotion.promotion_notice("HAI_1", outcome, said[outcome], final=False)[1]
            require("follows the promotion by itself" in waiting and "one more message" in waiting, f"{outcome}: an open message asks for a hand: {waiting}")
            require("clear" not in waiting and "last message" not in waiting and "last message" in text, f"{outcome}: {waiting} {text}")
        for outcome in ("held", "held_canary_not_ended"):
            require("stays a challenger" in said[outcome] and "within_time_limit" in said[outcome], f"{outcome}: {said[outcome]}")
        held, not_ended = (auto_promotion.promotion_notice("HAI_1", outcome, said[outcome], final=True)[1] for outcome in ("held", "held_canary_not_ended"))
        require("The deployment record gives the challenger no share of the requests." in held, f"the held notice claims what the API does: {held}")
        require(
            "may still send the challenger" in not_ended and "until the canary deployment expires" in not_ended and "serving_deploy_dag" in not_ended,
            f"the notice of a canary that did not end does not say what the API does and how to end it: {not_ended}",
        )
        for outcome, words in (("promotion_unfinished", "has no recorded end"), ("promotion_failed", "failed")):
            text = auto_promotion.promotion_notice("HAI_1", outcome, said[outcome], final=outcome == "promotion_failed")[1]
            require(words in said[outcome] and "Elastic Net (m2) version 4" in text and "CLABSI (HAI_1)" in text, f"{outcome}: {text}")
            require("stays a challenger" not in text and "may" in text, f"{outcome} says what became of the version: {text}")
        require(said["promoted"] != said["promoted_not_rolled_out"], "a failed rollout reads as a completed one")
        require(auto_promotion.notice_detail(RESEARCH, {"failed": []}, "held").endswith("the canary passed."), "a result without counts broke the notice")
        for reason, name in auto_promotion.STOP_NAMES.items():
            stopped = {"failed": ["replay_incomplete"], "stopped": reason, "counts": {"requests": 7, "stable": 6, "canary": 1}}
            text = auto_promotion.notice_detail(RESEARCH, stopped, "held")
            require(f"{name} ({reason})" in text and "replay_incomplete" in text, f"the notice names no stop reason: {text}")
            require("7 requests" in text and "6 by the stable model" in text and "1 by the challenger" in text, f"the notice has no counts: {text}")
        first = {**RESEARCH, "promotion": {**RESEARCH["promotion"], "production_version": None}}
        for outcome in ("promoted", "promoted_not_rolled_out"):
            text = auto_promotion.notice_detail(first, None, outcome)
            require(
                "first champion" in text and "without a canary" in text and "one-time exception" in text, f"a first champion ({outcome}) is not said: {text}"
            )
            expected = record_text if outcome == "promoted" else "so the API may serve no model of this type yet."
            require(expected in text, f"the notice of a first champion ({outcome}) says more than the record shows: {text}")
            require(
                "first champion"
                not in auto_promotion.notice_detail({**RESEARCH, "promotion": {**RESEARCH["promotion"], "production_version": "3"}}, canary, outcome),
                "a later promotion is called the first champion",
            )
        require("without a canary" not in said["promoted"], f"a record with no production_version is called a first champion: {said['promoted']}")
        sent: list[dict[str, Any]] = []

        def publish(**kwargs: Any) -> dict[str, str]:
            sent.append(kwargs)
            return {"MessageId": "m-2"}

        client = SimpleNamespace(publish=publish)
        topic = "arn:aws:sns:example-region:example-account:alerts"
        require(auto_promotion.notify(client, topic, "HAI_1", "promoted_not_rolled_out", said["promoted_not_rolled_out"], final=True) == "m-2", "no message ID")
        require(sent[0]["Subject"] == "Model promoted but not rolled out for CLABSI (HAI_1)", f"subject: {sent[0]['Subject']}")

    def command_line() -> None:
        research, report = folder / "research.json", folder / "report.json"
        research.write_text(json.dumps(RESEARCH))
        report.write_text(json.dumps(REPORT))
        code, out, _ = command(["plan", "--research", str(research)])
        require(code == 0 and json.loads(out)["promotion"]["model_version"] == "4", f"plan: {code} {out}")
        require(json.loads(out)["canary"] == {"hai_type": "HAI_1", "deploy_mode": "canary"}, f"the canary request names more than the type and the mode: {out}")
        for removed in ("record", "verdict"):
            said = io.StringIO()
            try:
                with redirect_stderr(said):
                    auto_promotion.main([removed, "--report", str(report), "--research", str(research)])
            except SystemExit as stop:
                require(stop.code == 2 and f"invalid choice: '{removed}'" in said.getvalue(), f"{removed} is still a command: {said.getvalue()}")
            else:
                raise AssertionError(f"the command line still judges a canary by hand: {removed}")
        for name, promotion in (
            ("null", None),
            ("an array", []),
            ("text", "none"),
            ("an empty object", {}),
            ("a challenger that is text", {"challenger": "none"}),
        ):
            research.write_text(json.dumps({**RESEARCH, "promotion": promotion}))
            code, out, error = command(["plan", "--research", str(research)])
            require(code == 2 and not out and json.loads(error)["failure"] == "PlanRefused", f"plan with a promotion that is {name}: {code} {out} {error}")
        for name, text in (("an array", "[]"), ("null", "null"), ("no JSON", "{")):
            research.write_text(text)
            code, out, error = command(["plan", "--research", str(research)])
            require(code == 2 and not out and json.loads(error)["failure"] == "PlanRefused", f"plan with a file that holds {name}: {code} {out} {error}")
        for name, answer in (("no message ID", {}), ("an empty message ID", {"MessageId": ""}), ("a refusal", RuntimeError("synthetic: the topic refused"))):
            client = SimpleNamespace(publish=mock.Mock(side_effect=answer if isinstance(answer, Exception) else None, return_value=answer))
            with (
                mock.patch("boto3.client", return_value=client),
                mock.patch.dict(os.environ, {"ALERTS_TOPIC_ARN": "arn:aws:sns:example-region:example-account:alerts"}),
            ):
                code, out, error = command(["notify", "--hai-type", "HAI_1", "--outcome", "promoted", "--detail", "m2 version 4"])
            said = json.loads(error)
            require(code == 2 and not out and client.publish.called and said["failure"] == "NoAnswer", f"notify with {name}: {code} {out} {error}")
            require("Publish" in said["detail"] and "synthetic" not in error, f"notify with {name} names no call or shows its text: {error}")

    def record_refuses_a_candidate_of_another_identity() -> None:
        """The reviewer's scenario: a research record and its replay from one tracking store certify version 3 of another store, which holds another run."""
        from scripts.training import research_cases

        source, fixtures = research_cases.finished_models(folder / "identity_a")
        code, _, error, output = research_cases.research(folder / "identity_a_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        research_path = output / f"research_{research_cases.HAI_TYPE}.json"
        record = json.loads(research_path.read_text())
        record["promotion"] |= {"production_version": STABLE, "challenger_predictions": OFFLINE}
        number = str(record["promotion"]["challenger"]["version"])
        other_runs = {"m1": "promote_clabsi_1234abce", "m2": "promote_clabsi_1234abcf", "m4": "promote_clabsi_1234abc0"}
        other, _ = research_cases.finished_models(folder / "identity_b", models=("m1", "m4", "m2"), runs=other_runs)

        def canary_tags(store: Any) -> dict[str, dict[str, str]]:
            return {
                str(item.version): {key: value for key, value in item.tags.items() if key.startswith("canary_")}
                for item in store.search_model_versions(f"name='{research_cases.NAME}'")
                if any(key.startswith("canary_") for key in item.tags)
            }

        def recorded(store: Any, research: dict[str, Any], report: dict[str, Any], run: str = RESEARCH_RUN) -> str:
            """The refusal code of a canary judgment, or its decision."""
            try:
                return str(auto_promotion.record_canary(store, research, report, run)["decision"])
            except auto_promotion.CandidateRefused as error:
                return error.code

        report = replayed(record)
        found = recorded(other, record, report)
        require(
            found.startswith("candidate_") and not canary_tags(other), f"another store's version {number} was certified: {found}, tags {canary_tags(other)}"
        )
        challenger = {**record["promotion"]["challenger"], "source_run": None}
        found = recorded(source, {**record, "promotion": {**record["promotion"], "challenger": challenger}}, report)
        require(found == "research_source_run_missing" and not canary_tags(source), f"a record that names no source run certified a version: {found}")
        renamed = source.find_version(research_cases.NAME, number)
        renamed["tags"]["model"], kept = "m1", renamed["tags"]["model"]
        found = recorded(source, record, report)
        renamed["tags"]["model"] = kept
        require(found == "candidate_model_differs" and not canary_tags(source), f"a version registered for another model was certified: {found}")
        require(recorded(source, record, report) == "promote", "the matching candidate was refused")
        source_run = record["promotion"]["challenger"]["source_run"]
        require(
            canary_tags(source) == {number: {"canary_verdict": "promote", "canary_version": number, "canary_run": source_run}},
            f"the result is not bound to the research record's source run: {canary_tags(source)}",
        )

    cases.check("auto_promotion_plans_the_canary_and_the_promotion_of_a_challenger", plans_canary_and_promotion)
    cases.check("auto_promotion_plans_nothing_without_a_challenger", plans_nothing_without_a_challenger)
    cases.check("auto_promotion_refuses_an_ineligible_challenger", refuses_ineligible_challengers)
    cases.check("auto_promotion_canary_checks_pass_a_clean_canary", canary_passes)
    cases.check("auto_promotion_canary_checks_hold_a_failed_or_thin_canary", canary_holds)
    cases.check("auto_promotion_canary_checks_hold_values_that_are_no_numbers", canary_holds_values_that_are_no_numbers)
    cases.check("auto_promotion_canary_result_is_bound_to_the_version_and_its_run", record_binds_the_result_to_the_candidate)

    def the_diagnostic_keeps_every_attempt_of_a_retried_request() -> None:
        """A request answers 429 after 4 s, waits 1 s and then answers 200: the diagnostic replay keeps both attempts and the total time."""
        from scripts.serving import replay

        api, first = ModelApi(RESEARCH), ROWS[0]

        def limited(number: int) -> tuple[int, Any] | None:
            api.now += 3.95 if number == 1 else 0.0
            return (429, {"error": "rate_limited"}) if number == 1 else None

        api.hook = limited
        report = replay.run(api.send, [(first["ccn"], first["window_year"])], "HAI_1", clock=api.monotonic, sleep=api.sleep, deadline_seconds=900.0)
        row = report["rows"][0]
        require([attempt["status"] for attempt in row["attempts"]] == [429, 200] and abs(row["elapsed_seconds"] - 5.05) < 1e-9, f"the retried request: {row}")

    def the_diagnostic_refuses_an_answer_without_a_number() -> None:
        """An answer that the comparison cannot read ends the diagnostic replay with one message."""
        from scripts.serving import replay

        first = (ROWS[0]["ccn"], ROWS[0]["window_year"])

        def replayed_with(change: dict[str, Any]) -> None:
            api = ModelApi(RESEARCH)
            api.alter = lambda body: {**body, **change}
            replay.run(api.send, [first], "HAI_1", clock=api.monotonic, sleep=api.sleep, deadline_seconds=900.0)

        changes: tuple[dict[str, Any], ...] = ({"prediction": 10**400}, {"prediction": None}, {"served_by": None}, {"model_version": None})
        for change in changes:
            raises(partial(replayed_with, change), "a 200 answer holds no side")

    cases.check("auto_promotion_diagnostic_replay_refuses_an_answer_without_a_number", the_diagnostic_refuses_an_answer_without_a_number)
    cases.check("auto_promotion_record_refuses_a_candidate_of_another_identity", record_refuses_a_candidate_of_another_identity)
    cases.check("auto_promotion_canary_holds_rows_that_are_not_the_chosen_ones", canary_holds_rows_that_are_not_the_chosen_ones)
    cases.check("auto_promotion_canary_holds_whenever_the_canary_ends_early", canary_holds_whenever_the_canary_ends_early)
    cases.check("auto_promotion_canary_holds_a_row_that_the_replay_does_not_write", canary_holds_a_row_that_the_replay_does_not_write)
    cases.check("auto_promotion_a_report_holds_no_text_of_the_api", a_report_holds_no_text_of_the_api)
    cases.check("auto_promotion_canary_result_names_known_reasons_only", canary_result_names_known_reasons_only)
    cases.check("auto_promotion_canary_holds_answers_of_the_wrong_side_or_version", canary_holds_answers_of_the_wrong_side_or_version)
    cases.check("auto_promotion_refuses_a_report_of_another_canary", record_refuses_a_report_of_another_canary)
    cases.check("auto_promotion_refuses_a_report_of_the_local_diagnostic", the_local_diagnostic_never_certifies)
    cases.check("auto_promotion_diagnostic_replay_keeps_every_attempt", the_diagnostic_keeps_every_attempt_of_a_retried_request)
    cases.check("auto_promotion_compares_the_feature_schema_with_the_online_one", schema_comparison)
    cases.check("auto_promotion_release_calls_the_feast_release_command", release_calls_the_feast_command)
    cases.check("auto_promotion_release_failure_is_visible", release_failure_is_visible)
    cases.check("auto_promotion_notice_reaches_the_alerts_topic", notice_reaches_the_topic)
    cases.check("auto_promotion_notice_says_what_happened", notice_says_what_happened)
    cases.check("auto_promotion_command_line_prints_one_json_line_or_refuses", command_line)
