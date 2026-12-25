"""Automatic promotion: a challenger that passed the promotion rule goes to the canary, the canary checks decide the full rollout, the owner is told.

    python -m scripts.training.auto_promotion plan --research research_HAI_1.json
    python -m scripts.training.auto_promotion release --model m2 --features-run <run ID>
    python -m scripts.training.auto_promotion notify --hai-type HAI_1 --outcome promoted --detail <text>

``plan`` reads the research record of a type and prints the closed request of the canary deployment (the type and the mode canary: the launch derives the
version and the share) and the parameters of the promotion, or ``{"challenger": null}``.

The canary is judged by the canary phase (``scripts.training.aws_run``) alone, with no command of its own. ``record_canary`` compares the stored replay
report with what the replay of this research run had to send and receive, all of it derived from the research record. It refuses, by the name in ``code``, a
report of another form, run, type, version or deployment, and a registry version that is not the record's challenger (other registered model, source run,
model, type, base run or selected training run), so a record and replay from another tracking store certify nothing. It then applies the owner's pass rule
and, on a pass, tags the challenger's version with the result, bound to the version and its model run; the ``promote`` action refuses a version without it.

``release`` loads the held online data of the model's feature set, which only a model with another feature schema than the online one needs
(``schema_changed``); a set that has no hold releases nothing (``scripts.features.online_release``). ``notify`` publishes the outcome to the project's
alerts topic named by ``ALERTS_TOPIC_ARN``. No step needs the owner's approval, and none moves an alias: the ``promote`` action does.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from orchestration import owner_notice, training_contract
from scripts.command_flags import Once
from scripts.process import run_command
from scripts.serving import canary as canary_split
from scripts.serving import replay
from scripts.training import job_inputs, promote, registry

RELEASE_SECONDS = 1800.0
MAX_RELATIVE_DIFFERENCE = 1e-6
OUTCOMES = training_contract.PROMOTION_OUTCOMES
# The names people read beside the check keys of the canary judgment (the readable keys rule). A test reads the code that appends each key and requires
# a name for every key and a key for every name.
CHECK_NAMES = {
    "rows_complete": "the replayed rows are not the ones this research run had to replay, or a row is not one that the replay writes",
    "requests_answered": "no request was answered, or the totals of the report do not follow from its rows",
    "within_time_limit": "a request took longer than the API time limit",
    "both_sides_compared": "the stable and canary sides had too few rows to compare",
    "split_followed": "the wrong side answered a row, or the canary had expired",
    "canary_version": "a canary answer came from another model version",
    "stable_version": "a stable answer came from another version than the Production model",
    "predictions_match_offline": "a canary prediction differs from the offline prediction",
    "no_fallback": "the stable model answered a row in place of the challenger",
    "replay_incomplete": "the replay stopped before its end",
}
# The names people read beside the reasons a replay can stop with (``scripts.serving.replay.automatic``). A test requires a name for every reason.
STOP_NAMES = {
    "canary_not_served": "the API did not serve the challenger beside the Production model within ten minutes",
    "request_failed": "a request got no usable 200 answer to it",
    "deadline": "the replay ran out of time",
    "deployment_changed": "the API served another deployment at the end, or did not say which",
    "unknown": "its report names no known reason",
}


class PlanRefused(ValueError):
    """The research record cannot start a promotion."""


class CandidateRefused(ValueError):
    """The research record, the replay report and the registry version do not name one candidate; ``code`` names the check that failed."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code


def expected_replay(record: Mapping[str, Any], research_run: str) -> dict[str, str]:
    """What the replay of a research run's canary must name: the run, the type, the two versions and the deployment. The phase replays with these values and
    judges the stored report against them. A record that cannot start a canary raises ``ValueError``."""
    promotion, hai_type = record["promotion"], record["hai_type"]
    challenger, production = promotion["challenger"], promotion.get("production_version")
    if not challenger or not production:
        raise ValueError(f"the research record of {hai_type} names no challenger or no production_version, so its canary has nothing to run beside")
    if not isinstance(promotion.get("challenger_predictions"), Mapping):
        raise ValueError(f"the research record of {hai_type} has no challenger_predictions to replay")
    return {
        "research_run": research_run,
        "hai_type": hai_type,
        "candidate_version": str(challenger["version"]),
        "stable_version": str(production),
        "deployment_id": training_contract.chain_run_id(research_run, hai_type, "canary_deploy"),
    }


# The refusal of a stored report whose field differs from ``expected_replay``.
DIFFERS = {
    "hai_type": "replay_type_differs",
    "research_run": "replay_run_differs",
    "candidate_version": "replay_version_differs",
    "stable_version": "replay_version_differs",
    "deployment_id": "replay_deployment_differs",
}


def check_replay(record: Mapping[str, Any], report: Mapping[str, Any], expected: Mapping[str, str]) -> None:
    """Refuse a report that is not of this canary's automatic replay, and a record whose challenger names no source run.

    The deployment read after the replay must be this canary's too, unless the replay stopped: it then holds the canary with its own reason."""
    if not replay.same(report.get("schema"), replay.SCHEMA):
        raise CandidateRefused("replay_schema_differs", f"the replay report has the schema {report.get('schema')!r}, not {replay.SCHEMA}")
    for name, code in DIFFERS.items():
        if not replay.same(report.get(name), expected[name]):
            raise CandidateRefused(code, f"the replay report has {name} {report.get(name)!r}, this canary {expected[name]!r}")
    if report.get("stopped") is None and not replay.same(report.get("deployment_id_after"), expected["deployment_id"]):
        raise CandidateRefused(
            "replay_deployment_differs", f"the API served {report.get('deployment_id_after')!r} after the replay, this canary is {expected['deployment_id']!r}"
        )
    source_run = record["promotion"]["challenger"].get("source_run")
    if not isinstance(source_run, str) or not source_run:
        raise CandidateRefused("research_source_run_missing", "the research record's challenger names no source run, so no version can be bound to it")


def check_candidate(store: Any, record: Mapping[str, Any], name: str, version: Any) -> None:
    """Refuse a registry version that is not the research record's challenger.

    The registered model is the one the model contract names for the record's type, and the version came from the challenger's source run, was
    registered for the challenger's model, type and base run, and its source run is the training run the record selected for that model.
    """
    challenger, hai_type = record["promotion"]["challenger"], record["hai_type"]
    contract = job_inputs.read_json(job_inputs.ROOT / "data_contracts/training/model_contract.json", "model_contract")
    if contract["registered_models"].get(hai_type) != name:
        raise CandidateRefused("candidate_registered_model_differs", f"{name} is not the registered model of {hai_type}")
    tags = dict(getattr(version, "tags", {}) or {})
    source_run = challenger["source_run"]
    if str(version.run_id) != source_run or tags.get("source_run_id") != source_run:
        raise CandidateRefused(
            "candidate_source_run_differs",
            f"version {version.version} of {name} came from {version.run_id}, the research record's challenger from {source_run}",
        )
    for key, expected in (("model", challenger["model"]), ("hai_type", hai_type), ("base_run", record.get("base_run"))):
        if tags.get(key) != expected:
            raise CandidateRefused(
                f"candidate_{key}_differs", f"version {version.version} of {name} has {key} {tags.get(key)!r}, the research record {expected!r}"
            )
    training_run = store.get_run(source_run).data.tags.get("run_id")
    if training_run != record.get("runs", {}).get(challenger["model"]):
        raise CandidateRefused(
            "candidate_training_run_differs", f"the source run {source_run} belongs to the training run {training_run!r}, not to the one the record selected"
        )


def plan(record: Mapping[str, Any]) -> dict[str, Any]:
    """Return the closed canary request and the promotion that follow from a research record, or no challenger."""
    challenger = record["promotion"]["challenger"]
    if record.get("schema") != 1 or record.get("hai_type") not in training_contract.HAI_TYPES:
        raise PlanRefused("the research record has another schema or no known HAI type")
    if challenger is None:
        return {"hai_type": record["hai_type"], "challenger": None}
    if challenger["model"] not in training_contract.PROMOTION_MODELS or challenger["verdict"] not in ("pass", "pass_baseline"):
        raise PlanRefused(f"the challenger {challenger} is not a promotion-eligible model with a passing verdict")
    return {
        "hai_type": record["hai_type"],
        "challenger": challenger,
        "canary": training_contract.serving_parameters_for({"hai_type": record["hai_type"], "deploy_mode": "canary"}),
        "promotion": {"hai_type": record["hai_type"], "model_version": challenger["version"], "promotion_mode": "promote"},
    }


def same_within_rounding(canary: float, offline: float) -> bool:
    """True when two predictions differ by at most ``MAX_RELATIVE_DIFFERENCE`` of the larger one."""
    return abs(canary - offline) <= MAX_RELATIVE_DIFFERENCE * max(abs(canary), abs(offline))


def listed(report: Mapping[str, Any], name: str) -> list[Any]:
    """A list of the report, empty when the report holds another kind of value there."""
    found = report.get(name)
    return found if isinstance(found, list) else []


def canary_split_of(expected: Mapping[str, str]) -> canary_split.Deployment:
    """The canary deployment as the API routes by it while it is live. The share is the one that the serving launch gives every canary."""
    jobs = job_inputs.read_json(job_inputs.ROOT / "config/orchestration/ecs_broker_jobs.json", "ecs_broker_jobs")["jobs"]
    return canary_split.Deployment(
        expected["hai_type"],
        expected["deployment_id"],
        expected["stable_version"],
        expected["candidate_version"],
        jobs["serve"]["canary_percent"],
        written_at=0,
        expires_at=1,
    )


def canary_checks(report: Mapping[str, Any], offline: Mapping[str, float], expected: Mapping[str, str]) -> dict[str, Any]:
    """Judge the replay report of a canary against the owner's pass rule. ``expected`` names the replay (``expected_replay``) and ``offline`` maps
    ``<CCN>:<year>`` to the prediction that the research job scored for the candidate version.

    A replay that stopped early, or does not say that it did not, fails as ``replay_incomplete`` alone, because its rows are only a part. A report with
    other rows than the replay had to send and write fails as ``rows_complete`` alone, because the checks after it read the rows:

    - ``rows_complete``: the rows are the ones the replay had to send (``replay.automatic_corpus``), each once and in that order, with no other entry, and
      each is exactly a row that the replay writes (``replay.whole_row``): one attempt that got a usable 200 answer, in the row's total time.
    - ``requests_answered``: there are rows, and every total of the report is the one that follows from them, with no request left unanswered.
    - ``within_time_limit``: each request's total time is within the API's time limit (``replay.REQUEST_SECONDS``). This and the check before it read the
      owner's rule as the lead recorded it for the owner.
    - ``both_sides_compared``: both sides hold at least ``compare.MIN_ROWS`` rows, and the comparison of the report is the one that follows from the rows.
    - ``split_followed``: the side that answered a row is the one that the canary's share gives its hospital-window. A canary that expired answers from
      the stable model alone and the last row belongs to the canary, so one that expired before the last request fails here. A row that says it
      fell back is left to ``no_fallback``.
    - ``canary_version`` and ``stable_version``: each side's rows name its own version.
    - ``predictions_match_offline``: each canary prediction matches the offline one within ``MAX_RELATIVE_DIFFERENCE``; a row with none fails.
    - ``no_fallback``: each row says that the stable model did not answer it in place of the canary.
    """
    failed: list[str] = []
    if report.get("stopped", "") is not None:
        failed.append("replay_incomplete")
        return {"decision": "hold", "failed": failed}
    windows = replay.automatic_corpus(offline, expected["research_run"], expected["hai_type"], expected["deployment_id"])
    wanted = [{"hai_type": expected["hai_type"], "ccn": ccn, "window_year": year} for ccn, year in windows]
    rows = listed(report, "rows")
    if not isinstance(report.get("rows"), list) or len(rows) != len(wanted) or not all(map(replay.whole_row, rows, wanted)):
        failed.append("rows_complete")
        return {"decision": "hold", "failed": failed}
    answered = Counter({"200": len(rows)})
    totals = replay.summary(expected["hai_type"], answered, answered, rows, [])
    comparison = totals.pop("comparison")
    if not rows or not all(replay.same(report.get(name), value) for name, value in totals.items()):
        failed.append("requests_answered")
    if not rows or not all(row["elapsed_seconds"] <= replay.REQUEST_SECONDS for row in rows):
        failed.append("within_time_limit")
    if comparison["status"] != "ok" or not replay.same(report.get("comparison"), comparison):
        failed.append("both_sides_compared")
    split = canary_split_of(expected)
    if any(row["served_by"] != canary_split.route(split, *window, 0) and not row["fallback"] for row, window in zip(rows, windows, strict=True)):
        failed.append("split_followed")
    canary = [row for row in rows if row["served_by"] == "canary"]
    if any(row["model_version"] != expected["candidate_version"] for row in canary):
        failed.append("canary_version")
    if any(row["model_version"] != expected["stable_version"] for row in rows if row["served_by"] == "stable"):
        failed.append("stable_version")
    if not canary or not all(same_within_rounding(row["prediction"], replay.number(offline[f"{row['ccn']}:{row['window_year']}"])) for row in canary):
        failed.append("predictions_match_offline")
    if any(row["fallback"] for row in rows):
        failed.append("no_fallback")
    return {"decision": "hold" if failed else "promote", "failed": failed}


def record_canary(store: Any, record: Mapping[str, Any], report: Mapping[str, Any], research_run: str) -> dict[str, Any]:
    """Judge the canary of the research record's challenger and, only on a pass, tag its version with the result bound to its number and its model run.

    The replay, the research record and the registry version must name one candidate (``check_replay``, ``check_candidate``), or nothing is tagged.
    """
    expected = expected_replay(record, research_run)
    check_replay(record, report, expected)
    name, number = record["promotion"]["registered_model"], expected["candidate_version"]
    version = next((item for item in registry.versions_of(store, name) if str(item.version) == number), None)
    if version is None:
        raise ValueError(f"{name} has no version {number}")
    check_candidate(store, record, name, version)
    result = canary_checks(report, record["promotion"]["challenger_predictions"], expected)
    if result["decision"] == "promote":
        for key, value in promote.canary_tags(number, str(version.run_id)).items():
            store.set_model_version_tag(name, number, key, value)
    return result


def canary_result(research_run: str, record: Mapping[str, Any], report: Mapping[str, Any], decision: Mapping[str, Any]) -> dict[str, Any]:
    """The stored result of a canary check: the decision, its failed checks, why the replay stopped and how many requests it sent and each side answered,
    bound to the research run, the type and the challenger it judged. A report that failed ``rows_complete`` has no counts, because its rows are not known to be
    the replay's."""
    challenger, stopped = record["promotion"]["challenger"], report.get("stopped")
    known = stopped is None or (isinstance(stopped, str) and stopped in STOP_NAMES)
    sides = [row.get("served_by") for row in listed(report, "rows") if isinstance(row, Mapping)]
    return {
        "schema": 1,
        "research_run": research_run,
        "hai_type": record["hai_type"],
        "model": challenger["model"],
        "version": str(challenger["version"]),
        "decision": decision["decision"],
        "failed": list(decision["failed"]),
        "stopped": stopped if known else "unknown",
        "counts": None
        if "rows_complete" in decision["failed"]
        else {
            "requests": len(sides) + len(listed(report, "unanswered")),
            "stable": sides.count("stable"),
            "canary": sides.count("canary"),
        },
    }


FIRST_CHAMPION = (
    " It is the first champion of its infection type and was promoted without a canary under the owner's one-time exception"
    " (decision A, Nov 15 2026): no Production model existed to run a canary beside."
)


def notice_detail(record: Mapping[str, Any], canary: Mapping[str, Any] | None, outcome: str) -> str:
    """What the owner reads about a type's challenger: the model and version, for a hold the failed checks of the canary, why its replay stopped and its
    counts, or that no result was stored, and for a promotion of a first champion (a record whose ``production_version`` is None) that it went without a
    canary under the owner's one-time exception. No text says which version the API serves, because nothing asks the API after the rollout."""
    challenger = record["promotion"]["challenger"]
    candidate = f"{owner_notice.model_name(challenger['model'])} version {challenger['version']}"
    first = FIRST_CHAMPION if "production_version" in record["promotion"] and record["promotion"]["production_version"] is None else ""
    if outcome == "promoted":
        asked = "After the rollout, the chain did not ask the API which version it serves."
        return f"{candidate} is the Production model and the deployment record names it alone. {asked}{first}"
    if outcome == "promoted_not_rolled_out":
        served = "the API may serve no model of this type yet" if first else "the API may still serve the earlier deployment"
        return f"{candidate} is the Production model, but its release or rollout failed, so {served}.{first}"
    if outcome == "rolled_back":
        return f"The promotion of {candidate} was reversed. Check the promotion record for the Production version and the reason."
    failed = " and ".join(f"{CHECK_NAMES.get(key, key)} ({key})" for key in canary["failed"]) if canary is not None else ""
    reason = "no canary result was stored" if canary is None else f"the canary failed because {failed}" if canary["failed"] else "the canary passed"
    return f"{candidate} stays a challenger: {reason}.{replay_detail(canary)}"


def replay_detail(canary: Mapping[str, Any] | None) -> str:
    """The sentences about the replay behind a canary result: why it stopped, when it did, and its counts. Empty for a result that holds neither."""
    stopped, counts = (canary or {}).get("stopped"), (canary or {}).get("counts")
    reason = f" The replay stopped because {STOP_NAMES.get(stopped, stopped)} ({stopped})." if stopped else ""
    if not counts:
        return reason
    return f"{reason} It sent {counts['requests']} requests, answered {counts['stable']} by the stable model and {counts['canary']} by the challenger."


def schema_changed(promoted_tags: Mapping[str, str], online_tags: Mapping[str, str] | None) -> bool:
    """True when the promoted version was trained on another feature schema than the version the online store serves, or when none is served."""
    return online_tags is None or promoted_tags["feature_list_sha256"] != online_tags["feature_list_sha256"]


def release(model: str, features_run: str) -> str:
    """Load the held online data of the model's feature set for the run that trained the promoted model, after the canary's full rollout.

    Returns ``released``, ``already_released`` or ``not_held`` (the run loaded online by itself): ``scripts.features.online_release`` explains each."""
    if model not in training_contract.MODELS or not re.fullmatch(training_contract.RUN_ID, features_run):
        raise ValueError("release needs a model m1 to m6 and a feature run ID")
    done = run_command(sys.executable, ["-m", "scripts.features.online_release", "--model", model, "--features-run", features_run], timeout=RELEASE_SECONDS)
    if done.returncode != 0:
        raise RuntimeError(f"the release of {model} for {features_run} failed with exit code {done.returncode}: {done.stderr.strip()[-300:]}")
    return str(json.loads(done.stdout)["outcome"])


AIRFLOW = "Open Airflow with: bash scripts/open_ui.sh airflow"
OUTCOME_NOTICES = {
    "promoted": (
        "Model promoted for {name}",
        "The challenger model of {name} was promoted.",
        "The Production model of {name} changed.",
        "No action is needed.",
    ),
    "promoted_not_rolled_out": (
        "Model promoted but not rolled out for {name}",
        "The challenger model of {name} was promoted, but not rolled out.",
        "The Production model of {name} changed. The API may not serve it yet.",
        f"Open the research run in Airflow and read the log of the step that failed.\n{AIRFLOW}",
    ),
    "held": (
        "Challenger model held back for {name}",
        "The challenger model of {name} was not promoted.",
        "The Production model of {name} did not change.",
        f"No action is needed, because the promotion decision is automatic. To see the steps of the research run:\n{AIRFLOW}",
    ),
    "rolled_back": (
        "Promotion rolled back for {name}",
        "A promotion of a challenger model of {name} was rolled back.",
        "The Production model of {name} may have changed.",
        f"Open the research run in Airflow and read the log of the step that failed.\n{AIRFLOW}",
    ),
}


def promotion_notice(hai_type: str, outcome: str, detail: str, run: str | None = None, now: Any = None) -> tuple[str, str]:
    """The subject and the message of the owner notice of a type's challenger: what happened, when, what it affects, what to do next, the research run
    when it is known, and the type and the outcome."""
    subject, happened, affects, next_step = (text.format(name=owner_notice.hai_name(hai_type)) for text in OUTCOME_NOTICES[outcome])
    notice = owner_notice.Notice(
        subject=subject,
        happened=f"{happened}\n{owner_notice.cut_text(owner_notice.clean_line(detail), owner_notice.DETAIL_LIMIT)}".strip(),
        affects=affects,
        next_step=next_step,
        where=(f"Research run: {run}", "Airflow DAG: research_dag") if run else (),
        details=(f"Infection type: {owner_notice.hai_name(hai_type)}", f"Outcome: {outcome}"),
    )
    return owner_notice.render(notice, now)


def notify(client: Any, topic_arn: str, hai_type: str, outcome: str, detail: str, run: str | None = None) -> str:
    """Tell the owner what happened to a type's challenger through the alerts topic and return the message ID."""
    if outcome not in OUTCOMES or hai_type not in training_contract.HAI_TYPES:
        raise ValueError(f"the notice needs an outcome in {', '.join(OUTCOMES)} and an HAI type")
    subject, message = promotion_notice(hai_type, outcome, detail, run)
    answer = client.publish(TopicArn=topic_arn, Subject=subject, Message=message)
    return str(answer["MessageId"])


def main(argv: Sequence[str] | None = None) -> int:
    """Run one step and print its result as one JSON line; a refusal prints one JSON line to standard error and exits 2."""
    parser = argparse.ArgumentParser(prog="python -m scripts.training.auto_promotion", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    planned = commands.add_parser("plan")
    planned.add_argument("--research", type=Path, required=True)
    released = commands.add_parser("release")
    released.add_argument("--model", action=Once, required=True)
    released.add_argument("--features-run", required=True)
    told = commands.add_parser("notify")
    told.add_argument("--hai-type", action=Once, required=True)
    told.add_argument("--outcome", required=True)
    told.add_argument("--detail", required=True)
    arguments = parser.parse_args(argv)
    try:
        if arguments.command == "plan":
            result: Any = plan(json.loads(arguments.research.read_bytes()))
        elif arguments.command == "release":
            outcome = release(arguments.model, arguments.features_run)
            result = {"released": arguments.model, "features_run": arguments.features_run, "outcome": outcome}
        else:
            import boto3

            topic = os.environ.get("ALERTS_TOPIC_ARN", "")
            if not topic:
                raise ValueError("ALERTS_TOPIC_ARN is not set")
            result = {"message_id": notify(boto3.client("sns"), topic, arguments.hai_type, arguments.outcome, arguments.detail)}
    except (PlanRefused, ValueError, RuntimeError, OSError, KeyError) as error:
        sys.stderr.write(json.dumps({"command": arguments.command, "failure": type(error).__name__, "detail": str(error)}) + "\n")
        return 2
    sys.stdout.write(json.dumps(result, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
