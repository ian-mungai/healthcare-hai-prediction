"""The query form of the dashboard panels that read the result of a finished host job, and the table of the dashboard targets that use it.

A failed or interrupted run keeps its Pushgateway group until a later run of the same job replaces it, and a run pushes its outcome group once, so the
groups of one job identity (``job``, ``phase``, ``model_set``, ``job_type``) can belong to different runs. The rules of the form:

- A panel set of one run (the fit panels, the research panels, one promote phase) reads the results of one group: the group with the newest Pushgateway push
  time of its identity, never the running group. A result that the group does not carry is blank. It is never read from an older group.
- Two groups with the same newest push time cannot be ordered, so the identity reads nothing until the next push. A guess would show an older run as current.
- The promote phases keep a retained result visible on purpose, as a second line that starts with ``last reported``: the result of the newest group that
  carries it, when that group is not the latest finished attempt and the latest finished attempt is unique. A third line names the outcome of the latest
  finished attempt, so a failed attempt shows as failed. A run that is still running is not an attempt yet.
- The feast launches of every feature set share one identity without a set, so the two feast panels order only the groups that carry their metric.

``scripts/infrastructure/job_identity_cases.py`` compares every target with the expression that this module builds, and the promtool fixture evaluates them.
"""

from __future__ import annotations

KEYS = "job, phase, model_set, job_type"
FINISHED = 'push_time_seconds{outcome!="running"}'


def phase_pushes(phase: str) -> str:
    """The push times of the finished groups of one phase of the promote family."""
    return f'push_time_seconds{{job="promote",phase="{phase}",outcome!="running"}}'


def newest(pushes: str) -> str:
    """The one group of each identity with the newest push time among ``pushes``; nothing for an identity whose newest push time is shared."""
    return f"(({top(pushes)}) and on ({KEYS}) {unique(pushes)})"


def top(pushes: str) -> str:
    """The groups of each identity that share its newest push time."""
    return f"{pushes} == on ({KEYS}) group_left () max by ({KEYS}) ({pushes})"


def unique(pushes: str) -> str:
    """The identities whose newest push time belongs to one group."""
    return f"(count by ({KEYS}) ({top(pushes)}) == 1)"


def carrying(metric: str) -> str:
    """The push times of the groups that carry ``metric``."""
    return f"({FINISHED} and on ({KEYS}, outcome) {metric})"


def current(by: str, metric: str, *, carriers: bool = False) -> str:
    """The metric read from the newest group of its identity; ``carriers`` orders only the groups that carry the metric."""
    return f"max by ({by}) ({metric} and on ({KEYS}, outcome) {newest(carrying(metric) if carriers else FINISHED)})"


def last_reported(by: str, metric: str) -> str:
    """The metric read from the newest group that carries it, unless that group is the latest finished attempt. Nothing is retained while the latest finished
    attempt cannot be named, because two groups share its push time."""
    older = f"({metric} and on ({KEYS}, outcome) {newest(carrying(metric))}) unless on ({KEYS}, outcome) {newest(FINISHED)}"
    return f"max by ({by}) (({older}) and on ({KEYS}) {unique(FINISHED)})"


def attempt(phase: str) -> str:
    """The outcome of the latest finished attempt of a promote phase, as the outcome label of a series of 1."""
    return f"max by (job_type, outcome) ({newest(phase_pushes(phase))} * 0 + 1)"


FEATURE = "hai_feature_store.json"
MODELS = "hai_models.json"


def targets() -> dict[tuple[str, str, str], tuple[str, str]]:
    """Every dashboard target that reads a pushed result: (file, panel title, ref ID) to (expression, legend)."""
    notice, canary, executed = "Owner notice verdict, by HAI type", "Canary decision, by HAI type", "Executed promotions and rollbacks, by HAI type"
    fit = {
        "Holdout RMSE, by HAI type, model and slot": ("hai_type, model, slot", "hai_training_holdout_rmse", "{{hai_type}} {{model}} {{slot}}"),
        "Selected slot, by HAI type and model": ("hai_type, model, slot", "hai_training_selected", "{{hai_type}} {{model}} {{slot}}"),
        "Challenger registered by the fit": ("hai_type, model", "hai_training_challenger_registered", "{{hai_type}} {{model}}"),
        "Candidate holdout RMSE, by HAI type and model": ("hai_type, model", "hai_research_candidate_rmse", "{{hai_type}} {{model}}"),
        "Challenger chosen, by HAI type": ("hai_type", "hai_research_challenger", "{{hai_type}}"),
        "Production version at research, by HAI type": ("hai_type", "hai_research_production_version", "{{hai_type}}"),
    }
    found = {(MODELS, title, "A"): (current(by, metric), legend) for title, (by, metric, legend) in fit.items()}
    found[(FEATURE, "Online mode of the latest publish, by feature set", "A")] = (
        current("feature_set, mode", "hai_feature_set_online_mode", carriers=True),
        "{{feature_set}} {{mode}}",
    )
    found[(FEATURE, "Result of the latest release, by feature set", "A")] = (
        current("feature_set, result", "hai_feature_release_result", carriers=True),
        "{{feature_set}} {{result}}",
    )
    promote = {
        canary: ("canary", [("A", "hai_type, decision", "hai_canary_result", "{{hai_type}} {{decision}}")]),
        executed: (
            "promote",
            [
                ("A", "hai_type, action", "hai_promotion_executed", "{{hai_type}} {{action}}"),
                ("B", "hai_type", "hai_promotion_version", "{{hai_type}} version"),
            ],
        ),
        notice: ("notify", [("A", "hai_type, verdict", "hai_promotion_notice", "{{hai_type}} {{verdict}}")]),
    }
    for title, (phase, lines) in promote.items():
        for ref, by, metric, legend in lines:
            found[(MODELS, title, ref)] = (current(by, metric), legend)
        found[(MODELS, title, "C")] = (attempt(phase), "latest finished attempt {{job_type}} {{outcome}}")
        for position, (_, by, metric, legend) in enumerate(lines):
            found[(MODELS, title, "DE"[position])] = (last_reported(by, metric), f"last reported {legend}")
    return found
