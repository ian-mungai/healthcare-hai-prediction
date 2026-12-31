"""The research DAG's readiness check and the promotion chain it runs for each infection type that has a challenger.

Readiness (``trained_claims``): research compares m1, m2 and m4 on one base run and scores them on the hospitals m6 saw, so the DAG waits, skipped and not
failed, until each of m1, m2, m4 and m6 has a training run on that base whose launch ended with every acceptance check passed. The chain runs only after
research, so promotion waits for m6 too. When m6's training fails, research and promotion do not start for that base. The training run of a model on a
base run is the chain of its features, drift and training run IDs (``training_contract.trained_run_id``), which the launch store holds a record of. The
claim of that launch (``launch_claim``) records the scope it trained, the base run and the features run included, which readiness compares with the research
request. The drift decision reads the same claims.

The chain reads the research record of each type from the data bucket. A type with no challenger has no chain. A type with a challenger runs its steps, each
launched once under a run of its own (``training_contract.chain_run_id``):

1. ``canary_deploy`` asks the serve family to deploy the challenger beside the Production model. The request is closed: the infection type and the mode canary.
   The serve preflight derives the version from the type's research record and the share and the lifetime from the job table. The deployment record
   carries the canary's expiry, and the model API serves the canary only before it.
2. ``canary`` replays the challenger's offline rows against the model API, stores the report, judges it and stores its result. No person takes part.
3. ``promote`` moves the Production alias to the challenger's version. The promote action refuses a version without a passed canary result, unless the
   registry has no Production version.
4. ``release`` launches the release phase of the features family for the promoted model's set and the features run the model trained on. The phase
   (``scripts.features.online_release``) reads its own hold record (``online_hold.json``) and ends ``released`` (it loaded the held online data, once),
   ``already_released`` or ``not_held`` (the run loaded itself online, so there is nothing to release), all of which pass, or it refuses by name and the launch
   fails. It runs only after the promotion, and only when the research record names a Production version or none of the key (see the first champion below).
   The chain reads no hold record: the Airflow launch role reads only the records under ``research/``, and the features writer role may read the hold.
5. ``stable_deploy`` asks the serve family for a stable-only deployment (the mode stable): the serve job writes the Production version alone and reads the
   active deployment back, so the API refreshes to that version and the canary share ends.
6. ``notice_final`` tells the owner what happened when the chain has ended. ``notice`` tells the owner once before that, only when the chain has not ended.

A reply is never state. A step passed when the end record of its one launch says succeeded, whatever the launch call returned or raised, and the decision of the
canary is the stored result, read after the check. So a lost reply, a killed task and a second run all go on from what is stored, and no step runs twice. An
ended launch is terminal: a step that failed stays failed for the chain, and trying again needs a new research run.

Every pass reads the stored records into one state (``Chain.state``) and decides everything from it, through two tables. ``POSITIONS`` gives, for the ends of
the launches and the canary result, the outcome that the owner is told and the one step that is still to do. ``NOTICES`` gives the notice that is still to
send. A stored state without a row is an error, never a guess. A pass launches what is to do and what it may launch, reads the state again after each launch
and reports from the last state it read:

- what failed for good: each launch whose end record says failed (but a canary step whose check stored a decision), a canary with no usable result, a refused
  release binding and a malformed receipt. The records hold these, so every later pass and attempt reports them again, in the same words;
- what is still to do. A chain with nothing to do is done. A step that is still to do after its launch has no record of why: the launcher refused it before
  its claim, its reply is lost while its job runs, or its launch record cannot be read. The pass names it with what the launch said, and a later attempt
  launches or joins it again. This is the one thing that a pass reports and no record holds, and it is reported only while the step is still to do.

A record that cannot be read now may say anything: the pass names it, launches nothing more for that type and leaves the chain to a later attempt.

Two passes read that state:

- ``advance`` (the task ``chain``) launches the forward steps: the canary deployment and check, and after a stored ``promote`` the promotion, the release and
  the rollout. It reads and sends no notice.
- ``close`` (in the task ``close``, which also runs after a failed or killed ``chain`` task) ends the canary and tells the owner:

  - a stored ``hold``, or a canary deployment or check that ended with no usable result: the stable deployment, which ends the canary at once, and ``held``.
    ``held_canary_not_ended`` while that deployment has not passed;
  - a canary step that has no end record: nothing is deployed, because the check may yet pass. ``held_canary_not_ended``, and the expiry of the canary is
    the bound;
  - a stored ``promote`` and a promotion with no end record: nothing is deployed, because the alias may yet move. ``promotion_unfinished``;
  - a promotion that ended failed: the stable deployment of the version that the alias names now, and ``promotion_failed``;
  - a promotion that passed: ``promoted`` when the rollout passed too, else ``promoted_not_rolled_out``.

  A stable deployment is still to do until its launch has an end record: one that the launcher refused is launched again by a later attempt.

The state of the chain decides which notice is sent, not the name of the outcome: a rollout that has not ended and one that failed are both
``promoted_not_rolled_out``. While a step is still to do the owner gets one open notice, and another open outcome sends nothing. When none is, the owner gets
the last notice, with or without an open one before it, and nothing follows it. A notice whose launch ended is never launched again, and one that ended failed
is a failure for good, whether it stored its receipt or not.

Both notices launch in the family ``promote``. The launcher starts the last one only after the launch of the open one has ended: while that task runs, or its
end is not known, it refuses the last one before its claim, and the type stays unfinished for a later attempt. The promotion and the canary check are of that
family too, so the launcher refuses the open notice while the task of one of them runs. The ``Recorder`` of the cases has no such family gate, so its cases
show an open notice beside a promotion that still runs.

The task ``close`` follows a chain that has not ended by itself, so nobody has to run the DAG again (``finish``). Each attempt closes every chain, goes on
with the forward steps for the types that are not done and closes those once more. While a type is not done, the task raises an error that Airflow retries:
``CLOSE_RETRIES`` times, ``CLOSE_RETRY_DELAY`` apart, which is as long as the longest canary lives. The last attempt fails and names the types, and the
failed DAG run is the signal: the owner gets no further notice. When every chain is done and one holds a failure for good, the task fails and is not
retried, also for a failure that the task ``chain`` reported before: every attempt would find it again.

One run of ``stable_deploy`` is enough for a chain: a hold, a check with no result, a failed promotion and the rollout exclude each other for good, because the
canary result and an end record are written once. When ``close`` itself is killed, its next attempt goes on from what is stored, and the expiry of the canary
is the bound.

First champion: when the research record names no Production version (``promotion.production_version`` is None), the type
has nothing to run a canary beside. Steps 1 and 2 are skipped, so the chain promotes a challenger whose verdict is ``pass_baseline`` (research chooses
only such a challenger) and goes on with the rollout and the notice. This is a one-time exception to the canary rule for the first
champion only. A record without the key, or one that names a version, keeps the canary.

The first champion also skips the release: a first deploy has no hold record, because ``feature_sets.online_action``
returns ``load`` without a Production model, so there is nothing to release and the chain launches no release for a first champion. With a Production
version the release is launched (a ``release`` phase of the features family, not a read of the hold in Airflow). A record
without the key keeps the release.

The features run of the challenger is the one its training run read, which the research record names (``features_runs``). It is not derived from the base
run, because the training runs read the run IDs the features DAGs chose. The release launch runs under the chain run of its own and names that features run
in its closed parameters (``training_contract.release_parameters_for``), so a retry joins it.

The release binding is checked first: a challenger (not a first champion) whose recorded features run is of the stamp form of before the run ID redesign could
not be released, so the chain deploys nothing and promotes nothing for it, reports the refusal and tells the owner the challenger is held.

One type failing never stops another type's chain. Each pass returns every failure of every type, and its caller fails the DAG task with them.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from functools import cached_property
from typing import Any, Protocol

from orchestration.training_contract import (
    BASE_RUN,
    NOTICE_KINDS,
    RESEARCH_MODELS,
    STORED_RUN,
    chain_run_id,
    json_object,
    model_features_run_id,
    model_label,
    model_text,
    notice_receipt,
    release_parameters_for,
    research_challenger,
    setting_differences,
    stored_record_key,
    trained_run_id,
)

Launch = Callable[[str, str, dict[str, Any]], None]
Read = Callable[[str], bytes | None]
Ended = Callable[[str, str], str | None]
SUCCEEDED, FAILED = "succeeded", "failed"
NO_RESULT = "no_result"  # the canary deployment or its check ended and left no usable result, so none will come
STEP_TEMPLATES = {
    "canary_deploy": "serve_deploy",
    "canary": "canary_check",
    "promote": "promote",
    "release": "release_online",
    "stable_deploy": "serve_deploy",
    "notice": "owner_notice",
    "notice_final": "owner_notice",
}
# What a chain may still have to do, by the name that a failure gives it, and the step that it launches. The stable deployment has two names: the rollout of a
# promotion, and the deployment that ends a canary. ``advance`` launches the forward ones, and ``close`` the others and the owner notice (``NOTICES``).
TO_DO = {
    "canary deploy": "canary_deploy",
    "canary check": "canary",
    "promotion": "promote",
    "release": "release",
    "rollout": "stable_deploy",
    "stable deploy": "stable_deploy",
}
FORWARD = ("canary deploy", "canary check", "promotion", "release", "rollout")
CLOSING = ("stable deploy", "owner notice")
ANY = "any"
# Where the chain of one type stands. The columns are what is stored: the ends of the launches of the canary deployment and of the canary check, what the canary
# came to (``promote``, ``hold``, which a canary without a usable result is too, or None while it may still get one) and the ends of the launches of the
# promotion, the release and the stable deployment. A first champion has a canary that passed and came to ``promote`` and a release that passed. The first row
# that matches gives the outcome that the owner is told and the step that is still to do. A row without a step is an end: no step can change the outcome any
# more.
POSITIONS: tuple[tuple[tuple[str | None, ...], str, str | None], ...] = (
    ((None, ANY, None, ANY, ANY, ANY), "held_canary_not_ended", "canary deploy"),
    ((SUCCEEDED, ANY, None, ANY, ANY, ANY), "held_canary_not_ended", "canary check"),
    ((ANY, ANY, "hold", ANY, ANY, None), "held_canary_not_ended", "stable deploy"),
    ((ANY, ANY, "hold", ANY, ANY, SUCCEEDED), "held", None),
    ((ANY, ANY, "hold", ANY, ANY, FAILED), "held_canary_not_ended", None),
    ((None, ANY, "promote", None, ANY, ANY), "promotion_unfinished", "canary deploy"),
    ((SUCCEEDED, None, "promote", None, ANY, ANY), "promotion_unfinished", "canary check"),
    ((ANY, ANY, "promote", None, ANY, ANY), "promotion_unfinished", "promotion"),
    ((ANY, ANY, "promote", FAILED, ANY, None), "promotion_failed", "stable deploy"),
    ((ANY, ANY, "promote", FAILED, ANY, ANY), "promotion_failed", None),
    ((ANY, ANY, "promote", SUCCEEDED, ANY, SUCCEEDED), "promoted", None),
    ((ANY, ANY, "promote", SUCCEEDED, ANY, FAILED), "promoted_not_rolled_out", None),
    ((ANY, ANY, "promote", SUCCEEDED, FAILED, None), "promoted_not_rolled_out", None),
    ((ANY, ANY, "promote", SUCCEEDED, None, None), "promoted_not_rolled_out", "release"),
    ((ANY, ANY, "promote", SUCCEEDED, SUCCEEDED, None), "promoted_not_rolled_out", "rollout"),
)
OPEN, LAST, MALFORMED = "open", "last", "malformed"
NOTICE_NAMES = {"notice": "the notice before the last one", "notice_final": "the last notice"}
# What the owner is told next. The columns: whether the chain is at an end, what the receipts say (``LAST``: a notice was the last one, ``OPEN``: only an open
# one was sent, ``MALFORMED``, None: nothing) and the ends of the launches of the open notice and of the last one. The first row that matches gives the notice
# to launch, or None. A launch that has an end record is never launched again, and nothing follows a last notice or a malformed receipt.
NOTICES: tuple[tuple[tuple[str | bool | None, ...], str | None], ...] = (
    ((ANY, MALFORMED, ANY, ANY), None),
    ((ANY, LAST, ANY, ANY), None),
    ((True, ANY, ANY, None), "notice_final"),
    ((False, None, None, None), "notice"),
    ((ANY, ANY, ANY, ANY), None),
)


def row_of(table: Sequence[tuple[Any, ...]], stored: tuple[Any, ...]) -> tuple[Any, ...]:
    """What the first row of ``table`` that matches the stored state gives. A state without a row is an error of the table and is never guessed."""
    for wanted, *given in table:
        if all(cell in (ANY, found) for cell, found in zip(wanted, stored, strict=True)):
            return tuple(given)
    raise LookupError(f"the promotion chain has no row for the stored state {stored}")


class StepFailed(RuntimeError):
    """A launching step of the chain did not pass; the message names the cause."""


class RecordRefused(ValueError):
    """A stored record cannot be used for the chain; the message names the record and why."""


class RecordUnreadable(RecordRefused):
    """A stored record could not be read now. It may exist, so nothing may be concluded from it."""


class RunStore(Protocol):
    """The launch records the readiness check reads: the claim of a run's job and the records of its attempt."""

    def run_record(self, run_id: str, job: str, event: str) -> dict[str, Any] | None: ...

    def records(self, run_id: str, job: str, attempts: Sequence[int]) -> Sequence[dict[str, Any]]: ...


@dataclass(frozen=True)
class Challenger:
    """The challenger of one infection type: the model and registered version research chose, the features run its training run read and whether the
    registry has no Production version for the type (the first champion, which has no canary)."""

    hai_type: str
    model: str
    version: str
    features_run: str
    first_champion: bool = False


def launch_claim(store: RunStore, run_id: str, family: str) -> dict[str, Any] | None:
    """The claim of the run's launch in its model's host ``family``, whatever the launch's outcome, or None when nothing was launched. The claim is written
    once, by the first launch of the run, and records the scope that launch is bound to (``request_scope``). Research readiness and the drift decision read
    what trained only through this."""
    return store.run_record(run_id, family, "claim")


RESERVATION = "reservation"


def reservation(store: RunStore, run_id: str, family: str) -> dict[str, Any] | None:
    """The reservation that a drift decision of the training group wrote under the training run ``run_id`` in its model's host ``family``, or None. It is
    written once, before the decision's trigger, and holds the settings the run must train with (``reservation_scope``) and the drift run that decided."""
    return store.run_record(run_id, family, RESERVATION)


def reservation_record(run_id: str, family: str, scope: Mapping[str, Any], drift_run: str, at: str) -> dict[str, Any]:
    """The reservation of a training run of the group, as the launch store writes it once."""
    return {"schema_version": 1, "event": RESERVATION, "run_id": run_id, "job": family, "at": at, "scope": dict(scope), "drift_run": drift_run}


def reservation_problem(found: Mapping[str, Any] | None, run_id: str, scope: Mapping[str, Any], group_run: bool) -> str | None:
    """Why the training run ``run_id`` may not train with the settings ``scope`` (``reservation_scope``) given its reservation ``found``: the reservation binds
    other settings, or the run is a run of the drift training group (``group_run``) and has none. None when the reservation binds exactly ``scope``, or when
    a run outside the group has none. The message names the run IDs, the model and the names of the settings that differ, never their values."""
    model = model_label(str(scope["model"]))
    if found is None:
        if not group_run:
            return None
        return (
            f"the training run {run_id} of {model} is a run of the drift training group, which only the drift decision of its base reserves and starts, and "
            "the launch store holds no reservation of it"
        )
    differs = setting_differences(found["scope"], scope)
    if not differs:
        return None
    return f"the training run {run_id} of {model} is reserved by drift run {found['drift_run']} for other settings ({', '.join(differs)})"


VERDICT = "verdict"
# The job under which the verdict of a base run is stored: the drift checks gave it.
VERDICT_JOB = "drift"


def verdict_record(base_run: str, judges: Mapping[str, str | None], types: Sequence[str], drift_run: str, at: str) -> dict[str, Any]:
    """The verdict of a base run, as the launch store writes it once: the HAI types that every model of the base trains, the Production model that judged each
    type (``judges``; None: it has none) and the drift run whose decision was the first to know them."""
    stored = {"schema_version": 1, "event": VERDICT, "run_id": base_run, "job": VERDICT_JOB, "at": at}
    return {**stored, "judges": dict(judges), "hai_types": list(types), "drift_run": drift_run}


def verdict_problem(found: Mapping[str, Any], judges: Mapping[str, str | None], types: Sequence[str]) -> str | None:
    """Why a decision for ``types`` may not start a training on a base run whose stored verdict is ``found``, or None when both train the same types. The
    message names each type whose Production model changed since."""
    if found["hai_types"] == list(types):
        return None
    changed = [
        f"the Production model of {hai_type} was {model_text(found['judges'].get(hai_type))} and is {model_text(judge)}"
        for hai_type, judge in judges.items()
        if found["judges"].get(hai_type) != judge
    ]
    return f"the drift run {found['drift_run']} decided first and gave another list of types to train ({'; '.join(changed) or 'by the same Production models'})"


def launch_end(store: RunStore, run_id: str, family: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """The claim of the run's one launch in the host ``family`` and the end record of the attempt it names, each None when it is not there."""
    claim = launch_claim(store, run_id, family)
    if claim is None:
        return None, None
    return claim, {record["event"]: record for record in store.records(run_id, family, [claim["attempt"]])}.get("end")


def trained_claim(store: RunStore, run_id: str, family: str) -> dict[str, Any] | None:
    """The claim of the run's training launch in its model's host ``family`` (``launch_claim``) when the attempt it names ended with every acceptance check
    passed, else None (no launch, or one that failed, timed out, was cancelled or has not ended)."""
    claim, end = launch_end(store, run_id, family)
    return claim if end is not None and end["outcome"] == "succeeded" else None


def features_family(model: str) -> str:
    """The host family of the features job of ``model``'s set."""
    return f"features_{model}"


def publication_base(store: RunStore, features_run: str, model: str) -> str | None:
    """The base run that the model set's features run ``features_run`` of ``model`` read: the input run that its passed launch is bound to (the claim's
    ``input_run``, which the job's base pin and publish record carry to the publication the training extractor reads). None when that launch has not passed
    or is bound to no base run. It is never parsed from the run ID."""
    claim = trained_claim(store, features_run, features_family(model))
    if claim is None:
        return None
    base: str = claim["bound"]["input_run"]
    return base if re.fullmatch(BASE_RUN, base) else None


def publication_base_problem(store: RunStore, model: str, features_run: str, base_run: str) -> str | None:
    """Why the features run ``features_run`` of ``model``'s set is not a publication of the base run ``base_run`` that a request names, read from what its
    launch recorded (``publication_base``), or None when it records exactly that base run."""
    recorded = publication_base(store, features_run, model)
    if recorded == base_run:
        return None
    if recorded is None:
        return (
            f"the features run {features_run} of {model_text(model)} records no base run: the launch store holds no passed launch of it bound to a base run, "
            f"so it is not a publication of base run {base_run}"
        )
    return f"the features run {features_run} of {model_text(model)} was built from base run {recorded}, not from base run {base_run} that the request names"


def base_publication_problems(store: RunStore, base_run: str, models: Sequence[str] = RESEARCH_MODELS) -> list[str]:
    """Why the features runs of ``models``' sets on ``base_run`` are not all publications of that base run, one reason per model, in model order."""
    found = (publication_base_problem(store, model, model_features_run_id(base_run, model), base_run) for model in models)
    return [problem for problem in found if problem is not None]


def trained(store: RunStore, run_id: str, family: str) -> bool:
    """True when the training job of the run, launched in its model's host ``family``, ended with every acceptance check passed."""
    return trained_claim(store, run_id, family) is not None


def trained_claims(store: RunStore, base_run: str, family_of_model: Callable[[str], str]) -> dict[str, dict[str, Any] | None]:
    """The claim of the passed training launch of each model research waits for (m1, m2, m4 and m6) on the base run, in model order, or None for a model
    without one. The launch store is the one authority for what trained: research readiness reads these claims and nothing from Airflow."""
    return {model: trained_claim(store, trained_run_id(base_run, model), family_of_model(model)) for model in RESEARCH_MODELS}


def stored_object(read: Read, key: str) -> dict[str, Any] | None:
    """Read a stored record, which must be a JSON object, or None when the key is absent."""
    body = read(key)
    if body is None:
        return None
    document = json_object(body)
    if document is None:
        raise RecordRefused(f"{key} is not a JSON object")
    return document


def research_document(read: Read, research_run: str, hai_type: str) -> tuple[str, dict[str, Any]]:
    """The key and the document of the type's research record, which must be a record of that type."""
    key = stored_record_key("research", research_run, hai_type)
    document = stored_object(read, key)
    if document is None:
        raise RecordRefused(f"{key} is not stored")
    if document.get("hai_type") != hai_type:
        raise RecordRefused(f"{key} is a record of another type: its hai_type is not {hai_type}")
    return key, document


def named_in(key: str, document: Mapping[str, Any]) -> tuple[str, str] | None:
    """The model and version of the challenger in a research record, or None for a type without one. A record that says neither is refused
    (``training_contract.research_challenger``)."""
    try:
        challenger = research_challenger(document)
    except ValueError as error:
        raise RecordRefused(f"{key} {error}") from None
    return None if challenger is None else (challenger["model"], challenger["version"])


def challenger_named(read: Read, research_run: str, hai_type: str) -> tuple[str, str] | None:
    """The model and version of the challenger in the type's research record, or None for a type without one. A record that does not name a promotable
    candidate is refused."""
    key, document = research_document(read, research_run, hai_type)
    return named_in(key, document)


def challenger_of(read: Read, research_run: str, hai_type: str) -> Challenger | None:
    """The challenger in the type's research record with its features run and whether it is the first champion, or None for a type without a challenger.

    The features run is the one the record names for the model. A record that names none, or names a malformed one, is refused, because the hold check needs
    the real run. The challenger is the first champion only when the record carries ``production_version`` and it is None: a record without the key is of
    unknown state and keeps the canary.
    """
    key, document = research_document(read, research_run, hai_type)
    named = named_in(key, document)
    if named is None:
        return None
    runs = document.get("features_runs")
    features_run = runs.get(named[0]) if isinstance(runs, dict) else None
    if not isinstance(features_run, str) or not re.fullmatch(STORED_RUN, features_run):
        raise RecordRefused(f"{key} names no features run for {named[0]}")
    promotion = document["promotion"]
    if (
        "production_version" in promotion
        and promotion["production_version"] is not None
        and not (isinstance(promotion["production_version"], str) and promotion["production_version"])
    ):
        raise RecordRefused(f"{key} names a Production version that is not a version number or None")
    return Challenger(hai_type, named[0], named[1], features_run, "production_version" in promotion and promotion["production_version"] is None)


def canary_held(read: Read, research_run: str, hai_type: str, model: str, version: str) -> bool:
    """True when the canary check of the candidate has stored the decision hold. False when it has stored nothing yet or the decision promote."""
    return stored_decision(read, research_run, hai_type, model, version) == "hold"


def stored_decision(read: Read, research_run: str, hai_type: str, model: str, version: str) -> str | None:
    """The stored decision, promote or hold, of the canary check of one research run, type, model and version, or None when nothing is stored."""
    key = stored_record_key("canary", research_run, hai_type)
    document = stored_object(read, key)
    if document is None:
        return None
    expected = {"research_run": research_run, "hai_type": hai_type, "model": model, "version": version}
    other = [name for name in expected if document.get(name) != expected[name]]
    if other:
        raise RecordRefused(f"{key} is of another candidate: it differs in {', '.join(other)}")
    if document.get("decision") not in ("promote", "hold"):
        raise RecordRefused(f"{key} holds a decision that is not promote or hold")
    return str(document["decision"])


@dataclass(frozen=True)
class Steps:
    """What the chain calls: a launch of one step under a run, a read of a stored record, and the end of a launch (``ended``): ``succeeded`` or ``failed`` from
    the end record of the run's one launch, or None when it has none."""

    launch: Launch
    read: Read
    ended: Ended


@dataclass(frozen=True)
class State:
    """What the stored records of one chain say now: the outcome that the owner is told, what is still to do (the name that a failure gives a step and the
    step: at most one step of the chain and one notice) and what failed for good. A chain with nothing to do is done: no later attempt changes it."""

    outcome: str
    todo: dict[str, str]
    failed: list[str]


@dataclass(frozen=True)
class Chain:
    """The chain of one type's challenger after a research run, for one attempt of a task. ``replies`` holds what the last launch of each step said in this
    attempt. It is reported only for a step that the records still show as to do."""

    challenger: Challenger
    research_run: str
    steps: Steps
    replies: dict[str, str] = field(default_factory=dict)

    @cached_property
    def runs(self) -> dict[str, str]:
        """The run of the one launch of each step."""
        return {step: chain_run_id(self.research_run, self.challenger.hai_type, step) for step in STEP_TEMPLATES}

    def ended(self, step: str) -> str | None:
        return self.steps.ended(STEP_TEMPLATES[step], self.runs[step])

    def request(self, step: str, outcome: str) -> dict[str, Any]:
        """The closed parameters of a step's launch. A notice says ``outcome``."""
        hai_type = self.challenger.hai_type
        if step in ("canary_deploy", "stable_deploy"):
            return {"hai_type": hai_type, "deploy_mode": step.removesuffix("_deploy")}
        if step == "promote":
            return {"hai_type": hai_type, "model_version": self.challenger.version, "promotion_mode": "promote", "mlflow": "aws"}
        if step == "release":
            return dict(self.release_request())
        return {"research_run": self.research_run, "hai_type": hai_type, "mlflow": "aws", **({} if step == "canary" else {"outcome": outcome})}

    def launch(self, step: str, outcome: str) -> str:
        """Launch a step under the run of its own and return what the launch said. Only the end record of the launch says whether the step passed."""
        try:
            self.steps.launch(STEP_TEMPLATES[step], self.runs[step], self.request(step, outcome))
        except StepFailed as error:
            return str(error)
        return "its launch has no end record"

    def release_request(self) -> dict[str, str]:
        return {"hai_type": self.challenger.hai_type, "model": self.challenger.model, "features_run": self.challenger.features_run}

    def release_refused(self) -> str | None:
        """Why the challenger's features run could not be released, or None. The research record is history and may name a features run of the stamp form, which
        the release takes no more (a request takes the run ID form alone). A first champion launches no release."""
        if self.challenger.first_champion:
            return None
        try:
            release_parameters_for(self.release_request())
        except ValueError as error:
            return f"{error} ({self.challenger.features_run}); nothing was deployed or promoted"
        return None

    def canary(self, ends: Mapping[str, str | None]) -> tuple[str | None, str | None]:
        """What the canary came to, and why a stored result cannot be used: ``promote`` or ``hold`` as stored, ``NO_RESULT``, or None while a step has no end
        record. A record that cannot be read now raises ``StepFailed``. The end records in ``ends`` were read before the result: a check that ends between the
        two reads then has no end here, never an end without its result."""
        challenger = self.challenger
        decision, reason = None, None
        try:
            decision = stored_decision(self.steps.read, self.research_run, challenger.hai_type, challenger.model, challenger.version)
        except RecordUnreadable as error:
            raise StepFailed(str(error)) from None
        except RecordRefused as error:
            reason = str(error)
        return decision or (NO_RESULT if ends["canary_deploy"] == FAILED or ends["canary"] is not None else None), reason

    def position(self) -> tuple[str, str | None, list[str]]:
        """Where the chain stands by what is stored (``POSITIONS``): the outcome, what is still to do and what failed for good. A launch that ended failed is
        a failure for good, except a canary step whose check stored a decision: the stored decision counts."""
        if (refused := self.release_refused()) is not None:
            return "held", None, [f"release binding: {refused}"]
        first = self.challenger.first_champion
        ends = {step: SUCCEEDED if first and step not in ("promote", "stable_deploy") else self.ended(step) for step in dict.fromkeys(TO_DO.values())}
        decision, reason = ("promote", None) if first else self.canary(ends)
        failed = []
        if decision == NO_RESULT and ends["canary_deploy"] == FAILED:
            failed.append("canary deploy: its launch ended failed")
        if decision == NO_RESULT and (ends["canary"] is not None or reason is not None):
            failed.append(f"canary check: {reason or 'the check stored no result'}")
        stored = (ends["canary_deploy"], ends["canary"], "hold" if decision == NO_RESULT else decision, ends["promote"], ends["release"], ends["stable_deploy"])
        outcome, name = row_of(POSITIONS, stored)
        deployment = "rollout" if ends["promote"] == SUCCEEDED else "stable deploy"
        ended = {"promotion": ends["promote"], "release": ends["release"], deployment: ends["stable_deploy"]}
        return outcome, name, failed + [f"{launch}: its launch ended failed" for launch, end in ended.items() if end == FAILED]

    def sent(self) -> list[bool]:
        """Whether each notice with a receipt was the last one of the chain. A malformed receipt is refused."""
        found = []
        for kind in NOTICE_KINDS:
            key = stored_record_key(kind, self.research_run, self.challenger.hai_type)
            document = stored_object(self.steps.read, key)
            try:
                found += [] if document is None else [notice_receipt(kind, document)[1]]
            except ValueError as error:
                raise RecordRefused(f"{key} {error}") from None
        return found

    def notices(self, ended: bool) -> tuple[str | None, list[str]]:
        """What the owner is told next by what is stored (``NOTICES``), for a chain that is at an end or not: the notice to launch, or None, and what failed
        for good. A notice whose launch ended failed stays a failure, whatever its receipt and the other notice say."""
        ends = {kind: self.ended(kind) for kind in NOTICE_KINDS}
        failed = [f"owner notice: {NOTICE_NAMES[kind]} failed: its launch ended failed" for kind in NOTICE_KINDS if ends[kind] == FAILED]
        try:
            sent = self.sent()
            told = LAST if any(sent) else OPEN if sent else None
        except RecordUnreadable as error:
            raise StepFailed(str(error)) from None
        except RecordRefused as error:
            told, failed = MALFORMED, [f"owner notice: {error}", *failed]
        return row_of(NOTICES, (ended, told, ends["notice"], ends["notice_final"]))[0], failed

    def state(self, notices: bool) -> State:
        """Read what is stored. The task ``chain`` reads no notice: it launches none and reports none."""
        outcome, name, failed = self.position()
        todo = {} if name is None else {name: TO_DO[name]}
        if not notices:
            return State(outcome, todo, failed)
        notice, more = self.notices(name is None)
        return State(outcome, todo if notice is None else {**todo, "owner notice": notice}, failed + more)

    def settle(self, allowed: Collection[str]) -> tuple[list[str], bool]:
        """One pass. Launch the steps that the stored records ask for and that the pass may launch, each one once, and read the records again after each
        launch. Return what failed and whether the chain is done, both read from the records after the last launch. A step that the records still show as to
        do after its launch has no record of why: it is named with what its launch said in this attempt. A record that cannot be read now ends the pass, and
        the chain stays open for a later attempt."""
        tried: set[str] = set()
        try:
            while True:
                state = self.state("owner notice" in allowed)
                name = next((name for name in state.todo if name in allowed and name not in tried), None)
                if name is None:
                    return [*state.failed, *(f"{name}: {self.replies[name]}" for name in state.todo if name in self.replies)], not state.todo
                tried.add(name)
                self.replies[name] = self.launch(state.todo[name], state.outcome)
        except StepFailed as error:
            return [f"stored state: {error}"], False


def attempt(research_run: str, hai_types: Sequence[str], steps: Steps, passes: Sequence[Collection[str]]) -> tuple[list[str], list[str]]:
    """Run the passes over the chain of each listed type that has a challenger, each type isolated: the first pass for every type, then the others for each type
    that has something left to do. Return every failure and the types that a later attempt may still end, both in the order of the types, as the last pass of
    each type read them from the stored records (``Chain.settle``). A malformed research record stays as it is, and one that cannot be read now is left for a
    later attempt."""
    found: dict[str, tuple[list[str], bool]] = {}
    chains: dict[str, Chain] = {}
    for hai_type in hai_types:
        try:
            challenger = challenger_of(steps.read, research_run, hai_type)
        except RecordRefused as error:
            found[hai_type] = [f"research record: {error}"], not isinstance(error, RecordUnreadable)
            continue
        if challenger is not None:
            chains[hai_type] = Chain(challenger, research_run, steps)
            found[hai_type] = chains[hai_type].settle(passes[0])
    for hai_type, chain in chains.items():
        for later in passes[1:] if not found[hai_type][1] else ():
            found[hai_type] = chain.settle(later)
    return [f"{hai_type} {line}" for hai_type, (lines, _) in found.items() for line in lines], [hai_type for hai_type, (_, done) in found.items() if not done]


def advance(research_run: str, hai_types: Sequence[str], steps: Steps) -> list[str]:
    """Launch the forward steps of every listed type's chain that the records allow, and return every failure of the steps of the chain that the records hold
    after that."""
    return attempt(research_run, hai_types, steps, [FORWARD])[0]


def close(research_run: str, hai_types: Sequence[str], steps: Steps) -> tuple[list[str], list[str]]:
    """End every listed type's chain (the canary and the owner notice) by what is stored, and return every failure that the records hold after that and the
    types whose chain has not ended."""
    return attempt(research_run, hai_types, steps, [CLOSING])


def finish(research_run: str, hai_types: Sequence[str], steps: Steps) -> tuple[list[str], list[str]]:
    """One attempt of the task ``close``: close every listed type's chain, then go on with each one that has not ended (the forward pass joins a launch that
    still runs and launches what is left) and close it once more. Every type is closed first, so no canary and no notice waits for the steps of another type.
    Return the failures and the types whose chain still has not ended, as the last pass of each type read them from the stored records."""
    return attempt(research_run, hai_types, steps, [CLOSING, FORWARD, CLOSING])
