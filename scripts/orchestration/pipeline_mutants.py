"""The first DAG's cases, held to what they claim: for each behaviour the suite claims, a change that removes it must make at least one case fail.

Each mutant is one change in memory to one source file (``source_mutants.mutated``) and the suites of cases that claim the behaviour. ``run`` returns, for each
mutant, the first case that failed with it on. A mutant with no failing case is a claim that nothing proves. ``unchanged`` runs the suites on the real code and
must return no failure, so that a failing case under a mutant is the mutant's doing. One failing case is the proof, so a mutant runs no case after it. The
quickest cases of the unchanged run come first, so the slow cases run only for the mutants that no quick case notices. ``WORKERS`` processes share the mutants.
"""

from __future__ import annotations

import contextlib
import importlib.util
import inspect
import multiprocessing
import queue
import sys
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration.training_contract import PIPELINE_DAG
from scripts.orchestration import airflow_mode_cases, ecs_chain_cases, ingestion_schedule_cases, pipeline_cases, source_mutants, trigger_dag, trigger_dag_cases
from scripts.orchestration.ecs_adapter_cases import require

ROOT = Path(__file__).resolve().parents[2]
RUNTIME = "orchestration/dag_runtime.py"
PIPELINE = "dags/pipeline_dag.py"
STAND_IN = "scripts/orchestration/airflow_api_fake.py"
GRAPH = "orchestration/graph.py"
METADATA_CASES = {name: case for name, case in ecs_chain_cases.CASES.items() if name.startswith("metadata_start")}
START_CASES = {name: case for name, case in ingestion_schedule_cases.CASES.items() if "pipeline" in name or "first_dag" in name or "retry_starts" in name}
BIND_CASES = {name: case for name, case in airflow_mode_cases.CASES.items() if "bind_code" in inspect.getsource(case)}
TRIGGER = "scripts/orchestration/trigger_dag.py"
PREFLIGHT = "orchestration/ecs_preflight.py"
CONTRACT = "orchestration/training_contract.py"


def trigger_group(name: str) -> Callable[[], None]:
    """A group of the host command's checks as one case: it fails when any check of the group is false."""

    def case() -> None:
        wrong = [check for check, passed in trigger_dag_cases.GROUPS[name]().items() if not passed]
        require(not wrong, f"{name}: {wrong}")

    return case


SUITES: dict[str, dict[str, Callable[[], Any]]] = {
    "pipeline": pipeline_cases.CASES,
    "metadata": METADATA_CASES,
    "start": START_CASES,
    "bind": BIND_CASES,
    "trigger": {name: trigger_group(name) for name in trigger_dag_cases.GROUPS},
}


@dataclass(frozen=True)
class Mutant:
    """One removed behaviour: what the suite claims, the one change that removes it and the suite that must notice."""

    behaviour: str
    path: str
    old: str
    new: str
    suite: str = "pipeline"


MUTANTS = (
    Mutant(
        "a child that is running is waited for until it ends",
        RUNTIME,
        '        if state == "success":\n            return f"{dag_id} run {run_id} succeeded"',
        '        if state in ("success", "running"):\n            return f"{dag_id} run {run_id} succeeded"',
    ),
    Mutant(
        "a child that is queued or running is never waited for",
        RUNTIME,
        '        if state == "success":\n            return f"{dag_id} run {run_id} succeeded"',
        '        if state in ("success", "running", "queued"):\n            return f"{dag_id} run {run_id} succeeded"',
    ),
    Mutant(
        "a child that failed fails the stage",
        RUNTIME,
        '        if state == "failed":\n            raise ChildRunFailed(f"{dag_id} run {run_id} failed")',
        '        if state == "failed":\n            return f"{dag_id} run {run_id} succeeded"',
    ),
    Mutant(
        "a child that exists is checked against the settings of the stage",
        RUNTIME,
        '            if problem is not None:\n                raise ChildRunFailed(f"{dag_id} run {run_id} exists but',
        '            if False:\n                raise ChildRunFailed(f"{dag_id} run {run_id} exists but',
    ),
    Mutant(
        "the defaults of a form fill in what a hand start left out",
        RUNTIME,
        "wanted, seen = sorted_types({**(defaults or {}), **expected}), sorted_types({**(defaults or {}), **named})",
        "wanted, seen = sorted_types(expected), sorted_types(named)",
    ),
    Mutant(
        "a setting the pipeline does not set is refused",
        RUNTIME,
        'problems.append("a parameter that the pipeline does not set")',
        "pass",
    ),
    Mutant(
        "the lineage setting the provider adds to a triggered run is left out of the settings check",
        RUNTIME,
        "        if name in free or name == LINEAGE_CONF_KEY:\n",
        "        if name in free:\n",
    ),
    Mutant("a setting the run lacks is refused", RUNTIME, 'problems.append(f"{name}: missing")', "pass"),
    Mutant("a setting with another value is refused", RUNTIME, "        elif seen[name] != wanted[name]:\n", "        elif False:\n"),
    Mutant(
        "a child that exists is never asked for again",
        RUNTIME,
        "    if record is None:\n        if paused():\n",
        "    if True:\n        if paused():\n",
    ),
    Mutant(
        "a paused DAG fails a stage that has no run",
        RUNTIME,
        '        if paused():\n            raise ChildRunFailed(f"{dag_id} is paused, so its run {run_id} would',
        '        if False:\n            raise ChildRunFailed(f"{dag_id} is paused, so its run {run_id} would',
    ),
    Mutant(
        "a queued child of a paused DAG fails the stage",
        RUNTIME,
        '        if state == "queued" and paused():',
        "        if False:",
    ),
    Mutant(
        "a stage's wait ends at its limit",
        RUNTIME,
        '        if CLOCK() >= deadline:\n            raise ChildRunFailed(f"{dag_id} run {run_id} is still',
        '        if False:\n            raise ChildRunFailed(f"{dag_id} run {run_id} is still',
    ),
    Mutant("a wait outlives the failed API reads of a restart", RUNTIME, "READ_FAILURES = 10\n", "READ_FAILURES = 9\n"),
    Mutant(
        "a wait ends when the API stays away", RUNTIME, "            if failures > READ_FAILURES or CLOCK() >= deadline:", "            if CLOCK() >= deadline:"
    ),
    Mutant(
        "a wait whose limit passes while the API is away ends at its limit",
        RUNTIME,
        "            if failures > READ_FAILURES or CLOCK() >= deadline:",
        "            if failures > READ_FAILURES:",
    ),
    Mutant("a refused API request is not waited out", RUNTIME, "(ApiUnavailable if status >= 500 else", "(ApiUnavailable if status >= 400 else"),
    Mutant(
        "a poll that loses an answer reads every route again",
        RUNTIME,
        "            except READ_FAILED:\n                raise\n            except Exception as error:  # a wrong",
        "            except Exception as error:  # a wrong",
    ),
    Mutant(
        "the check of the pipeline's DAGs refuses a paused or missing DAG",
        RUNTIME,
        '    if problems:\n        raise ChildRunFailed(\n            "the pipeline cannot run: "',
        '    if False:\n        raise ChildRunFailed(\n            "the pipeline cannot run: "',
    ),
    Mutant(
        "the pipeline waits for every model route",
        RUNTIME,
        "    missing: dict[str, Absence] = {}\n",
        '    return "no wait"\n    missing: dict[str, Absence] = {}\n',
    ),
    Mutant(
        "a failed model route fails the pipeline",
        RUNTIME,
        '    if any(route.outcome == "failed" for route in reading.routes):\n',
        "    if False:\n",
    ),
    Mutant(
        "a route run is checked against the settings of its route",
        RUNTIME,
        '        if problem is not None:\n            self.finish("failed", f"run {self.run} of {self.dag} was started with other',
        '        if False:\n            self.finish("failed", f"run {self.run} of {self.dag} was started with other',
    ),
    Mutant(
        "a route run that never appears fails the route",
        RUNTIME,
        "if self.absent.seconds >= CREATION_GRACE.total_seconds():",
        "if False:",
    ),
    Mutant(
        "the time a run may take to appear counts over the polls",
        RUNTIME,
        "still_missing(self.missing.get(self.run))",
        "still_missing(None)",
    ),
    Mutant(
        "the time a run may take to appear counts only while every poll finds it missing",
        RUNTIME,
        "reading, missing = latest, latest.missing\n",
        "reading, missing = latest, {**missing, **latest.missing}\n",
    ),
    Mutant(
        "a drift run that only the second read of a poll found gets the whole time to appear anew",
        RUNTIME,
        " and again.get(route.run) is None},",
        "},",
    ),
    Mutant(
        "slow reads do not stretch the time a route run may take to appear",
        RUNTIME,
        "before.seconds + min(now - before.last, 2 * POLL_SECONDS)",
        "before.seconds + POLL_SECONDS",
    ),
    Mutant(
        "an outage does not use up the time a route run may take to appear",
        RUNTIME,
        "before.seconds + min(now - before.last, 2 * POLL_SECONDS)",
        "before.seconds + now - before.last",
    ),
    Mutant("Airflow does not end a task before its own wait ends", PIPELINE, "WAIT_MARGIN = timedelta(minutes=15)", "WAIT_MARGIN = timedelta(0)"),
    Mutant(
        "the routes' wait ends at its limit",
        RUNTIME,
        "        if CLOCK() >= deadline:\n            ending = ",
        "        if False:\n            ending = ",
    ),
    Mutant(
        "a drift run that trained no type ends its route in success",
        RUNTIME,
        '            return "done", "the drift checks trained no type',
        '            return "failed", "the drift checks trained no type',
    ),
    Mutant(
        "a model that no drift run decided for does not end in success",
        RUNTIME,
        '        if any(decision is not None and decision["quiet"] for decision in decisions.values()):\n',
        "        if True:\n",
    ),
    Mutant(
        "a decision for no training counts, whichever drift run made it",
        RUNTIME,
        "for decision in decisions.values()):\n",
        "for decision in [decisions[self.drift_run_id]]):\n",
    ),
    Mutant(
        "a drift run that waited says nothing about whether any type trains",
        RUNTIME,
        'if any(decision is not None and decision["quiet"] for',
        'if any(decision is not None and decision["requests"] == 0 for',
    ),
    Mutant(
        "a decision that does not say whether a type trains fails the wait",
        RUNTIME,
        'requests, quiet = left["requests"], left["quiet"]',
        'requests, quiet = left["requests"], bool(left.get("quiet"))',
    ),
    Mutant(
        "a trigger whose record names no run or no types fails the wait",
        RUNTIME,
        "        if not all(isinstance(run, str) and isinstance(types, list) for run, types in asked.items()):\n",
        "        if False:\n",
    ),
    Mutant(
        "a repeated pipeline whose training runs exist reads no decision of a drift run",
        RUNTIME,
        "        self.asked = triggered_requests(self.run)\n",
        '        self.asked = triggered_requests(self.run)\n        if drift_decision(self.run) is None:\n            raise RuntimeError("no decision")\n',
    ),
    Mutant(
        "a drift run that left no decision is named with the run to clear",
        RUNTIME,
        "    if status == 404:\n        return None\n\n    def build() -> Decision:\n",
        "    if False:\n        return None\n\n    def build() -> Decision:\n",
    ),
    Mutant(
        "a failure that a clear repairs names the runs to clear",
        RUNTIME,
        '    if not drifts:\n        return ""\n',
        '    if True:\n        return ""\n',
    ),
    Mutant(
        "every poll reads the routes anew, so that no route keeps what an earlier poll concluded",
        RUNTIME,
        "    routes = model_routes(base_run, missing)\n    problems",
        "    routes = vars(read_routes).setdefault(base_run, model_routes(base_run, missing))\n    problems",
    ),
    Mutant(
        "the text of a wait that ends at its limit comes from a reading that is taken then",
        RUNTIME,
        "        if CLOCK() >= deadline:\n            ending = ",
        "        if CLOCK() + POLL_SECONDS >= deadline:\n            SLEEP(POLL_SECONDS)\n            ending = ",
    ),
    Mutant(
        "the routes go on from the drift runs after each route read its own in the same poll",
        RUNTIME,
        "    each(ModelRoute.advance)\n    unread = list(cut)\n    each(lambda route: route.after_drift() if route.passed and route not in unread else None)\n",
        "    each(lambda route: (route.advance(), route.after_drift() if route.passed else None))\n    unread = list(cut)\n",
    ),
    Mutant(
        "the wait ends only on drift runs that are as they were read",
        RUNTIME,
        "if not reading.moved and all(",
        "if all(",
    ),
    Mutant(
        "a drift run that was cleared and ended in the same state again is noticed",
        RUNTIME,
        "and again[run] != read]",
        'and (again[run] or {}).get("state") != (read or {}).get("state")]',
    ),
    Mutant(
        "a drift run that appeared while a poll was taken is waited for",
        RUNTIME,
        "and again[run] != read]",
        "and read is not None and again[run] != read]",
    ),
    Mutant(
        "an error of a read ends the wait only when no drift run was cleared meanwhile",
        RUNTIME,
        "if latest.problem is not None and not latest.moved:",
        "if latest.problem is not None:",
    ),
    Mutant(
        "an error of a read that no clear explains ends the wait",
        RUNTIME,
        "if latest.problem is not None and not latest.moved:",
        "if False:",
    ),
    Mutant(
        "a reading that did not hold does not renew the limit of the wait",
        RUNTIME,
        "        if CLOCK() >= deadline:\n            ending = ",
        "        if reading.moved:\n            deadline = CLOCK() + limit.total_seconds()\n        if CLOCK() >= deadline:\n            ending = ",
    ),
    Mutant(
        "a reading that did not hold at the limit gives no failure and no way on",
        RUNTIME,
        "    if reading.moved:\n",
        "    if False:\n",
    ),
    Mutant(
        "a reading that did not hold at the limit names the error that its reads ended in",
        RUNTIME,
        "{error}. When this pipeline run has ended",
        ". When this pipeline run has ended",
    ),
    Mutant(
        "a reading that did not hold at the limit names the pipeline run to clear",
        RUNTIME,
        "When this pipeline run has ended, {to_clear(pipeline_run_of(base_run))}, which reads every route anew",
        "Start a new pipeline run",
    ),
    Mutant(
        "a text that asks for a clear says when to clear the pipeline run again",
        RUNTIME,
        '"because it ended before a drift run was cleared, clear the pipeline run again"',
        '"abandon this pipeline"',
    ),
    Mutant(
        "a task that waits runs longer than its wait, which then ends with an error of its own",
        PIPELINE,
        "    return wait + WAIT_MARGIN\n",
        "    return wait\n",
    ),
    Mutant(
        "a request that no trigger started is named with the drift run to clear",
        RUNTIME,
        '        if untriggered := {run: decision["requests"] for run, decision in skipped.items() if decision is not None and decision["requests"]}:\n',
        "        if untriggered := dict[str, int]():\n",
    ),
    Mutant(
        "a promotion route needs the drift checks of the other promotion models",
        RUNTIME,
        "            route.peers = route.basis = together\n",
        "            pass\n",
    ),
    Mutant(
        "a route follows the training run that the drift run of another model asked for",
        RUNTIME,
        "for starter in self.starters if training in starter.asked]",
        "for starter in self.peers if training in starter.asked]",
    ),
    Mutant(
        "a route waits for every drift run that can still ask for its training run",
        RUNTIME,
        '        if any(not starter.passed and starter.outcome != "failed" for starter in self.starters):\n            return\n',
        "",
    ),
    Mutant(
        "a route does not wait for a drift run that ended without a passed check",
        RUNTIME,
        'if any(not starter.passed and starter.outcome != "failed" for starter',
        "if any(not starter.passed for starter",
    ),
    Mutant(
        "a failed drift check of another model that can be the judge of a type is named and no run to clear",
        RUNTIME,
        " for starter in self.starters if not starter.passed):\n",
        " for starter in self.starters if False):\n",
    ),
    Mutant(
        "a drift run that started the trainings of others because it waited is not told as one that left this one out",
        RUNTIME,
        'if peer.started in STARTED and (decision is None or decision["outcome"] == "decided"):',
        "if peer.started in STARTED:",
    ),
    Mutant(
        "a drift run that decided and left a training run of its own set out is named",
        RUNTIME,
        'if peer.started in STARTED and (decision is None or decision["outcome"] == "decided"):',
        'if peer.started in STARTED and decision is not None and decision["outcome"] == "decided":',
    ),
    Mutant(
        "a promotion drift check that did not pass holds the other promotion routes",
        RUNTIME,
        '                if peer.outcome == "failed":\n',
        "                if False:\n",
    ),
    Mutant(
        "a drift run that failed after its check passed is not read as a failed check",
        RUNTIME,
        'if task_outcome(self.dag, self.run, "drift_run") == "success":',
        "if False:",
    ),
    Mutant(
        "a training run that exists after a failed drift run is followed to its end",
        RUNTIME,
        "        if askers := [starter for starter in self.starters if training in starter.asked]:\n",
        "        if (askers := [starter for starter in self.starters if training in starter.asked]) and not failures:\n",
    ),
    Mutant(
        "a route that followed its training after a failed drift run ends failed",
        RUNTIME,
        "            self.types, self.cause = [starter.asked[training] for starter in askers], failures\n",
        '            self.types, self.cause = [starter.asked[training] for starter in askers], ""\n',
    ),
    Mutant(
        "a route follows only a training run that a trigger created or found",
        RUNTIME,
        "            return\n        self.basis = self.starters\n",
        '            return\n        if found := dag_run("training_dag", training):\n            self.types = [found["conf"]["hai_types"]]\n'
        '            self.move("training", "training_dag", training)\n            return\n        self.basis = self.starters\n',
    ),
    Mutant(
        "a training and a research run are held to the HAI types that the decision asked for",
        RUNTIME,
        '        if "hai_types" not in free:\n',
        "        if True:\n",
    ),
    Mutant(
        "a failed decision is named",
        RUNTIME,
        '            if self.decide == "failed":\n',
        "            if False:\n",
    ),
    Mutant("a routes' wait that ends names the failures so far", RUNTIME, "found = dict.fromkeys((*ended, *carried))", "found = {}"),
    Mutant(
        "a routes' wait that ends names a drift run failure behind a route that ended for another one",
        RUNTIME,
        "for route in reading.routes if route.drift_failure and not any(",
        "for route in reading.routes if route.outcome is None and route.drift_failure and not any(",
    ),
    Mutant(
        "a routes' wait that ends names each drift run failure once",
        RUNTIME,
        " and not any(route.drift_failure in detail for detail in ended)]",
        "]",
    ),
    Mutant("a routes' wait that ends names the open routes", RUNTIME, '" if still else ""', '" if False else ""'),
    Mutant(
        "a routes' wait that ends at a failed API read names the routes",
        RUNTIME,
        "raise routes_failed(str(error), reading, base_run) from error",
        "raise",
    ),
    Mutant(
        "a routes' wait that ends at an error no reader expects names the routes",
        RUNTIME,
        "except Exception as error:  # a wrong answer",
        "except (ChildRunFailed, RuntimeError) as error:  # a wrong answer",
    ),
    Mutant(
        "a routes' wait that ends keeps the error behind it",
        RUNTIME,
        "base_run) from latest.problem",
        "base_run) from None",
    ),
    Mutant(
        "a wrong answer is reported with what the same reading found",
        RUNTIME,
        "return [old if new in latest.cut and held(old, new) else new for",
        "return [old for",
    ),
    Mutant(
        "a wrong answer to the second read of a drift run is reported as the others are",
        RUNTIME,
        "    each(lambda route: again.update({run: dag_run(DRIFT_DAG, run) for run in route.drift_read()}))\n",
        "    again |= {run: dag_run(DRIFT_DAG, run) for route in routes for run in route.drift_read()}\n",
    ),
    Mutant(
        "a route that a wrong answer cut off is reported as the last reading left it",
        RUNTIME,
        "return [old if new in latest.cut and held(old, new) else new for",
        "return [new for",
    ),
    Mutant(
        "a route draws no conclusion from a drift run that this reading could not read",
        RUNTIME,
        '    cut += [route for route in routes if unread and route.passed and route.outcome is None and route.step == "drift" and route not in cut]\n',
        "",
    ),
    Mutant(
        "a route that ended without the drift run that this reading could not read keeps its end",
        RUNTIME,
        "if unread and route.passed and route.outcome is None and route.step",
        "if unread and route.passed and route.step",
    ),
    Mutant(
        "a failed decision that somebody repaired is not reported from the reading before",
        RUNTIME,
        "return not new.drift_failure and all(",
        "return not new.drift_failure or all(",
    ),
    Mutant(
        "a failure that rests on no drift run is reported from the reading before, whatever the drift runs of the peers do",
        RUNTIME,
        " for was in old.basis if old.passed)]",
        " for was in old.basis)]",
    ),
    Mutant(
        "a failure is not reported from the reading before when this reading found the failed run repaired, whichever run of the route it is",
        RUNTIME,
        "reads = [(old.reads, new.reads), ",
        "reads = [(old.drift_read(), new.drift_read()), ",
    ),
    Mutant(
        "a failure is not reported from the reading before when it rests on the drift run of a peer that this reading found repaired",
        RUNTIME,
        " for was in old.basis if old.passed)]",
        " for was in old.basis if False)]",
    ),
    Mutant(
        "a failure is not reported from the reading before when it rests on the drift run of another model that this reading found repaired",
        RUNTIME,
        "        self.basis = self.starters\n",
        "",
    ),
    Mutant(
        "a drift run whose reads did not all answer is not taken as read",
        RUNTIME,
        "    def end_of_drift(self) -> None:\n",
        "    def end_of_drift(self) -> None:\n        self.passed = True\n",
    ),
    Mutant(
        "a failure is not reported from the reading before when it rests on the features run of a peer that this reading found repaired",
        RUNTIME,
        "if key[0] == DRIFT_DAG or key[0] in FEATURE_DAGS}",
        "if key[0] == DRIFT_DAG}",
    ),
    Mutant(
        "a wrong answer about one route does not end the read of the others",
        RUNTIME,
        "                problems.append(error)\n                cut.append(route)\n",
        "                problems.append(error)\n                cut.append(route)\n                break\n",
    ),
    Mutant(
        "the last reading ends in the time that its task has left",
        RUNTIME,
        "if CLOCK() >= deadline + LAST_READING.total_seconds():",
        "if False:",
    ),
    Mutant(
        "a routes' wait that ends at an unexpected error names its type",
        RUNTIME,
        "return str(error) if type(error) in (ChildRunFailed, RuntimeError) else",
        "return str(error) if isinstance(error, Exception) else",
    ),
    Mutant(
        "a failure that several routes share is named once",
        RUNTIME,
        'failures = f"a drift run that decides on it failed ({models})" if models else ""',
        'failures = "; ".join(peer.drift_failure for peer in self.peers if peer.drift_failure)',
    ),
    Mutant(
        "a failed drift run is named although the next answer about it is wrong",
        RUNTIME,
        '            self.drift_failure = f"drift run {self.run} failed"',
        '            task_outcome(self.dag, self.run, "drift_run")\n            self.drift_failure = f"drift run {self.run} failed"',
    ),
    Mutant(
        "a drift run that does not say whether it trained fails the route",
        RUNTIME,
        '            self.finish("failed", f"drift run {unclear[0].drift_run_id}',
        '            self.finish("done", f"drift run {unclear[0].drift_run_id}',
    ),
    Mutant(
        "a mapped task with a success and a skipped instance has succeeded",
        RUNTIME,
        '    if "success" in states:\n        return "success"\n',
        '    if False:\n        return "success"\n',
    ),
    Mutant(
        "a trigger that found its child run already there is followed to the child",
        RUNTIME,
        'STARTED = ("success", "duplicate")',
        'STARTED = ("success",)',
    ),
    Mutant(
        "a skipped trigger with a mapped request is told from one that mapped none",
        RUNTIME,
        '    return "duplicate" if any(row["state"] == "skipped" and row["map_index"] >= 0 for row in mine) else "skipped"',
        '    return "skipped"',
    ),
    Mutant(
        "a research run is checked for its population, MLflow lane and attempt",
        CONTRACT,
        '"research_attempt": 1}, ("hai_types",)',
        '"research_attempt": 1}, ("hai_types", "population", "mlflow", "research_attempt")',
    ),
    Mutant(
        "a pipeline run that exists is checked against the retry day's settings",
        RUNTIME,
        '        if problem is not None:\n            raise RuntimeError(f"the pipeline run {pipeline} exists but',
        '        if False:\n            raise RuntimeError(f"the pipeline run {pipeline} exists but',
        "start",
    ),
    Mutant(
        "a paused first DAG fails the retry day's start",
        RUNTIME,
        "        if dag_is_paused(PIPELINE_DAG):\n            again = ",
        "        if False:\n            again = ",
        "start",
    ),
    Mutant(
        "a catalog run that exists is checked against the training run's base",
        RUNTIME,
        '        if problem is not None:\n            LOG.error("the catalog run %s exists',
        '        if False:\n            LOG.error("the catalog run %s exists',
        "metadata",
    ),
    Mutant(
        "the first DAG's gate fails the run when a task failed",
        PIPELINE,
        "        if failures:\n            raise RuntimeError(",
        "        if False:\n            raise RuntimeError(",
    ),
    Mutant(
        "a stage before the start does not run",
        PIPELINE,
        "    if START_NAMES.index(layer) < START_NAMES.index(start):",
        "    if False:",
    ),
    Mutant(
        "the binding runs before ingestion's child, not after",
        PIPELINE,
        "        run_ingestion().operator,\n        bind_code().operator,",
        "        bind_code().operator,\n        run_ingestion().operator,",
    ),
    Mutant(
        "the check of the pipeline's DAGs runs",
        PIPELINE,
        "        return dag_runtime.require_active(REQUIRED_DAGS, dag_runtime.to_clear((PIPELINE_DAG, run)))",
        '        return "checked"',
    ),
    Mutant(
        "a stage gets the producer run of the stage before it",
        PIPELINE,
        "        conf[parent_key] = layer_run(STAGES[index - 1][0], run)",
        "        pass",
    ),
    Mutant(
        "an invalid start is refused",
        PIPELINE,
        '    if start not in START_NAMES:\n        raise ValueError(f"start_from must be one of',
        '    if False:\n        raise ValueError(f"start_from must be one of',
    ),
    Mutant(
        "the host command takes the bronze DAG",
        TRIGGER,
        "DAGS = (\n    PIPELINE_DAG,\n    BRONZE_DAG,\n",
        "DAGS = (\n    PIPELINE_DAG,\n",
        "trigger",
    ),
    Mutant(
        "the host command refuses a bronze run that is not a bronze run ID",
        TRIGGER,
        '        if run_id_parts(run_id).name != "bronze":',
        "        if False:",
        "trigger",
    ),
    Mutant(
        "the host command refuses a first DAG run that is not a pipeline run ID",
        TRIGGER,
        "        if run_id_parts(run_id).name != PIPELINE_RUN:",
        "        if False:",
        "trigger",
    ),
    Mutant(
        "the host command's parser refuses a start stage that is not a stage",
        TRIGGER,
        '"--start-from", action=Once, choices=PIPELINE_STAGES, help=',
        '"--start-from", help=',
        "trigger",
    ),
    Mutant(
        "the host command unpauses the DAGs of the pipeline when it starts the first DAG",
        TRIGGER,
        "ACTIVATION = {PIPELINE_DAG: (*(dag for dag in PIPELINE_ACTIVE_DAGS if dag != PIPELINE_DAG), PIPELINE_DAG)}",
        "ACTIVATION = {}",
        "trigger",
    ),
    Mutant(
        "the host command unpauses the children before the first DAG",
        TRIGGER,
        "ACTIVATION = {PIPELINE_DAG: (*(dag for dag in PIPELINE_ACTIVE_DAGS if dag != PIPELINE_DAG), PIPELINE_DAG)}",
        "ACTIVATION = {PIPELINE_DAG: (PIPELINE_DAG, *(dag for dag in PIPELINE_ACTIVE_DAGS if dag != PIPELINE_DAG))}",
        "trigger",
    ),
    Mutant(
        "the binding task binds the silver, gold and features runs",
        PREFLIGHT,
        '            self.code_runs.bind(run, code)\n            if layer == "features":',
        '            if layer == "features":',
        "bind",
    ),
    Mutant(
        "the binding task binds each model's features, drift and training run",
        PREFLIGHT,
        "                        self.code_runs.bind(chained, code)",
        "                        pass",
        "bind",
    ),
    Mutant(
        "the binding task refuses a run that is not a pipeline run",
        PREFLIGHT,
        '        if parts is None or parts.name != PIPELINE_RUN:\n            raise LaunchRefused(f"{template} binds',
        '        if False:\n            raise LaunchRefused(f"{template} binds',
        "bind",
    ),
    Mutant(
        "the binding task binds a bronze run that has no code of its own to its ingestion run's code",
        PREFLIGHT,
        "        if bind:\n            self.code_runs.bind(bronze_run, code)",
        "        if False:\n            self.code_runs.bind(bronze_run, code)",
        "bind",
    ),
    Mutant(
        "the API stand-in refuses a request with another signature",
        STAND_IN,
        "    if not hmac.compare_digest(signature, expected):",
        "    if False:",
    ),
    Mutant(
        "the first DAG's gate is the only task that runs after a failure",
        GRAPH,
        'FIRST_RULES = {"pipeline_dag": {"gate": "all_done"}, "bronze_dag": {}}',
        'FIRST_RULES = {"pipeline_dag": {}, "bronze_dag": {}}',
    ),
)


def unchanged() -> tuple[dict[str, list[str]], dict[str, dict[str, Callable[[], Any]]]]:
    """The cases that fail on the real code, by suite (none), and the suites with their quickest cases first."""
    failed, ordered = {}, {}
    for name, cases in SUITES.items():
        broken, ordered[name] = source_mutants.timed_order(cases)
        if broken:
            failed[name] = broken
    return failed, ordered


def run(suites: dict[str, dict[str, Callable[[], Any]]], only: tuple[str, ...] = ()) -> dict[str, list[str]]:
    """The first case of ``suites`` that fails with each mutant on, by behaviour. A behaviour with an empty list is not proven by any case."""
    results = {}
    for mutant in MUTANTS:
        if only and mutant.behaviour not in only:
            continue
        with source_mutants.mutated(mutant.path, mutant.old, mutant.new):
            results[mutant.behaviour] = source_mutants.first_failing(suites[mutant.suite])
    return results


WORKERS = 4  # the cores that config/quality/ci_groups.json declares for the group orchestration_engine_e2e


def search(waiting: Any, names: dict[str, list[str]]) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """The result of ``run`` for the mutants that one worker takes from the queue ``waiting``, with the cases in the order of ``names``, and the cases that fail
    on the real code in this process afterwards (none), because a mutant is undone in the process that ran it."""
    ordered = {suite: {name: SUITES[suite][name] for name in cases} for suite, cases in names.items()}
    results: dict[str, list[str]] = {}
    with contextlib.suppress(queue.Empty):
        while True:
            results.update(run(ordered, (waiting.get_nowait(),)))
    return results, unchanged()[0]


WAIT = "a child that is running is waited for until it ends"
WAIT_CASES = (
    "an_existing_child_is_joined_by_its_real_outcome_and_never_recreated",
    "a_running_child_that_ends_failed_stops_the_run_before_the_next_stage",
)


def the_removed_wait_for_a_running_child_is_noticed_and_the_real_code_passes() -> None:
    """The review's mutant: a join that returns success when it first reads a running child. The cases that claim the wait pass on the real code and fail with
    the mutant on, each of them."""
    chosen = {name: pipeline_cases.CASES[name] for name in WAIT_CASES}
    require(not source_mutants.failing(chosen), f"a wait case fails on the real code: {source_mutants.failing(chosen)}")
    (mutant,) = [item for item in MUTANTS if item.behaviour == WAIT]
    with source_mutants.mutated(mutant.path, mutant.old, mutant.new):
        noticed = source_mutants.failing(chosen)
    require(noticed == list(WAIT_CASES), f"with the wait removed only {noticed} failed")


def every_behaviour_the_suites_claim_has_a_mutant_that_a_case_catches() -> None:
    """The suites pass on the real code, and every mutant (one removed behaviour each) makes at least one case fail."""
    failed, ordered = unchanged()
    require(not failed, f"a case fails on the real code: {failed}")
    names = {suite: list(cases) for suite, cases in ordered.items()}
    found: dict[str, list[str]] = {}
    context = multiprocessing.get_context("spawn")
    with context.Manager() as manager, ProcessPoolExecutor(WORKERS, mp_context=context, max_tasks_per_child=1) as pool:
        waiting = manager.Queue()
        for mutant in MUTANTS:
            waiting.put(mutant.behaviour)
        for part in [pool.submit(search, waiting, names) for _ in range(WORKERS)]:
            results, failed = part.result()
            found.update(results)
            require(not failed, f"a mutant left the real code changed: {failed}")
    missing = [mutant.behaviour for mutant in MUTANTS if mutant.behaviour not in found]
    require(not missing, f"no worker ran these mutants: {missing}")
    survivors = [behaviour for behaviour, broken in found.items() if not broken]
    require(not survivors, f"no case notices that these behaviours are removed: {survivors}")


def a_mutant_that_no_case_notices_is_named_and_the_rest_stops_at_its_first_case() -> None:
    """The search for a failing case runs every case before it says that there is none, and no case after the first that fails."""
    ran: list[str] = []

    def case(name: str, fails: bool) -> Callable[[], None]:
        def body() -> None:
            ran.append(name)
            require(not fails, name)

        return body

    require(source_mutants.first_failing({"a": case("a", False), "b": case("b", False)}) == [] and ran == ["a", "b"], f"no failing case: ran {ran}")
    ran.clear()
    found = source_mutants.first_failing({"a": case("a", False), "b": case("b", True), "c": case("c", True)})
    require(found == ["b"] and ran == ["a", "b"], f"a failing case: found {found}, ran {ran}")
    with mock.patch.object(source_mutants, "monotonic", side_effect=(0.0, 5.0, 5.0, 6.0)):
        broken, ordered = source_mutants.timed_order({"slow": case("slow", False), "quick": case("quick", True)})
    require(broken == ["quick"] and list(ordered) == ["quick", "slow"], f"the timed run: {broken}, {list(ordered)}")


def a_mutant_leaves_no_saved_bytecode_of_its_change() -> None:
    """The mutant's text is compiled while it is on and the module is reloaded from the real file after: no bytecode of the change may be saved for a later
    import, or the next run, in this tree or in the process that runs the cases, reads the change as the real code."""
    (mutant,) = [item for item in MUTANTS if item.behaviour == "the host command unpauses the children before the first DAG"]
    cache = Path(importlib.util.cache_from_source(str(ROOT / mutant.path)))
    cache.unlink(missing_ok=True)
    with source_mutants.mutated(mutant.path, mutant.old, mutant.new):
        pass
    require(trigger_dag.ACTIVATION[PIPELINE_DAG][-1] == PIPELINE_DAG, "the module read after the mutant still holds its change")


def a_mutant_leaves_no_module_that_was_read_while_it_was_on() -> None:
    """A DAG run while a mutant is on reads the DAG runtime afresh and puts it on its package. That runtime holds the change, also when the mutant is in a
    module that the runtime imports. After the mutant the package and the loaded modules are what they were, whether the process had read the runtime before
    or not: else the change would fail the real code later and make a later mutant look noticed."""
    package, name = sys.modules["orchestration"], "dag_runtime"
    # Both patches put back what the DAG loads of this case replace, also a runtime that was not there.
    with mock.patch.dict(vars(package)), mock.patch.object(ecs_chain_cases.Trigger, "built", []):
        ecs_chain_cases.load_dag("pipeline_dag.py")
        real = vars(package)[name]
        for path in (RUNTIME, CONTRACT):
            mutant = next(item for item in MUTANTS if item.path == path)
            for before in (real, None):
                vars(package).pop(name, None)
                if before is not None:
                    vars(package)[name] = before
                with source_mutants.mutated(mutant.path, mutant.old, mutant.new):
                    ecs_chain_cases.load_dag("features_base_dag.py")
                    require(vars(package)[name] is not before, f"{path}: the DAG read no runtime of its own, so this case proves nothing")
                state = "read" if before else "never read"
                require(vars(package).get(name) is before, f"{path}: the runtime read while the mutant was on stays on the package ({state} before)")
                require(f"orchestration.{name}" not in sys.modules, f"{path}: the runtime read while the mutant was on stays loaded ({state} before)")


def a_mutant_leaves_the_loaded_modules_as_they_were() -> None:
    """A module that is read again while a mutant is on, as the graph module that imports the changed contract here, holds the change. After the mutant the
    process has the module of before, or none when it had read none."""
    package, name = sys.modules["orchestration"], "orchestration.graph"
    real = sys.modules[name]
    mutant = next(item for item in MUTANTS if item.path == CONTRACT)
    try:
        for before in (real, None):
            if before is None:
                del sys.modules[name], vars(package)["graph"]
            with source_mutants.mutated(mutant.path, mutant.old, mutant.new):
                sys.modules.pop(name, None)
                importlib.import_module("orchestration.graph")
            state = "read" if before else "never read"
            require(sys.modules.get(name) is before, f"the module read while the mutant was on stays loaded ({state} before)")
            require(vars(package).get("graph") is before, f"the module read while the mutant was on stays on the package ({state} before)")
    finally:
        sys.modules[name] = vars(package)["graph"] = real


CASES: dict[str, Callable[[], None]] = {
    "a_mutant_leaves_the_loaded_modules_as_they_were": a_mutant_leaves_the_loaded_modules_as_they_were,
    "a_mutant_leaves_no_module_that_was_read_while_it_was_on": a_mutant_leaves_no_module_that_was_read_while_it_was_on,
    "a_mutant_leaves_no_saved_bytecode_of_its_change": a_mutant_leaves_no_saved_bytecode_of_its_change,
    "the_removed_wait_for_a_running_child_is_noticed_and_the_real_code_passes": the_removed_wait_for_a_running_child_is_noticed_and_the_real_code_passes,
    "a_mutant_that_no_case_notices_is_named_and_the_rest_stops_at_its_first_case": a_mutant_that_no_case_notices_is_named_and_the_rest_stops_at_its_first_case,
    "every_behaviour_the_suites_claim_has_a_mutant_that_a_case_catches": every_behaviour_the_suites_claim_has_a_mutant_that_a_case_catches,
}
