"""The Airflow REST API of one pipeline run, in memory, and a loopback server that serves it to the DAG runtime's own signed requests. ``Cluster`` stands in for
the five Airflow 3 routes that ``orchestration/dag_runtime.py`` calls (create a DAG run, read a DAG run, read a DAG, list the task instances of a run, read the
decision that a drift run left). It keeps each run's state, moves it from queued to running to its end over fake clock ticks, never starts a run of a paused DAG
and, when a run succeeds, creates the runs that the shipped DAGs create after it (the features base to the six model features runs, a model features run to its
drift run, a drift run to the training runs it asks for, the training run of m1, m2, m4 or m6 (``RESEARCH_MODELS``) to its research run). Every model of a base
trains the same types, ``trained_types``, once the drift checks of the ``judges`` (the Production models) and of the models that start with it passed; those
four models start together. A drift run asks for its own model's set of runs, and the run of a judge also for each other set that is ready. It starts none and
fails when the launch claim or the reservation of a run of the four binds other settings; otherwise it reserves the four runs (``reservations``) before its
trigger creates them. A training run claims its launch with its settings when it starts running, as the launch store holds it, unless its launch preflight
refuses it: a run of the group trains only with the settings of its reservation, and one with none or with other settings fails without a claim. Settings are
compared as ``training_contract.reservation_scope``, so the same HAI types in another order are the same settings. Airflow run settings are never read for the
decision. The trigger of a drift run has one instance for each request of its ``decide`` and keeps the run ID and the settings that each ran with. The
``decide`` leaves its decision, ``over``, ``waited`` or ``decided`` as the real one, with the number of requests and whether the judges found that no type
trains. A trigger passes on the types its training run holds. ``ApiServer`` serves one ``Cluster`` on the loopback port that the runtime reads from
``AIRFLOW_API_PORT`` and refuses a request whose bearer token is not an HS512 token signed with the session's JWT secret for the Airflow audience, so the
runtime's real request code runs. The offline cases (``pipeline_cases.py``) and the real-image DAG runs (``real_image_dags.py``) both use it. The real API
server, the scheduler and the host pool are not run.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import ModuleType
from typing import Any

from orchestration import training_contract as contract

AUDIENCE = "apache-airflow"
RUNAWAY_SLEEPS = 20000  # the longest wait of the first DAG is 30 hours of 60-second polls (1800): a wait past this has no end
MODEL_OF_DAG = dict(contract.FEATURE_DAGS.items())
DAG_OF_MODEL = {model: dag for dag, model in MODEL_OF_DAG.items()}


class State:
    """The states of a task instance and of a DAG run as ``airflow.utils.state.State`` of Airflow 3.4.1 groups them, for the hosts that hold no Airflow. The
    real-image DAG runs compare the groups with Airflow's own (``real_image_dags.py``)."""

    finished = frozenset({"success", "failed", "skipped", "upstream_failed", "removed"})
    unfinished = frozenset({None, "scheduled", "queued", "running", "restarting", "up_for_retry", "up_for_reschedule", "deferred", "awaiting_input"})
    dag_states = ("queued", "success", "running", "failed")


# The mapped tasks of the shipped DAGs (each a trigger with ``expand_kwargs``): their instances have map indexes from 0. Every other task has the one index -1.
MAPPED = ("trigger_training", "trigger_research")
STATE_MODULES = {"airflow.utils.state": ModuleType("airflow.utils.state")}  # what the stand-ins of the Airflow SDK put beside it for ``dag_runtime``
vars(STATE_MODULES["airflow.utils.state"])["State"] = State


class Cluster:
    """The in-memory Airflow API and the DAG runs behind it, on a fake clock. ``ticks`` is how many polls a run takes from its creation to its end."""

    def __init__(self, ticks: int = 2) -> None:
        self.runs: dict[tuple[str, str], dict[str, Any]] = {}
        self.paused: set[str] = set()
        self.unregistered: set[str] = set()
        self.failing: set[tuple[str, str]] = set()
        self.slow: dict[tuple[str, str], int] = {}
        self.trained_types: list[str] = list(contract.HAI_TYPES)  # the types that every model of a base trains; none when nothing drifted
        self.judges: tuple[str, ...] = contract.PROMOTION_MODELS  # the Production models, whose drift checks say which types train
        self.refused: set[tuple[str, str]] = set()  # child runs whose mapped trigger instance fails and creates nothing
        self.failed_decides: set[tuple[str, str]] = set()  # drift runs whose drift check passes and whose decision then fails
        self.silent: set[tuple[str, str, str]] = set()  # task instances that the listing of a run leaves out
        self.no_request: set[str] = set()  # training runs whose research request is gone, so their trigger mapped none and is skipped
        self.returned: dict[tuple[str, str, str], Any] = {}  # the requests that a decide task returned to its trigger
        self.decisions: dict[tuple[str, str], Any] = {}  # what the decide task of a drift run left beside its requests
        self.task_states: dict[tuple[str, str, str], list[str | None]] = {}
        self.rendered: dict[tuple[str, str, str], list[dict[str, Any]]] = {}  # the fields of each instance of a mapped trigger, as it ran with them
        self.unmapped: set[tuple[str, str, str]] = set()  # trigger tasks that mapped no request: Airflow keeps one skipped instance with map index -1
        self.log: list[tuple[Any, ...]] = []
        self.calls: list[tuple[str, str]] = []
        self.ticks, self.now, self.sleeps = ticks, 0.0, 0
        self.on_create: Callable[[str, str], None] | None = None  # told of every run the moment it is created, by the API or by a DAG
        self.claims: dict[str, dict[str, Any]] = {}  # the launch claim of each training run that started running: the settings it trains with
        self.reservations: dict[str, dict[str, Any]] = {}  # the reservation that a drift decision of the group wrote under each training run: its scope
        self.queued: set[tuple[str, str]] = set()  # runs that never leave the queue, so a training run among them never claims a launch

    # The clock the DAG runtime reads, and the wait it asks for.
    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        if self.sleeps >= RUNAWAY_SLEEPS:
            raise RuntimeError(f"a wait of {RUNAWAY_SLEEPS} polls: the code under test does not end its wait")
        self.sleeps += 1
        self.now += seconds
        for key in sorted(self.runs):
            self.advance(key)

    def advance(self, key: tuple[str, str]) -> None:
        run = self.runs[key]
        if run["state"] in ("success", "failed") or key[0] in self.paused or key in self.queued:
            return
        if key[0] == "training_dag" and key[1] not in self.claims and self.launch_refused(key[1], run["conf"] or {}):
            run["state"] = "failed"
            self.log.append(("end", key[0], key[1], "failed", self.sleeps))
            return
        run["state"] = "running"
        if key[0] == "training_dag":
            self.claims.setdefault(key[1], dict(run["conf"] or {}))
        run["left"] -= 1
        if run["left"] > 0:
            return
        run["state"] = "failed" if key in self.failing else "success"
        self.log.append(("end", key[0], key[1], run["state"], self.sleeps))
        if run["state"] == "success":
            self.spawn(*key)

    def create(self, dag: str, run: str, by: str, conf: dict[str, Any] | None = None) -> bool:
        if (dag, run) in self.runs:
            return False
        self.runs[(dag, run)] = {"state": "queued", "queued_at": f"synthetic {self.now}", "left": self.slow.get((dag, run), self.ticks), "conf": conf}
        self.log.append(("create", dag, run, by, self.sleeps))
        if self.on_create is not None:
            self.on_create(dag, run)
        return True

    def spawn(self, dag: str, run: str) -> None:
        """The runs that the shipped DAGs create once a run succeeded, with the settings the DAG before gives them (``training_contract.route_run_conf``)."""
        if dag == "features_base_dag":
            for model in contract.MODELS:
                conf, _ = contract.route_run_conf("features", run, model)
                self.create(DAG_OF_MODEL[model], conf["run_id"], "dag", conf)
        elif dag in MODEL_OF_DAG:
            conf, _ = contract.route_run_conf("drift", contract.base_run_of(run), MODEL_OF_DAG[dag])
            self.create("drift_monitoring_dag", conf["run_id"], "dag", conf)
        elif dag == "drift_monitoring_dag":
            parts = contract.run_id_parts(run)
            name = next(item for item, value in contract.MODEL_NAMES.items() if value == parts.qualifier)
            base = contract.compose_run_id("features", parts.hex, parts.attempt)
            self.task_states[(dag, run, "drift_run")] = ["success"]
            outcome, trained, quiet = self.decision_of(name, base)
            confs = [{**contract.route_run_conf("training", base, item)[0], "hai_types": list(self.trained_types)} for item in trained]
            group = [conf for conf in confs if conf["model"] in contract.RESEARCH_MODELS]
            if (dag, run) in self.failed_decides or any(self.refuses_group_run(conf) for conf in group):
                self.fail_decide(dag, run)
                return
            for conf in group:
                self.reservations.setdefault(conf["run_id"], self.scope_of(conf))
            decision = {"outcome": outcome, "requests": len(confs), "quiet": quiet}
            self.decided(dag, run, [{"trigger_run_id": conf["run_id"], "conf": conf} for conf in confs], decision)
            if confs:
                self.trigger(dag, run, "trigger_training", "training_dag", [(conf["run_id"], conf) for conf in confs])
            else:
                self.skip_unmapped(dag, run, "trigger_training")
        elif dag == "training_dag":
            parts = contract.run_id_parts(run)
            name = next(item for item, value in contract.MODEL_NAMES.items() if value == parts.qualifier)
            if name in contract.RESEARCH_MODELS and run not in self.no_request:
                base = contract.compose_run_id("features", parts.hex, parts.attempt)
                held = {**contract.DAG_PARAM_DEFAULTS[dag], **(self.runs[(dag, run)]["conf"] or {})}
                (request,) = contract.research_requests(name, run, base, held["population"], held["hai_types"], held["mlflow"])
                self.trigger(dag, run, "trigger_research", "research_dag", [(request["trigger_run_id"], request["conf"])])
            else:
                self.skip_unmapped(dag, run, "trigger_research")

    def decision_of(self, name: str, base: str) -> tuple[str, list[str], bool]:
        """What the drift run of the model ``name`` decides on ``base``: the outcome for its own model, the models it asks a training for, and whether the
        judges found that no type trains."""

        def check(model: str) -> str:
            drift = ("drift_monitoring_dag", contract.model_drift_run_id(contract.model_features_run_id(base, model)))
            if self.task_states.get((*drift, "drift_run")) == ["success"]:
                return "passed"
            return "over" if self.runs.get(drift, {}).get("state") == "failed" else "open"

        sets = [contract.RESEARCH_MODELS, *((model,) for model in contract.MODELS if model not in contract.RESEARCH_MODELS)]
        own = next(models for models in sets if name in models)
        needed = {check(model) for model in (*self.judges, *own)}
        outcome = "over" if "over" in needed else "waited" if "open" in needed else "decided"
        judged = all(check(judge) == "passed" for judge in self.judges)
        if not judged or not self.trained_types:
            return outcome, [], judged
        ready = [models for models in sets if (models == own or name in self.judges) and all(check(model) == "passed" for model in models)]
        return outcome, [model for models in ready for model in models], False

    def trigger(self, dag: str, run: str, task: str, child_dag: str, children: list[tuple[str, dict[str, Any]]]) -> None:
        """A mapped ``TriggerDagRunOperator`` (``skip_when_already_exists``) with one instance for each request: an instance succeeds when it created its child
        run and ends skipped when the child run exists already, as the Airflow task runner ends it for ``DAGRUN_ALREADY_EXISTS``. An instance of a ``refused``
        child fails and creates nothing; the others still run, and the parent run then ends failed."""
        states: list[str | None] = []
        for child, conf in children:
            if (child_dag, child) in self.refused:
                states.append("failed")
            else:
                states.append("success" if self.create(child_dag, child, "dag", conf) else "skipped")
        self.task_states[(dag, run, task)] = states
        self.rendered[(dag, run, task)] = [{"trigger_dag_id": child_dag, "trigger_run_id": child, "conf": conf} for child, conf in children]
        if "failed" in states:
            self.runs[(dag, run)]["state"] = "failed"

    def decided(self, dag: str, run: str, requests: list[dict[str, Any]], decision: Any) -> None:
        """A ``decide`` task that succeeded: its return value is the list of requests its trigger is mapped over, one instance for each in this order, and it
        left ``decision`` beside it."""
        self.task_states[(dag, run, "decide")] = ["success"]
        self.returned[(dag, run, "decide")] = requests
        self.decisions[(dag, run)] = decision

    def fail_decide(self, dag: str, run: str) -> None:
        """A drift run whose ``decide`` task failed: no trigger instance runs and the DAG run ends failed."""
        self.task_states[(dag, run, "decide")] = ["failed"]
        self.task_states[(dag, run, "trigger_training")] = ["upstream_failed"]
        self.unmapped.add((dag, run, "trigger_training"))
        self.runs[(dag, run)]["state"] = "failed"

    def refuses_group_run(self, conf: dict[str, Any]) -> bool:
        """Whether the drift decision of the group refuses because of the training run under the ID of ``conf``: its launch claimed other settings, or it is
        reserved for other settings. A claim or a reservation alone, with no run in Airflow, still binds; a run that Airflow alone holds does not."""
        wanted = self.scope_of(conf)
        claimed, reserved = self.claims.get(conf["run_id"]), self.reservations.get(conf["run_id"])
        return bool(claimed is not None and contract.setting_differences(self.scope_of(claimed), wanted)) or bool(
            reserved is not None and contract.setting_differences(reserved, wanted)
        )

    def launch_refused(self, run: str, conf: dict[str, Any]) -> bool:
        """Whether the launch preflight refuses the training run ``run`` with the settings ``conf``: a run of a group model that is reserved for other settings,
        or a run of the group on a base that has no reservation."""
        held = {**contract.DAG_PARAM_DEFAULTS["training_dag"], **conf}
        if held.get("model") not in contract.RESEARCH_MODELS:
            return False
        reserved = self.reservations.get(run)
        return contract.group_training_run(run, held) if reserved is None else bool(contract.setting_differences(reserved, self.scope_of(held)))

    @staticmethod
    def scope_of(conf: dict[str, Any]) -> dict[str, Any]:
        """The settings of a training run as a reservation binds them (``training_contract.reservation_scope``), a form default left out or not."""
        held = {**contract.DAG_PARAM_DEFAULTS["training_dag"], **conf}
        features = str(held["features_run"])
        return contract.reservation_scope(held, None if features == "latest" else contract.base_run_of(features))

    def skip_unmapped(self, dag: str, run: str, task: str) -> None:
        """A trigger task whose request list is empty: one skipped instance with map index -1, and no child run."""
        self.task_states[(dag, run, task)] = ["skipped"]
        self.unmapped.add((dag, run, task))

    # The five routes.
    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        self.calls.append((method, path))
        value = re.fullmatch(r"/api/v2/dags/([A-Za-z0-9_]+)/dagRuns/([A-Za-z0-9_]+)/taskInstances/decide/xcomEntries/decision", path)
        if value is not None:
            dag, run = value.groups()
            left = self.decisions.get((dag, run))
            if method != "GET" or left is None:
                return 404, {}
            return 200, {"key": "decision", "value": json.dumps(left)}
        route = re.fullmatch(r"/api/v2/dags/([A-Za-z0-9_]+)(?:/dagRuns(?:/([A-Za-z0-9_]+)(?:/(taskInstances))?)?)?(?:\?.*)?", path)
        if route is None:
            return 404, {}
        dag, run, listing = route.groups()
        if dag in self.unregistered:
            return 404, {}
        if run is None and "/dagRuns" not in path:
            return (200, {"dag_id": dag, "is_paused": dag in self.paused}) if method == "GET" else (405, {})
        if run is None:
            if method != "POST" or body is None:
                return 405, {}
            created = self.create(dag, str(body["dag_run_id"]), "api", body["conf"])
            return (200, {"dag_run_id": body["dag_run_id"], "state": "queued"}) if created else (409, {})
        if (dag, run) not in self.runs:
            return 404, {}
        if listing:
            rows = self.listed_tasks(dag, run)
            return 200, {"task_instances": rows, "total_entries": len(rows)}
        return 200, {"dag_id": dag, "dag_run_id": run, **{name: self.runs[(dag, run)][name] for name in ("state", "queued_at", "conf")}}

    def listed_tasks(self, dag: str, run: str) -> list[dict[str, Any]]:
        """The task instances of a run. Airflow makes them with the run, so a listing is never empty: the three tasks of a drift run, or the gate of any other
        run, are there from the start. Until the run records another, ``drift_run`` and a gate have the state of their run and the tasks after ``drift_run``
        wait for it, or could not run once the run failed. A plain task, and a mapped one that is not expanded or mapped no request, has the map index -1. The
        instances of an expansion have the indexes from 0."""
        states: dict[str, list[str | None]] = {task: list(held) for (d, r, task), held in self.task_states.items() if (d, r) == (dag, run)}
        state = self.runs[(dag, run)]["state"]
        expanded = {task for task in states if task in MAPPED and (dag, run, task) not in self.unmapped}
        states.setdefault("drift_run" if dag == "drift_monitoring_dag" else "final_gate", [None if state == "queued" else state])
        if dag == "drift_monitoring_dag":
            for task in ("decide", "trigger_training"):
                states.setdefault(task, ["upstream_failed" if state == "failed" else None])
        shown = {task: self.rendered.get((dag, run, task), []) if task in expanded else [] for task in states}
        return [
            {
                "task_id": task,
                "state": state,
                "map_index": index if task in expanded else -1,
                "rendered_fields": shown[task][index] if index < len(shown[task]) else {},
            }
            for task, held in states.items()
            if (dag, run, task) not in self.silent
            for index, state in enumerate(held)
        ]

    def created_by(self, by: str) -> list[tuple[str, str]]:
        return [(item[1], item[2]) for item in self.log if item[0] == "create" and item[3] == by]


def token_problem(header: str, secret: str, now: float) -> str | None:
    """Why a ``Authorization`` header is not a bearer token signed with ``secret`` for the Airflow audience and valid at ``now``, or None."""
    scheme, _, token = header.partition(" ")
    parts = token.split(".")
    if scheme != "Bearer" or len(parts) != 3:
        return "no bearer token"
    head, claims, signature = parts
    expected = base64.urlsafe_b64encode(hmac.new(secret.encode(), f"{head}.{claims}".encode(), hashlib.sha512).digest()).rstrip(b"=").decode()
    if not hmac.compare_digest(signature, expected):
        return "the token signature is not the session secret's"

    def decode(part: str) -> dict[str, Any]:
        return dict(json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))))

    try:
        algorithm, body = decode(head).get("alg"), decode(claims)
    except ValueError:
        return "the token is not JSON"
    if algorithm != "HS512" or body.get("aud") != AUDIENCE:
        return "the token is not an HS512 token for the Airflow audience"
    if not isinstance(body.get("exp"), int) or not isinstance(body.get("nbf"), int) or not body["nbf"] <= now <= body["exp"]:
        return "the token is not valid now"
    return None


class ApiServer:
    """A loopback server (one thread) that answers the requests of the DAG runtime from a ``Cluster``. A request with a bad token gets 401 and is not served.
    ``requests`` holds each request's method, path and status, in order."""

    def __init__(self, cluster: Cluster, secret: str) -> None:
        self.cluster, self.secret = cluster, secret
        self.requests: list[tuple[str, str, int]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def handle_request(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length)
                problem = token_problem(self.headers.get("Authorization", ""), outer.secret, time.time())
                if problem is not None:
                    status, payload = 401, {"detail": problem}
                else:
                    status, payload = outer.cluster(self.command, self.path, json.loads(raw) if raw else None)
                outer.requests.append((self.command, self.path, status))
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = handle_request

            def log_message(self, *_: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> ApiServer:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    @property
    def port(self) -> int:
        return int(self.server.server_address[1])
