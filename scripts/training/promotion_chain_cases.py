"""Synthetic cases of the canary check and the owner notice, the two phases of the promote family that follow the research phase, through ``aws_run.main``.

Each case runs the phase over the bucket as the training task role sees it (``research/`` only: create-only writes, reads and lists), the tracking store
stand-in of the research cases, a model API stand-in on a fake clock and a notification client stand-in. One case replays over HTTP against the model API's
own service core. Nothing reaches a cloud.
"""

from __future__ import annotations

import contextlib
import json
import threading
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from orchestration import training_contract
from scripts.training import aws_run, aws_run_cases, promote_receipt, research_cases
from scripts.training.auto_promotion_cases import DEPLOYMENT, STABLE, ModelApi, canary_side, replayed, sided_rows
from scripts.training.job_action_cases import HAI_TYPE, require, standins

TOPIC = f"arn:aws:sns:us-west-2:{'1' * 12}:example_project_alerts_dev"  # a synthetic all-ones account, built so no real-looking ID sits in the file
CHAIN_RUN = "promote_clabsi_1234abcd"
RESEARCH_RUN = research_cases.RESEARCH_RUN
API_KEY = "synthetic-key_" * 2


def key_of(kind: str, hai_type: str = HAI_TYPE, run: str = RESEARCH_RUN) -> str:
    """The key the phases and the DAG read: ``research/<run>/<kind>_<type>.json``."""
    return training_contract.record_key(kind, run, hai_type)


def staged(folder: Path) -> SimpleNamespace:
    """Run the research action over three finished models, store its record as the research phase does and return the stand-ins.

    The record names a Production version and gains synthetic offline rows, so that both sides of a canary hold enough rows."""
    tracking, fixtures = research_cases.finished_models(folder / "models")
    code, _, error, output = research_cases.research(folder / "research", fixtures["m2"])
    require(code == 0, f"the research action failed: {error}")
    record = json.loads((output / f"research_{HAI_TYPE}.json").read_bytes())
    record["promotion"]["production_version"] = STABLE
    record["promotion"]["challenger_predictions"].update(sided_rows(40, 60))
    body = json.dumps(record).encode()
    bucket = aws_run_cases.ListingBucket(aws_run_cases.BUCKET, "research/")
    bucket.objects[key_of("research")] = body
    return SimpleNamespace(folder=folder, fixture=fixtures["m2"], bucket=bucket, record=record, sent=[], publish=None, api=ModelApi(record))


def canary_parameters(**changes: Any) -> dict[str, Any]:
    return {"research_run": RESEARCH_RUN, "hai_type": HAI_TYPE, "mlflow": "aws", **changes}


def notice_parameters(outcome: str, **changes: Any) -> dict[str, Any]:
    return {**canary_parameters(**changes), "outcome": outcome}


def phase(world: SimpleNamespace, name: str, parameters: dict[str, Any], **environment: str | None) -> tuple[int, str, str]:
    """Run one phase in a fresh workspace, as a new task of the run does: the code fetched, the container variables, the bucket and the client stand-ins."""
    work = world.folder / f"work_{name}_{len(list(world.folder.glob(f'work_{name}_*')))}"
    work.mkdir(parents=True)
    _, sha = aws_run_cases.code_archive(work)
    publish = world.publish or (lambda **arguments: world.sent.append(arguments) or {"MessageId": f"message-{len(world.sent)}"})
    sns = SimpleNamespace(publish=publish)
    values: dict[str, str | None] = {"CODE_SHA256": sha, "TRAINING_PARAMETERS": json.dumps(parameters), "ALERTS_TOPIC_ARN": TOPIC}
    if name == "canary":
        values["MODEL_API_KEY"] = API_KEY
    values.update(environment)
    with (
        standins(world.fixture),
        mock.patch.object(promote_receipt, "s3_client", return_value=world.bucket),
        mock.patch.object(aws_run, "sns_client", return_value=sns),
        mock.patch.object(aws_run, "model_api_clients", world.api.clients),
        mock.patch.object(aws_run, "time", world.api),
        aws_run_cases.environment(**values),
    ):
        return aws_run_cases.call(name, "--run", CHAIN_RUN, "--mode", "real", "--work", str(work))


def stored(world: SimpleNamespace, kind: str) -> dict[str, Any] | None:
    body = world.bucket.objects.get(key_of(kind))
    return None if body is None else dict(json.loads(body))


def rows_by_side(world: SimpleNamespace) -> dict[str, int]:
    """How many of the record's offline rows the canary's share and the stable share hold."""
    canary = sum(canary_side(key) for key in world.api.offline)
    return {"canary": canary, "stable": len(world.api.offline) - canary}


def canary_tags(world: SimpleNamespace) -> dict[str, dict[str, str]]:
    """The canary tags each registered version carries."""
    versions = world.fixture.tracking.search_model_versions(f"name='{research_cases.NAME}'")
    return {
        str(item.version): {k: v for k, v in item.tags.items() if k.startswith("canary_")}
        for item in versions
        if any(k.startswith("canary_") for k in item.tags)
    }


@contextlib.contextmanager
def served_core(record: dict[str, Any], hospitals: int, before: Callable[[int, Any], None] = lambda number, w: None) -> Iterator[tuple[ModelApi, str, Any]]:
    """The model API's own service core behind a local HTTP port at the live limits (60 a minute, burst 20), on the same clock as the replay.

    The record's rows become the hospital-windows the core holds and its versions the ones the core serves. The FastAPI adapter runs only in the serving
    image, so this handler passes the key, the request id and the body to the core as that adapter does."""
    from scripts.serving import deploy, serving_cases

    promotion = record["promotion"]
    version = str(promotion["challenger"]["version"])
    with serving_cases.world(count=hospitals, rate=60, burst=20, deployment=False) as w:
        w.registry.aliases["production"] = promotion["production_version"]
        w.registry.versions = {name: {"bundle_sha256": "f" * 64} for name in (promotion["production_version"], version)}
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI_TYPE,
            candidate_version=version,
            percent=10,
            mode="canary",
            canary_ttl_hours=24,
            research_run=RESEARCH_RUN,
            now=int(w.wall.now),
            deployment_id=DEPLOYMENT,
        )
        statuses: list[int] = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def answer(self, reply: Any) -> None:
                raw = json.dumps(reply.body).encode()
                self.send_response(reply.status)
                self.send_header("Content-Length", str(len(raw)))
                for name, value in reply.headers.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                self.answer(w.api.health())

            def do_POST(self) -> None:
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                before(len(statuses), w)
                reply = w.api.predict(self.headers.get("X-API-Key"), self.headers.get("X-Request-ID"), payload)
                w.clock.now += 0.05
                w.wall.now += 0.05
                statuses.append(reply.status)
                self.answer(reply)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.daemon_threads = True
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()

        def sleep(seconds: float) -> None:
            w.clock.now += seconds
            w.wall.now += seconds

        clock: Any = SimpleNamespace(monotonic=w.clock, sleep=sleep, clients=aws_run.model_api_clients)
        try:
            yield clock, f"http://127.0.0.1:{server.server_address[1]}", SimpleNamespace(world=w, statuses=statuses, key=serving_cases.KEY_A)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


def promotion_chain_cases(cases: Any, folder: Path) -> None:
    """The canary check replays the challenger's rows itself and decides the full rollout, and the notice tells the owner once."""
    folder.mkdir(parents=True)
    number = ""

    def clean(name: str) -> SimpleNamespace:
        nonlocal number
        world = staged(folder / name)
        number = str(world.record["promotion"]["challenger"]["version"])
        world.bucket.objects[key_of("replay")] = json.dumps(replayed(world.record)).encode()
        return world

    def fresh(name: str) -> SimpleNamespace:
        """A world where no replay ran yet, as after a canary deployment."""
        nonlocal number
        world = staged(folder / name)
        number = str(world.record["promotion"]["challenger"]["version"])
        return world

    def result_of(world: SimpleNamespace, **environment: str | None) -> dict[str, Any]:
        """Run the canary phase, which must succeed, and return its stored result."""
        code, _, error = phase(world, "canary", canary_parameters(), **environment)
        result = stored(world, "canary")
        if code != 0 or result is None:
            raise AssertionError(f"the canary phase stored no result: {code} {error}")
        return result

    def held(world: SimpleNamespace, reason: str, stopped: str | None = None) -> dict[str, Any]:
        result = result_of(world)
        require(result["decision"] == "hold" and reason in result["failed"], f"not held as {reason}: {result}")
        require(result["stopped"] == stopped and not canary_tags(world), f"the hold lost its reason or left tags: {result} {canary_tags(world)}")
        return result

    def replays_by_itself_and_passes() -> None:
        world = fresh("replays")
        result = result_of(world)
        rows = len(world.api.offline)
        require(result["decision"] == "promote" and result["failed"] == [] and result["stopped"] is None, f"the stored result: {result}")
        require(result["counts"] == {"requests": rows, **rows_by_side(world)}, f"counts: {result['counts']}")
        require(len(world.api.sent) == rows == len(set(world.api.sent)), f"each row is sent once: {len(world.api.sent)} of {rows}")
        require(world.api.opened == [("http://10.0.1.20:8000", API_KEY)], f"the address of the API: {[url for url, _ in world.api.opened]}")
        report = stored(world, "replay")
        require(report is not None and report["schema"] == 2 and report["research_run"] == RESEARCH_RUN, f"report: {report and report.keys()}")
        require(set(canary_tags(world)) == {number}, f"tags: {canary_tags(world)}")
        require(not any(API_KEY.encode() in body for body in world.bucket.objects.values()), "the key is in a stored record")
        before = dict(world.bucket.objects)
        require(result_of(world) == result and world.bucket.objects == before and len(world.api.opened) == 1, "a second run sent the rows again")

    def a_stored_report_is_judged_without_a_key() -> None:
        world = clean("no_key_needed")
        require(result_of(world, MODEL_API_KEY=None)["decision"] == "promote" and not world.api.opened, "a stored report asked for the key or the API")

    def refuses_a_bad_key() -> None:
        for name, value in (
            ("unset", None),
            ("empty", ""),
            ("newline", f"{API_KEY}\n"),
            ("space", f"{API_KEY} x"),
            ("short", "a" * 15),
            ("long", "a" * 257),
            ("letter", f"{API_KEY}\u00e9"),
        ):
            world = fresh(f"key_{name}")
            code, out, error = phase(world, "canary", canary_parameters(), MODEL_API_KEY=value)
            require(code != 0 and "refused" in error and "MODEL_API_KEY" in error, f"a key that is {name} was accepted: {code} {error}")
            require(not world.api.opened and stored(world, "replay") is None and stored(world, "canary") is None, f"{name}: a request or a record was made")
            require(not value or value.strip() not in out + error, f"{name}: the key text was printed")

    def holds_when_the_api_never_serves_the_canary() -> None:
        world = fresh("not_served")
        world.api.up = False
        result = held(world, "replay_incomplete", "canary_not_served")
        require(result["counts"] == {"requests": 0, "stable": 0, "canary": 0} and 595 <= world.api.now <= 605, f"{result} after {world.api.now} s")
        older = fresh("older_deployment")
        older.api.served["deployment_id"] = "canary_deploy_clabsi_0000aaaa"
        held(older, "replay_incomplete", "canary_not_served")

    def holds_a_refused_request() -> None:
        world = fresh("limited")
        world.api.hook = lambda sent: (429, {"error": "rate_limited"}) if sent == 7 else None
        result = held(world, "replay_incomplete", "request_failed")
        require(len(world.api.sent) == 7 and result["counts"]["requests"] == 7, f"the replay went on after a refusal: {result}")
        code, _, error = phase(world, "notify", notice_parameters("held"))
        message = world.sent[0]["Message"] if world.sent else ""
        require(code == 0 and "replay_incomplete" in message and "request_failed" in message and "7 requests" in message, f"the notice: {error} {message}")

    def holds_a_fallback() -> None:
        world = fresh("fallback")
        world.api.alter = lambda body: (
            {**body, "served_by": "stable", "prediction": 0.9, "model_version": STABLE, "fallback": True}
            if body["served_by"] == "canary" and once(world)
            else body
        )
        require(held(world, "no_fallback")["failed"] == ["no_fallback"], "a fallback also failed another check")

    def once(world: SimpleNamespace) -> bool:
        """True the first time only."""
        first = not hasattr(world, "used")
        world.used = True
        return first

    def holds_answers_of_the_wrong_version_or_side() -> None:
        """The replay goes on and the judgment names what differs."""
        for name, side, change, failed in (
            ("stable_version", "stable", {"model_version": "1"}, "stable_version"),
            ("canary_version", "canary", {"model_version": "77"}, "canary_version"),
            ("canary_side", "canary", {"served_by": "stable", "model_version": STABLE}, "split_followed"),
        ):
            world = fresh(f"wrong_{name}")
            changes = [True]

            def alter(body: dict[str, Any], side: str = side, change: dict[str, Any] = change, changes: list[bool] = changes) -> dict[str, Any]:
                return {**body, **change} if body["served_by"] == side and changes and changes.pop() else body

            world.api.alter = alter
            result = held(world, failed)
            require(result["failed"] == [failed] and result["counts"]["requests"] == len(world.api.offline), f"{name}: {result}")

    def holds_answers_to_another_request() -> None:
        """600 answers that name another type, hospital and year, with another stable version, prove nothing about the rows that were sent."""
        world = fresh("other_request")
        world.api.alter = lambda body: {
            **body,
            "hai_type": "HAI_2",
            "ccn": "999999",
            "window_year": 1999,
            "model_version": "1" if body["served_by"] == "stable" else body["model_version"],
        }
        result = held(world, "replay_incomplete", "request_failed")
        require(result["counts"] == {"requests": 1, "stable": 0, "canary": 0}, f"the replay went on: {result}")
        report = stored(world, "replay")
        require(report is not None and report["unanswered"][0]["attempts"][0]["error"] == "AnswerDiffers", f"the report names no cause: {report}")

    def holds_a_canary_that_expired() -> None:
        """Both sides already hold 30 rows when the canary ends: the rest of its share goes to the stable model, so the split is not the canary's."""
        world = fresh("expired")
        world.record["promotion"]["challenger_predictions"] = sided_rows(80, 100)
        world.bucket.objects[key_of("research")] = json.dumps(world.record).encode()
        world.api = ModelApi(world.record)
        answered = [0]

        def expire(body: dict[str, Any]) -> dict[str, Any]:
            answered[0] += body["served_by"] == "canary"
            world.api.canary_live = answered[0] < 40
            return body

        world.api.alter = expire
        result = held(world, "split_followed")
        require(result["failed"] == ["split_followed"] and result["counts"] == {"requests": 180, "stable": 140, "canary": 40}, f"an expired canary: {result}")

    def holds_a_prediction_beyond_a_float() -> None:
        """A whole number that no float holds is an invalid prediction: the report is stored and held, and the phase does not end with an error."""
        for name, value in (("400_digits", 10**400), ("sum_too_large", 1.5e308)):
            world = fresh(f"beyond_{name}")
            world.api.alter = lambda body, value=value: {**body, "prediction": value} if body["served_by"] == "stable" else body
            held(world, "replay_incomplete", "request_failed")
            require(stored(world, "replay") is not None, f"{name}: no report was stored")

    def holds_a_changed_deployment() -> None:
        world = fresh("changed")

        def change(sent: int) -> None:
            if sent == 50:
                world.api.served["deployment_id"] = "canary_deploy_clabsi_0000aaaa"

        world.api.hook = change
        held(world, "replay_incomplete", "deployment_changed")

    def counts_both_sides() -> None:
        for name, canary_rows, stable_rows in (("29_canary", 29, 60), ("30_canary", 30, 60), ("29_stable", 40, 29), ("30_stable", 40, 30)):
            world = fresh(f"sides_{name}")
            world.record["promotion"]["challenger_predictions"] = sided_rows(canary_rows, stable_rows)
            world.bucket.objects[key_of("research")] = json.dumps(world.record).encode()
            world.api = ModelApi(world.record)
            result = result_of(world)
            require(result["failed"] == ([] if name.startswith("30") else ["both_sides_compared"]), f"{name}: {result}")

    def holds_a_stored_report_with_part_of_the_rows() -> None:
        """A stored report of 70 of the rows that agrees with itself is not this run's replay."""
        world = fresh("part")
        part = {**world.record, "promotion": {**world.record["promotion"], "challenger_predictions": sided_rows(35, 35)}}
        world.bucket.objects[key_of("replay")] = json.dumps(replayed(part)).encode()
        result = held(world, "rows_complete")
        require(result["failed"] == ["rows_complete"] and not world.api.sent, f"a part of the rows: {result}")

    def holds_when_there_is_no_offline_row() -> None:
        world = fresh("no_rows")
        world.record["promotion"]["challenger_predictions"] = {}
        world.bucket.objects[key_of("research")] = json.dumps(world.record).encode()
        result = held(world, "requests_answered")
        require(result["counts"] == {"requests": 0, "stable": 0, "canary": 0} and not world.api.sent, f"no offline row: {result}")

    def refuses_a_record_that_cannot_start_a_replay() -> None:
        for name, change in (
            ("production_version", {"production_version": None}),
            ("challenger_predictions", {"challenger_predictions": None}),
            ("challenger_predictions", {"challenger_predictions": {"01000\n1:2023": 0.5}}),
        ):
            world = fresh(f"start_{name}_{len(change[name] or '')}")
            record = {**world.record, "promotion": {**world.record["promotion"], **change}}
            world.bucket.objects[key_of("research")] = json.dumps(record).encode()
            code, _, error = phase(world, "canary", canary_parameters())
            require(code != 0 and "refused" in error and name in error, f"{change} started a replay: {code} {error}")
            require(not world.api.sent and stored(world, "replay") is None and stored(world, "canary") is None, f"{change}: something was sent or stored")

    def judges_the_report_another_run_stored() -> None:
        world = fresh("race")
        other = json.dumps({**replayed(world.record), "stopped": "request_failed"}).encode()

        def win(key: str) -> None:
            if key == key_of("replay"):
                world.bucket.objects.setdefault(key, other)

        world.bucket.write_hook = win
        held(world, "replay_incomplete", "request_failed")
        require(world.bucket.objects[key_of("replay")] == other, "the stored report was replaced")

    def a_killed_replay_starts_again() -> None:
        world = fresh("killed")

        def kill(sent: int) -> None:
            if sent == 12:
                raise KeyboardInterrupt

        world.api.hook = kill
        try:
            phase(world, "canary", canary_parameters())
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError("the interrupt was swallowed")
        require(stored(world, "replay") is None and stored(world, "canary") is None, "a killed replay stored a record")
        world.api.hook = lambda sent: None
        require(result_of(world)["counts"]["requests"] == len(world.api.offline), "the retry did not send every row")

    def a_store_that_refuses_the_report_fails_the_phase() -> None:
        world = fresh("store_refused")
        world.bucket.put_faults[f"replay_{HAI_TYPE}.json"] = [aws_run_cases.client_error("AccessDenied", "put_object")]
        code, _, error = phase(world, "canary", canary_parameters())
        require(code != 0 and "record_upload_failed" in error and stored(world, "canary") is None, f"a refused write was not a failure: {code} {error}")
        require(result_of(world)["decision"] == "promote", "the retry did not finish")

    def refuses_a_report_of_another_canary() -> None:
        for name, change in (
            ("replay_schema_differs", {"schema": 1}),
            ("replay_run_differs", {"research_run": "research_0000aaaa"}),
            ("replay_version_differs", {"candidate_version": "77"}),
            ("replay_version_differs", {"stable_version": "1"}),
            ("replay_deployment_differs", {"deployment_id": "canary_deploy_clabsi_0000aaaa"}),
            ("replay_deployment_differs", {"deployment_id_after": "canary_deploy_clabsi_0000aaaa"}),
        ):
            for case, value in (("other", change), ("none", dict.fromkeys(change))):
                world = clean(f"{next(iter(change))}_{case}")
                world.bucket.objects[key_of("replay")] = json.dumps({**replayed(world.record), **value}).encode()
                code, _, error = phase(world, "canary", canary_parameters())
                require(code != 0 and name in error and stored(world, "canary") is None and not canary_tags(world), f"{value} was judged: {code} {error}")

    def passes_against_the_service_core() -> None:
        """The whole phase over HTTP at the live limits: 600 of 640 rows, both sides, no rate limit answer and no request without 200."""
        from scripts.serving import serving_cases

        for name, before, reason in (("core", lambda number, w: None, None), ("core_limited", drain, "request_failed")):
            world = fresh(name)
            promotion = world.record["promotion"]
            with serving_cases.world(count=640, percent=10) as w:
                bodies = {key: serving_cases.ask(w, key).body for key in serving_cases.hospital_keys(640)}
            version = float(promotion["challenger"]["version"])
            promotion["challenger_predictions"] = {key: body["prediction"] - float(body["model_version"]) + version for key, body in bodies.items()}
            world.bucket.objects[key_of("research")] = json.dumps(world.record).encode()
            with served_core(world.record, 640, before) as (clock, url, core):
                world.api = clock
                with mock.patch.object(aws_run, "model_api_url", return_value=url):
                    result = result_of(world, MODEL_API_KEY=core.key)
            if reason is None:
                require(result["decision"] == "promote" and result["counts"]["requests"] == 600, f"the core's replay did not pass: {result}")
                probes = len(core.statuses) - 600
                require(core.statuses[probes:] == [200] * 600 and probes == 2, f"{probes} probes, statuses {sorted(set(core.statuses))}")
            else:
                require(result["failed"] == ["replay_incomplete"] and result["stopped"] == reason and 429 in core.statuses, f"a met limit passed: {result}")

    def drain(number: int, w: Any) -> None:
        """Another caller of the same key uses up its tokens before the hundredth request."""
        while number == 100 and w.api.limiter.check("ops") is None:
            pass

    def passes_a_clean_replay() -> None:
        world = clean("pass")
        code, _, error = phase(world, "canary", canary_parameters())
        require(code == 0, f"the canary check failed: {error}")
        result = stored(world, "canary")
        if result is None:
            raise AssertionError("the canary check stored no result")
        require(result["decision"] == "promote" and result["failed"] == [], f"the stored result: {result}")
        require(
            result["version"] == number and result["model"] == world.record["promotion"]["challenger"]["model"], f"the result names another candidate: {result}"
        )
        source = world.record["promotion"]["challenger"]["source_run"]
        require(canary_tags(world) == {number: {"canary_verdict": "promote", "canary_version": number, "canary_run": source}}, f"tags: {canary_tags(world)}")

    def holds_a_failed_replay() -> None:
        world = clean("hold")
        report = json.loads(world.bucket.objects[key_of("replay")])
        world.bucket.objects[key_of("replay")] = json.dumps({**report, "statuses": {"200": 99, "500": 1}}).encode()
        code, _, error = phase(world, "canary", canary_parameters())
        result = stored(world, "canary")
        if result is None:
            raise AssertionError(f"a failed canary was not held, no result was stored: {code} {error}")
        require(code == 0 and result["decision"] == "hold", f"a failed canary was not held: {code} {error} {result}")
        require(
            result["failed"] == ["requests_answered"] and not canary_tags(world), f"a held canary left tags or lost its reason: {result} {canary_tags(world)}"
        )

    def rerun_keeps_the_first_result() -> None:
        world = clean("rerun")
        require(phase(world, "canary", canary_parameters())[0] == 0, "the first canary check failed")
        first = world.bucket.objects[key_of("canary")]
        again = phase(world, "canary", canary_parameters())
        require(again[0] == 0 and world.bucket.objects[key_of("canary")] == first, f"a rerun changed the result: {again}")
        world.bucket.objects[key_of("canary")] = b"another result\n"
        conflict = phase(world, "canary", canary_parameters())
        require(conflict[0] != 0 and "record_conflict" in conflict[2], f"another stored result was accepted: {conflict}")

    def refuses(name: str, parameters: dict[str, Any] | None = None, remove: str | None = None, **environment: str | None) -> None:
        def case() -> None:
            world = clean(f"refuse_{name}")
            if remove is not None:
                del world.bucket.objects[key_of(remove)]
            code, _, error = phase(world, "canary", parameters or canary_parameters(), **environment)
            require(code != 0 and "refused" in error, f"the canary check accepted {name}: {code} {error}")
            require(stored(world, "canary") is None and not canary_tags(world), f"a refused canary check stored a result or tags: {name}")

        cases.check(f"canary_check_refuses_{name}", case)

    def refuses_a_type_without_a_challenger() -> None:
        world = clean("none")
        record = {**world.record, "promotion": {**world.record["promotion"], "challenger": None}}
        world.bucket.objects[key_of("research")] = json.dumps(record).encode()
        code, _, error = phase(world, "canary", canary_parameters())
        require(code != 0 and "challenger" in error and stored(world, "canary") is None, f"a type without a challenger was checked: {code} {error}")

    def refuses_a_record_of_another_type() -> None:
        world = clean("other_type")
        world.bucket.objects[key_of("research")] = json.dumps({**world.record, "hai_type": "HAI_2"}).encode()
        code, _, error = phase(world, "canary", canary_parameters())
        require(code != 0 and "HAI_2" in error and stored(world, "canary") is None, f"a record of another type was checked: {code} {error}")

    def notice_tells_the_owner_once() -> None:
        world = clean("notice")
        require(phase(world, "canary", canary_parameters())[0] == 0, "the canary check failed")
        code, _, error = phase(world, "notify", notice_parameters("promoted"))
        require(code == 0 and len(world.sent) == 1, f"the notice was not sent once: {code} {error} {world.sent}")
        sent = world.sent[0]
        require(sent["TopicArn"] == TOPIC and sent["Subject"] == "Model promoted for CLABSI (HAI_1)" and HAI_TYPE == "HAI_1", f"notice: {sent}")
        challenger = world.record["promotion"]["challenger"]
        require(challenger["model"] in sent["Message"] and f"version {number}" in sent["Message"], f"the notice names no candidate: {sent['Message']}")
        receipt = stored(world, "notice")
        require(receipt is not None and receipt["outcome"] == "promoted" and receipt["message_id"] == "message-1", f"receipt: {receipt}")
        again = phase(world, "notify", notice_parameters("promoted"))
        require(again[0] == 0 and len(world.sent) == 1, f"a rerun sent the notice again: {again} {world.sent}")

    def held_notice_names_the_failed_checks() -> None:
        world = clean("held_notice")
        report = json.loads(world.bucket.objects[key_of("replay")])
        world.bucket.objects[key_of("replay")] = json.dumps({**report, "statuses": {"200": 99, "500": 1}}).encode()
        require(phase(world, "canary", canary_parameters())[0] == 0, "the canary check failed")
        code, _, error = phase(world, "notify", notice_parameters("held"))
        require(code == 0 and "requests_answered" in world.sent[0]["Message"], f"the held notice names no failed check: {code} {error} {world.sent}")

    def notice_without_a_stored_canary_still_goes() -> None:
        world = clean("early_notice")
        code, _, error = phase(world, "notify", notice_parameters("held"))
        require(
            code == 0 and len(world.sent) == 1 and "no canary result" in world.sent[0]["Message"],
            f"a notice with no canary result: {code} {error} {world.sent}",
        )

    def notice_refusals() -> None:
        for name, parameters, environment in (
            ("outcome", notice_parameters("approved"), {}),
            ("topic_missing", notice_parameters("held"), {"ALERTS_TOPIC_ARN": None}),
            ("topic_form", notice_parameters("held"), {"ALERTS_TOPIC_ARN": "not an arn"}),
            ("type", notice_parameters("held", hai_type="HAI_9"), {}),
        ):
            world = clean(f"notice_{name}")
            code, _, error = phase(world, "notify", parameters, **environment)
            require(code != 0 and "refused" in error and not world.sent, f"a notice with a bad {name} was sent: {code} {error} {world.sent}")

    def failed_publish_leaves_no_receipt() -> None:
        world = clean("publish_failure")

        def refusing(**_: Any) -> dict[str, str]:
            raise RuntimeError("the topic refused")

        world.publish = refusing
        code, _, error = phase(world, "notify", notice_parameters("promoted"))
        require(code != 0 and "publish_failed" in error and stored(world, "notice") is None, f"a failed publish left a receipt or no failure: {code} {error}")
        world.publish = None
        require(phase(world, "notify", notice_parameters("promoted"))[0] == 0 and len(world.sent) == 1, "the retry of a failed notice did not send it")

    cases.check("canary_check_passes_a_clean_replay_and_tags_the_version", passes_a_clean_replay)
    cases.check("canary_check_holds_a_failed_replay_and_tags_nothing", holds_a_failed_replay)
    cases.check("canary_replay_runs_by_itself_stores_one_report_and_passes", replays_by_itself_and_passes)
    cases.check("canary_replay_judges_a_stored_report_without_a_key_or_a_request", a_stored_report_is_judged_without_a_key)
    cases.check("canary_replay_refuses_a_bad_key_by_name_before_any_request", refuses_a_bad_key)
    cases.check("canary_replay_holds_when_the_api_never_serves_the_canary", holds_when_the_api_never_serves_the_canary)
    cases.check("canary_replay_holds_at_the_first_refused_request_and_says_why", holds_a_refused_request)
    cases.check("canary_replay_holds_a_row_that_fell_back", holds_a_fallback)
    cases.check("canary_replay_holds_when_the_deployment_changed", holds_a_changed_deployment)
    cases.check("canary_replay_needs_30_rows_on_each_side", counts_both_sides)
    cases.check("canary_replay_holds_when_there_is_no_offline_row", holds_when_there_is_no_offline_row)
    cases.check("canary_replay_refuses_a_record_that_cannot_start_one", refuses_a_record_that_cannot_start_a_replay)
    cases.check("canary_replay_judges_the_report_another_run_stored_first", judges_the_report_another_run_stored)
    cases.check("canary_replay_that_was_killed_starts_again", a_killed_replay_starts_again)
    cases.check("canary_replay_that_cannot_be_stored_fails_the_phase", a_store_that_refuses_the_report_fails_the_phase)
    cases.check("canary_replay_report_of_another_canary_is_refused", refuses_a_report_of_another_canary)
    cases.check("canary_replay_report_with_part_of_the_rows_is_held", holds_a_stored_report_with_part_of_the_rows)
    cases.check("canary_replay_holds_answers_of_the_wrong_version_or_side", holds_answers_of_the_wrong_version_or_side)
    cases.check("canary_replay_holds_answers_to_another_request", holds_answers_to_another_request)
    cases.check("canary_replay_holds_a_canary_that_expired", holds_a_canary_that_expired)
    cases.check("canary_replay_holds_a_prediction_beyond_a_float", holds_a_prediction_beyond_a_float)
    cases.check("canary_replay_passes_over_http_against_the_service_core_at_the_live_limits", passes_against_the_service_core)
    cases.check("canary_check_rerun_keeps_the_first_result_and_refuses_another", rerun_keeps_the_first_result)
    cases.check("canary_check_refuses_a_type_without_a_challenger", refuses_a_type_without_a_challenger)
    cases.check("canary_check_refuses_a_research_record_of_another_type", refuses_a_record_of_another_type)
    refuses("a_missing_research_record", remove="research")
    refuses("parameters_of_another_step", {**canary_parameters(), "outcome": "held"})
    refuses("a_local_mlflow_lane", canary_parameters(mlflow="local"))
    refuses("a_missing_tracking_login", MLFLOW_TRACKING_PASSWORD=None)
    cases.check("owner_notice_goes_to_the_alerts_topic_once_and_stores_its_receipt", notice_tells_the_owner_once)
    cases.check("owner_notice_of_a_hold_names_the_failed_checks", held_notice_names_the_failed_checks)
    cases.check("owner_notice_goes_even_when_no_canary_result_was_stored", notice_without_a_stored_canary_still_goes)
    cases.check("owner_notice_refuses_a_bad_outcome_topic_or_type", notice_refusals)
    cases.check("owner_notice_that_failed_to_publish_leaves_no_receipt", failed_publish_leaves_no_receipt)
