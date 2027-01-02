"""Synthetic E2E cases of the AWS task runner: the phases of one training run inside host task containers, through ``aws_run.main``."""

from __future__ import annotations

import configparser
import contextlib
import functools
import hashlib
import importlib
import importlib.util
import io
import json
import os
import re
import shutil
import sqlite3
import stat
import sys
import tarfile
import threading
import time
import tomllib
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration import code_digest, ecs_adapter, training_contract
from scripts import model_code
from scripts import model_data_matrix as data_rule_matrix
from scripts.features import publication_reads, training_extract
from scripts.infrastructure.installer_gates import GATE_SECONDS, Worker, after_first_member, joined, reached
from scripts.loopback_trickle import forwarded, shaping_server
from scripts.orchestration.ecs_fake import client_error
from scripts.orchestration.ecs_launch_fake import STAND_IN_DATA_KEY, FakeLaunchBucket
from scripts.process import run_command
from scripts.training import guards, mlflow_alias_stand_in, promote_lease, promote_receipt, promotion_check
from scripts.training import production_record as production_record_module
from scripts.training import promote as promote_module
from scripts.training.job_action_cases import GUARD, HAI_TYPE, REAL, SAVED, Fixture, judged, require, single_window, standins
from scripts.training.job_cases import COMMIT, DIGEST
from scripts.training.job_failure import EXIT_FAILED
from scripts.training.lane_b_cases import RUN
from scripts.training.mlflow_service_stand_in import CLUSTER, PROFILE, REGION, SERVICE, MlflowService
from scripts.training.step_records import verify_done, write_done

PARAMETERS = {"features_run": "latest", "population": "primary", "hai_types": [HAI_TYPE], "trigger": "manual", "mlflow": "aws", "model": "m2"}
TRACKING = "http://10.0.1.20:5100"
BUCKET = "example-project-data-dev"
LOGIN = "-".join(("synthetic", "login", "value", "0123456789"))
TRAIN_STEPS = ["version_extract", "fit", "mediation", "hac_validate", "log_run", "promotion_check"]
M6_STEPS = ["version_extract", "fit", "hac_validate", "log_run"]


def call(*arguments: str) -> tuple[int, str, str]:
    """Run the runner in this process and return its exit code, standard output and standard error."""
    from scripts.training import aws_run

    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = aws_run.main(list(arguments))
        except SystemExit as stop:
            code = int(stop.code or 0)
    return code, out.getvalue(), err.getvalue()


def lines_of(text: str) -> list[dict[str, Any]]:
    """Parse the one-line JSON records the runner prints."""
    return [json.loads(line) for line in text.splitlines() if line.startswith("{")]


@contextlib.contextmanager
def environment(**changes: str | None) -> Iterator[None]:
    """Give the runner the variables a task definition and a `run-task` override give it, with no ambient AWS value."""
    values = {
        "DATA_BUCKET_NAME": BUCKET,
        "DATA_KEY_ARN": STAND_IN_DATA_KEY,
        "MLFLOW_TRACKING_URI": TRACKING,
        "MLFLOW_TRACKING_USERNAME": "admin",
        "MLFLOW_TRACKING_PASSWORD": LOGIN,
        "TRAINING_PARAMETERS": json.dumps(PARAMETERS),
        "AWS_REGION": "us-west-2",
    }
    values.update({name: value for name, value in changes.items() if value is not None})
    with mock.patch.dict(os.environ, values):
        for name, value in changes.items():
            if value is None:
                os.environ.pop(name, None)
        yield


def code_archive(folder: Path, commit: str | None = COMMIT) -> tuple[Path, str]:
    """Write a git-archive-like tarball with a file under every declared code root, unpack it as the fetch container does, and return it with its hash."""
    tree = folder / "tree"
    for root in code_digest.TRAINING_ROOTS:
        path = tree / root.replace("*", "sample")
        path = path if path.suffix else path / "sample.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("synthetic input\n")
    archive = folder / "code.tar.gz"
    with tarfile.open(archive, "w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": commit} if commit else {}) as tar:
        for path in sorted(tree.rglob("*")):
            if path.is_file():
                tar.add(path, arcname=path.relative_to(tree).as_posix())
    with tarfile.open(archive) as tar:
        tar.extractall(folder / "code", filter="data")
    return archive, hashlib.sha256(archive.read_bytes()).hexdigest()


def prepare_cases(cases: Any, folder: Path) -> None:
    """The prepare phase records the code identity and the validated parameters, then runs the guard."""

    def arguments(work: Path) -> tuple[str, ...]:
        return ("prepare", "--run", RUN, "--mode", "real", "--work", str(work))

    def prepared() -> None:
        work = folder / "prepared"
        work.mkdir(parents=True)
        _, sha = code_archive(work)
        with environment(CODE_SHA256=sha), mock.patch.object(guards, "check", return_value=GUARD):
            code, out, error = call(*arguments(work))
        require(code == 0, f"prepare failed: {error}")
        record = json.loads((work / "snapshot_training.json").read_text())
        entries = code_digest.file_entries(work / "code")
        require(
            record["schema_version"] == 1
            and record["run_id"] == RUN
            and record["git_commit"] == COMMIT
            and record["code_digest"] == code_digest.entries_digest(entries),
            f"snapshot record: {record}",
        )
        require(json.loads((work / "training_parameters.json").read_text()) == PARAMETERS, "the parameter file differs from the validated parameters")
        verify_done(work / "in/guard", "guard", record["code_digest"])
        require([item["step"] for item in lines_of(out) if "step" in item] == ["guard"], f"steps: {out}")

    def rerun_is_stable() -> None:
        work = folder / "rerun"
        work.mkdir(parents=True)
        _, sha = code_archive(work)
        with environment(CODE_SHA256=sha), mock.patch.object(guards, "check", return_value=GUARD):
            require(call(*arguments(work))[0] == 0, "the first prepare failed")
            first = {name: (work / name).read_bytes() for name in ("snapshot_training.json", "training_parameters.json", "in/guard/guard.json")}
            code, _, error = call(*arguments(work))
        require(code == 0, f"the second prepare failed: {error}")
        require(first == {name: (work / name).read_bytes() for name in first}, "a second prepare changed a record")

    def refuses(name: str, reason: str, **changes: str | None) -> None:
        def case() -> None:
            work = folder / name
            work.mkdir(parents=True)
            _, sha = code_archive(work, commit=None if name.endswith("no_commit") else COMMIT)
            with (
                environment(CODE_SHA256=sha if name != "prepare_refuses_changed_archive" else "0" * 64, **changes),
                mock.patch.object(guards, "check", return_value=GUARD),
            ):
                code, _, error = call(*arguments(work))
            require(code != 0 and reason in error, f"{code} {error}")
            require(not (work / "snapshot_training.json").exists(), "a refused prepare wrote a snapshot record")

        cases.check(f"aws_run_{name}", case)

    def real_tree() -> None:
        work = folder / "real_tree"
        work.mkdir(parents=True)
        archive = work / "code.tar.gz"
        done = run_command("git", ["archive", "--format=tar.gz", f"--output={archive}", "HEAD"], cwd=REAL, timeout=300)
        require(done.returncode == 0, f"git archive failed: {done.stderr}")
        with tarfile.open(archive) as tar:
            commit = str(tar.pax_headers.get("comment", ""))
            tar.extractall(work / "code", filter="data")
        with environment(CODE_SHA256=hashlib.sha256(archive.read_bytes()).hexdigest()):
            code, out, error = call(*arguments(work))
        require(code == 0, f"prepare refused the committed code tree: {error}")
        record = json.loads((work / "snapshot_training.json").read_text())
        require(record["git_commit"] == commit and len(record["files"]) > 100, f"snapshot record: {record['git_commit']} {len(record['files'])}")
        guard = json.loads((work / "in/guard/guard.json").read_text())
        require(guard["git_commit"] == commit and guard["master_seed"] == 42, f"guard record: {guard}")

    cases.check("aws_run_prepare_accepts_the_committed_code_tree_and_runs_the_real_guard", real_tree)
    cases.check("aws_run_prepare_records_identity_and_runs_guard", prepared)
    cases.check("aws_run_prepare_rerun_is_stable", rerun_is_stable)
    refuses("prepare_refuses_local_lane", "mlflow=aws", TRAINING_PARAMETERS=json.dumps({**PARAMETERS, "mlflow": "local"}))
    refuses("prepare_refuses_unnamed_parameters", "TRAINING_PARAMETERS", TRAINING_PARAMETERS=None)
    refuses("prepare_refuses_changed_archive", "CODE_SHA256")
    refuses("prepare_refuses_archive_with_no_commit", "commit")


def staged_train(folder: Path, model: str = "m2", **options: Any) -> Fixture:
    """A fixture of the AWS lane with the guard and the extract complete, the state the train phase starts from."""
    fixture = Fixture(folder, model=model, **options)
    (fixture.folder / "training_parameters.json").write_text(json.dumps({**PARAMETERS, "model": model, "hai_types": list(fixture.hai_types)}) + "\n")
    (fixture.folder / "in/guard").mkdir(parents=True)
    (fixture.folder / "in/guard/guard.json").write_text(json.dumps(GUARD, sort_keys=True) + "\n")
    for step, directory in (("guard", fixture.folder / "in/guard"), ("extract", fixture.extract)):
        write_done(directory, step, DIGEST, sorted(path.name for path in directory.iterdir() if not path.name.endswith(".done.json")))
    return fixture


def train(fixture: Fixture, **changes: str | None) -> tuple[int, str, str]:
    """Run the train phase of the fixture's run with the job stand-ins and the AWS task environment."""

    def loader(path: str, trusted: Any) -> Any:
        return SAVED[Path(path).read_text()]

    with standins(fixture), environment(**changes), mock.patch.object(promotion_check, "load_pipeline", side_effect=loader):
        os.environ.pop("DVC_REMOTE_URL", None)
        os.environ["DVC_REMOTE_URL"] = str(fixture.folder / "dvc_remote")
        return call("train", "--run", RUN, "--mode", "real", "--work", str(fixture.folder))


def train_cases(cases: Any, folder: Path) -> None:
    """The train phase runs the six actions in order, names the failed step, resumes after a rerun and refuses an unsafe tracking address."""

    def ran() -> None:
        fixture = staged_train(folder / "ran")
        code, out, error = train(fixture)
        require(code == 0, f"train failed: {error}")
        require([item["step"] for item in lines_of(out) if "step" in item] == TRAIN_STEPS, f"steps: {out}")
        for step in TRAIN_STEPS:
            verify_done(fixture.folder / "in" / step, step, DIGEST)
        require(len(fixture.tracking.parents()) == 1, f"parent runs: {len(fixture.tracking.parents())}")
        require(any(path.is_file() for path in (fixture.folder / "dvc_remote").rglob("*")), "nothing reached the DVC remote")
        require(LOGIN not in out + error, "the MLflow login reached the output")

    def steps_of_the_model() -> None:
        expected = {
            "m1": ["version_extract", "fit", "hac_validate", "log_run", "promotion_check"],
            "m3": ["version_extract", "fit", "hac_validate", "log_run"],
            "m4": ["version_extract", "fit", "hac_validate", "log_run", "promotion_check"],
        }
        for model, steps in expected.items():
            fixture = staged_train(folder / f"steps_{model}", model)
            code, out, error = train(fixture)
            require(code == 0, f"train of {model} failed: {error}")
            require([item["step"] for item in lines_of(out) if "step" in item] == steps, f"steps of {model}: {out}")
            require(not (fixture.folder / "in/mediation").exists(), f"{model} ran the mediation, which belongs to m2")

    def resumed() -> None:
        fixture = staged_train(folder / "resumed")
        require(train(fixture)[0] == 0, "the first train failed")
        calls = len(fixture.tracking.calls)
        code, out, error = train(fixture)
        require(code == 0, f"the rerun failed: {error}")
        require(all(item.get("resumed") for item in lines_of(out) if "step" in item), f"the rerun did not resume every step: {out}")
        require(len(fixture.tracking.calls) == calls, "a completed run called the tracking store again")

    def refuses_changed_extract() -> None:
        fixture = staged_train(folder / "changed_extract")
        (fixture.extract / "mediator.parquet").unlink()
        code, out, error = train(fixture)
        require(code != 0 and not out.strip() and "completed step extract" in error, f"{code} {out} {error}")
        require(not (fixture.folder / "in/version_extract").exists() and not fixture.tracking.calls, "an action ran on a changed extract")

    def retry_in_a_new_task() -> None:
        first = staged_train(folder / "retry_first")
        code, _, error = train(first)
        require(code == 0, f"the first task failed: {error}")
        runs = len(first.tracking.active())
        second = staged_train(folder / "retry_second")
        second.tracking = first.tracking
        shutil.copytree(first.folder / "dvc_remote", second.folder / "dvc_remote")
        code, out, error = train(second)
        require(code == 0, f"a retry in a new task did not resume: {error}")
        require([item["step"] for item in lines_of(out) if "step" in item] == TRAIN_STEPS, f"steps of the retry: {out}")
        require(
            len(second.tracking.active()) == runs and len(second.tracking.parents()) == 1, f"the retry added runs: {len(second.tracking.active())} of {runs}"
        )

    def stops_after_progress() -> None:
        fixture = staged_train(folder / "progress")
        with mock.patch.object(fixture.tracking, "create_experiment", side_effect=RuntimeError("the tracking service is down")):
            code, out, error = train(fixture)
        require(code != 0, "an unreachable tracking service did not stop the run")
        require([item["step"] for item in lines_of(out) if "step" in item] == TRAIN_STEPS[:4], f"steps before the failure: {out}")
        require(lines_of(error)[-1]["step"] == "log_run", f"the failure names another step: {error}")
        require(not (fixture.folder / "in/promotion_check").exists(), "promotion_check ran after log_run failed")

    def nothing_fitted_fails_with_the_records_kept() -> None:
        """Every requested type unfitted: the phase fails by name after the bundles, the MLflow run and every completion record are saved."""
        fixture = staged_train(folder / "nothing_fitted", "m6", hospitals=120, adjust=single_window)
        code, out, error = train(fixture)
        require(code == EXIT_FAILED, f"a run that fitted nothing ended with exit {code}: {out} {error}")
        failure = lines_of(error)[-1]
        require(failure["step"] == "log_run" and failure["failure"] == "nothing_fitted", f"the failure is not named: {failure}")
        require(HAI_TYPE in failure["detail"] and "not_estimable" in failure["detail"], f"the failure does not name the type and its status: {failure}")
        require("no complete repeated training hospitals" in failure["detail"], f"the failure does not give the reason: {failure}")
        record = ecs_adapter.failure_from_tail(error)
        require(
            record is not None and record["phase"] == "train" and record["codes"] == ["nothing_fitted", "hai_1_not_estimable"] and record["facts"] == {},
            f"the closed failure record that the launcher reads: {record}",
        )
        require([item["step"] for item in lines_of(out) if "step" in item] == M6_STEPS[:-1], f"the actions before the last one: {out}")
        for step in M6_STEPS:
            verify_done(fixture.folder / "in" / step, step, DIGEST)
        require((fixture.folder / "in/fit" / f"bundles/bundle_{HAI_TYPE}/result.json").is_file(), "the diagnostic bundle is gone")
        (parent,) = fixture.tracking.parents().values()
        require(
            parent["params"]["model_status"] == "not_estimable" and "model_reason" in parent["params"], f"the MLflow record lost the status: {parent['params']}"
        )
        require(len(fixture.tracking.active()) > 1, "the child runs were not logged")

    def nothing_fitted_names_the_status_of_every_type() -> None:
        """Two requested types, neither fitted: the closed record names the run and the status of each type in the order of the types."""
        fixture = staged_train(folder / "nothing_fitted_two", "m6", hai_types=("HAI_1", "HAI_2"), hospitals=120, adjust=single_window)
        code, _, error = train(fixture)
        record = ecs_adapter.failure_from_tail(error)
        if code != EXIT_FAILED or record is None:
            raise AssertionError(f"a run that fitted nothing left no closed failure record: exit {code}, {error}")
        require(record["codes"] == ["nothing_fitted", "hai_1_not_estimable", "hai_2_not_estimable"] and record["facts"] == {}, f"the record: {record}")

    def partly_fitted_passes_and_names_the_unfitted_type() -> None:
        """One type fitted and one not: the phase passes, and its output names every unfitted type with its reason."""
        fixture = staged_train(folder / "partly_fitted", "m6", hai_types=("HAI_1", "HAI_2"), hospitals=120, adjust_type={"HAI_2": single_window})
        code, out, error = train(fixture)
        require(code == 0, f"a partly fitted run failed: {error}")
        require([item["step"] for item in lines_of(out) if "step" in item] == M6_STEPS, f"steps: {out}")
        (outcome,) = [item for item in lines_of(out) if "outcome" in item]
        require(outcome["outcome"] == "partly_fitted" and outcome["fitted"] == ["HAI_1"], f"the outcome line: {outcome}")
        require(list(outcome["unfitted"]) == ["HAI_2"] and outcome["unfitted"]["HAI_2"]["status"] == "not_estimable", f"unfitted types: {outcome}")
        require("no complete repeated training hospitals" in outcome["unfitted"]["HAI_2"]["reason"], f"the unfitted type has no reason: {outcome}")
        require(len(fixture.tracking.parents()) == 2, "a type was not logged")

    def every_fitted_run_prints_no_outcome() -> None:
        """A run with every type fitted is unchanged: no outcome line, the same steps."""
        fixture = staged_train(folder / "all_fitted", "m6", hospitals=60)
        code, out, error = train(fixture)
        require(code == 0, f"a fitted run failed: {error}")
        require([item["step"] for item in lines_of(out) if "step" in item] == M6_STEPS, f"steps: {out}")
        require(not [item for item in lines_of(out) if "outcome" in item], f"a fitted run printed an outcome line: {out}")

    def every_model_is_judged_by_its_own_slot() -> None:
        """The check is the shared training outcome: for m1 to m6 it reads the run's own slot, fails on zero fitted types and names the unfitted ones."""
        from scripts.training import bundle, job_actions

        def written(model: str, name: str, statuses: dict[str, str]) -> Path:
            work = folder / f"outcome_{model}_{name}"
            slot = training_contract.MODEL_LISTS[model][0]
            for hai_type, status in statuses.items():
                target = work / bundle.prefix(hai_type) / "result.json"
                target.parent.mkdir(parents=True, exist_ok=True)
                own = {"status": status, "reason": "" if status == "fitted" else "the panel has nothing to estimate"}
                target.write_text(json.dumps({"statuses": {slot: own, "other_slot": {"status": "fitted", "reason": ""}}}))
            return work

        types = ["HAI_1", "HAI_2"]
        for model in training_contract.MODEL_LISTS:
            none = {"HAI_1": "not_estimable", "HAI_2": "not_converged"}
            fitted, unfitted = job_actions.training_outcome(written(model, "none", none), types, model)
            require(fitted == [] and list(unfitted) == types and unfitted["HAI_2"]["status"] == "not_converged", f"{model} none fitted: {fitted} {unfitted}")
            both = {"HAI_1": "fitted", "HAI_2": "fitted"}
            require(job_actions.training_outcome(written(model, "both", both), types, model) == (types, {}), f"{model} all fitted")
            mixed = {"HAI_1": "fitted", "HAI_2": "not_estimable"}
            fitted, unfitted = job_actions.training_outcome(written(model, "mixed", mixed), types, model)
            require(fitted == ["HAI_1"] and list(unfitted) == ["HAI_2"], f"{model} partly fitted: {fitted} {unfitted}")

    def refuses_prerequisite() -> None:
        fixture = staged_train(folder / "prerequisite")
        (fixture.extract / "extract.done.json").unlink()
        code, out, error = train(fixture)
        require(code != 0 and "extract" in error and not out.strip(), f"{code} {out} {error}")

    def refuses_uri(name: str, uri: str | None) -> None:
        def case() -> None:
            fixture = staged_train(folder / name)
            code, out, error = train(fixture, MLFLOW_TRACKING_URI=uri)
            require(code != 0 and "MLFLOW_TRACKING_URI" in error and not out.strip(), f"{code} {out} {error}")
            require(not (fixture.folder / "in/version_extract").exists(), "an action ran before the address was checked")

        cases.check(f"aws_run_train_refuses_{name}", case)

    cases.check("aws_run_train_runs_six_actions_in_order", ran)
    cases.check("aws_run_train_runs_the_steps_of_its_model", steps_of_the_model)
    cases.check("aws_run_train_rerun_resumes_every_step", resumed)
    cases.check("aws_run_train_retry_in_a_new_task_resumes_the_logged_run", retry_in_a_new_task)
    cases.check("aws_run_train_refuses_changed_extract_output", refuses_changed_extract)
    cases.check("aws_run_train_stops_after_progress_and_names_the_step", stops_after_progress)
    cases.check("aws_run_train_refuses_missing_prerequisite", refuses_prerequisite)
    cases.check("aws_run_train_nothing_fitted_fails_with_the_records_kept", nothing_fitted_fails_with_the_records_kept)
    cases.check("aws_run_train_nothing_fitted_names_the_status_of_every_type", nothing_fitted_names_the_status_of_every_type)
    cases.check("aws_run_train_partly_fitted_passes_and_names_the_unfitted_type", partly_fitted_passes_and_names_the_unfitted_type)
    cases.check("aws_run_train_every_fitted_run_prints_no_outcome", every_fitted_run_prints_no_outcome)
    cases.check("aws_run_train_every_model_is_judged_by_its_own_slot", every_model_is_judged_by_its_own_slot)

    def refuses_login(name: str, variable: str) -> None:
        def case() -> None:
            fixture = staged_train(folder / name)
            code, out, error = train(fixture, **{variable: None})
            require(code != 0 and variable in error and not out.strip() and LOGIN not in error, f"{code} {out} {error}")
            require(not (fixture.folder / "in/version_extract").exists(), "an action ran before the login was checked")

        cases.check(f"aws_run_train_refuses_{name}", case)

    refuses_login("missing_mlflow_username", "MLFLOW_TRACKING_USERNAME")
    refuses_login("missing_mlflow_password", "MLFLOW_TRACKING_PASSWORD")
    refuses_uri("missing_tracking_address", None)
    refuses_uri("loopback_tracking_address", "http://127.0.0.1:5100")
    refuses_uri("named_tracking_address", "http://mlflow:5100")
    refuses_uri("public_tracking_address", "http://203.0.113.9:5100")
    refuses_uri("wrong_tracking_port", "http://10.0.1.20:5000")


def extract_cases(cases: Any, folder: Path) -> None:
    """The extract phase reads the real features namespace and the Feast registry of the data bucket, after the guard."""

    def namespace() -> None:
        fixture = staged_train(folder / "namespace")
        (fixture.extract / "extract.done.json").unlink()
        seen: list[tuple[list[str], dict[str, str]]] = []

        def recorder(argv: Sequence[str] | None = None) -> int:
            seen.append((list(argv or []), dict(os.environ)))
            return 0

        with environment(POLARIS_URI="http://10.0.1.20:8181/api/catalog"), mock.patch.object(training_extract, "main", recorder):
            code, out, error = call("extract", "--run", RUN, "--mode", "real", "--work", str(fixture.folder))
        require(code == 0, f"extract failed: {error}")
        arguments, env = seen[0]
        require(arguments[arguments.index("--run-dir") + 1] == str(fixture.folder / "in/extract"), f"arguments: {arguments}")
        require(env["FEAST_NAMESPACE"] == "features" and env["FEAST_CATALOG_TYPE"] == "rest", f"namespace: {env.get('FEAST_NAMESPACE')}")
        require(env["FEAST_PROFILE"] == "aws", f"profile: {env.get('FEAST_PROFILE')}")
        require(env["FEAST_REGISTRY_PATH"] == f"s3://{BUCKET}/lakehouse/feast/registry.pb", f"registry: {env.get('FEAST_REGISTRY_PATH')}")
        # Feast's offline reader opens its own PyIceberg catalog hai, which reads only these variables: no credential vending and the task's region.
        delegation = env.get("PYICEBERG_CATALOG__HAI__HEADER__X_ICEBERG_ACCESS_DELEGATION")
        require(delegation == "", f"delegation override: {delegation!r}")
        region = env.get("PYICEBERG_CATALOG__HAI__S3__REGION")
        require(region == "us-west-2", f"PyIceberg region: {region!r}")
        require([item["step"] for item in lines_of(out) if "step" in item] == ["extract"], f"steps: {out}")

    def needs_guard() -> None:
        fixture = staged_train(folder / "needs_guard")
        (fixture.folder / "in/guard/guard.done.json").unlink()
        with (
            environment(POLARIS_URI="http://10.0.1.20:8181/api/catalog"),
            mock.patch.object(training_extract, "main", side_effect=AssertionError("ran without the guard")),
        ):
            code, _, error = call("extract", "--run", RUN, "--mode", "real", "--work", str(fixture.folder))
        require(code != 0 and "guard" in error, f"{code} {error}")

    def needs_catalog() -> None:
        fixture = staged_train(folder / "needs_catalog")
        with environment(POLARIS_URI=None), mock.patch.object(training_extract, "main", side_effect=AssertionError("ran without a catalog address")):
            code, _, error = call("extract", "--run", RUN, "--mode", "real", "--work", str(fixture.folder))
        require(code != 0 and "POLARIS_URI" in error, f"{code} {error}")

    def reader_environment(**changes: str) -> dict[str, str]:
        values = {
            "FEAST_NAMESPACE": "features",
            "FEAST_CATALOG_TYPE": "rest",
            "FEAST_PROFILE": "aws",
            "POLARIS_URI": "http://10.0.1.20:8181/api/catalog",
            "POLARIS_CLIENT_ID": "reader-id",
            "POLARIS_CLIENT_SECRET": "reader-secret",
            "AWS_REGION": "us-west-2",
            "FEAST_RUN_FOLDER": str(folder / "reader_tmp"),
        }
        return {**values, **changes}

    def aws_reader() -> None:
        exchanged: list[str] = []
        opened: list[Any] = []
        issued = "issued-value"
        environ = reader_environment()

        def exchange(endpoint: str, client: str, secret: str) -> str:
            exchanged.append(endpoint)
            return issued

        def open_catalog(settings: Any, loader: Any = None) -> Any:
            opened.append(settings)
            return object()

        with (
            mock.patch.object(publication_reads, "polaris_token", side_effect=exchange),
            mock.patch.object(publication_reads, "open_catalog", side_effect=open_catalog),
            training_extract.live_reader(REAL, environ, "latest") as reader,
        ):
            require(reader.namespace == "features", f"namespace: {reader.namespace}")
        require(exchanged == ["http://10.0.1.20:8181/api/catalog"], f"the token came from another endpoint: {exchanged}")
        require(
            len(opened) == 1 and opened[0].endpoint == exchanged[0] and opened[0].token == issued and opened[0].catalog_type == "rest",
            f"catalog settings: {opened}",
        )
        require("POLARIS_CLIENT_ID" not in environ and "POLARIS_CLIENT_SECRET" not in environ, "the reader pair stayed in the environment")
        require("PYICEBERG_HOME" not in environ, "the Mac egress proxy settings file was written")

    def local_profile_keeps_the_docker_endpoint() -> None:
        environ = reader_environment(FEAST_PROFILE="local")
        with (
            mock.patch.object(publication_reads, "polaris_token", return_value="token"),
            mock.patch.object(publication_reads, "private_pyiceberg_home"),
            mock.patch.object(publication_reads, "open_catalog", side_effect=AssertionError("a private address opened the Docker-profile catalog")),
        ):
            try:
                with training_extract.live_reader(REAL, environ, "latest"):
                    raise ValueError("the Docker profile accepted a private catalog address")
            except publication_reads.ReadError as error:
                require("POLARIS_URI" in str(error), str(error))

    cases.check("aws_run_extract_reader_uses_the_private_catalog_address", aws_reader)
    cases.check("aws_run_extract_reader_keeps_the_docker_endpoint_for_the_local_profile", local_profile_keeps_the_docker_endpoint)
    cases.check("aws_run_extract_reads_the_real_namespace_and_registry", namespace)
    cases.check("aws_run_extract_needs_the_guard", needs_guard)
    cases.check("aws_run_extract_needs_the_catalog_address", needs_catalog)


FETCH = Path(__file__).resolve().parents[2] / "services/training/fetch_code.py"
START = Path(__file__).resolve().parents[2] / "services/mlflow/start_server.py"
SCHEMA = START.with_name("schema_check.py")


class FakeObjects:
    """A stand-in for the S3 client call the fetch script makes: it serves one local file under one key and counts the downloads."""

    def __init__(self, key: str, source: Path | None) -> None:
        self.key, self.source, self.downloads = key, source, 0

    def download_file(self, Bucket: str, Key: str, Filename: str) -> None:
        if Bucket != BUCKET or Key != self.key or self.source is None:
            raise OSError(f"no such object: {Bucket}/{Key}")
        self.downloads += 1
        Path(Filename).write_bytes(self.source.read_bytes())


DERIVED_RUN = "training_elastic_net_0d371ed1"


def fetch(work: Path, sha: str, objects: FakeObjects, *, run: str = RUN, tools: Path | None = None) -> tuple[int, str]:
    """Run the fetch script in this process against the stand-in client and return its exit code and standard error."""
    spec = importlib.util.spec_from_file_location("fetch_code", FETCH)
    if spec is None or spec.loader is None:
        raise ValueError("the fetch script is missing")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    err = io.StringIO()
    # RUN_ID is the run's own ID and differs from the code run on purpose: the archive is read from the code run's prefix.
    with environment(CODE_SHA256=sha, CODE_RUN_ID=run, RUN_ID=DERIVED_RUN), contextlib.redirect_stderr(err):
        return int(module.main(objects, work, tools or work / "no_tools")), err.getvalue()


def fetch_module(**settings: float) -> Any:
    """A new copy of the fetch script; ``settings`` replace its module values, such as the lock deadline."""
    spec = importlib.util.spec_from_file_location("fetch_code", FETCH)
    if spec is None or spec.loader is None:
        raise ValueError("the fetch script is missing")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for name, value in settings.items():
        setattr(module, name, value)
    return module


def unpacked(work: Path) -> dict[str, bytes]:
    """The files of the unpacked ``code`` folder of a workspace by name, or an empty result."""
    root = work / "code"
    return {item.relative_to(root).as_posix(): item.read_bytes() for item in sorted(root.rglob("*")) if item.is_file()} if root.is_dir() else {}


def archived(archive: Path) -> dict[str, bytes]:
    """The regular files of an archive by name."""
    with tarfile.open(archive) as tar:
        found = {member.name: tar.extractfile(member) for member in tar if member.isreg()}
        return {name: source.read() for name, source in found.items() if source is not None}


def extra_entries(work: Path) -> list[str]:
    """The entries of a workspace other than the archive, the code folder and a hidden bookkeeping file."""
    return sorted(item.name for item in work.iterdir() if item.name not in {"code", "code.tar.gz"} and not item.name.startswith("."))


def fetch_cases(cases: Any, folder: Path) -> None:
    """The fetch step downloads the run's code archive, checks its hash and unpacks it once."""
    key = f"lakehouse/run_stage/{RUN}/inputs/code.tar.gz"

    def source(name: str) -> tuple[Path, str]:
        folder.joinpath(name).mkdir(parents=True)
        archive, sha = code_archive(folder / name)
        return archive, sha

    def fetched() -> None:
        archive, sha = source("fetched")
        work = folder / "fetched_work"
        work.mkdir()
        objects = FakeObjects(key, archive)
        code, error = fetch(work, sha, objects)
        require(code == 0 and objects.downloads == 1, f"fetch failed: {code} {error}")
        require(hashlib.sha256((work / "code.tar.gz").read_bytes()).hexdigest() == sha, "the archive on the workspace differs")
        require(code_digest.file_entries(work / "code") == code_digest.file_entries(folder / "fetched/code"), "the unpacked code differs from the archive")

    def rerun() -> None:
        archive, sha = source("rerun")
        work = folder / "rerun_work"
        work.mkdir()
        objects = FakeObjects(key, archive)
        require(fetch(work, sha, objects)[0] == 0, "the first fetch failed")
        code, error = fetch(work, sha, objects)
        require(code == 0 and objects.downloads == 1, f"the second fetch downloaded again or failed: {code} {error}")

    def changed_archive() -> None:
        archive, _ = source("changed")
        work = folder / "changed_work"
        work.mkdir()
        code, error = fetch(work, "0" * 64, FakeObjects(key, archive))
        require(code != 0 and "CODE_SHA256" in error, f"{code} {error}")
        require(not (work / "code").exists() and not (work / "code.tar.gz").exists(), "a refused fetch left code on the workspace")

    def absent_object() -> None:
        work = folder / "absent_work"
        work.mkdir(parents=True)
        code, error = fetch(work, "a" * 64, FakeObjects(key, None))
        require(code != 0 and "code.tar.gz" in error and not (work / "code").exists(), f"{code} {error}")

    def unsafe_run() -> None:
        archive, sha = source("unsafe")
        work = folder / "unsafe_work"
        work.mkdir()
        objects = FakeObjects(key, archive)
        code, error = fetch(work, sha, objects, run="../../other")
        require(code != 0 and "RUN_ID" in error and objects.downloads == 0, f"{code} {error}")

    def traversal() -> None:
        work = folder / "traversal_work"
        work.mkdir(parents=True)
        hostile = folder / "hostile.tar.gz"
        with tarfile.open(hostile, "w:gz") as tar:
            data = io.BytesIO(b"x")
            info = tarfile.TarInfo("../escaped.txt")
            info.size = 1
            tar.addfile(info, data)
        sha = hashlib.sha256(hostile.read_bytes()).hexdigest()
        code, error = fetch(work, sha, FakeObjects(key, hostile))
        require(code != 0 and "unpack" in error and not (folder / "escaped.txt").exists() and not (work.parent / "escaped.txt").exists(), f"{code} {error}")

    def links_dvc() -> None:
        archive, sha = source("linked")
        work = folder / "linked_work"
        work.mkdir()
        tools = folder / "image_dvc"
        (tools / "bin").mkdir(parents=True)
        (tools / "bin/dvc").write_text("#!/bin/sh\n")
        code, error = fetch(work, sha, FakeObjects(key, archive), tools=tools)
        require(code == 0, f"fetch failed: {error}")
        require(
            (work / "code/.tools/dvc/bin/dvc").is_file() and (work / "code/.tools/dvc").resolve() == tools.resolve(),
            "the image's DVC is not where the job looks",
        )
        require(code_digest.file_entries(work / "code") == code_digest.file_entries(folder / "linked/code"), "the tool link changed the code digest")
        code, error = fetch(work, sha, FakeObjects(key, archive), tools=tools)
        require(code == 0, f"the rerun failed: {error}")

    def interrupted() -> None:
        archive, sha = source("interrupted")
        work = folder / "interrupted_work"
        work.mkdir()
        objects = FakeObjects(key, archive)

        def interrupt() -> None:
            raise KeyboardInterrupt

        stopped = Worker("interrupted", lambda: fetch_module().main(objects, work, work / "no_tools"))
        with environment(CODE_SHA256=sha, CODE_RUN_ID=RUN), after_first_member({"interrupted": interrupt}):
            stopped.start()
            joined(stopped)
        require(isinstance(stopped.error, KeyboardInterrupt), "the first fetch was not interrupted")
        require(not (work / "code").exists(), "an interrupted unpacking left a code folder that a retry could take for a finished one")
        code, error = fetch(work, sha, objects)
        require(code == 0, f"the retry failed: {code} {error}")
        require(unpacked(work) == archived(archive), "after the retry the code folder lacks a file of the archive")
        require(extra_entries(work) == [], f"temporary entries are left: {extra_entries(work)}")

    def second_fetch_of_one_workspace(name: str, first_ends_with_interrupt: bool) -> None:
        archive, sha = source(name)
        work = folder / f"{name}_work"
        work.mkdir()
        objects = FakeObjects(key, archive)
        paused, second_started, second_done, seen = threading.Event(), threading.Event(), threading.Event(), dict[str, dict[str, bytes]]()

        def pause() -> None:
            paused.set()
            (second_started if first_ends_with_interrupt else second_done).wait(GATE_SECONDS)
            if first_ends_with_interrupt:
                raise KeyboardInterrupt

        def second() -> int:
            second_started.set()
            try:
                return int(fetch_module().main(FakeObjects(key, archive), work, work / "no_tools"))
            finally:
                seen["files"] = unpacked(work)
                second_done.set()

        first = Worker("first", lambda: fetch_module().main(objects, work, work / "no_tools"))
        follower = Worker("second", second)
        with environment(CODE_SHA256=sha, CODE_RUN_ID=RUN), after_first_member({"first": pause}):
            first.start()
            reached(paused, "the first fetch unpacking its first member")
            follower.start()
            finished = joined(first, follower)
        require(finished, "a fetch did not finish within the deadline")
        require(follower.result == 0, f"the second fetch failed: {follower.result} {follower.error}")
        require(seen["files"] == archived(archive), "the second fetch returned success while the code folder lacked files of the archive")
        require(
            isinstance(first.error, KeyboardInterrupt) if first_ends_with_interrupt else first.result == 0,
            f"the first fetch ended with {first.result} {first.error}",
        )
        require(unpacked(work) == archived(archive), "at the end the code folder lacks files of the archive")
        require(extra_entries(work) == [], f"temporary entries are left: {extra_entries(work)}")

    def concurrent() -> None:
        second_fetch_of_one_workspace("concurrent", first_ends_with_interrupt=False)

    def interrupted_with_a_waiting_fetch() -> None:
        second_fetch_of_one_workspace("handover", first_ends_with_interrupt=True)

    def lock_deadline() -> None:
        archive, sha = source("deadline")
        work = folder / "deadline_work"
        work.mkdir()
        paused, second_done, seen = threading.Event(), threading.Event(), dict[str, dict[str, bytes]]()

        def pause() -> None:
            paused.set()
            second_done.wait(GATE_SECONDS * 3)

        def second() -> int:
            try:
                return int(fetch_module(LOCK_SECONDS=0.5).main(FakeObjects(key, archive), work, work / "no_tools"))
            finally:
                seen["files"] = unpacked(work)
                second_done.set()

        first = Worker("first", lambda: fetch_module().main(FakeObjects(key, archive), work, work / "no_tools"))
        follower = Worker("second", second)
        err = io.StringIO()
        with environment(CODE_SHA256=sha, CODE_RUN_ID=RUN), after_first_member({"first": pause}), contextlib.redirect_stderr(err):
            first.start()
            reached(paused, "the first fetch unpacking its first member")
            follower.start()
            finished = joined(first, follower)
        require(finished, "a fetch did not finish within the deadline")
        require(follower.result == 1 and "lock" in err.getvalue(), f"the second fetch did not fail on the lock: {follower.result} {err.getvalue()}")
        require(seen["files"] == {}, "the failed fetch published code")
        require(first.result == 0 and unpacked(work) == archived(archive), "the first fetch did not finish its unpacking")

    def changed_file() -> None:
        archive, sha = source("changed_file")
        work = folder / "changed_file_work"
        work.mkdir()
        objects = FakeObjects(key, archive)
        require(fetch(work, sha, objects)[0] == 0, "the first fetch failed")
        victim = next(item for item in sorted((work / "code").rglob("*")) if item.is_file())
        victim.write_text("changed\n")
        code, error = fetch(work, sha, objects)
        require(code == 0 and unpacked(work) == archived(archive), f"a changed file was kept: {code} {error}")

    cases.check("aws_fetch_links_the_image_dvc_where_the_job_looks", links_dvc)
    cases.check("aws_fetch_downloads_verifies_and_unpacks", fetched)
    cases.check("aws_fetch_rerun_downloads_nothing", rerun)
    cases.check("aws_fetch_refuses_changed_archive", changed_archive)
    cases.check("aws_fetch_names_an_absent_object", absent_object)
    cases.check("aws_fetch_refuses_a_run_id_with_a_path", unsafe_run)
    cases.check("aws_fetch_refuses_a_path_leaving_the_workspace", traversal)
    cases.check("aws_fetch_retries_after_an_interrupted_unpacking", interrupted)
    cases.check("aws_fetch_serializes_two_fetches_of_one_workspace", concurrent)
    cases.check("aws_fetch_hands_over_to_the_waiting_fetch_after_an_interruption", interrupted_with_a_waiting_fetch)
    cases.check("aws_fetch_fails_visibly_when_the_lock_is_not_free_in_time", lock_deadline)
    cases.check("aws_fetch_unpacks_again_when_a_file_of_the_code_folder_changed", changed_file)


def start_cases(cases: Any, folder: Path) -> None:
    """The MLflow container starts the server with basic authentication, no default access and the administrator password only in a private file."""
    password = "A" * 8 + "b1-" + "C" * 8
    all_addresses = ".".join(["0"] * 4)
    options = ["--host", all_addresses, "--port", "5100", "--workers", "1", "--serve-artifacts"]

    def start(work: Path, argv: list[str], **changes: str | None) -> tuple[int, str, list[list[str]], dict[str, str]]:
        spec = importlib.util.spec_from_file_location("start_server", START)
        if spec is None or spec.loader is None:
            raise ValueError("the start script is missing")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        environ = {"MLFLOW_ADMIN_PASSWORD": password, "MLFLOW_AUTH_DATABASE_URI": "postgresql+psycopg2://mlflow@127.0.0.1:5432/mlflow_auth", "PATH": "/usr/bin"}
        environ.update({name: value for name, value in changes.items() if value is not None})
        for name, value in changes.items():
            if value is None:
                environ.pop(name, None)
        launched: list[list[str]] = []
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code = int(module.main(argv, environ, lambda arguments: launched.append(list(arguments)), work, lambda _environ: None))
        return code, err.getvalue(), launched, environ

    def started() -> None:
        work = folder / "started"
        work.mkdir(parents=True)
        code, error, launched, env = start(work, options, MLFLOW_ENABLE_WORKSPACES="true")
        require(code == 0 and len(launched) == 1, f"start failed: {code} {error}")
        require(env.get("MLFLOW_ENABLE_WORKSPACES") == "true", "the workspace switch of the task environment must reach the server process")
        require(launched[0] == ["server", "--app-name", "basic-auth", *options], f"command: {launched[0]}")
        ini = work / "mlflow_auth.ini"
        require(stat.S_IMODE(ini.stat().st_mode) == 0o600, f"mode of the auth file: {oct(ini.stat().st_mode)}")
        require(env["MLFLOW_AUTH_CONFIG_PATH"] == str(ini) and "MLFLOW_ADMIN_PASSWORD" not in env, "the server process kept the password in its environment")
        parsed = configparser.ConfigParser(interpolation=None)
        parsed.read(ini)
        found = dict(parsed["mlflow"])
        wanted = {
            "default_permission": "NO_PERMISSIONS",
            "database_uri": "postgresql+psycopg2://mlflow@127.0.0.1:5432/mlflow_auth",
            "authorization_function": "mlflow.server.auth:authenticate_request_basic_auth",
            "admin_username": "admin",
            "admin_password": password,
        }
        require(found == wanted, f"auth file: { {key: value for key, value in found.items() if key != 'admin_password'} }")
        key = env.get("MLFLOW_FLASK_SERVER_SECRET_KEY", "")
        require(re.fullmatch(r"[0-9a-f]{64}", key) is not None, "the server process has no random 32-byte CSRF secret key")
        require(key not in ini.read_text() and key not in error, "the CSRF secret key was written to the auth file or the error output")

    def restarted() -> None:
        work = folder / "restarted"
        work.mkdir(parents=True)
        require(start(work, options)[0] == 0, "the first start failed")
        before = (work / "mlflow_auth.ini").read_bytes()
        require(start(work, options)[0] == 0 and (work / "mlflow_auth.ini").read_bytes() == before, "a second start changed the auth file")

    def new_key_each_start() -> None:
        work = folder / "new_key"
        work.mkdir(parents=True)
        preset = "-".join(("preset", "key"))
        keys = {start(work, options, MLFLOW_FLASK_SERVER_SECRET_KEY=preset)[3].get("MLFLOW_FLASK_SERVER_SECRET_KEY") for _ in range(2)}
        require(len(keys) == 2 and preset not in keys, f"each start must make its own key: {len(keys)} distinct, preset kept: {preset in keys}")

    def jobs_off() -> None:
        # MLflow copies the server environment, including the CSRF key, into the job runner it starts while job execution is on (the default).
        # This service runs no server-side MLflow jobs, so every start switches job execution off, whatever the outside value was.
        switch = "MLFLOW_SERVER_ENABLE_JOB_EXECUTION"
        for index, outside in enumerate((None, "true", "false")):
            work = folder / f"jobs_off_{index}"
            work.mkdir(parents=True)
            env = start(work, options, **{switch: outside})[3]
            require(env.get(switch) == "false", f"job execution stays on for an outside value of {outside}: {env.get(switch)}")

    def refuses(name: str, reason: str, argv: list[str] | None = None, **changes: str | None) -> None:
        def case() -> None:
            work = folder / name
            work.mkdir(parents=True)
            code, error, launched, _ = start(work, argv or options, **changes)
            require(code != 0 and reason in error and not launched, f"{code} {error} {launched}")
            require(not (work / "mlflow_auth.ini").exists(), "a refused start wrote the auth file")

        cases.check(f"mlflow_start_{name}", case)

    def lock_holds_auth() -> None:
        # The basic-auth app refuses to import without Flask-WTF, which only the mlflow[auth] extra brings, so the image lock must hold it.
        group = tomllib.loads((START.parents[2] / "pyproject.toml").read_text())["dependency-groups"]["mlflow"]
        require(
            '"basic-auth"' not in START.read_text() or any(entry.startswith("mlflow[auth]==") for entry in group),
            "the mlflow group of pyproject.toml lacks the mlflow[auth] extra for the basic-auth app",
        )

    cases.check("mlflow_start_image_lock_holds_the_basic_auth_packages", lock_holds_auth)
    cases.check("mlflow_start_runs_the_server_with_basic_auth_and_a_private_password_file", started)
    cases.check("mlflow_start_restart_keeps_the_same_file", restarted)
    cases.check("mlflow_start_makes_a_new_csrf_key_at_each_start", new_key_each_start)
    cases.check("mlflow_start_switches_server_job_execution_off", jobs_off)
    refuses("refuses_a_missing_password", "MLFLOW_ADMIN_PASSWORD", MLFLOW_ADMIN_PASSWORD=None)
    refuses("refuses_a_short_password", "MLFLOW_ADMIN_PASSWORD", MLFLOW_ADMIN_PASSWORD="-".join(("short", "1")))
    refuses("refuses_a_password_with_a_percent_sign", "MLFLOW_ADMIN_PASSWORD", MLFLOW_ADMIN_PASSWORD="%".join(("abcdefgh", "(ijklmnop)s")))
    refuses("refuses_a_missing_database_address", "MLFLOW_AUTH_DATABASE_URI", MLFLOW_AUTH_DATABASE_URI=None)
    refuses("refuses_a_command_that_names_its_own_app", "--app-name", argv=[*options, "--app-name", "other"])


TRACKING_HEAD_3_17_2 = "dc11669786a5"
TRACKING_HEAD_3_18_0 = "f4a9b2c7d1e6"
USERS_HEAD = "f1a2b3c4d5e6"
TRACKING_URL = "postgresql+psycopg2://mlflow@127.0.0.1:5432/mlflow"
AUTH_URL = "postgresql+psycopg2://mlflow@127.0.0.1:5432/mlflow_auth"
SCHEMA_HEADS = {"tracking": TRACKING_HEAD_3_18_0, "auth": USERS_HEAD}
UPGRADE_WORDS = "mlflow db upgrade"


def schema_database(path: Path, revision: str | None, table: str = "alembic_version", populated: bool = True) -> None:
    """A SQLite file that stands in for one database of the server: the tables of a populated store and, when ``revision`` is set, its version row."""
    with contextlib.closing(sqlite3.connect(path)) as database:
        if populated:
            database.execute("CREATE TABLE experiments (experiment_id INTEGER PRIMARY KEY, name TEXT)")
            database.execute("CREATE TABLE runs (run_uuid TEXT PRIMARY KEY)")
        if revision is not None and table == "alembic_version":
            database.execute("CREATE TABLE alembic_version (version_num TEXT NOT NULL)")
            database.execute("INSERT INTO alembic_version VALUES (?)", (revision,))
        if revision is not None and table == "alembic_version_auth":
            database.execute("CREATE TABLE alembic_version_auth (version_num TEXT NOT NULL)")
            database.execute("INSERT INTO alembic_version_auth VALUES (?)", (revision,))
        database.commit()


def schema_listing(path: Path) -> tuple[list[str], str]:
    """The sorted table names of a stand-in database and the SHA-256 of its file."""
    with contextlib.closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as database:
        names = sorted(row[0] for row in database.execute("SELECT name FROM sqlite_master WHERE type = 'table'"))
    return names, hashlib.sha256(path.read_bytes()).hexdigest()


def schema_reader(files: Mapping[str, Path], writes: bool = False) -> Callable[[str, str], tuple[str | None, frozenset[str]]]:
    """The read seam of ``schema_check`` over stand-in files: one SQLite file per database address, opened read-only unless ``writes`` plants a defect."""

    def read(url: str, version_table: str) -> tuple[str | None, frozenset[str]]:
        path = files[url]
        mode = "rw" if writes else "ro"
        with contextlib.closing(sqlite3.connect(f"file:{path}?mode={mode}", uri=True)) as database:
            if writes:
                database.execute("CREATE TABLE IF NOT EXISTS skills (skill_id INTEGER PRIMARY KEY)")
                database.commit()
            names = frozenset(row[0] for row in database.execute("SELECT name FROM sqlite_master WHERE type = 'table'"))
            versions = (
                sorted(row[0] for row in database.execute("SELECT version_num FROM alembic_version"))
                if version_table == "alembic_version" and version_table in names
                else []
            )
            versions += (
                sorted(row[0] for row in database.execute("SELECT version_num FROM alembic_version_auth"))
                if version_table == "alembic_version_auth" and version_table in names
                else []
            )
        return (",".join(versions) or None), names

    return read


def load_module(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ValueError(f"{path} is missing")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def schema_run(
    work: Path,
    tracking: tuple[str | None, bool] = (TRACKING_HEAD_3_17_2, True),
    auth: str | None = USERS_HEAD,
    folder: Path | None = None,
    writes: bool = False,
    wrapper: bool = False,
    drop: str | None = None,
    argv: Sequence[str] = ("--port", "5100"),
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Start the server stand-in over two stand-in databases and report the exit code, the error, the launches and the tables and hashes before and after.

    ``folder`` holds the two scripts to run (the planted copies); the real ones run when it is empty. ``wrapper`` starts through ``schema_check.main`` (compose)
    and not through ``start_server.main`` (the ECS path). ``drop`` removes one environment variable, ``env`` adds some, ``argv`` lists the server options.
    """
    work.mkdir(parents=True)
    scripts = folder or START.parent
    tracking_file, auth_file = work / "tracking.db", work / "auth.db"
    schema_database(tracking_file, tracking[0], populated=tracking[1])
    schema_database(auth_file, auth, "alembic_version_auth")
    before = {name: schema_listing(path) for name, path in (("tracking", tracking_file), ("auth", auth_file))}
    files = {TRACKING_URL: tracking_file, AUTH_URL: auth_file}
    schema = load_module("schema_check", scripts / "schema_check.py")
    environ = {
        "MLFLOW_ADMIN_PASSWORD": "A" * 8 + "b1-" + "C" * 8,
        "MLFLOW_AUTH_DATABASE_URI": AUTH_URL,
        "MLFLOW_BACKEND_STORE_URI": TRACKING_URL,
        "PATH": "/usr/bin",
    }
    if drop:
        environ.pop(drop)
    environ.update(env or {})
    reader = schema_reader(files, writes)
    launched: list[list[str]] = []
    error = io.StringIO()

    def head(kind: str) -> str:
        return SCHEMA_HEADS[kind]

    with contextlib.redirect_stderr(error):
        if wrapper:
            code = int(schema.main(list(argv), environ, lambda arguments: launched.append(list(arguments)), reader, head))
        else:
            start = load_module("start_server", scripts / "start_server.py")
            checked = functools.partial(start.schema_check, read=reader, head=head)
            code = int(start.main(list(argv), environ, lambda arguments: launched.append(list(arguments)), work, checked))
    after = {name: schema_listing(path) for name, path in (("tracking", tracking_file), ("auth", auth_file))}
    return {"code": code, "error": error.getvalue(), "launched": launched, "before": before, "after": after, "ini": (work / "mlflow_auth.ini").exists()}


ADDRESSES = {
    "sqlite_file": ("sqlite:///x.db", "the scheme sqlite"),
    "sqlite_file_uri": ("sqlite:///file:x.db?uri=true", "the scheme sqlite"),
    "sqlite_memory": ("sqlite://", "the scheme sqlite"),
    "mysql": ("mysql://mlflow@127.0.0.1:3306/mlflow", "the scheme mysql"),
    "no_scheme": ("x.db", "no scheme"),
}


def address_run(
    work: Path,
    variable: str,
    url: str,
    wrapper: bool,
    folder: Path | None = None,
    reader: Callable[[str, str], tuple[str | None, frozenset[str]]] | None = None,
) -> dict[str, Any]:
    """Start through the production reader (no injected reader) with one database address replaced, from inside ``work``.

    ``wrapper`` starts through ``schema_check.main`` (compose), otherwise through ``start_server.main`` (ECS). The result lists every file under
    ``work`` before and after, so a database file that the check creates shows. ``reader`` replaces the production reader; ``error`` holds stdout and stderr.
    """
    work.mkdir(parents=True)
    scripts = folder or START.parent
    environ = {
        "MLFLOW_ADMIN_PASSWORD": "A" * 8 + "b1-" + "C" * 8,
        "MLFLOW_AUTH_DATABASE_URI": AUTH_URL,
        "MLFLOW_BACKEND_STORE_URI": TRACKING_URL,
        "PATH": "/usr/bin",
    }
    environ[variable] = url
    launched: list[list[str]] = []
    error = io.StringIO()
    code = -1

    def head(kind: str) -> str:
        return SCHEMA_HEADS[kind]

    def listing() -> list[str]:
        return sorted(str(entry.relative_to(work)) for entry in work.rglob("*"))

    before = listing()
    seams: dict[str, Any] = {"head": head} if reader is None else {"head": head, "read": reader}
    with contextlib.chdir(work), contextlib.redirect_stderr(error), contextlib.redirect_stdout(error):
        try:
            if wrapper:
                schema = load_module("schema_check", scripts / "schema_check.py")
                code = int(schema.main(["--port", "5100"], environ, lambda arguments: launched.append(list(arguments)), **seams))
            else:
                start = load_module("start_server", scripts / "start_server.py")
                checked = functools.partial(start.schema_check, **seams)
                code = int(start.main(["--port", "5100"], environ, lambda arguments: launched.append(list(arguments)), work, checked))
        except Exception as raised:
            error.write(f"raised {type(raised).__name__}: {raised}")
    return {"code": code, "error": error.getvalue(), "launched": launched, "before": before, "after": listing()}


LEAK_MARK = "Zq7"
LEAKS = {
    "reviewer_shape": "postgresql+psycopg2:/user:Zq7one@h/db?x=mysql://u:Zq7two@h",
    "password_with_a_scheme_mark": "mysql://user:Zq7a://b@h/db",
    "no_scheme_password_with_a_scheme_mark": "user:Zq7c://d@h/db",
    "no_scheme_with_a_password": "user:Zq7e@h/db",
    "space_before_the_scheme": " postgresql+psycopg2://user:Zq7f@h/db",
}


def failing_reader(url: str, version_table: str) -> tuple[str | None, frozenset[str]]:
    """A reader whose connection error repeats the address, as a driver error can."""
    raise RuntimeError(f"could not connect to {url}")


def leak_problems(result: dict[str, Any], wanted: str) -> list[str]:
    """What is wrong with a refused start over an address that carries a password: it must be refused and nothing of the password may be printed."""
    problems = []
    if result["code"] != 1 or result["launched"]:
        problems.append(f"the start was not refused: code {result['code']}, launches {result['launched']}")
    if LEAK_MARK in result["error"]:
        problems.append("the password was printed")
    if wanted not in result["error"]:
        problems.append(f"the message does not say {wanted!r}")
    if result["before"] != result["after"]:
        problems.append("the check created a file")
    return problems


def address_problems(result: dict[str, Any], wanted: str) -> list[str]:
    """What is wrong with a start over an address that is not PostgreSQL: it must be refused by scheme before any connection and create no file."""
    problems = []
    if result["code"] != 1 or result["launched"]:
        problems.append(f"the address was not refused: code {result['code']}, {result['error']!r}, launches {result['launched']}")
    for text in (wanted, "only postgresql"):
        if text not in result["error"]:
            problems.append(f"the message does not name {text!r}: {result['error']!r}")
    if result["before"] != result["after"]:
        problems.append(f"the check created a file: {result['before']} then {result['after']}")
    return problems


def stale_problems(result: dict[str, Any], expected_found: str = TRACKING_HEAD_3_17_2) -> list[str]:
    """What is wrong with a start over a database that is not at the head: the server must not start and nothing may be written."""
    problems = []
    if result["code"] == 0 or result["launched"]:
        problems.append(f"the server started: code {result['code']}, launches {result['launched']}")
    for revision in (expected_found, TRACKING_HEAD_3_18_0, UPGRADE_WORDS):
        if revision not in result["error"]:
            problems.append(f"the message does not name {revision}: {result['error']!r}")
    if result["before"] != result["after"]:
        problems.append(f"the check changed a database: {result['before']} then {result['after']}")
    if result["ini"]:
        problems.append("a refused start wrote the auth file")
    return problems


def current_problems(result: dict[str, Any]) -> list[str]:
    """What is wrong with a start over databases at the head: the server starts through its one launch and nothing is written."""
    problems = []
    if result["code"] != 0 or len(result["launched"]) != 1:
        problems.append(f"the server did not start: code {result['code']}, {result['error']!r}, launches {result['launched']}")
    if result["before"] != result["after"]:
        problems.append("the check changed a database")
    return problems


class PlantNotApplicable(ValueError):
    """The planted edit's target is not in this source, so the plant tests nothing here: it is reported as not applicable, never as a detection."""


def schema_copy(work: Path, edits: Sequence[tuple[str, str, str]]) -> Path:
    """A copy of the two scripts with each ``(file, old, new)`` text edit applied; an edit that matches nothing raises ``PlantNotApplicable``."""
    work.mkdir(parents=True)
    for source in (START, SCHEMA):
        shutil.copy2(source, work / source.name)
    for name, old, new in edits:
        text = (work / name).read_text()
        if old not in text:
            raise PlantNotApplicable(f"not applicable: the planted edit target is absent in {name}: {old!r}")
        (work / name).write_text(text.replace(old, new, 1))
    return work


def schema_cases(cases: Any, folder: Path) -> None:
    """The server starts only over databases at the revision this MLflow expects, and the check writes nothing, because the 3.18.0 store migrates at start."""

    def stale_ecs() -> None:
        result = schema_run(folder / "stale_ecs")
        require(not stale_problems(result), "; ".join(stale_problems(result)))
        require("skills" not in result["after"]["tracking"][0], "a table of the new schema exists")

    def stale_compose() -> None:
        result = schema_run(folder / "stale_compose", wrapper=True)
        require(not stale_problems(result), "; ".join(stale_problems(result)))

    def current_ecs() -> None:
        result = schema_run(folder / "current_ecs", tracking=(TRACKING_HEAD_3_18_0, True))
        require(not current_problems(result), "; ".join(current_problems(result)))

    def current_compose() -> None:
        result = schema_run(folder / "current_compose", tracking=(TRACKING_HEAD_3_18_0, True), wrapper=True)
        require(not current_problems(result), "; ".join(current_problems(result)))
        require(result["launched"] == [["server", "--port", "5100"]], f"the compose path launches: {result['launched']}")

    def fresh_database() -> None:
        result = schema_run(folder / "fresh", tracking=(None, False))
        require(not current_problems(result), "; ".join(current_problems(result)))
        require(result["after"]["tracking"][0] == [], "the check created a table in an empty database")

    def unversioned_database() -> None:
        result = schema_run(folder / "unversioned", tracking=(None, True))
        require(
            result["code"] != 0 and not result["launched"] and "none" in result["error"] and UPGRADE_WORDS in result["error"],
            f"{result['code']} {result['error']!r}",
        )
        require(result["before"] == result["after"], "the check changed a database")

    def stale_auth_database() -> None:
        result = schema_run(folder / "stale_auth", tracking=(TRACKING_HEAD_3_18_0, True), auth="0000000000aa")
        require(result["code"] != 0 and not result["launched"], f"{result['code']} {result['launched']}")
        require("auth" in result["error"] and "0000000000aa" in result["error"] and USERS_HEAD in result["error"], result["error"])
        require(result["before"] == result["after"], "the check changed a database")

    def missing_address() -> None:
        result = schema_run(folder / "missing", tracking=(TRACKING_HEAD_3_18_0, True), drop="MLFLOW_BACKEND_STORE_URI")
        require(result["code"] != 0 and not result["launched"] and "MLFLOW_BACKEND_STORE_URI" in result["error"], f"{result['code']} {result['error']!r}")

    def launch_path_problems(compose: str, dockerfile: str, start: str) -> list[str]:
        problems = []
        if "entrypoint: [python, -I, /opt/mlflow/schema_check.py]" not in compose:
            problems.append("the compose service does not start through schema_check.py")
        if "schema_check.py /opt/mlflow/schema_check.py" not in dockerfile:
            problems.append("the image does not carry schema_check.py")
        if "schema_check" not in start:
            problems.append("start_server.py (the ECS entry point) does not run the check")
        return problems

    def launch_paths_use_the_check() -> None:
        problems = launch_path_problems((START.parent / "docker-compose.mlflow.yaml").read_text(), (START.parent / "Dockerfile").read_text(), START.read_text())
        require(not problems, "; ".join(problems))
        from orchestration import mlflow_service

        body: dict[str, Any] = {
            "User": "10005:10005",
            "HostConfig": {"PortBindings": {"5100/tcp": [{"HostIp": "127.0.0.1", "HostPort": "5100"}]}, "ReadonlyRootfs": True, "CapDrop": ["ALL"]},
            "Env": [f"MLFLOW_BACKEND_STORE_URI={mlflow_service.BACKEND_URI}", "PGPASSWORD=x", "MLFLOW_DISABLE_TELEMETRY=true", "DO_NOT_TRACK=true"],
            "Entrypoint": ["python", "-I", "/opt/mlflow/schema_check.py"],
            "Cmd": mlflow_service.COMMAND,
        }
        mlflow_service.validate_bindings("mlflow", body)
        try:
            mlflow_service.validate_bindings("mlflow", {**body, "Entrypoint": ["mlflow", "server"]})
        except ValueError:
            return
        raise AssertionError("the launcher contract accepts a server that starts without the check")

    def planted_launch_path() -> None:
        compose, dockerfile, start = (START.parent / "docker-compose.mlflow.yaml").read_text(), (START.parent / "Dockerfile").read_text(), START.read_text()
        plants = {
            "compose_starts_the_server_directly": (compose.replace("[python, -I, /opt/mlflow/schema_check.py]", "[mlflow, server]"), dockerfile, start),
            "image_lacks_the_check_script": (compose, dockerfile.replace("COPY --chmod=0444 schema_check.py /opt/mlflow/schema_check.py\n", ""), start),
            "ecs_entry_point_lacks_the_check": (compose, dockerfile, start.replace("schema_check", "other_check")),
        }
        for name, texts in plants.items():
            require(launch_path_problems(*texts), f"the planted defect {name} was not reported")

    cases.check("mlflow_schema_stale_tracking_database_stops_the_ecs_start_and_writes_nothing", stale_ecs)
    cases.check("mlflow_schema_stale_tracking_database_stops_the_compose_start_and_writes_nothing", stale_compose)
    cases.check("mlflow_schema_current_databases_start_through_the_ecs_entry_point", current_ecs)
    cases.check("mlflow_schema_current_databases_start_through_the_compose_entry_point", current_compose)
    cases.check("mlflow_schema_empty_database_starts_and_stays_empty", fresh_database)
    cases.check("mlflow_schema_populated_database_without_a_version_stops_the_start", unversioned_database)
    cases.check("mlflow_schema_stale_auth_database_stops_the_start", stale_auth_database)
    cases.check("mlflow_schema_missing_tracking_address_stops_the_start", missing_address)
    cases.check("mlflow_schema_both_launch_paths_run_the_check_and_the_contract_names_it", launch_paths_use_the_check)
    cases.check("mlflow_schema_plant_a_launch_path_without_the_check_is_reported", planted_launch_path)

    def planted(name: str, edits: Sequence[tuple[str, str, str]] = (), writes: bool = False) -> None:
        def case() -> None:
            scripts = schema_copy(folder / f"plant_{name}_scripts", edits)
            result = schema_run(folder / f"plant_{name}", folder=scripts, writes=writes)
            require(stale_problems(result), f"the planted defect {name} was not reported")

        cases.check(f"mlflow_schema_plant_{name}_is_reported", case)

    planted("revisions_never_differ", [("schema_check.py", "if revision != expected:", "if False:")])
    planted("start_server_skips_the_check", [("start_server.py", "        check(environ)\n", "")])
    planted("message_omits_the_found_revision", [("schema_check.py", "{found}", "unknown")])
    planted("message_omits_the_upgrade_step", [("schema_check.py", "run mlflow db upgrade on a staging clone", "see the documentation")])
    planted("check_writes_to_the_database", writes=True)

    def override_refused(name: str, argv: list[str], wrapper: bool, env: dict[str, str] | None = None, option: str = "") -> None:
        def case() -> None:
            result = schema_run(folder / name, tracking=(TRACKING_HEAD_3_18_0, True), wrapper=wrapper, argv=argv, env=env)
            word = option or argv[0].partition("=")[0]
            require(result["code"] != 0 and not result["launched"] and word in result["error"], f"{result['code']} {result['launched']} {result['error']!r}")
            require(result["before"] == result["after"] and not result["ini"], "a refused start changed a database or wrote the auth file")

        cases.check(f"mlflow_schema_{name}", case)

    for path_name, wrapper_path in (("ecs", False), ("compose", True)):
        override_refused(f"refuses_a_backend_option_with_a_space_{path_name}", ["--backend-store-uri", "sqlite:///other.db"], wrapper_path)
        override_refused(f"refuses_a_backend_option_with_an_equal_sign_{path_name}", ["--backend-store-uri=sqlite:///other.db"], wrapper_path)
        override_refused(f"refuses_a_registry_option_with_a_space_{path_name}", ["--registry-store-uri", "sqlite:///other.db"], wrapper_path)
        override_refused(f"refuses_a_registry_option_with_an_equal_sign_{path_name}", ["--registry-store-uri=sqlite:///other.db"], wrapper_path)
        override_refused(
            f"refuses_another_registry_address_in_the_environment_{path_name}",
            ["--port", "5100"],
            wrapper_path,
            {"MLFLOW_REGISTRY_STORE_URI": "sqlite:///other.db"},
            "MLFLOW_REGISTRY_STORE_URI",
        )

    def same_registry_address() -> None:
        for wrapper_path in (False, True):
            result = schema_run(
                folder / f"same_registry_{wrapper_path}",
                tracking=(TRACKING_HEAD_3_18_0, True),
                wrapper=wrapper_path,
                env={"MLFLOW_REGISTRY_STORE_URI": TRACKING_URL},
            )
            require(not current_problems(result), "; ".join(current_problems(result)))

    def address_case(name: str, variable: str, wrapper_path: bool) -> None:
        url, wanted = ADDRESSES[name]
        path_name = "compose" if wrapper_path else "ecs"
        label = "tracking" if variable == "MLFLOW_BACKEND_STORE_URI" else "auth"

        def case() -> None:
            result = address_run(folder / f"address_{label}_{name}_{path_name}", variable, url, wrapper_path)
            require(not address_problems(result, wanted), "; ".join(address_problems(result, wanted)))

        cases.check(f"mlflow_schema_refuses_a_{name}_{label}_address_and_creates_nothing_{path_name}", case)

    for name in ADDRESSES:
        for wrapper_path in (False, True):
            address_case(name, "MLFLOW_BACKEND_STORE_URI", wrapper_path)
        address_case(name, "MLFLOW_AUTH_DATABASE_URI", True)
    cases.check("mlflow_schema_same_registry_address_in_the_environment_starts", same_registry_address)

    def leak_case(name: str, variable: str, wrapper_path: bool) -> None:
        path_name = "compose" if wrapper_path else "ecs"
        label = "tracking" if variable == "MLFLOW_BACKEND_STORE_URI" else "auth"

        def case() -> None:
            result = address_run(folder / f"leak_{label}_{name}_{path_name}", variable, LEAKS[name], wrapper_path)
            require(not leak_problems(result, "only postgresql"), "; ".join(leak_problems(result, "only postgresql")))

        cases.check(f"mlflow_schema_prints_no_password_of_a_{name}_{label}_address_{path_name}", case)

    for name in LEAKS:
        for wrapper_path in (False, True):
            leak_case(name, "MLFLOW_BACKEND_STORE_URI", wrapper_path)
        leak_case(name, "MLFLOW_AUTH_DATABASE_URI", True)

    def read_error_case(variable: str, wrapper_path: bool) -> None:
        path_name = "compose" if wrapper_path else "ecs"
        label = "tracking" if variable == "MLFLOW_BACKEND_STORE_URI" else "auth"
        url = f"postgresql+psycopg2://mlflow:{LEAK_MARK}g://h@127.0.0.1:5432/mlflow"

        def case() -> None:
            result = address_run(folder / f"read_error_{label}_{path_name}", variable, url, wrapper_path, reader=failing_reader)
            require(not leak_problems(result, "could not be read"), "; ".join(leak_problems(result, "could not be read")))

        cases.check(f"mlflow_schema_prints_no_password_when_the_{label}_database_cannot_be_read_{path_name}", case)

    for wrapper_path in (False, True):
        read_error_case("MLFLOW_BACKEND_STORE_URI", wrapper_path)
    read_error_case("MLFLOW_AUTH_DATABASE_URI", True)

    def planted_options(name: str, edits: Sequence[tuple[str, str, str]], wrapper_path: bool) -> None:
        def case() -> None:
            scripts = schema_copy(folder / f"plant_{name}_scripts", edits)
            result = schema_run(
                folder / f"plant_{name}",
                tracking=(TRACKING_HEAD_3_18_0, True),
                folder=scripts,
                wrapper=wrapper_path,
                argv=["--backend-store-uri", "sqlite:///other.db"],
            )
            require(result["code"] == 0 and result["launched"], f"the planted defect {name} was not reported: the option was still refused")

        cases.check(f"mlflow_schema_plant_{name}_lets_an_override_through", case)

    def planted_registry(name: str, edits: Sequence[tuple[str, str, str]]) -> None:
        def case() -> None:
            scripts = schema_copy(folder / f"plant_{name}_scripts", edits)
            result = schema_run(
                folder / f"plant_{name}",
                tracking=(TRACKING_HEAD_3_18_0, True),
                folder=scripts,
                wrapper=True,
                env={"MLFLOW_REGISTRY_STORE_URI": "sqlite:///other.db"},
            )
            require(result["code"] == 0 and result["launched"], f"the planted defect {name} was not reported: another registry address was still refused")

        cases.check(f"mlflow_schema_plant_{name}_lets_another_registry_through", case)

    def planted_scheme(name: str, edits: Sequence[tuple[str, str, str]]) -> None:
        def case() -> None:
            scripts = schema_copy(folder / f"plant_{name}_scripts", edits)
            url, wanted = ADDRESSES["sqlite_file"]
            result = address_run(folder / f"plant_{name}", "MLFLOW_BACKEND_STORE_URI", url, True, scripts)
            require(address_problems(result, wanted), f"the planted defect {name} was not reported")

        cases.check(f"mlflow_schema_plant_{name}_is_reported", case)

    def planted_leak(name: str, edits: Sequence[tuple[str, str, str]], url: str, reader: Any = None) -> None:
        def case() -> None:
            scripts = schema_copy(folder / f"plant_{name}_scripts", edits)
            result = address_run(folder / f"plant_{name}", "MLFLOW_BACKEND_STORE_URI", url, True, scripts, reader)
            require(LEAK_MARK in result["error"], f"the planted defect {name} was not reported: no password was printed")

        cases.check(f"mlflow_schema_plant_{name}_prints_the_password", case)

    planted_options("option_check_removed_from_start_server", [("start_server.py", "for option in OWN_OPTIONS:", "for option in ():")], False)
    planted_options("option_check_removed_from_schema_check", [("schema_check.py", "for option in OWN_OPTIONS:", "for option in ():")], True)
    planted_registry("registry_address_check_removed", [("schema_check.py", "MLFLOW_REGISTRY_STORE_URI", "MLFLOW_REGISTRY_STORE_URI_UNUSED")])
    planted_scheme("scheme_check_removed", [("schema_check.py", "if not POSTGRESQL.fullmatch(scheme):", "if False:")])
    planted_scheme("sqlite_scheme_accepted", [("schema_check.py", 'POSTGRESQL = re.compile(r"postgresql', 'POSTGRESQL = re.compile(r"(?:sqlite|postgresql)')])
    planted_leak("scheme_split_anywhere", [("schema_check.py", "found = SCHEME.match(url)", 'found = re.match(r"(.*?)://", url)')], LEAKS["reviewer_shape"])
    planted_leak(
        "read_error_text_repeated",
        [("schema_check.py", "except Exception as error:", "except ArithmeticError as error:")],
        f"postgresql+psycopg2://mlflow:{LEAK_MARK}h@127.0.0.1:5432/mlflow",
        failing_reader,
    )


def scenarios(cases: Any, folder: Path) -> None:
    """Register every AWS runner case."""
    prepare_cases(cases, folder / "prepare")
    train_cases(cases, folder / "train")
    extract_cases(cases, folder / "extract")
    fetch_cases(cases, folder / "fetch")
    start_cases(cases, folder / "start")
    schema_cases(cases, folder / "schema")
    promote_cases(cases, folder / "promote")


PROMOTION = {"hai_type": HAI_TYPE, "model_version": "2", "promotion_mode": "promote", "mlflow": "aws"}
MODEL = f"hai_model_{HAI_TYPE}"
RUN_B = "training_elastic_net_5678abcd"
INTENT_KEY = f"promote/{RUN}/intent.json"
ATTEMPT_KEY = f"promote/{RUN}/attempt.json"
LEASE_PREFIX = f"promote/models/{MODEL}/"
PRODUCTION_PREFIX = f"promote/production/{HAI_TYPE}/"
SET_HASH = "ab" * 32
REGISTRY_WRITES = ("set_registered_model_alias", "set_model_version_tag")


def canary(number: str, run: str = "x") -> dict[str, str]:
    """The tags a passed canary leaves on the version it judged: its verdict, the version and the model run it judged."""
    return {"canary_verdict": "promote", "canary_version": number, "canary_run": run}


CLOSURE_RECORD = "data_contracts/training/model_code.json"
SERVING_REFERENCES = ["facility.beds", "facility.ownership_class", "facility.cmi"]


def serving_bundle() -> dict[str, Any]:
    """The three bundle documents of a candidate trained with the model code of the repository: provenance with its closure value, the feature list and the
    self-check (two rows, one with a missing value, and their predictions)."""
    closure = json.loads((REAL / CLOSURE_RECORD).read_text())["closure_sha256"]
    return {
        "provenance.json": {"run_id": "training_synthetic", "model_code_closure_sha256": closure},
        "feature_list.json": {"slot": "m2_elastic_net", "references": list(SERVING_REFERENCES), "columns": ["beds", "ownership_class", "cmi"]},
        "self_check.json": {
            "schema": 1,
            "slot": "m2_elastic_net",
            "references": list(SERVING_REFERENCES),
            "rows": [[120, "private", 1.2], [80, None, 1.1]],
            "predictions": [0.9, 1.1],
        },
    }


def serving_data(fixture: Fixture, run: str = "x", documents: dict[str, Any] | None = None) -> None:
    """Give a run the bundle files the promotion reads and the job's code root the closure files it hashes.

    ``documents`` maps a bundle file name to a JSON value, to raw bytes, or to None for a file that is removed. The default is ``serving_bundle()``.
    """
    for name in (CLOSURE_RECORD, *(item["path"] for item in json.loads((REAL / CLOSURE_RECORD).read_text())["files"])):
        (fixture.root / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REAL / name, fixture.root / name)
    folder = fixture.tracking.root / run / "bundle"
    folder.mkdir(parents=True, exist_ok=True)
    for name, document in (documents if documents is not None else serving_bundle()).items():
        (folder / name).unlink(missing_ok=True)
        if document is not None:
            (folder / name).write_bytes(document if isinstance(document, bytes) else (json.dumps(document) + "\n").encode())


def registry_fixture(folder: Path) -> Fixture:
    """A registry with version 1 in production after an earlier promotion and version 2 as a passed challenger.

    Every version names the run ``x``, whose bundle holds the closure value of the repository's model code and a valid self-check (``serving_data``).
    """
    fixture = Fixture(folder)
    serving_data(fixture)
    store = fixture.tracking
    store.models[MODEL] = {"tags": {}, "versions": [], "aliases": {}}
    for tags in (
        {"promotion_verdict": "pass", "promoted_run": "promote_clabsi_aaaaaaaa"},
        {**judged("pass", "1"), **canary("2")},
        judged("fail:fairness", "1"),
    ):
        store.create_model_version(MODEL, "runs:/x/model", run_id="x", tags=tags)
    store.set_registered_model_alias(MODEL, "production", "1")
    store.set_registered_model_alias(MODEL, "challenger", "2")
    store.calls.clear()
    return fixture


class ListingBucket(FakeLaunchBucket):
    """The write-once bucket stand-in plus the list call the promotion grant allows: a prefix inside the receipt prefix only, ``page_size`` keys a page."""

    def __init__(self, bucket: str, allowed_prefix: str) -> None:
        super().__init__(bucket, allowed_prefix)
        self.deny_list = False
        self.page_size = 1000

    def list_objects_v2(self, **arguments: Any) -> dict[str, Any]:
        self._enter("list_objects_v2", arguments, str(arguments.get("Prefix", "")))
        if self.deny_list:
            raise client_error("AccessDenied", "list_objects_v2")
        keys = sorted(key for key in self.objects if key.startswith(str(arguments["Prefix"])))
        start = int(arguments.get("ContinuationToken", 0))
        page = keys[start : start + self.page_size]
        reply: dict[str, Any] = {"Contents": [{"Key": key} for key in page], "KeyCount": len(page), "IsTruncated": start + self.page_size < len(keys)}
        if reply["IsTruncated"]:
            reply["NextContinuationToken"] = str(start + self.page_size)
        return reply


def receipt_bucket() -> ListingBucket:
    """A bucket that answers like the train task role: a create-only write, a read and a list under the receipt prefix, and nothing else."""
    return ListingBucket(BUCKET, f"{promote_receipt.PREFIX}/")


@contextlib.contextmanager
def mlflow_restart(service: MlflowService) -> Iterator[None]:
    """Give the owner command the stand-in ECS service in place of Terraform, the AWS CLI and the clock."""
    from scripts.infrastructure import host_session

    clock = host_session.Clock
    names = host_session.Names(CLUSTER, "stand-in-group", "stand-in-provider", "stand-in-project", {"mlflow": SERVICE}, {})
    with (
        mock.patch.object(
            host_session,
            "load_configuration",
            return_value=({"aws_profile": PROFILE, "aws_region": REGION, "project_name": "stand_in", "environment": "dev"}, None),
        ),
        mock.patch.object(host_session, "load_names", return_value=names),
        mock.patch.object(host_session, "tolerant_runner", service.runner),
        mock.patch.object(host_session, "Clock", side_effect=lambda: clock(lambda: service.now, service.advance)),
    ):
        yield


class MlflowBlocker:
    """A meta-path finder that makes every ``import mlflow`` fail, as in the host environment, and records each attempt."""

    def __init__(self) -> None:
        self.attempts: list[str] = []

    def find_spec(self, name: str, path: Any = None, target: Any = None) -> None:
        if name == "mlflow" or name.startswith("mlflow."):
            self.attempts.append(name)
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)


@contextlib.contextmanager
def without_mlflow() -> Iterator[MlflowBlocker]:
    """Run a block in an interpreter where the mlflow package cannot be imported."""
    blocker, kept = MlflowBlocker(), {name: module for name, module in sys.modules.items() if name == "mlflow" or name.startswith("mlflow.")}
    for name in kept:
        del sys.modules[name]
    sys.meta_path.insert(0, blocker)
    try:
        yield blocker
    finally:
        sys.meta_path.remove(blocker)
        sys.modules.update(kept)


OWNER_LOGIN = "-".join(("synthetic", "owner", "login", "9876543210"))


def alias_lookup(fixture: Fixture) -> Callable[[str, str], str | None]:
    """The version a registered model alias names in the registry stand-in, read without counting as a registry call."""

    def lookup(model: str, alias: str) -> str | None:
        found = fixture.tracking.models.get(model, {"aliases": {}})["aliases"].get(alias)
        return None if found is None else str(found)

    return lookup


def version_tags(fixture: Fixture) -> Callable[[str, str], dict[str, str]]:
    """The tags of a model version in the registry stand-in, read without counting as a registry call."""

    def tags(model: str, version: str) -> dict[str, str]:
        return {str(key): str(value) for key, value in fixture.tracking.find_version(model, version)["tags"].items()}

    return tags


def owner_run(
    fixture: Fixture,
    bucket: ListingBucket,
    service: MlflowService,
    arguments: Sequence[str],
    *,
    fault: str = "",
    login: str | None = OWNER_LOGIN,
    timeout: float | None = None,
    lookup: Callable[[str, str], str | None] | None = None,
    shape: str = "whole",
) -> tuple[int, str, str, list[dict[str, Any]], list[str]]:
    """Run ``promote_owner`` as the owner does, in an interpreter without mlflow.

    The receipt bucket and the MLflow ECS service are the stand-ins. The registry is the local alias endpoint stand-in. ``login`` is the password the command is
    given, and the stand-in accepts ``OWNER_LOGIN`` only. ``shape`` is how its answers arrive (``scripts/loopback_trickle.py``). Returns the exit code, standard
    output and standard error, the alias requests and the failed imports.
    """
    from scripts.training import mlflow_alias_read, promote_owner

    out, err = io.StringIO(), io.StringIO()
    with (
        mlflow_alias_stand_in.AliasServer(
            lookup or alias_lookup(fixture), "admin", OWNER_LOGIN, lambda model: model in fixture.tracking.models, version_tags(fixture)
        ) as server,
        shaping_server(forwarded(server.server.server_address[1]), shape, mlflow_alias_read.MAX_BYTES) as shaped,
        without_mlflow() as blocker,
    ):
        server.fault = fault
        environ = {"DATA_BUCKET_NAME": BUCKET, "MLFLOW_TRACKING_URI": server.uri if shape == "whole" else shaped, "MLFLOW_TRACKING_USERNAME": "admin"}
        if login is not None:
            environ["MLFLOW_TRACKING_PASSWORD"] = login
        with (
            mock.patch.dict(os.environ, {"DATA_KEY_ARN": STAND_IN_DATA_KEY}),
            mock.patch.object(promote_receipt, "s3_client", return_value=bucket),
            mock.patch.object(mlflow_alias_read, "TIMEOUT_SECONDS", timeout if timeout is not None else mlflow_alias_read.TIMEOUT_SECONDS),
            mlflow_restart(service),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            code = promote_owner.main(list(arguments), environ)
    return code, out.getvalue(), err.getvalue(), server.requests, blocker.attempts


def owner_command(
    fixture: Fixture, bucket: ListingBucket, service: MlflowService, *arguments: str, lookup: Callable[[str, str], str | None] | None = None
) -> tuple[int, str, str]:
    """Run ``promote_owner`` as the owner does and return its exit code, standard output and standard error."""
    return owner_run(fixture, bucket, service, arguments, lookup=lookup)[:3]


def promote_in(
    fixture: Fixture, work: Path, bucket: ListingBucket | None, parameters: Any = PROMOTION, run: str | None = None, **changes: str | None
) -> tuple[int, str, str]:
    """Run the promote phase of one run in a work folder that holds the unpacked code of the run, with the receipt bucket stand-in."""
    work.mkdir(parents=True, exist_ok=True)
    if not (work / "code.tar.gz").exists():
        code_archive(work)
    sha = hashlib.sha256((work / "code.tar.gz").read_bytes()).hexdigest()
    client = bucket if bucket is not None else receipt_bucket()
    with (
        standins(fixture),
        mock.patch.object(promote_receipt, "s3_client", return_value=client),
        environment(CODE_SHA256=sha, TRAINING_PARAMETERS=json.dumps(parameters), **changes),
    ):
        return call("promote", "--run", run or RUN, "--mode", "real", "--work", str(work))


def promote_call(fixture: Fixture, work: Path, parameters: Any = PROMOTION, **changes: str | None) -> tuple[int, str, str]:
    """Run the promote phase with a receipt bucket of its own."""
    return promote_in(fixture, work, None, parameters, **changes)


SERVING_REASONS = (
    "model_provenance_unreadable",
    "model_code_closure_missing",
    "model_code_closure_mismatch",
    "model_code_closure_unreadable",
    "self_check_missing",
    "self_check_too_large",
    "self_check_not_json",
    "self_check_keys",
    "self_check_feature_list",
    "self_check_references",
    "self_check_row_count",
    "self_check_row_width",
    "self_check_cells",
    "self_check_predictions",
    "bundle_fetch_deadline",
)
SERVING_FILES = ("bundle/provenance.json", "bundle/feature_list.json", "bundle/self_check.json")


def serving_documents(**changes: Any) -> dict[str, Any]:
    """The documents of a valid candidate with the named files replaced (a value of None leaves a file absent)."""
    return {**serving_bundle(), **changes}


def self_check_with(**changes: Any) -> dict[str, Any]:
    """The documents of a valid candidate with fields of the self-check replaced (a value of None drops the field)."""
    document = {**serving_bundle()["self_check.json"], **changes}
    return serving_documents(**{"self_check.json": {key: value for key, value in document.items() if value is not None}})


def provenance_with(**changes: Any) -> dict[str, Any]:
    """The documents of a valid candidate with fields of provenance.json replaced (a value of None drops the field)."""
    document = {**serving_bundle()["provenance.json"], **changes}
    return serving_documents(**{"provenance.json": {key: value for key, value in document.items() if value is not None}})


def serving_data_cases(cases: Any, folder: Path) -> None:
    """The promotion refuses a candidate that the model API would refuse at load, with its own reason, before any lease, record or alias."""

    def alias(fixture: Fixture) -> str | None:
        return fixture.tracking.models[MODEL]["aliases"].get("production")

    def writes(fixture: Fixture) -> list[str]:
        return [name for name in fixture.tracking.calls if name in REGISTRY_WRITES]

    def refused(name: str, reason: str, fixture: Fixture, bucket: ListingBucket, before: str | None, code: int, out: str, error: str) -> None:
        require(code != 0 and reason in error, f"{name} was not refused with {reason}: {code} {error}")
        require(not [other for other in SERVING_REASONS if other != reason and other in error], f"{name} named another reason: {error}")
        require(alias(fixture) == before and not writes(fixture), f"{name} moved production or wrote to the registry: {alias(fixture)} {writes(fixture)}")
        require(not bucket.objects, f"{name} stored records before the refusal: {sorted(bucket.objects)}")
        require(not any(item.get("step") == "promote" for item in lines_of(out)), f"{name} reported success")
        require("private" not in error and "0.9" not in error, f"{name} put a self-check value in the message")

    def refuses(name: str, reason: str, documents: dict[str, Any] | None = None, after: Callable[[Fixture], None] | None = None) -> None:
        def case() -> None:
            fixture, bucket = registry_fixture(folder / name), receipt_bucket()
            serving_data(fixture, documents=documents)
            if after is not None:
                after(fixture)
            fixture.tracking.calls.clear()
            code, out, error = promote_in(fixture, folder / f"{name}_work", bucket)
            refused(name, reason, fixture, bucket, "1", code, out, error)

        cases.check(f"promote_data_refuses_{name}", case)

    def without_record(fixture: Fixture) -> None:
        (fixture.root / CLOSURE_RECORD).unlink()

    def with_changed_closure_file(fixture: Fixture) -> None:
        path = fixture.root / "scripts/training/models/linear.py"
        path.write_bytes(path.read_bytes().replace(b"a", b"b", 1))

    def without_closure_file(fixture: Fixture) -> None:
        (fixture.root / "scripts/training/models/linear.py").unlink()

    large = b"{" + b" " * (1 << 20) + b"}"
    nan, infinity = float("nan"), float("inf")
    row = [120, "private", 1.2]
    refuses("a_candidate_with_no_provenance_file", "model_provenance_unreadable", serving_documents(**{"provenance.json": None}))
    refuses("a_provenance_that_is_not_json", "model_provenance_unreadable", serving_documents(**{"provenance.json": b"not json"}))
    refuses("a_provenance_that_is_not_an_object", "model_provenance_unreadable", serving_documents(**{"provenance.json": ["a"]}))
    refuses("a_candidate_with_no_closure_value", "model_code_closure_missing", provenance_with(model_code_closure_sha256=None))
    refuses("a_candidate_with_another_closure_value", "model_code_closure_mismatch", provenance_with(model_code_closure_sha256="0" * 64))
    refuses("a_closure_value_that_is_not_text", "model_code_closure_mismatch", provenance_with(model_code_closure_sha256=12))
    refuses("a_code_root_with_a_changed_closure_file", "model_code_closure_mismatch", None, with_changed_closure_file)
    refuses("a_code_root_with_no_closure_record", "model_code_closure_unreadable", None, without_record)
    refuses("a_code_root_with_no_closure_file", "model_code_closure_unreadable", None, without_closure_file)
    refuses("a_candidate_with_no_self_check", "self_check_missing", serving_documents(**{"self_check.json": None}))
    refuses("a_self_check_over_one_mebibyte", "self_check_too_large", serving_documents(**{"self_check.json": large}))
    refuses("a_self_check_that_is_not_json", "self_check_not_json", serving_documents(**{"self_check.json": b"{"}))
    refuses("a_self_check_that_is_not_an_object", "self_check_not_json", serving_documents(**{"self_check.json": [1]}))
    refuses("a_self_check_with_an_extra_key", "self_check_keys", self_check_with(note="x"))
    refuses("a_self_check_with_no_slot", "self_check_keys", self_check_with(slot=None))
    refuses("a_self_check_of_another_schema", "self_check_keys", self_check_with(schema=2))
    refuses("a_self_check_slot_that_is_not_text", "self_check_keys", self_check_with(slot=3))
    refuses("a_candidate_with_no_feature_list", "self_check_feature_list", serving_documents(**{"feature_list.json": None}))
    refuses("a_feature_list_with_no_references", "self_check_feature_list", serving_documents(**{"feature_list.json": {"slot": "m2_elastic_net"}}))
    refuses("a_feature_list_with_empty_references", "self_check_feature_list", serving_documents(**{"feature_list.json": {"references": []}}))
    refuses("self_check_references_that_differ_from_the_feature_list", "self_check_references", self_check_with(references=["a", "b", "c"]))
    refuses("a_self_check_with_no_rows", "self_check_row_count", self_check_with(rows=[], predictions=[]))
    refuses("a_self_check_with_nine_rows", "self_check_row_count", self_check_with(rows=[row] * 9, predictions=[0.5] * 9))
    refuses("a_self_check_whose_rows_are_not_a_list", "self_check_row_count", self_check_with(rows="rows"))
    refuses("a_self_check_row_one_value_short", "self_check_row_width", self_check_with(rows=[[120, "private"], row]))
    refuses("a_self_check_row_one_value_long", "self_check_row_width", self_check_with(rows=[[*row, 1], row]))
    refuses("a_self_check_row_that_is_not_a_list", "self_check_row_width", self_check_with(rows=["private", row]))
    refuses("a_self_check_cell_that_is_a_boolean", "self_check_cells", self_check_with(rows=[[True, "private", 1.2], row]))
    refuses("a_self_check_cell_that_is_a_list", "self_check_cells", self_check_with(rows=[[[1], "private", 1.2], row]))
    refuses("a_self_check_cell_of_over_256_characters", "self_check_cells", self_check_with(rows=[[120, "x" * 257, 1.2], row]))
    refuses("a_self_check_cell_that_is_not_a_number", "self_check_not_json", self_check_with(rows=[[nan, "private", 1.2], row]))
    refuses("a_self_check_cell_that_is_an_integer_beyond_the_float_range", "self_check_cells", self_check_with(rows=[[10**400, "private", 1.2], row]))
    refuses(
        "a_self_check_cell_that_overflows",
        "self_check_cells",
        serving_documents(**{"self_check.json": json.dumps(serving_bundle()["self_check.json"]).replace("120", "1e999").encode()}),
    )
    refuses("a_self_check_with_one_prediction_too_few", "self_check_predictions", self_check_with(predictions=[0.9]))
    refuses("a_self_check_prediction_that_is_not_a_number", "self_check_not_json", self_check_with(predictions=[0.9, nan]))
    refuses("a_self_check_prediction_that_is_infinite", "self_check_not_json", self_check_with(predictions=[infinity, 1.1]))
    refuses("a_self_check_prediction_that_is_an_integer_beyond_the_float_range", "self_check_predictions", self_check_with(predictions=[10**400, 1.1]))
    refuses("a_self_check_prediction_that_is_text", "self_check_predictions", self_check_with(predictions=["0.9", 1.1]))
    refuses("a_self_check_prediction_that_is_a_boolean", "self_check_predictions", self_check_with(predictions=[True, 1.1]))
    refuses("a_self_check_whose_predictions_are_not_a_list", "self_check_predictions", self_check_with(predictions=0.9))

    def accepts(name: str, documents: dict[str, Any]) -> None:
        def case() -> None:
            fixture, bucket = registry_fixture(folder / name), receipt_bucket()
            serving_data(fixture, documents=documents)
            code, _, error = promote_in(fixture, folder / f"{name}_work", bucket)
            require(code == 0 and alias(fixture) == "2", f"{name} was refused although the model API accepts it: {code} {error}")

        cases.check(f"promote_data_accepts_{name}", case)

    # The matrix every reader runs (``scripts/quality/data_rule_matrix.py``): the promotion refuses each document the loader refuses, by the reason the matrix
    # names, and accepts each document the loader accepts.
    def feature_list_is_read(name: str, document: Any) -> None:
        def case() -> None:
            require(promote_module.feature_references(document) == document["references"], f"{name} was not read as a feature list")

        cases.check(f"promote_data_reads_{name}", case)

    for entry in data_rule_matrix.entries():
        good = {file: serving_bundle()[f"{file}.json"] for file in (data_rule_matrix.FEATURE_LIST, data_rule_matrix.PROVENANCE, data_rule_matrix.SELF_CHECK)}
        made = data_rule_matrix.documents(entry, good)
        documents = serving_documents(**{f"{file}.json": built for file, built in made.items()})
        if entry.file_only:
            feature_list_is_read(f"matrix_{entry.name}", made[entry.file])
        elif entry.rule:
            refuses(f"matrix_{entry.name}", data_rule_matrix.reason_of(entry), documents)
        else:
            accepts(f"matrix_{entry.name}", documents)

    def mode_refused(name: str, build: Callable[[Path], tuple[Fixture, ListingBucket, str | None]], parameters: dict[str, str], reason: str) -> None:
        def case() -> None:
            fixture, bucket, before = build(folder / name)
            fixture.tracking.calls.clear()
            code, out, error = promote_in(fixture, folder / f"{name}_work", bucket, parameters)
            refused(name, reason, fixture, bucket, before, code, out, error)

        cases.check(f"promote_data_{name}", case)

    def candidate(name: Path, documents: dict[str, Any]) -> tuple[Fixture, ListingBucket, str | None]:
        fixture = registry_fixture(name)
        serving_data(fixture, documents=documents)
        return fixture, receipt_bucket(), "1"

    def hand_moved(name: Path) -> tuple[Fixture, ListingBucket, str | None]:
        fixture, bucket, _ = candidate(name, provenance_with(model_code_closure_sha256=None))
        fixture.tracking.set_registered_model_alias(MODEL, "production", "2")
        return fixture, bucket, "2"

    def first_champion(name: Path) -> tuple[Fixture, ListingBucket, str | None]:
        fixture, bucket = Fixture(name), receipt_bucket()
        serving_data(fixture, documents=self_check_with(rows=[], predictions=[]))
        fixture.tracking.models[MODEL] = {"tags": {}, "versions": [], "aliases": {}}
        fixture.tracking.create_model_version(MODEL, "runs:/x/model", run_id="x", tags=judged("pass_baseline", "none"))
        return fixture, bucket, None

    rollback = {**PROMOTION, "model_version": "1", "promotion_mode": "rollback"}
    mode_refused("direct_promote_of_the_version_production_already_names", hand_moved, {**PROMOTION, "model_version": "2"}, "model_code_closure_missing")
    mode_refused("canary_promotion_over_a_champion", lambda name: candidate(name, self_check_with(rows=[], predictions=[])), PROMOTION, "self_check_row_count")
    mode_refused("first_champion_with_no_canary", first_champion, {**PROMOTION, "model_version": "1"}, "self_check_row_count")
    mode_refused("rollback", lambda name: candidate(name, provenance_with(model_code_closure_sha256="1" * 64)), rollback, "model_code_closure_mismatch")

    def hand_moved_leaves_no_production_record() -> None:
        fixture, bucket, _ = hand_moved(folder / "hand_moved_record")
        promote_in(fixture, folder / "hand_moved_record_work", bucket, {**PROMOTION, "model_version": "2"})
        require(not any(key.startswith(PRODUCTION_PREFIX) for key in bucket.objects), f"a Production record was written: {sorted(bucket.objects)}")

    def valid_candidate_reads_three_files_and_loads_nothing() -> None:
        fixture, bucket = registry_fixture(folder / "valid"), receipt_bucket()
        with (
            mock.patch.object(fixture.tracking, "download_artifacts", side_effect=AssertionError("download_artifacts was called")),
            mock.patch.object(promotion_check, "load_pipeline", side_effect=AssertionError("a model was loaded")),
        ):
            code, _, error = promote_in(fixture, folder / "valid_work", bucket)
        require(code == 0 and alias(fixture) == "2", f"a candidate with the closure value and a valid self-check was not promoted: {code} {error}")
        require(sorted(fixture.fetched) == sorted(SERVING_FILES), f"the check read other files than the three bundle files: {fixture.fetched}")
        require(set(fixture.fetch_limits.values()) == {model_code.JSON_CAP}, f"the three files were not fetched under the 1 MiB cap: {fixture.fetch_limits}")
        require(f"{PRODUCTION_PREFIX}0000000001.json" in bucket.objects, f"no Production record: {sorted(bucket.objects)}")

    def fetch_fails(name: str, rule: str, reason: str, path: str) -> None:
        """The shared fetch refuses one of the three files by this rule (over its cap, or a drip or a taken slot cut off at its deadline): promotion is refused
        by name before the lease, the intent, the alias and the Production record."""

        def fault(run_id: str, found: str, local_path: str, limit: int) -> str:
            raise model_code.DataRuleError(rule, f"the fetch of {found} stopped by the rule {rule}")

        refuses(name, reason, None, lambda fixture: fixture.fetch_faults.__setitem__(path, fault))

    for file, over, late in (
        ("provenance", "model_provenance_unreadable", "bundle_fetch_deadline"),
        ("feature_list", "self_check_feature_list", "bundle_fetch_deadline"),
        ("self_check", "self_check_too_large", "bundle_fetch_deadline"),
    ):
        fetch_fails(f"a_{file}_over_its_cap_at_the_fetch", "too_large", over, f"bundle/{file}.json")
        fetch_fails(f"a_{file}_that_drips_past_its_deadline", "deadline", late, f"bundle/{file}.json")
        fetch_fails(f"a_{file}_fetch_refused_as_busy", "busy", late, f"bundle/{file}.json")

    def maximum_self_check_is_accepted() -> None:
        fixture, bucket = registry_fixture(folder / "maximum"), receipt_bucket()
        serving_data(fixture, documents=self_check_with(rows=[[1, "x" * 256, None]] * 8, predictions=[0.5] * 8))
        code, _, error = promote_in(fixture, folder / "maximum_work", bucket)
        require(code == 0 and alias(fixture) == "2", f"eight rows of the longest text were refused: {code} {error}")

    cases.check("promote_data_hand_moved_alias_writes_no_production_record", hand_moved_leaves_no_production_record)
    cases.check("promote_data_valid_candidate_reads_three_files_and_loads_nothing", valid_candidate_reads_three_files_and_loads_nothing)
    cases.check("promote_data_accepts_the_largest_valid_self_check", maximum_self_check_is_accepted)


def promote_cases(cases: Any, folder: Path) -> None:
    """The promote phase moves the production alias for an approved, passed version and refuses everything else without a registry change."""

    def alias(fixture: Fixture) -> str:
        return str(fixture.tracking.models[MODEL]["aliases"]["production"])

    def moved() -> None:
        fixture = registry_fixture(folder / "moved")
        code, out, error = promote_call(fixture, folder / "moved_work")
        require(code == 0, f"promote failed: {error}")
        require(alias(fixture) == "2", "production did not move to version 2")
        require(fixture.tracking.find_version(MODEL, "2")["tags"].get("promoted_run") == RUN, "the version does not record the promotion run")
        record = json.loads((folder / "moved_work/in/promote/promote.json").read_text())
        require(record["previous_version"] == "1" and record["version"] == "2" and record["mode"] == "promote", f"record: {record}")
        require([item["step"] for item in lines_of(out) if "step" in item] == ["promote"], f"steps: {out}")
        require(LOGIN not in out + error, "the MLflow login reached the output")

    def rerun_changes_nothing() -> None:
        fixture = registry_fixture(folder / "again")
        work = folder / "again_work"
        require(promote_call(fixture, work)[0] == 0, "the first promote failed")
        calls = len(fixture.tracking.calls)
        code, out, error = promote_call(fixture, work)
        require(code == 0 and all(item.get("resumed") for item in lines_of(out) if "step" in item), f"the rerun did not resume: {out} {error}")
        require(len(fixture.tracking.calls) == calls, "a completed promotion called the registry again")
        require(promote_call(fixture, folder / "again_new_task")[0] == 0 and alias(fixture) == "2", "a promotion in a new task changed the registry")

    def rolled_back() -> None:
        fixture = registry_fixture(folder / "rollback")
        require(promote_call(fixture, folder / "rollback_first")[0] == 0 and alias(fixture) == "2", "the forward promotion failed")
        code, _, error = promote_call(fixture, folder / "rollback_work", {**PROMOTION, "model_version": "1", "promotion_mode": "rollback"})
        require(code == 0 and alias(fixture) == "1", f"the rollback did not restore version 1: {error}")

    def refuses(name: str, parameters: Any = PROMOTION, **changes: str | None) -> None:
        def case() -> None:
            fixture = registry_fixture(folder / name)
            code, _, error = promote_call(fixture, folder / f"{name}_work", parameters, **changes)
            require(code != 0 and error.strip(), f"{name} did not fail")
            require(alias(fixture) == "1", f"{name} moved production")
            require("set_registered_model_alias" not in fixture.tracking.calls, f"{name} wrote to the registry")

        cases.check(name, case)

    def stores_a_durable_receipt() -> None:
        fixture, bucket = registry_fixture(folder / "durable"), receipt_bucket()
        work = folder / "durable_work"
        code, out, error = promote_in(fixture, work, bucket)
        require(code == 0, f"promote failed: {error}")
        stored = bucket.objects.get(promote_receipt.key_of(RUN))
        require(stored is not None, f"no durable receipt after a successful promote: {sorted(bucket.objects)}")
        require(stored == (work / "in/promote/promote.json").read_bytes(), "the durable receipt differs from the workspace receipt")
        require(json.loads(stored or b"{}")["previous_version"] == "1", "the durable receipt lost the previous version")
        puts = [arguments for operation, arguments in bucket.calls if operation == "put_object"]
        require(len(puts) == 6 and all(item.get("IfNoneMatch") == "*" for item in puts), f"a write is not create-only: {puts}")
        require(any(item.get("step") == "promote" for item in lines_of(out)), "success was not reported")

    def receipt_rerun_is_idempotent() -> None:
        fixture, bucket = registry_fixture(folder / "receipt_again"), receipt_bucket()
        work = folder / "receipt_again_first"
        require(promote_in(fixture, work, bucket)[0] == 0, "the first promote failed")
        first = dict(bucket.objects)
        require(promote_in(fixture, work, bucket)[0] == 0 and bucket.objects == first, "a resumed task changed the durable receipt")
        code, _, error = promote_in(fixture, folder / "receipt_again_new_task", bucket)
        require(code == 0 and bucket.objects == first, f"a rerun in a new task failed or replaced the durable receipt: {error}")
        require(json.loads(first[promote_receipt.key_of(RUN)])["previous_version"] == "1", "the first receipt lost the previous version")

    def receipt_conflict_refused() -> None:
        fixture, bucket = registry_fixture(folder / "receipt_conflict"), receipt_bucket()
        bucket.objects[promote_receipt.key_of(RUN)] = b'{"schema":1,"run_id":"other"}\n'
        code, out, error = promote_in(fixture, folder / "receipt_conflict_work", bucket)
        require(code != 0 and "promotion_conflict" in error, f"{code} {error}")
        require(alias(fixture) == "1" and not writes(fixture), "the registry changed although the receipt of the run was another one")
        require(not any(item.get("step") == "promote" for item in lines_of(out)), "success was reported with a conflicting receipt")

    def failed_upload_fails_the_job() -> None:
        fixture, bucket = registry_fixture(folder / "receipt_down"), receipt_bucket()
        bucket.put_faults["promote.json"] = [client_error("AccessDenied", "put_object")]
        code, out, error = promote_in(fixture, folder / "receipt_down_work", bucket)
        require(code != 0 and "receipt_upload_failed" in error, f"a failed upload did not fail the job: {code} {error}")
        require(not any(item.get("step") == "promote" for item in lines_of(out)), "success was reported after a failed upload")
        require(promote_receipt.key_of(RUN) not in bucket.objects, "a receipt was stored by a failed write")

    def lost_reply_is_adopted() -> None:
        fixture, bucket = registry_fixture(folder / "receipt_lost"), receipt_bucket()
        bucket.write_hook = lambda key: setattr(bucket, "lose_reply_once", key.endswith("promote.json"))
        code, _, error = promote_in(fixture, folder / "receipt_lost_work", bucket)
        require(code != 0 and "receipt_upload_failed" in error, f"a lost reply was not reported: {code} {error}")
        require(promote_in(fixture, folder / "receipt_lost_retry", bucket)[0] == 0, "a retry after a lost reply did not adopt the stored receipt")

    def writes(fixture: Fixture) -> list[str]:
        return [name for name in fixture.tracking.calls if name in REGISTRY_WRITES]

    def stored_receipt(bucket: ListingBucket) -> dict[str, Any]:
        return dict(json.loads(bucket.objects[promote_receipt.key_of(RUN)]))

    def production_record(bucket: ListingBucket, generation: int = 1) -> dict[str, Any]:
        stored = bucket.objects.get(f"{PRODUCTION_PREFIX}{generation:010d}.json")
        require(stored is not None, f"no Production record of generation {generation}: {sorted(bucket.objects)}")
        return dict(json.loads(stored or b"{}"))

    def tagged_fixture(name: str) -> Fixture:
        fixture = registry_fixture(folder / name)
        fixture.tracking.find_version(MODEL, "2")["tags"].update({"feature_set": "m1", "feature_set_schema_sha256": SET_HASH})
        return fixture

    def writes_the_production_record() -> None:
        fixture, bucket = tagged_fixture("production_record"), receipt_bucket()
        code, _, error = promote_in(fixture, folder / "production_record_work", bucket)
        require(code == 0 and alias(fixture) == "2", f"promote failed: {code} {error}")
        record = production_record(bucket)
        expected = {
            "schema": 1,
            "hai_type": HAI_TYPE,
            "model": MODEL,
            "version": "2",
            "run_id": RUN,
            "mode": "promote",
            "generation": 1,
            "feature_set": "m1",
            "feature_set_schema_sha256": SET_HASH,
        }
        require({name: record.get(name) for name in expected} == expected, f"the Production record is not the promotion: {record}")
        require(set(record) == {*expected, "promoted_at"} and str(record["promoted_at"]).endswith("+00:00"), f"the record fields: {record}")

    def production_record_retry_keeps_the_first() -> None:
        fixture, bucket = tagged_fixture("production_retry"), receipt_bucket()
        bucket.put_faults["promote.json"] = [client_error("AccessDenied", "put_object")]
        code, _, error = promote_in(fixture, folder / "production_retry_first", bucket)
        require(code != 0 and "receipt_upload_failed" in error, f"the receipt fault did not fail the first attempt: {code} {error}")
        first = bucket.objects.get(f"{PRODUCTION_PREFIX}0000000001.json")
        require(first is not None, f"the first attempt wrote no Production record: {sorted(bucket.objects)}")
        code, _, error = promote_in(fixture, folder / "production_retry_second", bucket)
        require(code == 0, f"the retry failed: {error}")
        records = sorted(key for key in bucket.objects if key.startswith(PRODUCTION_PREFIX))
        require(records == [f"{PRODUCTION_PREFIX}0000000001.json"], f"the retry wrote another Production record: {records}")
        require(bucket.objects[records[0]] == first, "the retry replaced the first Production record")

    def production_record_follows_a_rollback() -> None:
        fixture, bucket = tagged_fixture("production_rollback"), receipt_bucket()
        require(promote_in(fixture, folder / "production_rollback_first", bucket)[0] == 0, "the forward promotion failed")
        code, _, error = promote_in(
            fixture, folder / "production_rollback_back", bucket, {**PROMOTION, "model_version": "1", "promotion_mode": "rollback"}, run=RUN_B
        )
        require(code == 0 and alias(fixture) == "1", f"the rollback failed: {code} {error}")
        back = production_record(bucket, 2)
        require(
            (back["version"], back["mode"], back["run_id"], back["feature_set"], back["feature_set_schema_sha256"]) == ("1", "rollback", RUN_B, None, None),
            f"the rollback record does not name version 1 without set tags: {back}",
        )
        newest = production_record_module.newest(bucket, BUCKET, HAI_TYPE, MODEL)
        require(newest == back, f"the newest record is not the rollback: {newest}")

    def production_record_conflict_fails_the_job() -> None:
        fixture, bucket = tagged_fixture("production_conflict"), receipt_bucket()
        bucket.objects[f"{PRODUCTION_PREFIX}0000000001.json"] = b'{"schema":1,"run_id":"other"}\n'
        code, out, error = promote_in(fixture, folder / "production_conflict_work", bucket)
        require(code != 0 and "production_record_failed" in error, f"another Production record under the key did not fail the job: {code} {error}")
        require(promote_receipt.key_of(RUN) not in bucket.objects, "a receipt was stored although the Production record is another one")
        require(not any(item.get("step") == "promote" for item in lines_of(out)), "success was reported with a conflicting Production record")

    def records_the_intent_first() -> None:
        fixture, bucket = registry_fixture(folder / "intent_first"), receipt_bucket()
        seen: list[tuple[str, str]] = []
        bucket.write_hook = lambda key: seen.append((key, alias(fixture)))
        code, _, error = promote_in(fixture, folder / "intent_first_work", bucket)
        require(code == 0, f"promote failed: {error}")
        lease, closing = f"{LEASE_PREFIX}lease-0000000001.json", f"{LEASE_PREFIX}lease-0000000001.done.json"
        require(
            seen
            == [
                (lease, "1"),
                (INTENT_KEY, "1"),
                (ATTEMPT_KEY, "1"),
                (f"{PRODUCTION_PREFIX}0000000001.json", "2"),
                (promote_receipt.key_of(RUN), "2"),
                (closing, "2"),
            ],
            f"writes and the alias they saw (lease, intent, attempt, Production record, receipt, then the lease closes): {seen}",
        )
        intent = json.loads(bucket.objects[INTENT_KEY])
        require(intent["previous_version"] == "1" and intent["version"] == "2" and intent["run_id"] == RUN, f"intent: {intent}")

    def interrupted_after_the_move(name: str, champion: bool) -> None:
        def case() -> None:
            fixture, bucket = registry_fixture(folder / name), receipt_bucket()
            if not champion:
                del fixture.tracking.models[MODEL]["aliases"]["production"]
                fixture.tracking.find_version(MODEL, "2")["tags"].update(judged("pass_baseline", "none"))
            bucket.put_faults["promote.json"] = [client_error("AccessDenied", "put_object")]
            code, _, error = promote_in(fixture, folder / f"{name}_first", bucket)
            require(code != 0 and "receipt_upload_failed" in error and alias(fixture) == "2", f"the first task did not stop after the move: {code} {error}")
            code, _, error = promote_in(fixture, folder / f"{name}_retry", bucket)
            require(code == 0, f"the retry in a new task failed: {error}")
            require(
                stored_receipt(bucket)["previous_version"] == ("1" if champion else None),
                f"the receipt lost the original predecessor: {stored_receipt(bucket)}",
            )
            require(
                json.loads((folder / f"{name}_retry/in/promote/promote.json").read_text()) == stored_receipt(bucket),
                "the workspace receipt differs from the stored one",
            )
            require(alias(fixture) == "2", "the retry changed production")

        cases.check(name, case)

    def stale_retry_moves_nothing(name: str, later: str) -> None:
        def case() -> None:
            fixture, bucket = registry_fixture(folder / name), receipt_bucket()
            require(promote_in(fixture, folder / f"{name}_first", bucket)[0] == 0, "the first promote failed")
            fixture.tracking.set_registered_model_alias(MODEL, "production", later)
            fixture.tracking.calls.clear()
            first = dict(bucket.objects)
            for attempt in ("one", "two"):
                code, _, error = promote_in(fixture, folder / f"{name}_{attempt}", bucket)
                require(code == 0, f"the retry {attempt} failed: {error}")
                require(alias(fixture) == later and not writes(fixture), f"the retry {attempt} wrote to the registry: {alias(fixture)} {writes(fixture)}")
                require(bucket.objects == first, f"the retry {attempt} changed the durable records")
                require(
                    json.loads((folder / f"{name}_{attempt}/in/promote/promote.json").read_text()) == stored_receipt(bucket),
                    "the retry returned another receipt",
                )

        cases.check(name, case)

    def changed_request_is_refused() -> None:
        fixture, bucket = registry_fixture(folder / "collision"), receipt_bucket()
        require(promote_in(fixture, folder / "collision_first", bucket)[0] == 0, "the first promote failed")
        fixture.tracking.calls.clear()
        first = dict(bucket.objects)
        code, out, error = promote_in(fixture, folder / "collision_work", bucket, {**PROMOTION, "model_version": "1", "promotion_mode": "rollback"})
        require(code != 0 and "promotion_conflict" in error, f"a changed request was not refused: {code} {error}")
        require(alias(fixture) == "2" and not writes(fixture) and bucket.objects == first, "a refused request changed the registry or the records")
        require(not any(item.get("step") == "promote" for item in lines_of(out)), "success was reported for a conflicting request")

    def intent_failure_stops_the_move() -> None:
        fixture, bucket = registry_fixture(folder / "intent_down"), receipt_bucket()
        bucket.put_faults["intent.json"] = [client_error("AccessDenied", "put_object")]
        code, out, error = promote_in(fixture, folder / "intent_down_work", bucket)
        require(code != 0 and "promotion_intent_failed" in error, f"a failed intent write did not fail the job: {code} {error}")
        require(alias(fixture) == "1" and not writes(fixture), "the alias moved without a stored intent")
        records = [f"{LEASE_PREFIX}lease-0000000001.json", f"{LEASE_PREFIX}lease-0000000001.void.json"]
        require(sorted(bucket.objects) == records, f"records after a failed intent: {sorted(bucket.objects)}")
        require(not any(item.get("step") == "promote" for item in lines_of(out)), "success was reported without an intent")
        require(promote_in(fixture, folder / "intent_down_retry", bucket)[0] == 0 and stored_receipt(bucket)["previous_version"] == "1", "the retry failed")

    def retry_does_not_send_the_alias_request_again() -> None:
        fixture, bucket = registry_fixture(folder / "before_move"), receipt_bucket()
        fixture.tracking.fail_on = "set_registered_model_alias"
        code, _, error = promote_in(fixture, folder / "before_move_first", bucket)
        require(code != 0 and alias(fixture) == "1", f"the first task did not stop at the alias request: {code} {error}")
        require(INTENT_KEY in bucket.objects and ATTEMPT_KEY in bucket.objects, f"the intent and the attempt were not stored first: {sorted(bucket.objects)}")
        fixture.tracking.fail_on = None
        fixture.tracking.calls.clear()
        before = dict(bucket.objects)
        for attempt in ("one", "two"):
            code, out, error = promote_in(fixture, folder / f"before_move_retry_{attempt}", bucket)
            require(
                code != 0 and "promotion_needs_resolution" in error and "promote_owner resolve" in error,
                f"the retry {attempt} did not ask for the owner: {code} {error}",
            )
            require(alias(fixture) == "1" and not writes(fixture), f"the retry {attempt} wrote to the registry: {alias(fixture)} {writes(fixture)}")
            require(bucket.objects == before, f"the retry {attempt} changed the records: {sorted(bucket.objects)}")
            require(not any(item.get("step") == "promote" for item in lines_of(out)), f"success was reported by the retry {attempt}")
        code, _, error = run_b(fixture, folder / "before_move_b", bucket, "1", "rollback")
        require(code != 0 and "promotion_busy" in error and not writes(fixture), f"run B was not refused while run A needs the owner: {code} {error}")

    def unknown_completion_fails_closed() -> None:
        fixture, bucket = registry_fixture(folder / "cannot_tell"), receipt_bucket()
        fixture.tracking.fail_on = "set_registered_model_alias"
        require(promote_in(fixture, folder / "cannot_tell_first", bucket)[0] != 0, "the first task did not stop before the move")
        fixture.tracking.fail_on = None
        fixture.tracking.calls.clear()
        bucket.deny_list = True
        code, _, error = promote_in(fixture, folder / "cannot_tell_retry", bucket)
        require(code != 0 and "promotion_state_unknown" in error, f"records that cannot be listed were not refused: {code} {error}")
        require(alias(fixture) == "1" and not writes(fixture), "the retry moved production without knowing whether the run had completed")
        bucket.deny_list = False
        bucket.absent_reads_denied = True
        code, _, error = promote_in(fixture, folder / "cannot_tell_again", bucket)
        require(
            code != 0 and "promotion_needs_resolution" in error and "promotion_state_unknown" not in error, f"a retry needed an absent read: {code} {error}"
        )
        require(alias(fixture) == "1" and not writes(fixture), "the retry sent the alias request again")

    def first_promotion_needs_no_list_grant() -> None:
        fixture, bucket = registry_fixture(folder / "no_list"), receipt_bucket()
        bucket.absent_reads_denied = True
        code, _, error = promote_in(fixture, folder / "no_list_work", bucket)
        require(
            code == 0 and alias(fixture) == "2" and stored_receipt(bucket)["previous_version"] == "1",
            f"a first promotion needed an absent read: {code} {error}",
        )

    def intent_lost_reply_is_adopted() -> None:
        fixture, bucket = registry_fixture(folder / "intent_lost"), receipt_bucket()
        bucket.write_hook = lambda key: setattr(bucket, "lose_reply_once", key.endswith("intent.json"))
        code, _, error = promote_in(fixture, folder / "intent_lost_work", bucket)
        require(code == 0 and alias(fixture) == "2", f"a lost intent reply was not adopted: {code} {error}")
        require(
            writes(fixture).count("set_registered_model_alias") == 1 and stored_receipt(bucket)["previous_version"] == "1",
            "the promotion was repeated or lost its predecessor",
        )

    def allow_three(fixture: Fixture) -> None:
        fixture.tracking.find_version(MODEL, "3")["tags"].update({**judged("pass", "1"), **canary("3")})

    def judged_against_three(fixture: Fixture) -> None:
        fixture.tracking.find_version(MODEL, "2")["tags"].update(judged("pass", "3"))

    def run_b(fixture: Fixture, work: Path, bucket: ListingBucket, version: str = "3", mode: str = "promote") -> tuple[int, str, str]:
        return promote_in(fixture, work, bucket, {**PROMOTION, "model_version": version, "promotion_mode": mode}, run=RUN_B)

    def receipt_of(bucket: ListingBucket, run: str) -> dict[str, Any]:
        return dict(json.loads(bucket.objects[promote_receipt.key_of(run)]))

    def lease_keys(bucket: ListingBucket) -> list[str]:
        return sorted(key.removeprefix(LEASE_PREFIX) for key in bucket.objects if key.startswith(LEASE_PREFIX))

    def lease_closed(generation: int) -> str:
        return f"lease-{generation:010d}.done.json"

    def lease_void(generation: int) -> str:
        return f"lease-{generation:010d}.void.json"

    def first_write_runs(bucket: ListingBucket, other: Callable[[], None]) -> None:
        """Run ``other`` once, at the start of the first write of the run under test: the point where a delayed run is overtaken."""
        fired: list[bool] = []

        def hook(_: str) -> None:
            if not fired:
                fired.append(True)
                other()

        bucket.write_hook = hook

    def rolled_back_run_cannot_repeat_the_move() -> None:
        fixture, bucket = registry_fixture(folder / "overtaken"), receipt_bucket()
        bucket.put_faults["promote.json"] = [client_error("AccessDenied", "put_object")]
        code, _, error = promote_in(fixture, folder / "overtaken_a", bucket)
        require(code != 0 and "receipt_upload_failed" in error and alias(fixture) == "2", f"run A did not stop after the move: {code} {error}")
        fixture.tracking.calls.clear()
        second, _, refusal = run_b(fixture, folder / "overtaken_b", bucket, "1", "rollback")
        blocked = alias(fixture) == "2" and not writes(fixture)
        fixture.tracking.calls.clear()
        code, _, error = promote_in(fixture, folder / "overtaken_a_retry", bucket)
        require(
            "set_registered_model_alias" not in writes(fixture),
            f"run A moved production again after run B restored its predecessor: now {alias(fixture)} (run B: {second} {refusal[:80]})",
        )
        require(code == 0 and alias(fixture) == "2", f"run A did not finish: {code} {error}")
        require(receipt_of(bucket, RUN)["previous_version"] == "1", "run A lost its predecessor")
        require(second != 0 and "promotion_busy" in refusal and RUN in refusal, f"a second run was not refused while run A was unresolved: {second} {refusal}")
        require(blocked and not any(key.startswith(f"promote/{RUN_B}/") for key in bucket.objects), "the refused run changed the registry or stored records")
        code, _, error = run_b(fixture, folder / "overtaken_b_again", bucket, "1", "rollback")
        require(code == 0 and alias(fixture) == "1", f"the rollback did not run once the lease was closed: {code} {error}")
        require(receipt_of(bucket, RUN_B)["previous_version"] == "2", "the rollback receipt does not show the version it replaced")
        require(
            lease_keys(bucket) == ["lease-0000000001.done.json", "lease-0000000001.json", "lease-0000000002.done.json", "lease-0000000002.json"],
            f"{lease_keys(bucket)}",
        )

    def run_that_finishes_first_is_not_overwritten() -> None:
        fixture, bucket = registry_fixture(folder / "overlap"), receipt_bucket()
        allow_three(fixture)
        outcome: list[tuple[int, str]] = []

        def other() -> None:
            code, _, error = run_b(fixture, folder / "overlap_b", bucket)
            outcome.append((code, error))

        first_write_runs(bucket, other)
        code, _, error = promote_in(fixture, folder / "overlap_a", bucket)
        require(outcome == [(0, "")] and receipt_of(bucket, RUN_B)["previous_version"] == "1", f"run B did not finish first: {outcome}")
        require(code != 0 and "verdict_of_another_champion" in error, f"the delayed run A used a verdict against version 1: {code} {error}")
        require(alias(fixture) == "3", f"the refused run moved production to {alias(fixture)}")
        require(not any(key.startswith(f"promote/{RUN}/") for key in bucket.objects), "the refused run stored records")
        require(lease_void(2) in lease_keys(bucket), f"the refused run still holds the model: {lease_keys(bucket)}")
        require(lease_closed(2) not in lease_keys(bucket), "a run that promoted nothing closed its lease as a promotion")
        judged_against_three(fixture)
        code, _, error = promote_in(fixture, folder / "overlap_a_new_check", bucket)
        require(code == 0 and alias(fixture) == "2", f"run A did not follow run B after a new check: {code} {error}")
        require(receipt_of(bucket, RUN)["previous_version"] == "3", f"the delayed run published a predecessor it never replaced: {receipt_of(bucket, RUN)}")
        require(lease_keys(bucket)[-2:] == ["lease-0000000003.done.json", "lease-0000000003.json"], f"{lease_keys(bucket)}")

    def failure_before_the_alias_request_frees_the_model() -> None:
        """Any failure under the lease, of whatever kind, frees the model when the run sent no alias request: the generation closes as void, another run
        promotes and the same run can start again."""

        def fails_to_read(fixture: Fixture, bucket: ListingBucket) -> None:
            listing = bucket.list_objects_v2

            def then_no_registry(**arguments: Any) -> dict[str, Any]:
                if str(arguments["Prefix"]).startswith(LEASE_PREFIX):
                    fixture.tracking.fail_on = "get_model_version_by_alias"
                return listing(**arguments)

            mock.patch.object(bucket, "list_objects_v2", then_no_registry).start()

        def refuses(name: str) -> Callable[[Fixture, ListingBucket], None]:
            return lambda _, bucket: bucket.put_faults.update({name: [client_error("AccessDenied", "put_object")]})

        for name, arrange, records in (
            ("registry_read", fails_to_read, []),
            ("intent_write", refuses("intent.json"), []),
            ("attempt_write", refuses("attempt.json"), ["intent.json"]),
        ):
            fixture, bucket = registry_fixture(folder / f"void_{name}"), receipt_bucket()
            allow_three(fixture)
            arrange(fixture, bucket)
            code, _, error = promote_in(fixture, folder / f"void_{name}_a", bucket)
            require(code != 0 and alias(fixture) == "1" and not writes(fixture), f"{name}: the run did not stop before its request: {code} {error}")
            require(lease_keys(bucket) == ["lease-0000000001.json", lease_void(1)], f"{name}: {lease_keys(bucket)}")
            require(sorted(key for key in bucket.objects if key.startswith(f"promote/{RUN}/")) == [f"promote/{RUN}/{item}" for item in records], f"{name}")
            void = json.loads(bucket.objects[f"{LEASE_PREFIX}{lease_void(1)}"])
            require(void == {"schema": 1, "model": MODEL, "generation": 1, "run_id": RUN, "outcome": "void"}, f"{name}: the void record: {void}")
            mock.patch.stopall()
            bucket.put_faults.clear()
            fixture.tracking.fail_on = None
            code, _, error = promote_in(fixture, folder / f"void_{name}_again", bucket)
            require(code == 0 and alias(fixture) == "2" and lease_closed(2) in lease_keys(bucket), f"{name}: the retry did not promote: {code} {error}")
            require(receipt_of(bucket, RUN)["previous_version"] == "1", f"{name}: the retry lost its predecessor")

    def failure_that_leaves_the_request_unknown_keeps_the_lease() -> None:
        """The lease stays held when the records cannot be listed, when the void close cannot be stored and once the attempt is stored."""
        fixture, bucket = registry_fixture(folder / "keep_listing"), receipt_bucket()
        listing, fault = bucket.list_objects_v2, client_error("AccessDenied", "list_objects_v2")

        def only_before_the_lease(**arguments: Any) -> dict[str, Any]:
            if str(arguments["Prefix"]) == f"promote/{RUN}/" and lease_keys(bucket):
                raise fault
            return listing(**arguments)

        bucket.put_faults["intent.json"] = [client_error("AccessDenied", "put_object")]
        with mock.patch.object(bucket, "list_objects_v2", only_before_the_lease):
            code, _, error = promote_in(fixture, folder / "keep_listing_a", bucket)
        require(code != 0 and "promotion_intent_failed" in error, f"the first error was replaced: {code} {error}")
        require(lease_keys(bucket) == ["lease-0000000001.json"], f"an unknown state freed the model: {lease_keys(bucket)}")
        fixture, bucket = registry_fixture(folder / "keep_void"), receipt_bucket()
        bucket.put_faults.update({name: [client_error("AccessDenied", "put_object")] for name in ("intent.json", lease_void(1))})
        code, _, error = promote_in(fixture, folder / "keep_void_a", bucket)
        require(code != 0 and "promotion_intent_failed" in error and lease_keys(bucket) == ["lease-0000000001.json"], f"{code} {error} {lease_keys(bucket)}")
        code, _, error = promote_in(fixture, folder / "keep_void_again", bucket)
        require(code == 0 and lease_closed(1) in lease_keys(bucket), f"the retry did not resume its lease: {code} {error}")
        fixture, bucket = registry_fixture(folder / "keep_attempt"), receipt_bucket()
        fixture.tracking.fail_on = "set_registered_model_alias"
        require(promote_in(fixture, folder / "keep_attempt_a", bucket)[0] != 0, "the alias call did not fail")
        require(lease_keys(bucket) == ["lease-0000000001.json"], f"a run that sent its request freed the model: {lease_keys(bucket)}")

    def failed_production_record_keeps_the_lease() -> None:
        """The version may be in production already, and the record write may have landed: a retry of the run writes the record, so the lease stays held."""
        fixture, bucket = registry_fixture(folder / "keep_record"), receipt_bucket()
        fixture.tracking.set_registered_model_alias(MODEL, "production", "2")
        bucket.put_faults[f"{PRODUCTION_PREFIX}0000000001.json"] = [client_error("AccessDenied", "put_object")]
        code, _, error = promote_in(fixture, folder / "keep_record_a", bucket)
        require(code != 0 and "production_record_failed" in error, f"the record write did not fail: {code} {error}")
        require(lease_keys(bucket) == ["lease-0000000001.json"], f"a run without its Production record freed the model: {lease_keys(bucket)}")

    def refused_retry_keeps_the_lease_of_a_sent_request() -> None:
        fixture, bucket = registry_fixture(folder / "refused_retry"), receipt_bucket()
        fixture.tracking.hold_alias = True
        require(promote_in(fixture, folder / "refused_retry_a", bucket)[0] != 0, "run A did not stop after its alias request")
        listing = bucket.list_objects_v2

        def new_check_then_list(**arguments: Any) -> dict[str, Any]:
            if str(arguments["Prefix"]).startswith(LEASE_PREFIX):
                fixture.tracking.find_version(MODEL, "2")["tags"].update(judged("pass", "9"))
            return listing(**arguments)

        with mock.patch.object(bucket, "list_objects_v2", new_check_then_list):
            code, _, error = promote_in(fixture, folder / "refused_retry_again", bucket)
        require(code != 0 and "verdict_of_another_champion" in error, f"the retry was not refused: {code} {error}")
        require(lease_keys(bucket) == ["lease-0000000001.json"], f"a run whose request can still commit freed the model: {lease_keys(bucket)}")

    def run_that_is_unresolved_blocks_the_delayed_run() -> None:
        fixture, bucket = registry_fixture(folder / "overlap_held"), receipt_bucket()
        allow_three(fixture)
        bucket.put_faults["promote.json"] = [client_error("AccessDenied", "put_object")]
        after: list[tuple[str, list[str]]] = []

        def other() -> None:
            require(run_b(fixture, folder / "overlap_held_b", bucket)[0] != 0, "run B should have stopped after its move")
            after.append((alias(fixture), writes(fixture)))

        first_write_runs(bucket, other)
        code, _, error = promote_in(fixture, folder / "overlap_held_a", bucket)
        require(after == [("3", ["set_registered_model_alias", "set_model_version_tag"])], f"run B did not stop after its move: {after}")
        require(code != 0 and "promotion_busy" in error and RUN_B in error, f"the delayed run was not refused: {code} {error}")
        require(alias(fixture) == "3" and writes(fixture) == after[0][1], f"the delayed run changed the registry: {alias(fixture)} {writes(fixture)}")
        require(not any(key.startswith(f"promote/{RUN}/") for key in bucket.objects), "the refused run stored records")
        require(
            run_b(fixture, folder / "overlap_held_b_retry", bucket)[0] == 0 and receipt_of(bucket, RUN_B)["previous_version"] == "1", "run B did not finish"
        )
        judged_against_three(fixture)
        code, _, error = promote_in(fixture, folder / "overlap_held_a_retry", bucket)
        require(code == 0 and alias(fixture) == "2" and receipt_of(bucket, RUN)["previous_version"] == "3", f"run A did not follow run B: {code} {error}")

    def lease_survives_a_failure_before_the_intent() -> None:
        fixture, bucket = registry_fixture(folder / "lease_kept"), receipt_bucket()
        bucket.put_faults.update({name: [client_error("AccessDenied", "put_object")] for name in ("intent.json", lease_void(1))})
        require(promote_in(fixture, folder / "lease_kept_a", bucket)[0] != 0, "run A did not stop at its intent")
        fixture.tracking.calls.clear()
        code, _, error = run_b(fixture, folder / "lease_kept_b", bucket, "1", "rollback")
        require(code != 0 and "promotion_busy" in error and alias(fixture) == "1" and not writes(fixture), f"run B was not refused: {code} {error}")
        require(promote_in(fixture, folder / "lease_kept_a_retry", bucket)[0] == 0 and alias(fixture) == "2", "run A did not resume its lease")
        require(lease_keys(bucket) == ["lease-0000000001.done.json", "lease-0000000001.json"], f"{lease_keys(bucket)}")

    def lease_lost_reply_is_resumed() -> None:
        fixture, bucket = registry_fixture(folder / "lease_lost"), receipt_bucket()
        bucket.write_hook = lambda key: setattr(bucket, "lose_reply_once", key.endswith("lease-0000000001.json"))
        code, _, error = promote_in(fixture, folder / "lease_lost_work", bucket)
        require(code == 0 and alias(fixture) == "2", f"a lease whose reply was lost was not resumed: {code} {error}")
        require(lease_keys(bucket) == ["lease-0000000001.done.json", "lease-0000000001.json"], f"{lease_keys(bucket)}")

    def lease_that_cannot_be_read_stops_the_run() -> None:
        fixture, bucket = registry_fixture(folder / "lease_down"), receipt_bucket()
        bucket.deny_list = True
        code, out, error = promote_in(fixture, folder / "lease_down_work", bucket)
        require(code != 0 and "promotion_state_unknown" in error and alias(fixture) == "1" and not writes(fixture), f"{code} {error}")
        require(not bucket.objects and not any(item.get("step") == "promote" for item in lines_of(out)), "records were stored without a readable lease")
        bucket.deny_list = False
        bucket.objects[f"{LEASE_PREFIX}lease-0000000001.json"] = promote_receipt.canonical({"schema": 1, "model": MODEL, "generation": 1, "run_id": RUN_B})
        bucket.deny_keys.add(f"{LEASE_PREFIX}lease-0000000001.json")
        code, _, error = promote_in(fixture, folder / "lease_down_held", bucket)
        require(code != 0 and "promotion_lease_failed" in error and alias(fixture) == "1" and not writes(fixture), f"{code} {error}")

    def lease_generations_span_listing_pages() -> None:
        def seeded(name: str, held: bool) -> tuple[Fixture, ListingBucket]:
            fixture, bucket = registry_fixture(folder / name), receipt_bucket()
            bucket.page_size = 2
            for generation in range(1, 5 + held):
                holder = canonical_lease(generation, RUN_B)
                bucket.objects[f"{LEASE_PREFIX}lease-{generation:010d}.json"] = holder
                if generation < 5:
                    bucket.objects[f"{LEASE_PREFIX}lease-{generation:010d}.done.json"] = holder
            return fixture, bucket

        def canonical_lease(generation: int, run: str) -> bytes:
            return promote_receipt.canonical({"schema": 1, "model": MODEL, "generation": generation, "run_id": run})

        fixture, bucket = seeded("pages_free", False)
        code, _, error = promote_in(fixture, folder / "pages_free_work", bucket)
        require(code == 0 and alias(fixture) == "2", f"{code} {error}")
        require(lease_keys(bucket)[-2:] == ["lease-0000000005.done.json", "lease-0000000005.json"], f"{lease_keys(bucket)}")
        fixture, bucket = seeded("pages_held", True)
        code, _, error = promote_in(fixture, folder / "pages_held_work", bucket)
        require(code != 0 and "promotion_busy" in error and alias(fixture) == "1" and not writes(fixture), f"{code} {error}")

    def listing_page_that_does_not_agree_stops_the_run() -> None:
        """A page of the lease listing whose count, entries and end do not agree with each other and with the prefix is no listing. The run stops before it
        reads the registry or writes a record, and the readers of the lease, of the Production record and of the records of a run refuse the same page. The
        text names the prefix and never a key that is not a written one."""
        lease = f"{LEASE_PREFIX}lease-0000000001.json"
        pages: dict[str, dict[str, Any]] = {
            "a count without entries": {"KeyCount": 1, "IsTruncated": False},
            "an entry without a key": {"Contents": [{}], "KeyCount": 1, "IsTruncated": False},
            "a key that is no text": {"Contents": [{"Key": 7}], "KeyCount": 1, "IsTruncated": False},
            "fewer entries than the count": {"Contents": [{"Key": lease}], "KeyCount": 2, "IsTruncated": False},
            "a key of another prefix of the same length": {"Contents": [{"Key": "q" + lease[1:]}], "KeyCount": 1, "IsTruncated": False},
            "a key that is not a written one": {"Contents": [{"Key": f"{LEASE_PREFIX}lease-1\nforged.json"}], "KeyCount": 1, "IsTruncated": False},
            "a page that does not say whether it ends": {"Contents": [{"Key": lease}], "KeyCount": 1},
            "an end that is no truth value": {"Contents": [{"Key": lease}], "KeyCount": 1, "IsTruncated": "false"},
            "an end that names a next page": {"Contents": [{"Key": lease}], "KeyCount": 1, "IsTruncated": False, "NextContinuationToken": "next"},
            "a page that goes on and names no next page": {"Contents": [{"Key": lease}], "KeyCount": 1, "IsTruncated": True},
        }
        for number, (name, page) in enumerate(pages.items()):
            fixture, bucket = registry_fixture(folder / f"page_{number}"), receipt_bucket()
            listing = bucket.list_objects_v2
            with mock.patch.object(
                bucket, "list_objects_v2", lambda page=page, listing=listing, **asked: dict(page) if asked["Prefix"] == LEASE_PREFIX else listing(**asked)
            ):
                code, _, error = promote_in(fixture, folder / f"page_{number}_work", bucket)
            require(code != 0 and "promotion_lease_failed" in error and f"{LEASE_PREFIX} cannot be listed" in error, f"{name}: {code} {error}")
            require(alias(fixture) == "1" and not writes(fixture) and not bucket.objects, f"{name}: the run went on: {alias(fixture)} {sorted(bucket.objects)}")
            require("forged" not in error and "Traceback" not in error, f"{name}: the failure shows a key or a trace: {error}")
            client = mock.Mock(list_objects_v2=lambda page=page, **_: dict(page))
            readers: dict[str, Callable[[], Any]] = {
                "lease": functools.partial(promote_lease.generations, client, BUCKET, MODEL),
                "Production record": functools.partial(production_record_module.newest, client, BUCKET, HAI_TYPE, MODEL),
                "run records": functools.partial(promote_receipt.records_of, client, BUCKET, RUN),
            }
            for reader, read in readers.items():
                try:
                    said = f"read as {read()!r}"
                except promote_receipt.ReceiptError as refusal:
                    said = str(refusal)
                require(said.startswith("promote/") and " cannot be listed: " in said and "forged" not in said, f"{name}, {reader}: {said}")
        fixture, bucket = registry_fixture(folder / "page_endless"), receipt_bucket()
        bucket.page_size = 1
        for generation in range(1, 27):
            body = promote_receipt.canonical({"schema": 1, "model": MODEL, "generation": generation, "run_id": RUN_B})
            bucket.objects.update({f"{LEASE_PREFIX}lease-{generation:010d}.json": body, f"{LEASE_PREFIX}lease-{generation:010d}.done.json": body})
        before = dict(bucket.objects)
        code, _, error = promote_in(fixture, folder / "page_endless_work", bucket)
        require(code != 0 and "promotion_lease_failed" in error and f"{LEASE_PREFIX} cannot be listed" in error, f"more than 50 pages: {code} {error}")
        require(alias(fixture) == "1" and not writes(fixture) and bucket.objects == before, "a listing without an end let the run go on")

    def lease_is_decided_by_one_last_read() -> None:
        """The run writes its lease at most five times and then reads once more, because the reply of the last write can be lost while the write landed.
        A lease of the run is resumed, a lease of another run refuses the run as busy, and without a lease the failure names the last cause: the write
        that could not be confirmed with its error code, or the run that took the key."""
        name = "lease-0000000001.json"

        def refused_then(bucket: ListingBucket, refusals: int, last: Callable[[str], None]) -> None:
            """Refuse the first writes of a lease record, then run ``last`` at the start of each later one. The close of a lease is no such write."""
            bucket.put_faults[name] = [client_error("AccessDenied", "put_object") for _ in range(refusals)]
            seen: list[str] = []

            def hook(key: str) -> None:
                if key.startswith(LEASE_PREFIX) and key.count(".") == 1:
                    seen.append(key)
                    if len(seen) > refusals:
                        last(key)

            bucket.write_hook = hook

        def other_lease(generation: int) -> bytes:
            return promote_receipt.canonical({"schema": 1, "model": MODEL, "generation": generation, "run_id": RUN_B})

        fixture, bucket = registry_fixture(folder / "last_read_lost"), receipt_bucket()
        refused_then(bucket, 4, lambda _: setattr(bucket, "lose_reply_once", True))
        code, _, error = promote_in(fixture, folder / "last_read_lost_work", bucket)
        require(code == 0 and alias(fixture) == "2", f"the lease that landed with its fifth write was not resumed: {code} {error}")
        require(lease_keys(bucket) == ["lease-0000000001.done.json", name], f"{lease_keys(bucket)}")

        fixture, bucket = registry_fixture(folder / "last_read_refused"), receipt_bucket()
        refused_then(bucket, 5, lambda _: None)
        code, _, error = promote_in(fixture, folder / "last_read_refused_work", bucket)
        require(code != 0 and "promotion_lease_failed" in error and alias(fixture) == "1" and not writes(fixture), f"five refused writes: {code} {error}")
        require(
            f"could not be confirmed in 5 tries: the storage of {LEASE_PREFIX}{name} could not be confirmed: AccessDenied" in error,
            f"the failure does not keep its cause: {error}",
        )
        require(not bucket.objects and bucket.count("put_object") == 5, f"{sorted(bucket.objects)} after {bucket.count('put_object')} writes")

        fixture, bucket = registry_fixture(folder / "last_read_busy"), receipt_bucket()
        refused_then(bucket, 4, lambda key: bucket.objects.update({key: other_lease(1)}))
        code, _, error = promote_in(fixture, folder / "last_read_busy_work", bucket)
        require(code != 0 and "promotion_busy" in error and RUN_B in error, f"the lease another run took at the last write: {code} {error}")
        require(alias(fixture) == "1" and not writes(fixture) and lease_keys(bucket) == [name], f"{alias(fixture)} {lease_keys(bucket)}")

        fixture, bucket = registry_fixture(folder / "last_read_taken"), receipt_bucket()
        refused_then(bucket, 0, lambda key: bucket.objects.update({key: other_lease(int(key[-15:-5])), key.replace(".json", ".done.json"): b"{}"}))
        code, _, error = promote_in(fixture, folder / "last_read_taken_work", bucket)
        require(
            code != 0
            and "promotion_lease_failed" in error
            and f"could not be confirmed in 5 tries: another run took {LEASE_PREFIX}lease-0000000005.json" in error,
            f"a key that another run took each time: {code} {error}",
        )
        require(alias(fixture) == "1" and not writes(fixture) and len(lease_keys(bucket)) == 10, f"{alias(fixture)} {lease_keys(bucket)}")

    def release_failure_keeps_the_lease_until_a_retry() -> None:
        fixture, bucket = registry_fixture(folder / "release"), receipt_bucket()
        bucket.put_faults[lease_closed(1)] = [client_error("AccessDenied", "put_object")]
        code, out, error = promote_in(fixture, folder / "release_a", bucket)
        require(code != 0 and "lease_release_failed" in error and alias(fixture) == "2", f"{code} {error}")
        require(promote_receipt.key_of(RUN) in bucket.objects, "the receipt was not stored before the lease was closed")
        require(not any(item.get("step") == "promote" for item in lines_of(out)), "success was reported with the lease open")
        fixture.tracking.calls.clear()
        code, _, error = run_b(fixture, folder / "release_b", bucket, "1", "rollback")
        require(code != 0 and "promotion_busy" in error and not writes(fixture), f"the lease was not held until the retry: {code} {error}")
        code, _, error = promote_in(fixture, folder / "release_a_retry", bucket)
        require(code == 0 and not writes(fixture) and lease_closed(1) in lease_keys(bucket), f"the retry did not close the lease: {code} {error}")
        require(
            run_b(fixture, folder / "release_b_again", bucket, "1", "rollback")[0] == 0 and alias(fixture) == "1", "the rollback did not run after the close"
        )

    def completed_run_returns_its_receipt_while_another_holds_the_lease() -> None:
        fixture, bucket = registry_fixture(folder / "completed_busy"), receipt_bucket()
        require(promote_in(fixture, folder / "completed_busy_a", bucket)[0] == 0, "run A failed")
        bucket.put_faults["promote.json"] = [client_error("AccessDenied", "put_object")]
        require(run_b(fixture, folder / "completed_busy_b", bucket, "1", "rollback")[0] != 0 and alias(fixture) == "1", "run B did not stop after its move")
        fixture.tracking.calls.clear()
        before = dict(bucket.objects)
        code, _, error = promote_in(fixture, folder / "completed_busy_a_retry", bucket)
        require(code == 0 and alias(fixture) == "1" and not writes(fixture) and bucket.objects == before, f"{code} {error}")

    def owner_resolution_closes_a_stuck_lease_and_fences_the_run() -> None:
        fixture, bucket = registry_fixture(folder / "resolve"), receipt_bucket()
        bucket.put_faults["promote.json"] = [client_error("AccessDenied", "put_object")]
        require(promote_in(fixture, folder / "resolve_a", bucket)[0] != 0 and alias(fixture) == "2", "run A did not stop after the move")
        service = MlflowService(fixture.tracking)

        def lease_command(*arguments: str) -> tuple[int, str, str]:
            return owner_command(fixture, bucket, service, *arguments)

        resolve = ("resolve", "--model", MODEL, "--owner", "owner", "--reason", "the task was lost")
        code, out, error = lease_command("show", "--model", MODEL)
        shown = json.loads(out)["held"]
        require(code == 0 and shown["run_id"] == RUN and shown["intent"]["previous_version"] == "1", f"show: {code} {out} {error}")
        code, _, error = lease_command(*resolve, "--run", RUN_B)
        require(code == 2 and RUN in error and not any(key.endswith("abandoned.json") for key in bucket.objects), f"another run was resolved: {code} {error}")
        require(service.restarts == 0, "MLflow was restarted for a refused resolution")
        bucket.put_faults[lease_closed(1)] = [client_error("AccessDenied", "put_object")]
        code, _, error = lease_command(*resolve, "--run", RUN)
        require(code == 2 and promote_receipt.key_of(RUN, "abandoned.json") in bucket.objects, f"a failed close was not reported: {code} {error}")
        fixture.tracking.calls.clear()
        code, _, error = promote_in(fixture, folder / "resolve_a_fenced", bucket)
        require(code != 0 and "promotion_abandoned" in error and not writes(fixture), f"the fenced run started: {code} {error}")
        code, _, error = run_b(fixture, folder / "resolve_b_early", bucket, "1", "rollback")
        require(code != 0 and "promotion_busy" in error, f"the lease was released before its close: {code} {error}")
        code, out, error = lease_command(*resolve, "--run", RUN)
        require(code == 0 and "abandoned" in out and lease_closed(1) in lease_keys(bucket), f"the repeat did not close the lease: {code} {out} {error}")
        require(service.restarts == 2, f"each resolution that passed its checks restarts MLflow once: {service.restarts}")
        code, _, error = lease_command(*resolve, "--run", RUN)
        require(code == 2 and "not held" in error and service.restarts == 2, f"a free model was resolved: {code} {error}")
        code, _, error = run_b(fixture, folder / "resolve_b", bucket, "1", "rollback")
        require(code == 0 and alias(fixture) == "1" and receipt_of(bucket, RUN_B)["previous_version"] == "2", f"the next run was not served: {code} {error}")

    def owner_cannot_resolve_a_run_that_stored_its_receipt() -> None:
        from scripts.training import promote_owner

        fixture, bucket = registry_fixture(folder / "resolve_done"), receipt_bucket()
        bucket.put_faults[lease_closed(1)] = [client_error("AccessDenied", "put_object")]
        require(promote_in(fixture, folder / "resolve_done_a", bucket)[0] != 0, "run A did not stop before closing its lease")
        with mock.patch.object(promote_receipt, "s3_client", return_value=bucket), contextlib.redirect_stderr(io.StringIO()) as error:
            code = promote_owner.main(["resolve", "--model", MODEL, "--run", RUN, "--owner", "owner", "--reason", "x"], {"DATA_BUCKET_NAME": BUCKET})
        require(code == 2 and "stored its receipt" in error.getvalue(), f"{code} {error.getvalue()}")
        require(promote_receipt.key_of(RUN, "abandoned.json") not in bucket.objects, "a completed run was fenced")

    def stuck_run(name: str) -> tuple[Fixture, ListingBucket, MlflowService]:
        """A registry where run A moved production to version 2 and stopped before it closed its lease, and the owner's stand-ins."""
        fixture, bucket = registry_fixture(folder / name), receipt_bucket()
        bucket.put_faults["promote.json"] = [client_error("AccessDenied", "put_object")]
        require(promote_in(fixture, folder / f"{name}_a", bucket)[0] != 0 and alias(fixture) == "2", "run A did not stop after the move")
        return fixture, bucket, MlflowService(fixture.tracking)

    resolve = ("resolve", "--model", MODEL, "--run", RUN, "--owner", "owner", "--reason", "the task was lost")

    def owner_reads_the_alias_without_the_mlflow_package() -> None:
        fixture, bucket, service = stuck_run("rest_read")
        with without_mlflow():
            try:
                importlib.import_module("mlflow")
            except ImportError:
                pass
            else:
                raise ValueError("the blocker let mlflow import")
        code, out, error, requests, imports = owner_run(fixture, bucket, service, resolve)
        require(code == 0 and "abandoned" in out and lease_closed(1) in lease_keys(bucket), f"the owner could not resolve without mlflow: {code} {out} {error}")
        require(not imports, f"the command tried to import mlflow: {imports}")
        require(len(requests) == 1 and requests[0]["path"] == mlflow_alias_stand_in.ENDPOINT, f"the alias was not read once from the REST endpoint: {requests}")
        require(requests[0]["query"] == {"name": MODEL, "alias": "production"} and requests[0]["authorized"], f"the request is wrong: {requests}")
        fence = json.loads(bucket.objects[promote_receipt.key_of(RUN, "abandoned.json")])
        require(fence["production_alias"] == "2", f"the fence does not record version 2: {fence}")
        require(OWNER_LOGIN not in out + error + json.dumps(fence), "the MLflow login reached the output or the fence")

    def owner_reads_a_missing_alias_as_none() -> None:
        fixture, bucket, service = stuck_run("rest_none")
        del fixture.tracking.models[MODEL]["aliases"]["production"]
        code, out, error, requests, _ = owner_run(fixture, bucket, service, resolve)
        require(code == 0 and "abandoned" in out and lease_closed(1) in lease_keys(bucket), f"a missing alias was not read as none: {code} {out} {error}")
        require(len(requests) == 1 and requests[0]["authorized"], f"the alias was not read once with the login: {requests}")
        fence = json.loads(bucket.objects[promote_receipt.key_of(RUN, "abandoned.json")])
        require(fence["production_alias"] == "none", f"the fence does not record no production alias: {fence}")

    def stopped_before_the_record(name: str) -> tuple[Fixture, ListingBucket, MlflowService]:
        """Run A moved production to version 2 (set m1, ``SET_HASH``) and failed to write its Production record, so generation 1 is open with no record."""
        fixture, bucket = tagged_fixture(name), receipt_bucket()
        bucket.put_faults[f"{PRODUCTION_PREFIX}0000000001.json"] = [client_error("AccessDenied", "put_object")]
        code, _, error = promote_in(fixture, folder / f"{name}_a", bucket)
        require(code != 0 and "production_record_failed" in error and alias(fixture) == "2", f"run A did not stop before its record: {code} {error}")
        require(f"{PRODUCTION_PREFIX}0000000001.json" not in bucket.objects, "run A wrote its Production record")
        return fixture, bucket, MlflowService(fixture.tracking)

    def online_set(bucket: ListingBucket) -> tuple[dict[str, str | None] | None, str]:
        """What the features job reads for set m1 from the bucket: the Production schema hashes, or None and the refusal."""
        from scripts.features import feast_sets
        from scripts.features.publication_reads import ReadError

        try:
            return feast_sets.stored_production(bucket, BUCKET, "m1"), ""
        except ReadError as error:
            return None, str(error)

    def owner_resolution_writes_the_production_record() -> None:
        fixture, bucket, service = stopped_before_the_record("resolve_record")
        before, refusal = online_set(bucket)
        require(before is None and "generation 1 is open" in refusal, f"the features job did not refuse the open lease: {before} {refusal}")
        code, out, error, _, _ = owner_run(fixture, bucket, service, resolve)
        require(code == 0 and "abandoned" in out and lease_closed(1) in lease_keys(bucket), f"the owner could not resolve: {code} {out} {error}")
        record = production_record(bucket)
        expected = {
            "schema": 1,
            "hai_type": HAI_TYPE,
            "model": MODEL,
            "version": "2",
            "run_id": RUN,
            "mode": "promote",
            "generation": 1,
            "feature_set": "m1",
            "feature_set_schema_sha256": SET_HASH,
        }
        require({name: record.get(name) for name in expected} == expected and set(record) == {*expected, "promoted_at"}, f"the record: {record}")
        require(
            json.loads(out.strip().splitlines()[-1]).get("production_record") == f"{PRODUCTION_PREFIX}0000000001.json",
            f"the output does not name the record: {out}",
        )
        puts = [str(arguments["Key"]) for name, arguments in bucket.calls if name == "put_object"]
        written = [key for key in puts if key.endswith(("0000000001.json", "abandoned.json", "0000000001.done.json"))]
        require(
            written[-3:] == [f"{PRODUCTION_PREFIX}0000000001.json", promote_receipt.key_of(RUN, "abandoned.json"), f"{LEASE_PREFIX}{lease_closed(1)}"],
            f"the record was not written before the fence and the close: {written}",
        )
        after, refusal = online_set(bucket)
        require(after == {HAI_TYPE: SET_HASH} and refusal == "", f"the set was not released after the resolution: {after} {refusal}")

    def owner_resolution_writes_no_record_without_a_production_version() -> None:
        fixture, bucket, service = stopped_before_the_record("resolve_no_version")
        del fixture.tracking.models[MODEL]["aliases"]["production"]
        code, out, error, _, _ = owner_run(fixture, bucket, service, resolve)
        require(code == 0 and lease_closed(1) in lease_keys(bucket), f"the owner could not resolve: {code} {out} {error}")
        require(json.loads(out.strip().splitlines()[-1]).get("production_record") == "none", f"the output does not say that no record was written: {out}")
        require(not any(key.startswith(PRODUCTION_PREFIX) for key in bucket.objects), f"a record was written for no version: {sorted(bucket.objects)}")
        after, refusal = online_set(bucket)
        require(after is None and "no Production record" in refusal, f"the features job did not refuse the generation without a record: {after} {refusal}")

    def owner_resolution_record_conflict_keeps_the_lease() -> None:
        fixture, bucket, service = stopped_before_the_record("resolve_conflict")
        other = production_record_module.build(HAI_TYPE, {"model": MODEL, "version": "1", "run_id": RUN, "mode": "promote"}, 1, {}, "2026-11-10T00:00:00+00:00")
        bucket.objects[f"{PRODUCTION_PREFIX}0000000001.json"] = promote_receipt.canonical(other)
        code, out, error, _, _ = owner_run(fixture, bucket, service, resolve)
        require(code == 2 and "Production record" in error, f"a conflicting record did not refuse the resolution: {code} {out} {error}")
        require(lease_closed(1) not in lease_keys(bucket), "the lease was closed after the record conflict")
        require(promote_receipt.key_of(RUN, "abandoned.json") not in bucket.objects, "the run was fenced after the record conflict")

    def owner_reads_a_missing_model_as_none() -> None:
        fixture, bucket, service = stuck_run("rest_no_model")
        del fixture.tracking.models[MODEL]
        code, out, error, requests, _ = owner_run(fixture, bucket, service, resolve)
        require(code == 0 and "abandoned" in out and lease_closed(1) in lease_keys(bucket), f"a missing model was not read as none: {code} {out} {error}")
        require(len(requests) == 1, f"the alias was not read once: {requests}")
        fence = json.loads(bucket.objects[promote_receipt.key_of(RUN, "abandoned.json")])
        require(fence["production_alias"] == "none", f"the fence does not record no production alias: {fence}")

    def owner_alias_read_failures_keep_the_lease_held() -> None:
        fixture, bucket, service = stuck_run("rest_failures")
        wrong = "-".join(("synthetic", "wrong", "login", "1357924680"))
        failures = (
            ("wrong_login", {"login": wrong}, "HTTP 401", 1),
            ("no_login", {"login": None}, "MLFLOW_TRACKING_PASSWORD", 0),
            ("server_error", {"fault": "server_error"}, "HTTP 500", 1),
            ("other_404", {"fault": "other_404"}, "HTTP 404", 1),
            ("invalid_alias_400", {"fault": "invalid_alias_400"}, "HTTP 400", 1),
            ("other_code_400", {"fault": "other_code_400"}, "HTTP 400", 1),
            ("other_alias_400", {"fault": "other_alias_400"}, "HTTP 400", 1),
            ("redirect", {"fault": "redirect"}, "HTTP 302", 1),
            ("malformed", {"fault": "malformed"}, "not JSON", 1),
            ("wrong_shape", {"fault": "wrong_shape"}, "no version", 1),
            ("stall", {"fault": "stall", "timeout": 0.5}, "did not answer within", 1),
        )
        for name, options, expected, sent in failures:
            code, out, error, requests, _ = owner_run(fixture, bucket, service, resolve, **options)
            require(code == 2 and expected in error, f"{name}: the failure was not reported with its cause: {code} {error}")
            require(len(requests) == sent, f"{name}: {len(requests)} alias requests: {requests}")
            require("The lease is still held" in error, f"{name}: the lease state is not reported: {error}")
            require(
                promote_receipt.key_of(RUN, "abandoned.json") not in bucket.objects and lease_closed(1) not in lease_keys(bucket), f"{name}: the run was closed"
            )
            require(wrong not in out + error and OWNER_LOGIN not in out + error, f"{name}: a MLflow login reached the output")
        require(
            service.restarts == sum(sent for *_, sent in failures), f"a resolution restarts MLflow once, and one without a login does not: {service.restarts}"
        )
        code, out, error, _, _ = owner_run(fixture, bucket, service, resolve)
        require(code == 0 and lease_closed(1) in lease_keys(bucket), f"the repeat after the failures did not close the lease: {code} {out} {error}")

    def owner_alias_read_deadline_covers_every_byte() -> None:
        fixture, bucket, service = stuck_run("rest_deadline")
        limit, margin = 0.6, 1.2
        slow = mlflow_alias_stand_in.DRIP_SECONDS * mlflow_alias_stand_in.DRIP_BYTES
        require(slow > limit + margin, f"the dripped answer takes {slow} seconds, which is not longer than the deadline and its margin")
        for fault in ("drip_headers", "drip_body", "drip_error_body"):
            started = time.monotonic()
            code, out, error, requests, _ = owner_run(fixture, bucket, service, resolve, fault=fault, timeout=limit)
            elapsed = time.monotonic() - started
            require(code == 2 and f"did not answer within {limit:g} seconds" in error, f"{fault}: the late answer was not refused as a timeout: {code} {error}")
            require(elapsed < limit + margin, f"{fault}: the call took {elapsed:.2f} seconds for a deadline of {limit} seconds")
            require("The lease is still held" in error and len(requests) == 1, f"{fault}: the lease state or request count is wrong: {error} {requests}")
            require(
                promote_receipt.key_of(RUN, "abandoned.json") not in bucket.objects and lease_closed(1) not in lease_keys(bucket),
                f"{fault}: the run was closed",
            )
            require(OWNER_LOGIN not in out + error, f"{fault}: a MLflow login reached the output")

    def owner_alias_error_body_timeout_keeps_the_lease_held() -> None:
        fixture, bucket, service = stuck_run("rest_error_body")
        for status in (400, 404):
            code, out, error, requests, _ = owner_run(fixture, bucket, service, resolve, fault=f"withhold_{status}", timeout=0.5)
            require(
                code == 2 and "did not answer within 0.5 seconds" in error, f"HTTP {status}: the withheld body was not refused as a timeout: {code} {error}"
            )
            require("The lease is still held" in error and len(requests) == 1, f"HTTP {status}: the lease state or request count is wrong: {error} {requests}")
            require(
                promote_receipt.key_of(RUN, "abandoned.json") not in bucket.objects and lease_closed(1) not in lease_keys(bucket),
                f"HTTP {status}: the run was closed",
            )
        code, out, error, _, _ = owner_run(fixture, bucket, service, resolve)
        require(code == 0 and lease_closed(1) in lease_keys(bucket), f"the repeat after the timeouts did not close the lease: {code} {out} {error}")

    def owner_alias_answer_that_is_not_whole_keeps_the_lease_held() -> None:
        """A part of an answer is never the version, the missing alias or the missing model that it seems to name."""
        from scripts.training import mlflow_alias_read

        cut, long = "the answer of MLflow cannot be read: IncompleteRead", f"the answer is longer than {mlflow_alias_read.MAX_BYTES} bytes"
        for number, status in enumerate((200, 400, 404)):
            fixture, bucket, service = stuck_run(f"rest_part_{status}")
            if status == 400:
                del fixture.tracking.models[MODEL]["aliases"]["production"]
            if status == 404:
                del fixture.tracking.models[MODEL]
            for shape, said in (("dropped_late", cut), ("dropped_early", cut), ("over_the_limit", long)):
                code, out, error, requests, _ = owner_run(fixture, bucket, service, resolve, shape=shape)
                require(code == 2 and said in error, f"HTTP {status} {shape}: not refused by name: {code} {out} {error}")
                require("The lease is still held" in error and len(requests) == 1, f"HTTP {status} {shape}: the lease state or request count: {error}")
                require(
                    promote_receipt.key_of(RUN, "abandoned.json") not in bucket.objects and lease_closed(1) not in lease_keys(bucket),
                    f"HTTP {status} {shape}: the run was closed",
                )
            shape = ("pieces", "no_length", "at_the_limit")[number]
            code, out, error, _, _ = owner_run(fixture, bucket, service, resolve, shape=shape)
            require(code == 0 and lease_closed(1) in lease_keys(bucket), f"HTTP {status} {shape}: a whole answer did not close the lease: {code} {out} {error}")

    def attempt_reply_lost_fails_closed() -> None:
        fixture, bucket = registry_fixture(folder / "attempt_lost"), receipt_bucket()
        bucket.write_hook = lambda key: setattr(bucket, "lose_reply_once", key.endswith("attempt.json"))
        code, _, error = promote_in(fixture, folder / "attempt_lost_work", bucket)
        require(code != 0 and "promotion_needs_resolution" in error, f"a lost attempt reply was not refused: {code} {error}")
        require(alias(fixture) == "1" and not writes(fixture) and ATTEMPT_KEY in bucket.objects, "the alias request was sent without a known attempt record")

    def pending_alias_request_cannot_revert_a_later_promotion() -> None:
        fixture, bucket = registry_fixture(folder / "pending"), receipt_bucket()
        allow_three(fixture)
        service, resolve = MlflowService(fixture.tracking), ("resolve", "--model", MODEL, "--run", RUN, "--owner", "owner", "--reason", "the task was lost")
        fixture.tracking.hold_alias = True
        code, _, error = promote_in(fixture, folder / "pending_a", bucket)
        require(
            code != 0 and alias(fixture) == "1" and fixture.tracking.pending == [(MODEL, "production", "2")],
            f"run A did not leave a pending request: {code} {error}",
        )
        fixture.tracking.calls.clear()
        code, _, error = promote_in(fixture, folder / "pending_a_retry", bucket)
        require(code != 0 and "promotion_needs_resolution" in error, f"the retry in a fresh workspace was not stopped: {code} {error}")
        require("set_registered_model_alias" not in writes(fixture) and alias(fixture) == "1", f"the retry sent the alias request again: {writes(fixture)}")
        require(lease_keys(bucket) == ["lease-0000000001.json"], f"the lease was closed or replaced: {lease_keys(bucket)}")
        code, _, error = run_b(fixture, folder / "pending_b_early", bucket)
        require(code != 0 and "promotion_busy" in error and alias(fixture) == "1" and not writes(fixture), f"run B took the model: {code} {error}")
        code, out, error = owner_command(fixture, bucket, service, "show", "--model", MODEL)
        require(code == 0 and "attempt.json" in json.loads(out)["held"]["records"], f"show does not list the attempt: {code} {out} {error}")
        seen: list[bool] = []
        original = alias_lookup(fixture)

        def read_after_restart(name: str, alias_name: str) -> str | None:
            seen.append(service.restart_done)
            return original(name, alias_name)

        code, out, error = owner_command(fixture, bucket, service, *resolve, lookup=read_after_restart)
        require(code == 0 and service.restarts == 1 and not fixture.tracking.pending, f"the owner resolution did not restart MLflow: {code} {out} {error}")
        require(seen == [True], f"the alias was read before the restart finished: {seen}")
        fence = json.loads(bucket.objects[promote_receipt.key_of(RUN, "abandoned.json")])
        require(fence["production_alias"] == "1" and lease_closed(1) in lease_keys(bucket), f"the resolution did not record the alias and close: {fence}")
        code, _, error = run_b(fixture, folder / "pending_b", bucket)
        require(code == 0 and alias(fixture) == "3", f"run B did not promote after the resolution: {code} {error}")
        fixture.tracking.deliver_pending()
        require(alias(fixture) == "3", f"the old alias request reverted production to {alias(fixture)}")
        require(receipt_of(bucket, RUN_B)["previous_version"] == "1", "run B lost its predecessor")
        code, _, error = promote_in(fixture, folder / "pending_a_late", bucket)
        require(code != 0 and "promotion_abandoned" in error and alias(fixture) == "3", f"the abandoned run started again: {code} {error}")

    def resolution_needs_a_finished_restart() -> None:
        fixture, bucket = registry_fixture(folder / "restart"), receipt_bucket()
        allow_three(fixture)
        fixture.tracking.hold_alias = True
        require(promote_in(fixture, folder / "restart_a", bucket)[0] != 0, "run A did not stop after its alias request")
        resolve = ("resolve", "--model", MODEL, "--run", RUN, "--owner", "owner", "--reason", "the task was lost")
        for fault, reason in (
            ("update_error", "AccessDenied"),
            ("never_stop", "not reached within"),
            ("rollout_failed", "rollout FAILED"),
            ("other_task", "ecs describe-tasks: the tasks are not each asked task once"),
        ):
            service = MlflowService(fixture.tracking, {fault})
            code, _, error = owner_command(fixture, bucket, service, *resolve)
            require(code == 2 and reason in error and "lease is still held" in error, f"{fault}: the failed restart was not reported: {code} {error}")
            require(
                not any(key.endswith("abandoned.json") for key in bucket.objects) and lease_closed(1) not in lease_keys(bucket),
                f"{fault}: the lease was closed",
            )
            code, _, error = run_b(fixture, folder / f"restart_b_{fault}", bucket)
            require(code != 0 and "promotion_busy" in error and alias(fixture) == "1", f"{fault}: run B took the model: {code} {error}")
        code, _, error = owner_command(
            fixture, bucket, MlflowService(fixture.tracking), "resolve", "--model", MODEL, "--run", RUN, "--owner", "owner", "--reason", "x"
        )
        require(code == 0 and lease_closed(1) in lease_keys(bucket), f"a healthy restart did not resolve: {code} {error}")
        code, _, error = owner_command(
            fixture, bucket, MlflowService(fixture.tracking), "resolve", "--model", MODEL, "--run", RUN, "--owner", "owner", "--reason", "x"
        )
        require(code == 2 and "not held" in error, f"a second resolution was not refused: {code} {error}")

    def first_champion_promoted() -> None:
        fixture, bucket = Fixture(folder / "first_champion"), receipt_bucket()
        serving_data(fixture)
        store = fixture.tracking
        store.models[MODEL] = {"tags": {}, "versions": [], "aliases": {}}
        for tags in (judged("fail:rmse_improvement", "none"), {**judged("pass_baseline", "none"), **canary("2")}):
            store.create_model_version(MODEL, "runs:/x/model", run_id="x", tags=tags)
        store.set_registered_model_alias(MODEL, "challenger", "2")
        store.calls.clear()
        code, _, error = promote_in(fixture, folder / "first_champion_work", bucket)
        require(code == 0 and alias(fixture) == "2", f"a version that passed against the baseline did not become the first champion: {code} {error}")
        require(stored_receipt(bucket)["previous_version"] is None, f"the first promotion names a previous version: {stored_receipt(bucket)}")
        code, _, error = promote_call(fixture, folder / "first_champion_new_task")
        require(code == 0 and alias(fixture) == "2", f"a rerun after the first champion's alias moved was refused: {code} {error}")

    def first_champion_needs_no_canary_result() -> None:
        """With no Production model, a version whose verdict is pass_baseline becomes the first champion with no canary result (the owner's one-time exception
        of Nov 15 2026). A failed verdict still does not, and neither does a pass that names no champion."""
        for verdict, moves in (("pass_baseline", True), ("pass", False), ("fail:rmse_improvement", False)):
            fixture, bucket = Fixture(folder / f"first_no_canary_{verdict.split(':')[0]}"), receipt_bucket()
            serving_data(fixture)
            fixture.tracking.models[MODEL] = {"tags": {}, "versions": [], "aliases": {}}
            fixture.tracking.create_model_version(MODEL, "runs:/x/model", run_id="x", tags=judged(verdict, "none"))
            fixture.tracking.set_registered_model_alias(MODEL, "challenger", "1")
            code, _, error = promote_in(fixture, folder / f"first_no_canary_{verdict.split(':')[0]}_work", bucket, {**PROMOTION, "model_version": "1"})
            require((code == 0) == moves, f"verdict {verdict} with no champion and no canary result: {code} {error}")
            production = fixture.tracking.models[MODEL]["aliases"].get("production")
            require((production == "1") == moves, f"verdict {verdict}: production is {production}")
            if moves:
                code, _, error = promote_call(fixture, folder / f"first_no_canary_{verdict}_retry", {**PROMOTION, "model_version": "1"})
                require(code == 0, f"a rerun after the first champion moved, with no canary result, was refused: {error}")

    def baseline_pass_needs_no_champion() -> None:
        fixture = registry_fixture(folder / "baseline_after_champion")
        fixture.tracking.find_version(MODEL, "2")["tags"].update(judged("pass_baseline", "none"))
        code, _, error = promote_call(fixture, folder / "baseline_after_champion_work")
        require(code != 0 and "verdict_of_another_champion" in error and "baseline" in error, f"a baseline pass replaced a champion: {code} {error}")
        require(alias(fixture) == "1" and not writes(fixture), "a baseline pass moved production while a champion exists")

    def verdict_against_another_champion_is_refused() -> None:
        """A verdict holds only against the version it was computed against: a version judged against an earlier champion (as after a new check and a
        rollback) or against the baseline does not replace the version that production names now, even with a passed canary."""
        for name, verdict, champion in (("earlier", "pass", "3"), ("baseline", "pass_baseline", "none")):
            fixture = registry_fixture(folder / f"other_champion_{name}")
            fixture.tracking.find_version(MODEL, "2")["tags"].update(judged(verdict, champion))
            code, _, error = promote_call(fixture, folder / f"other_champion_{name}_work")
            require(code != 0 and "verdict_of_another_champion" in error, f"a verdict against {name} was accepted: {code} {error}")
            require("version 1" in error, f"the refusal does not name the version in production: {error}")
            require(alias(fixture) == "1" and not writes(fixture), f"production moved on a verdict against {name}")

    def a_verdict_against_a_version_needs_that_version_in_production() -> None:
        """While production names no version, only a version judged against the baseline is a first champion."""
        fixture = registry_fixture(folder / "champion_gone")
        del fixture.tracking.models[MODEL]["aliases"]["production"]
        code, _, error = promote_call(fixture, folder / "champion_gone_work")
        require(code != 0 and "verdict_of_another_champion" in error and "no version" in error, f"a verdict against version 1 made a champion: {code} {error}")
        require("production" not in fixture.tracking.models[MODEL]["aliases"] and not writes(fixture), "production moved")

    def only_a_whole_result_is_a_verdict() -> None:
        """The result tag decides alone and is read strictly. The verdict that is shown beside it decides nothing."""
        good = json.loads(judged("pass", "1")["promotion_result"])
        whole = json.dumps(good, sort_keys=True, separators=(",", ":"))
        for name, text in {
            "absent": None,
            "not_json": "{",
            "a_list": "[]",
            "no_champion": json.dumps({key: good[key] for key in ("verdict", "comparison_sha256")}, sort_keys=True, separators=(",", ":")),
            "another_key": json.dumps({**good, "extra": "1"}, sort_keys=True, separators=(",", ":")),
            "champion_number": json.dumps({**good, "champion": 1}, sort_keys=True, separators=(",", ":")),
            "champion_word": json.dumps({**good, "champion": "latest"}, sort_keys=True, separators=(",", ":")),
            "short_hash": json.dumps({**good, "comparison_sha256": "c"}, sort_keys=True, separators=(",", ":")),
            "repeated_key": whole.replace('"verdict"', '"verdict":"fail","verdict"'),
            "failed": judged("fail:fairness", "1")["promotion_result"],
            "pass_with_no_champion": judged("pass", "none")["promotion_result"],
            "pass_baseline_with_a_champion": judged("pass_baseline", "1")["promotion_result"],
        }.items():
            fixture = registry_fixture(folder / f"result_{name}")
            tags = fixture.tracking.find_version(MODEL, "2")["tags"]
            tags["promotion_verdict"] = "pass"
            tags.pop("promotion_result") if text is None else tags.update(promotion_result=text)
            code, _, error = promote_call(fixture, folder / f"result_{name}_work")
            require(code != 0 and "version_not_promotable" in error, f"{name}: a version without a passed result was promoted: {code} {error}")
            require(alias(fixture) == "1" and not writes(fixture), f"{name}: production moved")
        fixture = registry_fixture(folder / "result_alone")
        del fixture.tracking.find_version(MODEL, "2")["tags"]["promotion_verdict"]
        code, _, error = promote_call(fixture, folder / "result_alone_work")
        require(code == 0 and alias(fixture) == "2", f"a check that stopped after its result needs the shown verdict: {code} {error}")

    def pass_tag_without_a_canary_result_is_refused() -> None:
        fixture = registry_fixture(folder / "no_canary")
        for key in ("canary_verdict", "canary_version", "canary_run"):
            del fixture.tracking.find_version(MODEL, "2")["tags"][key]
        code, _, error = promote_call(fixture, folder / "no_canary_work")
        require(code != 0 and "canary_result_missing" in error, f"a version with a pass tag and no canary result was promoted: {code} {error}")
        require(alias(fixture) == "1" and not writes(fixture), "production moved without a canary result")

    def canary_result_of_another_candidate_is_refused() -> None:
        for name, changes in (("version", {"canary_version": "3"}), ("run", {"canary_run": "another_run"}), ("verdict", {"canary_verdict": "hold"})):
            fixture = registry_fixture(folder / f"other_canary_{name}")
            fixture.tracking.find_version(MODEL, "2")["tags"].update(changes)
            code, _, error = promote_call(fixture, folder / f"other_canary_{name}_work")
            require(code != 0 and "canary_result_mismatch" in error, f"a canary result of {name} {changes} was accepted: {code} {error}")
            require(alias(fixture) == "1" and not writes(fixture), f"production moved on a canary result of another {name}")

    def rollback_needs_no_canary_result() -> None:
        fixture, bucket = registry_fixture(folder / "rollback_no_canary"), receipt_bucket()
        for key in ("canary_verdict", "canary_version", "canary_run"):
            fixture.tracking.find_version(MODEL, "2")["tags"].pop(key, None)
        code, _, error = promote_in(fixture, folder / "rollback_no_canary_work", bucket, {**PROMOTION, "model_version": "1", "promotion_mode": "rollback"})
        require(code == 0 or "canary" not in error, f"a rollback asked for a canary result: {code} {error}")

    cases.check("promote_refuses_a_verdict_against_another_champion", verdict_against_another_champion_is_refused)
    cases.check("promote_refuses_a_verdict_against_a_version_that_production_names_no_more", a_verdict_against_a_version_needs_that_version_in_production)
    cases.check("promote_reads_the_verdict_only_from_a_whole_result", only_a_whole_result_is_a_verdict)
    cases.check("promote_refuses_a_pass_tag_without_a_canary_result", pass_tag_without_a_canary_result_is_refused)
    cases.check("promote_refuses_a_canary_result_of_another_version_run_or_verdict", canary_result_of_another_candidate_is_refused)
    cases.check("promote_rollback_needs_no_canary_result", rollback_needs_no_canary_result)
    cases.check("promote_first_champion_from_a_baseline_pass", first_champion_promoted)
    cases.check("promote_first_champion_needs_no_canary_result_but_a_later_promotion_does", first_champion_needs_no_canary_result)
    cases.check("promote_refuses_a_baseline_pass_once_a_champion_exists", baseline_pass_needs_no_champion)
    cases.check("promote_refuses_a_second_run_while_an_interrupted_run_is_unresolved", rolled_back_run_cannot_repeat_the_move)
    cases.check("promote_pending_alias_request_cannot_revert_a_later_promotion", pending_alias_request_cannot_revert_a_later_promotion)
    cases.check("promote_owner_resolution_needs_a_finished_mlflow_restart", resolution_needs_a_finished_restart)
    cases.check("promote_attempt_record_whose_reply_was_lost_fails_closed", attempt_reply_lost_fails_closed)
    cases.check("promote_concurrent_run_that_finishes_first_is_not_overwritten", run_that_finishes_first_is_not_overwritten)
    cases.check("promote_failure_before_the_alias_request_frees_the_model", failure_before_the_alias_request_frees_the_model)
    cases.check("promote_failure_that_leaves_the_request_unknown_keeps_the_lease", failure_that_leaves_the_request_unknown_keeps_the_lease)
    cases.check("promote_failed_production_record_keeps_the_lease", failed_production_record_keeps_the_lease)
    cases.check("promote_refused_retry_keeps_the_lease_of_a_sent_request", refused_retry_keeps_the_lease_of_a_sent_request)
    cases.check("promote_concurrent_run_is_refused_while_the_first_is_unresolved", run_that_is_unresolved_blocks_the_delayed_run)
    cases.check("promote_lease_survives_a_failure_before_the_intent", lease_survives_a_failure_before_the_intent)
    cases.check("promote_lease_whose_reply_was_lost_is_resumed", lease_lost_reply_is_resumed)
    cases.check("promote_lease_that_cannot_be_read_stops_the_run", lease_that_cannot_be_read_stops_the_run)
    cases.check("promote_lease_generations_span_listing_pages", lease_generations_span_listing_pages)
    cases.check("promote_listing_page_that_does_not_agree_stops_the_run", listing_page_that_does_not_agree_stops_the_run)
    cases.check("promote_lease_is_decided_by_one_last_read", lease_is_decided_by_one_last_read)
    cases.check("promote_release_failure_keeps_the_lease_until_a_retry", release_failure_keeps_the_lease_until_a_retry)
    cases.check("promote_completed_run_returns_its_receipt_while_another_holds_the_lease", completed_run_returns_its_receipt_while_another_holds_the_lease)
    cases.check("promote_owner_resolution_closes_a_stuck_lease_and_fences_the_run", owner_resolution_closes_a_stuck_lease_and_fences_the_run)
    cases.check("promote_owner_cannot_resolve_a_run_that_stored_its_receipt", owner_cannot_resolve_a_run_that_stored_its_receipt)
    cases.check("promote_owner_reads_the_alias_without_the_mlflow_package", owner_reads_the_alias_without_the_mlflow_package)
    cases.check("promote_owner_reads_a_missing_production_alias_as_none", owner_reads_a_missing_alias_as_none)
    cases.check("promote_owner_reads_a_missing_model_as_none", owner_reads_a_missing_model_as_none)
    cases.check("promote_owner_resolution_writes_the_production_record", owner_resolution_writes_the_production_record)
    cases.check("promote_owner_resolution_writes_no_record_without_a_production_version", owner_resolution_writes_no_record_without_a_production_version)
    cases.check("promote_owner_resolution_record_conflict_keeps_the_lease", owner_resolution_record_conflict_keeps_the_lease)
    cases.check("promote_owner_alias_read_failures_keep_the_lease_held", owner_alias_read_failures_keep_the_lease_held)
    cases.check("promote_owner_alias_read_deadline_covers_every_byte", owner_alias_read_deadline_covers_every_byte)
    cases.check("promote_owner_alias_error_body_timeout_keeps_the_lease_held", owner_alias_error_body_timeout_keeps_the_lease_held)
    cases.check("promote_owner_alias_answer_that_is_not_whole_keeps_the_lease_held", owner_alias_answer_that_is_not_whole_keeps_the_lease_held)
    cases.check("promote_records_the_intent_before_the_alias_moves", records_the_intent_first)
    interrupted_after_the_move("promote_keeps_the_predecessor_after_a_crash_with_a_champion", True)
    interrupted_after_the_move("promote_keeps_the_predecessor_after_a_crash_without_a_champion", False)
    stale_retry_moves_nothing("promote_stale_retry_after_a_later_promotion_moves_nothing", "3")
    stale_retry_moves_nothing("promote_stale_retry_after_a_return_to_the_predecessor_moves_nothing", "1")
    cases.check("promote_refuses_a_changed_request_for_a_recorded_run", changed_request_is_refused)
    cases.check("promote_stops_before_the_move_when_the_intent_is_not_stored", intent_failure_stops_the_move)
    cases.check("promote_retry_does_not_send_a_recorded_alias_request_again", retry_does_not_send_the_alias_request_again)
    cases.check("promote_retry_fails_closed_when_completion_cannot_be_read", unknown_completion_fails_closed)
    cases.check("promote_first_run_needs_no_list_grant", first_promotion_needs_no_list_grant)
    cases.check("promote_adopts_an_intent_whose_reply_was_lost", intent_lost_reply_is_adopted)

    cases.check("promote_writes_the_production_record_of_the_type", writes_the_production_record)
    cases.check("promote_production_record_retry_keeps_the_first", production_record_retry_keeps_the_first)
    cases.check("promote_production_record_follows_a_rollback", production_record_follows_a_rollback)
    cases.check("promote_production_record_conflict_fails_the_job", production_record_conflict_fails_the_job)
    cases.check("promote_moves_production", moved)
    cases.check("promote_stores_a_durable_receipt_before_success", stores_a_durable_receipt)
    cases.check("promote_receipt_rerun_changes_nothing", receipt_rerun_is_idempotent)
    cases.check("promote_receipt_refuses_another_receipt", receipt_conflict_refused)
    cases.check("promote_fails_visibly_when_the_receipt_upload_fails", failed_upload_fails_the_job)
    cases.check("promote_adopts_a_receipt_whose_reply_was_lost", lost_reply_is_adopted)
    cases.check("promote_rerun_changes_nothing", rerun_changes_nothing)
    cases.check("promote_rolls_back_to_an_earlier_production_version", rolled_back)
    refuses("promote_refuses_a_failed_version", {**PROMOTION, "model_version": "3"})
    refuses("promote_refuses_a_missing_version", {**PROMOTION, "model_version": "9"})
    refuses("promote_refuses_a_rollback_to_a_never_promoted_version", {**PROMOTION, "model_version": "2", "promotion_mode": "rollback"})
    refuses("promote_refuses_a_training_parameter_set", PARAMETERS)
    refuses("promote_refuses_the_local_lane", {**PROMOTION, "mlflow": "local"})
    refuses("promote_refuses_an_unsafe_tracking_address", MLFLOW_TRACKING_URI="http://203.0.113.9:5100")
    refuses("promote_refuses_a_missing_login", MLFLOW_TRACKING_PASSWORD=None)
    serving_data_cases(cases, folder / "serving_data")
