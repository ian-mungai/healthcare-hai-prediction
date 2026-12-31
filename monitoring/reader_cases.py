"""E2E cases for the baseline reader and the current window reader on synthetic fixtures: no real patient, hospital or CMS record is read or written.

The baseline cases use the real pinned DVC in a throwaway Git checkout with a local remote, the DVC E2E's run store, and a registry stand-in that serves the
``production`` alias. The current window cases use the training extract cases' synthetic feature reader, which stands in for Feast and the Iceberg
catalog (declared substitutions: no Feast, no catalog and no network). The readers are imported inside each case so that a missing module fails its own case.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import json
import os
import shutil
import sys
import threading
import time
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import duckdb

from monitoring import drift_cases
from scripts.process import run_command
from scripts.training import lane_b_cases
from scripts.training.run_dvc_baseline_e2e import LocalRunStore, Workspace

ROOT = Path(__file__).resolve().parents[1]
PYTHON = str(ROOT / ".venv/bin/python")
EVIDENTLY_PROGRAM = str(ROOT / ".tools/evidently/bin/python")
Problems = list[str]
MODEL = "hai_model_HAI_1"
ABSENT = "absent"


class MissingAlias(Exception):
    """What MLflow raises for an alias that does not exist."""

    error_code = "RESOURCE_DOES_NOT_EXIST"


class StoreStandIn:
    """The MLflow client calls the baseline reader makes: the run store of the DVC E2E plus the registry alias lookup."""

    def __init__(self, store: LocalRunStore) -> None:
        self.store = store
        self.aliases: dict[tuple[str, str], Any] = {}

    def get_model_version_by_alias(self, name: str, alias: str) -> Any:
        if (name, alias) not in self.aliases:
            raise MissingAlias(f"no alias {alias} on {name}")
        return self.aliases[(name, alias)]

    def __getattr__(self, name: str) -> Any:
        return getattr(self.store, name)


def feature_document(columns: list[str], kept: Any = None) -> dict[str, Any]:
    """A bundle's ``feature_list.json``. Without ``kept`` it has the shape of a version trained before the kept list existed; with it, the new keys."""
    document: dict[str, Any] = {"slot": "m2_elastic_net" if columns else None, "references": [f"feature_matrix:{name}" for name in columns], "columns": columns}
    if kept is not None:
        document["fitted_slot"] = "m2_elastic_net" if kept else None
        document["kept_columns"] = kept
        document["kept_references"] = [f"feature_matrix:{name}" for name in kept] if isinstance(kept, list) else kept
    return document


def manifest_document(**changes: Any) -> dict[str, Any]:
    """The fields of the training extract's manifest that the drift loop reads, and one that it does not. A field with the value ``ABSENT`` is left out."""
    held = {
        "hai_type": "HAI_1",
        "population": "primary",
        "newest_window_year": 2021,
        "model": "m2",
        "feature_list_sha256": "a" * 64,
        "label_column": "label_value",
        **changes,
    }
    return {name: value for name, value in held.items() if value != ABSENT}


class Baseline:
    """A recorded baseline in a DVC workspace: matrix, metafile, feature list and manifest artifacts, and a Production alias."""

    def __init__(
        self,
        top: Path,
        *,
        columns: list[str] | None = None,
        manifest: dict[str, Any] | None = None,
        artifacts: bool = True,
        alias: bool = True,
        kept: Any = None,
        null_columns: tuple[str, ...] = (),
    ) -> None:
        self.work = Workspace(top)
        drift_cases.write_matrix(self.work.matrix, 1500, "2019 + i // 501", (), null_columns, None)
        self.original = hashlib.sha256(self.work.matrix.read_bytes()).hexdigest()
        self.work.record()
        self.columns = list(drift_cases.FEATURES) if columns is None else columns
        self.manifest = manifest_document() if manifest is None else manifest
        scratch = top / "artifacts"
        scratch.mkdir()
        self.store = StoreStandIn(self.work.store)
        if artifacts:
            (scratch / "feature_list.json").write_text(json.dumps(feature_document(self.columns, kept)) + "\n")
            (scratch / "manifest_HAI_1.json").write_text(json.dumps(self.manifest) + "\n")
            self.work.store.log_artifact("run1", str(scratch / "feature_list.json"), "bundle")
            self.work.store.log_artifact("run1", str(scratch / "manifest_HAI_1.json"), "extract")
        if alias:
            self.store.aliases[(MODEL, "production")] = SimpleNamespace(run_id="run1", version="1")
        self.work.wipe_local_copies()
        self.out = top / "baseline_out"

    def fetch(self) -> Any:
        baseline = importlib.import_module("monitoring.baseline")
        return baseline.fetch(self.store, "HAI_1", self.out, project=self.work.project)


def refuses(name: str, code: int, build: Callable[[Path], Baseline]) -> Callable[[Path], Problems]:
    def case(folder: Path) -> Problems:
        drift_check = importlib.import_module("monitoring.drift_check")
        baseline = build(folder)
        try:
            baseline.fetch()
        except drift_check.CheckError as error:
            problems = [] if name in str(error) else [f"the error does not name {name}: {str(error)[:300]}"]
            problems += [] if error.code == code else [f"exit code {error.code}, expected {code}"]
        else:
            problems = [f"no CheckError; expected one naming {name}"]
        if baseline.out.exists() and any(baseline.out.iterdir()):
            problems.append(f"a refused fetch left files: {sorted(path.name for path in baseline.out.iterdir())}")
        return problems

    return case


class MlflowException(Exception):
    """The error type of the MLflow 3.18.0 client, with the name of its error code."""

    def __init__(self, message: str, error_code: str = "INTERNAL_ERROR") -> None:
        super().__init__(message)
        self.error_code = error_code


BACKEND_DETAIL = "synthetic backend detail 7f3a"


class FailingReads:
    """The MLflow 3.18.0 client over reads that fail. ``RunsArtifactRepository.download_artifacts`` hides the cause of a failed download and reports it as an
    artifact that does not exist, an outage included, so an absent artifact and a failed read raise the same error. A listing raises its own error.
    ``listed`` is what the listing of a folder and the listing of the run answer instead."""

    def __init__(
        self,
        store: Any,
        *,
        downloads: str = "",
        listing: bool = False,
        call: str = "",
        fault: Exception | None = None,
        listed: tuple[list[Any], list[Any]] | None = None,
    ) -> None:
        self.store, self.downloads, self.listing, self.call = store, downloads, listing, call
        self.fault, self.listed = fault, listed

    def download_artifacts(self, run_id: str, path: str, dst_path: str | None = None) -> str:
        if self.downloads and path.startswith(self.downloads) and self.fault is not None:
            raise self.fault
        if self.downloads and path.startswith(self.downloads):
            raise MlflowException(
                f"Failed to download artifacts from path {path!r}, please ensure that the path is correct. {BACKEND_DETAIL}", "RESOURCE_DOES_NOT_EXIST"
            )
        return str(self.store.download_artifacts(run_id, path, dst_path))

    def list_artifacts(self, run_id: str, path: str | None = None) -> Any:
        if self.listing:
            raise MlflowException(BACKEND_DETAIL)
        if self.listed is not None:
            return self.listed[0 if path else 1]
        return self.store.list_artifacts(run_id, path)

    def __getattr__(self, name: str) -> Any:
        if name == self.call:
            raise ConnectionError(BACKEND_DETAIL)
        return getattr(self.store, name)


def named_refusal(baseline: Baseline, store: Any = None, **options: Any) -> Any:
    """The CheckError that the fetch of the baseline ends with, through ``store`` when it is given, or None. The MLflow error module is the stand-in's."""
    drift_check = importlib.import_module("monitoring.drift_check")
    module = importlib.import_module("monitoring.baseline")
    with mock.patch.dict(sys.modules, {"mlflow.exceptions": SimpleNamespace(MlflowException=MlflowException)}):
        try:
            module.fetch(store or baseline.store, "HAI_1", baseline.out, project=baseline.work.project, **options)
        except drift_check.CheckError as error:
            return error
    return None


def fault_problems(what: str, error: Any) -> Problems:
    """A read that failed ends the phase: its reason is not one that refuses a type, and it never repeats the server's own text."""
    refusals = importlib.import_module("monitoring.drift_check").BASELINE_REFUSALS
    problems = [] if error is not None and error.name == "baseline_unreadable" and error.name not in refusals else [f"{what} was reported as {error}"]
    return problems + ([f"{what}: the reason repeats the server's text: {error}"] if BACKEND_DETAIL in str(error) else [])


def baseline_read_error_is_not_a_missing_artifact(folder: Path) -> Problems:
    """The artifact is in the run and its download fails, or the folder cannot be listed either, or the registry or the run's tags cannot be read."""
    baseline = Baseline(folder)
    problems = []
    for path in ("bundle/", "extract/", "dvc/"):
        problems += fault_problems(f"a failed download of {path}", named_refusal(baseline, FailingReads(baseline.store, downloads=path)))
    problems += fault_problems("a server that does not answer", named_refusal(baseline, FailingReads(baseline.store, downloads="extract/", listing=True)))
    for call in ("get_model_version_by_alias", "get_run"):
        problems += fault_problems(f"a failed {call}", named_refusal(baseline, FailingReads(baseline.store, call=call)))
    return problems


def baseline_failed_download_with_an_empty_listing_is_a_failed_read(folder: Path) -> Problems:
    """A download that got no answer, was denied, passed its time or failed in another way is a failed read, whether the listing then comes back empty or shows
    another file. The not-found answer of the client proves no absence either when no listing shows another artifact of the run, or when the listing of the run
    names the folder that its own listing leaves empty."""
    baseline = Baseline(folder)
    faults = (ConnectionResetError(BACKEND_DETAIL), PermissionError(BACKEND_DETAIL), TimeoutError(BACKEND_DETAIL), MlflowException(BACKEND_DETAIL))
    not_found = MlflowException(BACKEND_DETAIL, "RESOURCE_DOES_NOT_EXIST")
    problems = []
    for path in ("extract/", "bundle/", "dvc/"):
        named = [SimpleNamespace(path=name) for name in ("bundle", "dvc", "extract")]
        other = [SimpleNamespace(path=f"{path}other.txt")]
        for fault, inside, top in (*((fault, held, named) for fault in faults for held in ([], other)), (not_found, [], []), (not_found, [], named)):
            store = FailingReads(baseline.store, downloads=path, fault=fault, listed=(inside, top))
            what = f"{type(fault).__name__} {getattr(fault, 'error_code', '')} on {path}, {len(inside)} files listed in it and {len(top)} folders in the run"
            problems += fault_problems(what, named_refusal(baseline, store))
    return problems


def baseline_absent_artifact_is_refused_through_the_client(folder: Path) -> Problems:
    """The run does not hold the artifact: the client raises the same error as for an outage, and a listing that shows the run's other artifacts makes it a
    refusal. The folder of the artifact is gone, or it holds another file."""
    baseline = Baseline(folder)
    held = baseline.work.store.run_folder("run1") / "artifacts"
    problems = []
    for path, reason in (("dvc/", "baseline_unloadable"), ("bundle/", "artifact_missing"), ("extract/", "artifact_missing")):
        shutil.copytree(held / path, folder / "kept" / path)
        for left in ("no folder", "another file"):
            shutil.rmtree(held / path, ignore_errors=True)
            if left == "another file":
                (held / path).mkdir()
                (held / path / "other.txt").write_text("synthetic")
            error = named_refusal(baseline, FailingReads(baseline.store, downloads=path))
            problems += [] if error is not None and error.name == reason else [f"an absent {path} ({left}) was reported as {error}, expected {reason}"]
        shutil.rmtree(held / path)
        shutil.copytree(folder / "kept" / path, held / path)
    return problems


def baseline_pull_that_leaves_no_file_is_a_failed_read(folder: Path) -> Problems:
    """DVC ends its pull well and leaves no matrix. No answer said that the matrix is absent or damaged, so the phase ends."""
    baseline = Baseline(folder)
    dvc = importlib.import_module("scripts.training.dvc_baseline")
    run_dvc = dvc.run_dvc
    with mock.patch.object(dvc, "run_dvc", lambda arguments, *rest: "" if arguments[0] == "pull" else run_dvc(arguments, *rest)):
        return fault_problems("a pull that left no file", named_refusal(baseline))


@contextlib.contextmanager
def s3_answering(status: int | None) -> Iterator[str]:
    """A loopback S3 endpoint that gives every request one answer: 404 is a bucket that does not hold the object. None is an address where nothing listens."""
    empty = b'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>'

    class Answer(BaseHTTPRequestHandler):
        def answer(self) -> None:
            listed = status == 404 and "list-type" in self.path
            body = empty if listed else b"<Error><Code>Synthetic</Code><Message>synthetic</Message></Error>"
            self.send_response(200 if listed else status or 500)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def log_message(self, *_: Any) -> None:
            return

    for command in ("GET", "HEAD"):
        setattr(Answer, f"do_{command}", Answer.answer)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Answer)
    address = f"http://127.0.0.1:{server.server_address[1]}"
    if status is None:
        server.server_close()
        yield address
        return
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield address
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def baseline_remote_that_does_not_answer_is_not_a_damaged_baseline(folder: Path) -> Problems:
    """The real DVC reads the matrix from an S3 remote. Only the answer that the object does not exist refuses the type. A denied read, a throttled read, an
    address where nothing listens and a pull that passes its deadline end the phase."""
    baseline = Baseline(folder)
    (folder / "aws").write_text("")
    environment = {"AWS_CONFIG_FILE": str(folder / "aws"), "AWS_SHARED_CREDENTIALS_FILE": str(folder / "aws"), "AWS_ACCESS_KEY_ID": "synthetic"}
    environment |= {"AWS_SECRET_ACCESS_KEY": "synthetic", "AWS_DEFAULT_REGION": "us-west-2", "AWS_MAX_ATTEMPTS": "1", "DVC_REMOTE_URL": ""}
    dvc = importlib.import_module("scripts.training.dvc_baseline")
    problems = []
    with mock.patch.dict(os.environ, environment):
        dvc.run_dvc(["remote", "add", "--local", "--force", "--default", "store", "s3://bucket-for-tests/dvc/"], baseline.work.project, 60)
        for status in (404, 403, 503, None):
            with s3_answering(status) as address:
                dvc.run_dvc(["remote", "modify", "--local", "store", "endpointurl", address], baseline.work.project, 60)
                error = named_refusal(baseline)
            if status == 404:
                problems += [] if error is not None and error.name == "baseline_unloadable" else [f"an absent matrix was reported as {error}"]
            else:
                problems += fault_problems(f"the remote answer {status}", error)
        problems += fault_problems("a pull that passes its deadline", named_refusal(baseline, deadlines=dvc.Deadlines(pull=0.05)))
    return problems


def baseline_changed_schema_needs_no_other_read(folder: Path) -> Problems:
    """The manifest alone says that the model trained on another feature schema. The type trains then, also when the feature list is damaged and the matrix is
    gone. With the same schema the damaged list refuses the type."""
    sha = {"trained": "a" * 64, "changed": "b" * 64}
    baseline = Baseline(folder, manifest=manifest_document(model="m2", feature_list_sha256=sha["trained"]))
    (folder / "feature_list.json").write_text("{not json")
    baseline.work.store.log_artifact("run1", str(folder / "feature_list.json"), "bundle")
    shutil.rmtree(baseline.work.remote)
    found = {name: named_refusal(baseline, model="m2", feature_list_sha=value) for name, value in sha.items()}
    problems = [] if found["changed"].name == "feature_schema_changed" and found["changed"].code == 4 else [f"a changed schema gave {found['changed']}"]
    return problems + ([] if found["trained"].name == "artifact_invalid" else [f"a damaged feature list gave {found['trained']}"])


def baseline_manifest_that_breaks_its_contract_is_refused(folder: Path) -> Problems:
    """A manifest without its schema hash, or with a value that its contract does not allow, says nothing about the schema or the model of the Production
    model. It refuses the type and never leaves it to train, whatever the drift run compares it with. The whole value counts, so a line break at its end
    refuses it too. The message names the field and its rule, so it is the same for every value of a field and repeats none."""
    baseline = Baseline(folder)
    problems = []
    messages: dict[str, set[str]] = {}
    for name, value in (
        ("feature_list_sha256", ABSENT),
        ("feature_list_sha256", "b" * 63),
        ("feature_list_sha256", None),
        ("feature_list_sha256", "b" * 64 + "\n"),
        ("feature_list_sha256", BACKEND_DETAIL),
        ("hai_type", "HAI_1\n"),
        ("model", ABSENT),
        ("model", "m9"),
        ("model", "m2\n"),
        ("model", ["m2"]),
        ("newest_window_year", "2021"),
        ("newest_window_year", True),
        ("newest_window_year", 2021.0),
        ("newest_window_year", 31415),
        ("population", "other"),
        ("population", "primary\n"),
    ):
        path = folder / "manifest_HAI_1.json"
        path.write_text(json.dumps(manifest_document(**{name: value})) + "\n")
        baseline.work.store.log_artifact("run1", str(path), "extract")
        error = named_refusal(baseline, model="m2", feature_list_sha="b" * 64)
        if error is None or (error.name, error.code) != ("manifest_invalid", 2) or name not in str(error):
            problems.append(f"a manifest with {name} {value!r} gave {error} (exit code {getattr(error, 'code', None)})")
        messages.setdefault(name, set()).add(str(error))
    return problems + [f"the refusal of {name} depends on its value: {sorted(found)}" for name, found in messages.items() if len(found) != 1]


def manifest_rules_follow_the_contract(folder: Path) -> Problems:
    """The rules of the stored manifests take every value that the extract contract allows, and a manifest that names no newest year has nothing to compare."""
    rules = importlib.import_module("monitoring.drift_check").MANIFEST_RULES
    contract = json.loads((ROOT / "data_contracts/training/extract_manifest.schema.json").read_text())["properties"]
    allowed = {name: contract[name]["enum"] for name in ("hai_type", "model", "population")}
    allowed["newest_window_year"] = [contract["newest_window_year"]["minimum"], contract["newest_window_year"]["maximum"]]
    allowed["feature_list_sha256"] = ["0123456789abcdef" * 4]
    problems = [] if set(rules) == set(allowed) else [f"the rules cover {sorted(rules)}, expected {sorted(allowed)}"]
    problems += [f"{name} refuses {value!r}, which the contract allows" for name, values in allowed.items() for value in values if not rules[name].holds(value)]
    low, high = allowed["newest_window_year"]
    return problems + [
        f"newest_window_year takes {year}, which the contract refuses" for year in (low - 1, high + 1) if rules["newest_window_year"].holds(year)
    ]


def baseline_deadline_is_not_a_missing_artifact(folder: Path) -> Problems:
    """The deadline ends a download that never delivers. It keeps its own name: a missing artifact refuses one type, and the deadline ends the phase."""
    drift_check = importlib.import_module("monitoring.drift_check")
    baseline = Baseline(folder)

    def download(run_id: str, path: str, dst_path: str | None = None) -> str:
        time.sleep(20)
        return ""

    with mock.patch.object(baseline.store, "download_artifacts", download, create=True):
        try:
            with drift_check.deadline(1):
                baseline.fetch()
        except drift_check.CheckError as error:
            return [] if error.name == "deadline" else [f"the deadline was reported as {error}"]
    return ["a download that never delivers was read"]


def baseline_refuses_an_artifact_that_is_not_an_object(folder: Path) -> Problems:
    baseline = Baseline(folder)
    path = folder / "manifest_HAI_1.json"
    path.write_text("[]\n")
    baseline.work.store.log_artifact("run1", str(path), "extract")
    return refuses("artifact_invalid", 2, lambda top: baseline)(folder)


def baseline_refuses_a_feature_list_with_a_repeated_key(folder: Path) -> Problems:
    """A plain JSON reading would keep the second ``columns`` and monitor a feature set that the first one does not name."""
    baseline = Baseline(folder)
    path = folder / "feature_list.json"
    path.write_text('{"columns": ["other_feature"], ' + json.dumps(feature_document(baseline.columns)).removeprefix("{") + "\n")
    baseline.work.store.log_artifact("run1", str(path), "bundle")
    return refuses("artifact_invalid", 2, lambda top: baseline)(folder)


def baseline_round_trip(folder: Path) -> Problems:
    baseline = Baseline(folder)
    result = baseline.fetch()
    problems = []
    if hashlib.sha256((baseline.out / "reference.parquet").read_bytes()).hexdigest() != baseline.original:
        problems.append("the fetched matrix differs from the recorded one")
    if json.loads((baseline.out / "reference_manifest.json").read_text()) != baseline.manifest:
        problems.append("the manifest was changed on the way")
    if json.loads((baseline.out / "features.json").read_text()) != baseline.columns:
        problems.append("the feature list is not the model's columns")
    if (result.run_id, result.hai_type) != ("run1", "HAI_1"):
        problems.append(f"the result names {result.run_id} and {result.hai_type}")
    return problems


def baseline_rerun_changes_nothing(folder: Path) -> Problems:
    baseline = Baseline(folder)
    baseline.fetch()
    first = {path.name: path.read_bytes() for path in baseline.out.iterdir()}
    baseline.work.wipe_local_copies()
    baseline.fetch()
    second = {path.name: path.read_bytes() for path in baseline.out.iterdir()}
    return (
        []
        if first == second and sorted(first) == ["features.json", "reference.parquet", "reference_manifest.json"]
        else ["a rerun changed the files or left others"]
    )


def baseline_refuses_a_control_on_hold(folder: Path) -> Problems:
    """A Production model that lists a column of a control on hold, or of a control that is no predictor, is refused by name before its matrix is loaded. The
    parent of a sub-control on hold is a predictor and stays monitored."""
    dvc = importlib.import_module("scripts.training.dvc_baseline")
    problems = []
    for index, (name, control) in enumerate(
        (("c087_01__tot_dschrgs__number", "C087.01"), ("c109__bene_cc_bh_depress_v1_pct__number", "C109"), ("l005__value__number", "L005"))
    ):
        for kept in (None, ["f_num_a"], ["f_num_a", name]):
            top = folder / f"{index}_{len(kept or [])}"
            top.mkdir()
            baseline = Baseline(top, columns=["f_num_a", name], kept=kept)
            with mock.patch.object(dvc, "load", side_effect=AssertionError("the matrix was loaded")) as load:
                error = named_refusal(baseline)
            if error is None or (error.name, error.code) != ("artifact_invalid", 2) or control not in str(error) or load.called:
                problems.append(f"a list with {name} (kept {kept}) gave {error}, matrix loaded: {load.called}")
    top = folder / "parent"
    top.mkdir()
    columns = ["f_num_a", "c087__tot_dschrgs__number"]
    result = Baseline(top, columns=columns).fetch()
    return problems + ([] if result.features == columns else [f"the parent of a control on hold gave {result.features}"])


def baseline_monitors_the_kept_features(folder: Path) -> Problems:
    """A version that carries the kept list is monitored on exactly that list, in the stored order; the full list stays what serving reads."""
    kept = ["f_num_c", "f_num_a", "f_cat"]
    baseline = Baseline(folder, kept=kept)
    result = baseline.fetch()
    problems = [] if json.loads((baseline.out / "features.json").read_text()) == kept else ["features.json is not the kept list"]
    if result.features != kept:
        problems.append(f"the result names {result.features}, not the kept list")
    return problems


def baseline_without_the_kept_list_monitors_every_column(folder: Path) -> Problems:
    """The Production version 4 shape (no kept keys in feature_list.json): every column of the model's list is monitored, as before."""
    baseline = Baseline(folder)
    result = baseline.fetch()
    written = json.loads((baseline.out / "features.json").read_text())
    return [] if written == baseline.columns == result.features else [f"features.json is {written}, not the full list"]


def kept_list_feeds_the_check(with_kept: bool) -> Callable[[Path], Problems]:
    """A feature that is missing in the whole baseline matrix. With the kept list (training dropped it) the record does not name it at all; without the list
    the check excludes it and says so."""

    def case(folder: Path) -> Problems:
        baseline = Baseline(folder, kept=["f_num_a", "f_num_b", "f_num_c", "f_cat"] if with_kept else None, null_columns=("f_num_d",))
        baseline.fetch()
        current = folder / "current.parquet"
        drift_cases.write_matrix(current, 1200, "2022", (), (), None)
        manifest = folder / "current_manifest.json"
        manifest.write_text(json.dumps({"hai_type": "HAI_1", "population": "primary"}) + "\n")
        drift_cases.need_evidently()
        arguments = [
            f"--reference-matrix={baseline.out / 'reference.parquet'}",
            f"--reference-manifest={baseline.out / 'reference_manifest.json'}",
            f"--features={baseline.out / 'features.json'}",
            f"--current-matrix={current}",
            f"--current-manifest={manifest}",
            f"--run-id={drift_cases.RUN_ID}",
            f"--out={folder / 'record'}",
        ]
        done = run_command(EVIDENTLY_PROGRAM, ["-m", "monitoring.drift_check", *arguments], cwd=ROOT, timeout=600)
        if done.returncode:
            return [f"the check refused the reader's files (exit {done.returncode}): {(done.stdout + done.stderr)[:300]}"]
        record = drift_cases.read_record(folder / "record")
        named = {item["name"] for item in record["features"]}
        problems = [] if record["status"] == "checked" and named == {"f_num_a", "f_num_b", "f_num_c", "f_cat"} else [f"the record compares {sorted(named)}"]
        expected = [] if with_kept else [{"name": "f_num_d", "reason": "all_missing_in_reference"}]
        if record["excluded_features"] != expected:
            problems.append(f"excluded_features is {record['excluded_features']}, expected {expected}")
        if with_kept and "f_num_d" in json.dumps(record):
            problems.append("the record names a feature that the model dropped")
        return problems

    return case


def tampered_remote(folder: Path) -> Problems:
    baseline = Baseline(folder)
    for stored in baseline.work.remote.rglob("*"):
        if stored.is_file():
            stored.chmod(0o644)
            stored.write_bytes(b"not the matrix")
    drift_check = importlib.import_module("monitoring.drift_check")
    try:
        baseline.fetch()
    except drift_check.CheckError as error:
        return [] if "baseline_unloadable" in str(error) else [f"the error does not name baseline_unloadable: {str(error)[:300]}"]
    return ["a replaced remote object was accepted"]


def baseline_feeds_the_check(folder: Path) -> Problems:
    """The reader's files are exactly what the drift check takes: with a current matrix of the baseline's own last year, the check skips for no new window."""
    baseline = Baseline(folder)
    baseline.fetch()
    current = folder / "current.parquet"
    drift_cases.write_matrix(current, 1200, "2021", (), (), None)
    manifest = folder / "current_manifest.json"
    manifest.write_text(json.dumps({"hai_type": "HAI_1", "population": "primary"}) + "\n")
    arguments = [
        f"--reference-matrix={baseline.out / 'reference.parquet'}",
        f"--reference-manifest={baseline.out / 'reference_manifest.json'}",
        f"--features={baseline.out / 'features.json'}",
        f"--current-matrix={current}",
        f"--current-manifest={manifest}",
        f"--run-id={drift_cases.RUN_ID}",
        f"--out={folder / 'record'}",
    ]
    done = run_command(PYTHON, ["-m", "monitoring.drift_check", *arguments], cwd=ROOT, timeout=300)
    if done.returncode:
        return [f"the check refused the reader's files (exit {done.returncode}): {(done.stdout + done.stderr)[:300]}"]
    record = drift_cases.read_record(folder / "record")
    return (
        [] if (record["status"], record["skip_reason"]) == ("skipped", "no_new_window") else [f"unexpected record {record['status']} {record['skip_reason']}"]
    )


def baseline_cli_names_missing_mlflow(folder: Path) -> Problems:
    done = run_command(
        PYTHON, ["-m", "monitoring.baseline", "--hai-type=HAI_1", "--tracking-uri=file:///nonexistent", f"--out={folder / 'out'}"], cwd=ROOT, timeout=120
    )
    text = done.stdout + done.stderr
    problems = [] if done.returncode == 3 else [f"expected exit 3, got {done.returncode}: {text[:300]}"]
    if "dependency_missing" not in text or "mlflow" not in text.lower():
        problems.append(f"the message does not name the missing package: {text[:300]}")
    return problems


class Current:
    """The training extract cases' synthetic publication: three hospitals, windows 2024 to 2026, hospitals 1 and 2 in the primary population."""

    def __init__(self, top: Path) -> None:
        self.root = top / "root"
        self.root.mkdir()
        lane_b_cases.fixture(self.root)
        self.reader = lane_b_cases.SyntheticReader(self.root)
        self.out = top / "current_out"

    def build(self, **changes: Any) -> Any:
        current_window = importlib.import_module("monitoring.current_window")
        settings: dict[str, Any] = {
            "features_run": "latest",
            "population": "primary",
            "hai_type": "HAI_1",
            "newest_window_year": 2024,
            "features": ["c001__score__number", "state_code"],
            "out": self.out,
        }
        return current_window.build(self.root, self.reader, **{**settings, **changes})

    def rows(self) -> list[tuple[Any, ...]]:
        return duckdb.read_parquet(str(self.out / "current.parquet")).order("spine_key").fetchall()


def current_after_the_baseline(folder: Path) -> Problems:
    current = Current(folder)
    current.build()
    rows = current.rows()
    names = duckdb.read_parquet(str(current.out / "current.parquet")).columns
    manifest = json.loads((current.out / "current_manifest.json").read_text())
    problems = []
    if sorted(names) != sorted(["spine_key", "window_year", "c001__score__number", "state_code"]):
        problems.append(f"the columns are {names}")
    if sorted(row[names.index("spine_key")] for row in rows) != ["000001:2025", "000001:2026", "000002:2025", "000002:2026"]:
        problems.append(f"the rows are {[row[names.index('spine_key')] for row in rows]}")
    if (manifest.get("hai_type"), manifest.get("population"), manifest.get("publication_run_id"), manifest.get("row_count")) != (
        "HAI_1",
        "primary",
        lane_b_cases.PUBLICATION,
        4,
    ):
        problems.append(f"the manifest is {manifest}")
    return problems


def current_follows_the_population(folder: Path) -> Problems:
    current = Current(folder)
    current.build(population="sensitivity")
    return [] if len(current.rows()) == 6 else [f"the sensitivity population gave {len(current.rows())} rows, expected 6"]


def current_keeps_windows_without_a_label(folder: Path) -> Problems:
    """The first synthetic row has no published SIR. The training extract drops it, the drift reader must keep it."""
    current = Current(folder)
    current.build(newest_window_year=2023)
    keys = [row[duckdb.read_parquet(str(current.out / "current.parquet")).columns.index("spine_key")] for row in current.rows()]
    return [] if "000001:2024" in keys and len(keys) == 6 else [f"windows without a label were dropped: {keys}"]


def current_refuses_an_empty_spine(folder: Path) -> Problems:
    """The population spine of the publication comes back without a row. That does not say that there is no new window."""
    drift_check = importlib.import_module("monitoring.drift_check")
    current = Current(folder)
    try:
        with mock.patch.object(current.reader, "scan", return_value=[]):
            current.build()
    except drift_check.CheckError as error:
        return [] if error.name == "spine_invalid" and not current.out.exists() else [f"unexpected refusal: {error}"]
    return ["an empty spine was read as no new window"]


def current_no_new_window(folder: Path) -> Problems:
    current = Current(folder)
    current.build(newest_window_year=2026)
    manifest = json.loads((current.out / "current_manifest.json").read_text())
    return [] if manifest["row_count"] == 0 and current.rows() == [] else ["a baseline at the newest year left rows or no manifest"]


def current_refuses(name: str, **changes: Any) -> Callable[[Path], Problems]:
    def case(folder: Path) -> Problems:
        drift_check = importlib.import_module("monitoring.drift_check")
        current = Current(folder)
        try:
            current.build(**changes)
        except drift_check.CheckError as error:
            problems = [] if name in str(error) else [f"the error does not name {name}: {str(error)[:300]}"]
        else:
            problems = [f"no CheckError; expected one naming {name}"]
        if current.out.exists() and any(current.out.iterdir()):
            problems.append("a refused build left files")
        return problems

    return case


def current_refuses_another_publication(folder: Path) -> Problems:
    drift_check = importlib.import_module("monitoring.drift_check")
    current = Current(folder)
    original = current.reader.historical

    def other(references: Any, run: str) -> Any:
        return SimpleNamespace(**{**vars(original(references, run)), "publication": SimpleNamespace(run_id="other")})

    try:
        with mock.patch.object(current.reader, "historical", side_effect=other):
            current.build()
    except drift_check.CheckError as error:
        return [] if "publication_mismatch" in str(error) else [f"the error does not name publication_mismatch: {str(error)[:300]}"]
    return ["a historical result of another publication was accepted"]


def current_rerun_changes_nothing(folder: Path) -> Problems:
    current = Current(folder)
    current.build()
    first = ((current.out / "current_manifest.json").read_bytes(), current.rows())
    current.build()
    second = ((current.out / "current_manifest.json").read_bytes(), current.rows())
    return (
        []
        if first == second and sorted(path.name for path in current.out.iterdir()) == ["current.parquet", "current_manifest.json"]
        else ["a rerun changed the output"]
    )


def current_cli_names_missing_packages(folder: Path) -> Problems:
    features = folder / "features.json"
    features.write_text(json.dumps(["c001__score__number"]) + "\n")
    arguments = [
        "--hai-type=HAI_1",
        "--population=primary",
        "--features-run=latest",
        "--newest-window-year=2024",
        f"--features={features}",
        f"--out={folder / 'out'}",
    ]
    done = run_command(PYTHON, ["-m", "monitoring.current_window", *arguments], cwd=ROOT, timeout=120)
    text = done.stdout + done.stderr
    problems = [] if done.returncode == 3 else [f"expected exit 3, got {done.returncode}: {text[:300]}"]
    if "dependency_missing" not in text:
        problems.append(f"the message does not name the missing dependency: {text[:300]}")
    return problems


def cases() -> list[tuple[str, Callable[[Path], Problems]]]:
    return [
        ("baseline_round_trip", baseline_round_trip),
        ("baseline_rerun_changes_nothing", baseline_rerun_changes_nothing),
        ("baseline_files_feed_the_check", baseline_feeds_the_check),
        ("baseline_refuses_a_missing_production_alias", refuses("no_production_model", 4, lambda top: Baseline(top, alias=False))),
        ("baseline_refuses_a_model_without_features", refuses("no_features", 4, lambda top: Baseline(top, columns=[]))),
        ("baseline_refuses_missing_artifacts", refuses("artifact_missing", 2, lambda top: Baseline(top, artifacts=False))),
        ("baseline_read_error_is_not_a_missing_artifact", baseline_read_error_is_not_a_missing_artifact),
        ("baseline_failed_download_with_an_empty_listing_is_a_failed_read", baseline_failed_download_with_an_empty_listing_is_a_failed_read),
        ("baseline_pull_that_leaves_no_file_is_a_failed_read", baseline_pull_that_leaves_no_file_is_a_failed_read),
        ("baseline_manifest_that_breaks_its_contract_is_refused", baseline_manifest_that_breaks_its_contract_is_refused),
        ("manifest_rules_follow_the_contract", manifest_rules_follow_the_contract),
        ("baseline_absent_artifact_is_refused_through_the_client", baseline_absent_artifact_is_refused_through_the_client),
        ("baseline_remote_that_does_not_answer_is_not_a_damaged_baseline", baseline_remote_that_does_not_answer_is_not_a_damaged_baseline),
        ("baseline_changed_schema_needs_no_other_read", baseline_changed_schema_needs_no_other_read),
        ("baseline_deadline_is_not_a_missing_artifact", baseline_deadline_is_not_a_missing_artifact),
        ("baseline_refuses_an_artifact_that_is_not_an_object", baseline_refuses_an_artifact_that_is_not_an_object),
        ("baseline_refuses_a_feature_list_with_a_repeated_key", baseline_refuses_a_feature_list_with_a_repeated_key),
        (
            "baseline_refuses_a_manifest_of_another_type",
            refuses("manifest_invalid", 2, lambda top: Baseline(top, manifest=manifest_document(hai_type="HAI_2"))),
        ),
        (
            "baseline_refuses_a_manifest_without_a_window",
            refuses("manifest_invalid", 2, lambda top: Baseline(top, manifest=manifest_document(newest_window_year=None))),
        ),
        ("baseline_refuses_a_tampered_remote", tampered_remote),
        ("baseline_refuses_a_control_on_hold", baseline_refuses_a_control_on_hold),
        ("baseline_monitors_the_kept_features", baseline_monitors_the_kept_features),
        ("baseline_without_the_kept_list_monitors_every_column", baseline_without_the_kept_list_monitors_every_column),
        ("baseline_kept_list_leaves_a_dropped_feature_out_of_the_record", kept_list_feeds_the_check(True)),
        ("baseline_without_the_kept_list_excludes_in_the_record", kept_list_feeds_the_check(False)),
        ("baseline_refuses_a_kept_list_that_is_not_a_list", refuses("artifact_invalid", 2, lambda top: Baseline(top, kept="f_num_a"))),
        ("baseline_refuses_a_kept_column_the_model_does_not_list", refuses("artifact_invalid", 2, lambda top: Baseline(top, kept=["f_num_a", "f_absent"]))),
        ("baseline_refuses_a_kept_list_with_a_repeat", refuses("artifact_invalid", 2, lambda top: Baseline(top, kept=["f_num_a", "f_num_a"]))),
        ("baseline_refuses_a_kept_list_with_an_empty_name", refuses("artifact_invalid", 2, lambda top: Baseline(top, kept=["f_num_a", ""]))),
        ("baseline_with_an_empty_kept_list_has_nothing_to_monitor", refuses("no_features", 4, lambda top: Baseline(top, kept=[]))),
        ("baseline_cli_names_missing_mlflow", baseline_cli_names_missing_mlflow),
        ("current_rows_after_the_baseline", current_after_the_baseline),
        ("current_follows_the_population", current_follows_the_population),
        ("current_keeps_windows_without_a_label", current_keeps_windows_without_a_label),
        ("current_refuses_an_empty_spine", current_refuses_an_empty_spine),
        ("current_with_no_new_window", current_no_new_window),
        ("current_refuses_an_unknown_feature", current_refuses("feature_unknown", features=["c001__score__number", "not_a_column"])),
        ("current_refuses_an_unknown_population", current_refuses("population_invalid", population="other")),
        ("current_refuses_another_publication", current_refuses_another_publication),
        ("current_rerun_changes_nothing", current_rerun_changes_nothing),
        ("current_cli_names_missing_packages", current_cli_names_missing_packages),
    ]
