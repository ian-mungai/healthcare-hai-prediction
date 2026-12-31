"""Adversarial offline scenarios for the independent redownload review findings."""

import http.client
import importlib.util
import io
import json
import linecache
import sys
import urllib.error
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

from scripts.acquisition import api_keys, bls_api_transport, publisher_run
from scripts.acquisition import redownload as harness
from scripts.acquisition.s3_store import encoded_json
from scripts.acquisition.source_registry import RegistryError, read_json, require
from scripts.acquisition.tests.test_s3_store import FakeS3, key_reader
from scripts.process import run_command


class StateCloud:
    """The two S3 calls the task's save and restore make, over a dict. Real AWS is never reached."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_object(self, **arguments: Any) -> dict:
        require(arguments["Key"] not in self.objects, "A state is created once")
        self.objects[arguments["Key"]] = arguments["Body"]
        return {"VersionId": "v1"}

    def list_objects_v2(self, **arguments: Any) -> dict:
        return {"Contents": [{"Key": key} for key in sorted(self.objects) if key.startswith(arguments["Prefix"])], "IsTruncated": False}

    def get_object(self, **arguments: Any) -> dict:
        return {"Body": io.BytesIO(self.objects[arguments["Key"]])}


# Loads the runner, every collector module and, with the runner's own function, the plan loader of every collector mode. Then loads every project module that
# a loaded file imports, also later inside a function, until nothing new is loaded. Prints the project files that are then loaded.
LOADED_CODE = """
import ast, importlib, importlib.util, sys
from pathlib import Path
root = Path.cwd().resolve()
def loaded():
    held = {name: getattr(module, "__file__", None) for name, module in list(sys.modules.items()) if name.partition(".")[0] in ("orchestration", "scripts")}
    return {name: Path(file).resolve() for name, file in held.items() if file}
def later(name, file):
    package = name if file.name == "__init__.py" else name.rpartition(".")[0]
    for node in ast.walk(ast.parse(file.read_bytes())):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = importlib.util.resolve_name("." * node.level + (node.module or ""), package) if node.level else node.module
            yield base
            yield from (f"{base}.{alias.name}" for alias in node.names if importlib.util.find_spec(base).submodule_search_locations is not None)
runner = importlib.import_module("scripts.acquisition.redownload")
for mode in (*runner.PLANNED, "mmd_api"):
    runner.plan_loader(mode)
names = {runner.__name__}
names |= {f"scripts.acquisition.{path.stem}" for path in Path("scripts/acquisition").glob("*.py") if path.stem.startswith(("collect_", "store_"))}
done = set()
while names:
    for name in sorted(names):
        if importlib.util.find_spec(name):
            importlib.import_module(name)
    done |= names
    names = {found for name, file in loaded().items() for found in later(name, file) if found.partition(".")[0] in ("orchestration", "scripts")} - done
print("\\n".join(sorted(str(file.relative_to(root)) for file in loaded().values())))
"""
TASK_SETTINGS = {
    "DATA_BUCKET_NAME": "example-project-data-dev",
    "DATA_KEY_ARN": "arn:aws:kms:us-west-2:" + "2" * 12 + ":key/00000000-0000-0000-0000-000000000000",
    "EXPECTED_ACCOUNT_ID": "2" * 12,
    "PUBLISHER_QUEUE_SHA256": "a" * 64,
}


def approve_fixture(run: Any) -> None:
    """A synthetic review record exists only inside this scenario's temporary base."""
    controls = harness.runtime_controls(run)
    run.queue_path.with_name("controls.json").write_bytes(encoded_json(controls))
    run.queue_path.with_name("independent_review.json").write_bytes(
        encoded_json({"status": "passed", "reviewer": "synthetic E2E fixture", "reviewed_controls_sha256": harness.digest(encoded_json(controls))})
    )


def exercise(scenario: Any, root: Path, fixture_type: Any, web_type: Any) -> None:
    """Use real harness dispatch and real request boundaries with fake publisher responses."""

    def build(label: str) -> tuple[Any, dict, Any]:
        base = root / label
        base.mkdir()
        fixture, web = fixture_type(base), web_type()
        unit = fixture.stored("ALPHA", "a.csv", b"a\n1\n")
        queue = fixture.freeze()
        run = harness.Run(queue, base / "data/redownload_checks/run", base=base, opener=web, sleep=lambda _n: None)
        approve_fixture(run)
        return run, unit, web

    def gate() -> None:
        run, unit, web = build("gate")
        run.queue_path.with_name("independent_review.json").write_bytes(encoded_json({"status": "failed"}))
        web.serve(unit["url"], (200, b"a\n1\n"))
        try:
            harness.execute(run)
        except ValueError:
            require(not web.requests and not run.state_root.exists(), "Rejected review created state or sent a request")
            return
        raise ValueError("Failed independent review was accepted")

    scenario("failed_independent_review_blocks_generic_file_before_state_or_network", gate)

    def stale() -> None:
        run, _unit, _web = build("stale")
        control = run.queue_path.with_name("controls.json")
        document = read_json(control)
        document["queue_sha256"] = "changed"
        control.write_bytes(encoded_json(document))
        harness.execute(run)

    scenario("changed_execution_controls_refuse_before_dispatch", stale, "Execution controls changed")

    def code_versions_bound() -> None:
        run, _unit, _web = build("code_versions_bound")
        listed = run.base / "config/acquisition/fixture_code_versions.json"
        listed.parent.mkdir(parents=True, exist_ok=True)
        listed.write_bytes(encoded_json({"versions": [{"code_sha256": {"scripts/x.py": "0" * 64}}]}))
        harness.execute(run)

    scenario("changed_code_version_list_refuses_before_dispatch", code_versions_bound, "Execution controls changed")

    def isolation() -> None:
        run, _unit, web = build("isolation")
        run.state_root = run.base / "stored"
        try:
            harness.execute(run)
        except ValueError:
            require(not web.requests, "Old root contacted publisher")
            return
        raise ValueError("Old collection root accepted")

    scenario("old_collection_root_is_rejected", isolation)

    def symlink() -> None:
        run, _unit, web = build("symlink")
        run.state_root.mkdir(parents=True)
        (run.state_root / "files").symlink_to(run.base / "stored", target_is_directory=True)
        try:
            harness.execute(run)
        except ValueError:
            require(not web.requests, "Symlinked root contacted publisher")
            return
        raise ValueError("Symlinked staging directory accepted")

    scenario("symlinked_staging_directory_is_rejected", symlink)

    def duplicate_zip() -> None:
        path = root / "duplicate.zip"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("data.csv", b"changed")
            archive.writestr("data.csv", b"expected")
        harness.archive_members(path)

    scenario("duplicate_zip_member_cannot_hide_changed_content", duplicate_zip, "Duplicate ZIP member")

    def expanded_zip() -> None:
        path = root / "expanded.zip"
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", b"x" * 4096)
        harness.archive_members(path, expanded_cap=100)

    scenario("zip_expansion_is_bounded_before_reading", expanded_zip, "ZIP expansion budget")

    def quota_retry() -> None:
        from scripts.acquisition import redownload_controls as controls

        run, unit, _web = build("quota")
        old = run.base / "old"
        (old / "requests").mkdir(parents=True)
        for index in range(449):
            (old / "requests" / f"{index:06}.json").write_bytes(encoded_json({"reserved_at_utc": datetime.now(UTC).isoformat()}))
        guard = controls.Boundary(run.state_root, run.base, unit["snapshot_id"], run.byte_cap)
        calls: list[int] = []

        def request(*_args: Any) -> bytes:
            calls.append(1)
            raise bls_api_transport.RetryableRequest("synthetic transient failure")

        with controls.active(guard), patch.object(bls_api_transport, "collection_lock"):
            try:
                bls_api_transport.fetch(
                    {"endpoint": unit["url"], "request_limit_24h": 450, "request_spacing_seconds": 0},
                    {"id": "batch", "series_ids": [], "start_year": 2000, "end_year": 2000},
                    run.state_root / "collectors/bls",
                    True,
                    FakeS3(),
                    request,
                    sleep=lambda _n: None,
                )
            except (controls.Pause, bls_api_transport.QuotaPause):
                require(len(calls) == 1, "Combined quota allowed request 451")
                return
        raise ValueError("Quota was not stopped")

    scenario("real_bls_fetch_at_449_does_not_send_its_retry", quota_retry)

    def durable_attempts() -> None:
        from scripts.acquisition import redownload_controls as controls

        run, unit, _web = build("attempts")
        guard = controls.Boundary(run.state_root, run.base, unit["snapshot_id"], run.byte_cap)
        guard.attempt("primary")
        guard.attempt("primary")
        controls.Boundary(run.state_root, run.base, unit["snapshot_id"], run.byte_cap).attempt("primary")

    scenario("interrupted_attempts_remain_charged_on_restart", durable_attempts, "Attempt budget exhausted")

    def bytes_on_crash() -> None:
        from scripts.acquisition import redownload_controls as controls

        run, unit, _web = build("bytes")
        guard = controls.Boundary(run.state_root, run.base, unit["snapshot_id"], 10)
        guard.allocate(8, "read")
        controls.Boundary(run.state_root, run.base, unit["snapshot_id"], 10).allocate(3, "read")

    scenario("interrupted_byte_reservations_remain_charged_on_restart", bytes_on_crash, "Byte cap would be exceeded")

    marker = "synthetic-private-value"
    credential_forms = [
        f"Authorization: Bearer {marker}",
        f"Authorization: Basic {marker}",
        f'{{"registrationkey": "{marker}"}}',
        f"password: {marker}",
        f'api_key="{marker}"',
        f"api_key='{marker}'",
        f"https://synthetic-user:{marker}@example.invalid/x",
        f"https://example.invalid/x?signature={marker}",
        f"token={marker}",
        f'{{"access_token": "{marker}"}}',
        f"{{'refresh_token': '{marker}'}}",
        f"SecretAccessKey: {marker}",
        f'{{"password": "before\\"{marker}"}}',
        f'api_key="before\\"{marker}"',
        f"https://example.invalid/callback#access_token={marker}",
    ]
    person = "synthetic-person"
    home_forms = [
        f"/Users/{person}/private",
        f"/home/{person}/private",
        str(Path.home()),
        f"C:\\Users\\{person}\\private",
        f"C:\\users\\{person}\\private",
        f"c:/Users/{person}/private",
        f"C:\\USERS\\{person}",
    ]

    def persisted_text(run: Any) -> str:
        """Every file the harness wrote under its state root, so no artifact escapes inspection."""
        return "\n".join(path.read_text(errors="ignore") for path in sorted(run.state_root.rglob("*")) if path.is_file())

    def no_exception_text() -> None:
        run, unit, _web = build("exceptions")

        def adapter(*_args: Any) -> Path:
            raise ValueError(" ".join(credential_forms + home_forms))

        result = harness.collector_unit(unit, run, adapter)
        require(result["reason"] == "collector_validation_failed", "Free-form exception leaked into outcome")
        require(marker not in json.dumps(result), "Synthetic secret leaked into the outcome")
        text = persisted_text(run)
        require(marker not in text, "Synthetic secret persisted in a state-root file")
        require(not any(home in text for home in home_forms), "Home path persisted in a state-root file")

    scenario("collector_exceptions_store_only_fixed_public_error_codes", no_exception_text)

    this_file = str(Path(__file__).resolve().relative_to(harness.REPO_ROOT.resolve()))

    def diagnostics_of(run: Any, unit: dict) -> list[dict]:
        return [read_json(path) for path in sorted((run.state_root / "private" / "diagnostics").glob(f"{unit['snapshot_id']}__*.json"))]

    def private_diagnostic() -> None:
        run, unit, _web = build("diagnostics")
        harness.review_gate(run)
        folder = run.state_root / "private" / "diagnostics"
        for number, form in enumerate([*credential_forms, *home_forms], 1):
            raised_at: list[int] = []

            def adapter(*_args: Any, form: str = form, raised_at: list[int] = raised_at) -> Path:
                raised_at.append(sys._getframe().f_lineno + 1)
                raise RegistryError(f"MMD code binding is incomplete {form}")

            result = harness.collector_unit(unit, run, adapter)
            require(
                result == {"attempts": 1, "outcome": "blocked", "reason": "collector_validation_failed", "error_category": "registry_contract"},
                f"Outcome fields differ: {result}",
            )
            found = sorted(folder.glob(f"{unit['snapshot_id']}__*.json"))
            require(len(found) == number and all(path.stat().st_mode & 0o077 == 0 for path in found), "Diagnostic missing or readable by others")
            text = found[-1].read_text()
            require(marker not in text, f"Diagnostic kept a credential (form {number})")
            require(person not in text and str(Path.home()) not in text, f"Diagnostic kept a home path (form {number})")
            diagnostic = read_json(found[-1])
            require(
                set(diagnostic) == {"error_categories", "frames", "unverified_frames"} and diagnostic["error_categories"] == ["registry_contract"],
                f"Diagnostic shape differs: {sorted(diagnostic)}",
            )
            require(all(set(frame) == {"file", "first_line", "last_line"} for frame in diagnostic["frames"]), "Diagnostic frame keeps more than a location")
            reviewed = harness.runtime_controls(run)["code_sha256"]
            require(all(frame["file"] in reviewed for frame in diagnostic["frames"]), "Diagnostic frame names a file outside the reviewed snapshot")
            sites = [frame for frame in diagnostic["frames"] if frame["file"] == this_file and frame["first_line"] == raised_at[-1]]
            require(len(sites) == 1, "Diagnostic lost the raising code location")
        require(marker not in persisted_text(run) and person not in persisted_text(run), "Synthetic secret or home path persisted in a state-root file")
        retention = read_json(run.state_root / "private_retention.json")
        listed = {item["path"] for item in retention["files"]}
        expected = {str(path.relative_to(run.state_root)) for path in folder.glob("*.json")}
        require("private/diagnostics" in retention["originals"] and expected <= listed, "Diagnostics missing from the retention record")

        def chained(*_args: Any) -> Path:
            secret = f"password={marker}"
            try:
                raise KeyError(secret)
            except KeyError as cause:
                raise ValueError(secret) from cause

        harness.collector_unit(unit, run, chained)
        latest = diagnostics_of(run, unit)[-1]
        require(latest["error_categories"] == ["validation", "missing_key"] and marker not in json.dumps(latest), "Cause chain differs or kept a secret")

    scenario("collector_exception_diagnostic_keeps_only_categories_and_reviewed_locations", private_diagnostic)

    def runtime_strings() -> None:
        run, unit, _web = build("runtime_strings")
        harness.review_gate(run)
        named = type(marker, (ValueError,), {})

        def adapter(*_args: Any) -> Path:
            raise named("ignored")

        adapter.__code__ = adapter.__code__.replace(co_name=marker)
        source = str(Path(__file__).resolve())
        saved = linecache.cache.get(source)
        lines = [f"{marker}\n"] * 5000
        linecache.cache[source] = (len("".join(lines)), None, lines, source)
        try:
            result = harness.collector_unit(unit, run, adapter)
        finally:
            if saved is None:
                linecache.cache.pop(source, None)
            else:
                linecache.cache[source] = saved
        require(result.get("error_category") == "validation" and "error_type" not in result, f"Outcome category differs: {result}")
        require(marker not in json.dumps(result) and marker not in persisted_text(run), "A run-time string persisted in a state-root file")
        require(diagnostics_of(run, unit)[-1]["error_categories"] == ["validation"], "Dynamically named subclass did not map to its base category")

        class Unlisted(Exception):
            pass

        def unlisted(*_args: Any) -> Path:
            raise KeyError("x") from Unlisted(marker)

        harness.collector_unit(unit, run, unlisted)
        require(diagnostics_of(run, unit)[-1]["error_categories"] == ["missing_key", "other"], "Unlisted exception class did not map to the constant category")

    scenario("runtime_source_function_and_class_names_never_persist", runtime_strings)

    def transport_names() -> None:
        cases = [
            ("os", OSError, "OSError", 1),
            ("refused", ConnectionRefusedError, "OSError", 1),
            # The downloader reads an HTTPError as a response; one with no body fails the response checks.
            ("http", urllib.error.HTTPError, "CaptureError", 1),
            ("url", urllib.error.URLError, "URLError", 2),
            ("timeout", TimeoutError, "TimeoutError", 2),
            ("reset", ConnectionResetError, "ConnectionResetError", 2),
        ]
        for label, base_type, code, attempts in cases:
            run, unit, web = build(f"transport_{label}")
            named = type(marker, (base_type,), {})
            error = named("https://x.example", 599, "x", None, None) if base_type is urllib.error.HTTPError else named("x")

            def raising(request: Any, timeout: float, error: BaseException = error, web: Any = web) -> Any:
                web.requests.append(request.full_url)
                raise error

            web.open = raising
            harness.execute(run)
            result = harness.outcome(run, unit["snapshot_id"]) or {}
            require(result.get("reason") == code and result.get("attempts") == attempts, f"Transport outcome differs for {label}: {result}")
            failures = {read_json(path)["failure"] for path in run.state_root.rglob("transport.json")}
            require(failures == {code}, f"transport.json failure differs for {label}: {failures}")
            require(marker not in persisted_text(run), f"A run-time class name persisted in a state-root file ({label})")
        run, unit, _web = build("transport_unknown")
        forged = type("Download", (), {"complete": False, "failure": marker, "sha256": "0" * 64, "byte_count": 0, "path": run.state_root / "x"})()
        result = harness.compare_download(forged, 1, "0" * 64, run)
        require(result["reason"] == "unrecognised_failure", f"Unknown failure code reached the outcome: {result}")

    scenario("generic_download_exceptions_store_only_fixed_failure_codes", transport_names)

    def unverified_frames() -> None:
        run, unit, _web = build("unverified_frames")

        def adapter(*_args: Any) -> Path:
            raise RegistryError("x")

        harness.collector_unit(unit, run, adapter)
        first = diagnostics_of(run, unit)[-1]
        require(not first["frames"] and first["unverified_frames"] > 0, "Frames were kept without a reviewed snapshot")
        harness.review_gate(run)
        run.cache["controls"] = run.cache["controls"] | {"code_sha256": run.cache["controls"]["code_sha256"] | {this_file: "0" * 64}}
        harness.collector_unit(unit, run, adapter)
        changed = diagnostics_of(run, unit)[-1]
        require(
            all(frame["file"] != this_file for frame in changed["frames"]) and changed["unverified_frames"] > 0,
            "A file whose bytes differ from review was kept",
        )
        outside = root / "unverified_frames" / "scripts" / "outside.py"
        outside.parent.mkdir(parents=True)
        outside.write_text("def fail():\n    raise ValueError('x')\n")
        spec = importlib.util.spec_from_file_location("synthetic_outside", outside)
        if spec is None or spec.loader is None:
            raise ValueError("Synthetic module did not load")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        outside.write_text(f"def fail():\n    raise ValueError('{marker}')\n")
        harness.collector_unit(unit, run, lambda *_args: module.fail())
        latest = diagnostics_of(run, unit)[-1]
        require(all(frame["file"] in run.cache["controls"]["code_sha256"] for frame in latest["frames"]), "A file outside the reviewed snapshot was kept")
        require(marker not in persisted_text(run) and "outside.py" not in persisted_text(run), "Text from a file outside review persisted")

    scenario("frames_outside_or_changed_since_review_are_only_counted", unverified_frames)

    def receipt_reference() -> None:
        run, unit, _web = build("receipt_reference")
        stored = read_json(run.base / unit["receipt"])

        def inside(*_args: Any) -> Path:
            path = run.state_root / "collectors" / "x" / "receipt.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(encoded_json({"artifacts": stored["artifacts"]}))
            return path

        result = harness.collector_unit(unit, run, inside)
        require(result["fresh_receipt"] == "collectors/x/receipt.json", f"Receipt reference is not state-root relative: {result['fresh_receipt']}")

        def outside(*_args: Any) -> Path:
            path = run.base / "elsewhere" / "receipt.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(encoded_json({"artifacts": stored["artifacts"]}))
            return path

        try:
            harness.collector_unit(unit, run, outside)
        except ValueError:
            return
        raise ValueError("A receipt outside the state root was accepted")

    scenario("fresh_receipt_references_are_state_root_relative", receipt_reference)

    def run_records() -> None:
        repo = harness.REPO_ROOT
        run1 = harness.Run(repo / "data/redownload_checks/20260929/queue.json", repo / "data/redownload_checks/20260929/run", base=repo)
        run2 = harness.Run(repo / "data/redownload_checks/20261001/queue.json", repo / "data/redownload_checks/20261001/run", base=repo)
        synthetic, _unit, _web = build("run_records")
        records = getattr(harness, "run_records", None)
        if records is None:
            raise ValueError("The harness has no per-run controls and review paths")
        require(
            records(run1) == (run1.queue_path.with_name("controls.json"), repo / "data/acquisition_planning/full_redownload_20260929/independent_review.json"),
            "Run 1 records moved",
        )
        require(
            records(run2) == (run2.queue_path.with_name("controls.json"), run2.queue_path.with_name("independent_review.json")),
            "Run 2 does not use its own records",
        )
        require(records(synthetic)[1] == synthetic.queue_path.with_name("independent_review.json"), "Synthetic review path changed")
        require(records(run2)[1] != records(run1)[1], "Run 2 would inherit run 1's review")

    scenario("each_run_reads_its_own_controls_and_review", run_records)

    def scoped(label: str) -> tuple[Any, dict, dict, Any]:
        """Two sources in the queue; the run's scope file approves only ALPHA (failure modes 52-54)."""
        base = root / label
        base.mkdir()
        fixture, web = fixture_type(base), web_type()
        alpha = fixture.stored("ALPHA", "a.csv", b"a\n1\n")
        beta = fixture.stored("BETA", "b.csv", b"b\n1\n")
        queue = fixture.freeze()
        queue.with_name("scope.json").write_bytes(encoded_json({"sources": ["ALPHA"]}))
        run = harness.Run(queue, base / "data/redownload_checks/run", base=base, opener=web, sleep=lambda _n: None)
        approve_fixture(run)
        web.serve(alpha["url"], (200, b"a\n1\n"))
        web.serve(beta["url"], (200, b"b\n1\n"))
        return run, alpha, beta, web

    def scope_default() -> None:
        run, alpha, beta, web = scoped("scope_default")
        require(harness.runtime_controls(run).get("scope_sources") == ["ALPHA"], "Scope is not bound into the controls")
        preview = harness.execute(run, allow_network=False)
        require(preview.get("planned") == 1, f"Dry run ignores the scope: {preview}")
        harness.execute(run)
        require(web.requests == [alpha["url"]] and harness.outcome(run, beta["snapshot_id"]) is None, f"Out-of-scope source dispatched: {web.requests}")

    scenario("run_scope_is_the_default_selection_for_dispatch_and_preview", scope_default)

    def scope_refusal() -> None:
        run, _alpha, _beta, web = scoped("scope_refusal")
        try:
            harness.execute(run, sources={"BETA"})
        except ValueError:
            require(not web.requests and not run.state_root.exists(), "Refused selection created state or sent a request")
            return
        raise ValueError("A source outside the approved scope was accepted")

    scenario("source_outside_the_run_scope_is_refused_before_state_or_network", scope_refusal)

    def scope_changed() -> None:
        run, _alpha, _beta, _web = scoped("scope_changed")
        run.queue_path.with_name("scope.json").write_bytes(encoded_json({"sources": ["ALPHA", "BETA"]}))
        harness.execute(run)

    scenario("scope_changed_after_review_is_refused", scope_changed, "Execution controls changed")

    def transient_scope(pilot: bool) -> None:
        run, alpha, beta, web = scoped(f"transient_scope_{'pilot' if pilot else 'full'}")
        scope_file = run.queue_path.with_name("scope.json")
        scope_file.write_bytes(encoded_json({"sources": ["ALPHA", "BETA"]}))
        original = harness.review_gate

        def gate_after_restore(gated: Any) -> str:
            scope_file.write_bytes(encoded_json({"sources": ["ALPHA"]}))
            return original(gated)

        with patch.object(harness, "review_gate", gate_after_restore):
            harness.execute(run, pilot=pilot)
        require(web.requests == [alpha["url"]] and harness.outcome(run, beta["snapshot_id"]) is None, f"Transient scope widened dispatch: {web.requests}")

    scenario("transient_scope_expansion_cannot_widen_full_dispatch", lambda: transient_scope(False))
    scenario("transient_scope_expansion_cannot_widen_pilot_dispatch", lambda: transient_scope(True))

    def preview_scope() -> None:
        run, _alpha, _beta, _web = scoped("preview_scope")
        scope_file = run.queue_path.with_name("scope.json")
        refused = 0
        for change in ("expand", "delete"):
            if change == "expand":
                scope_file.write_bytes(encoded_json({"sources": ["ALPHA", "BETA"]}))
            else:
                scope_file.unlink()
            try:
                harness.execute(run, allow_network=False)
            except ValueError:
                refused += 1
        require(refused == 2, f"A preview accepted a scope that differs from the frozen controls ({refused} of 2 refused)")

    scenario("preview_refuses_a_scope_that_differs_from_the_frozen_controls", preview_scope)

    def caller_widens(pilot: bool) -> None:
        run, alpha, beta, web = scoped(f"caller_widens_{'pilot' if pilot else 'full'}")
        chosen = {"ALPHA"}

        def widen(_event: dict) -> None:
            chosen.add("BETA")

        chosen.add("ALPHA")
        harness.execute(run, pilot=pilot, sources=chosen, log=widen)
        harness.execute(run, pilot=pilot, sources={"ALPHA"})
        require(web.requests == [alpha["url"]] and harness.outcome(run, beta["snapshot_id"]) is None, f"A widened caller list dispatched: {web.requests}")

    scenario("caller_widened_list_cannot_dispatch_in_full_run", lambda: caller_widens(False))
    scenario("caller_widened_list_cannot_dispatch_in_pilot", lambda: caller_widens(True))

    def resume_scope() -> None:
        run, _alpha, beta, _web = scoped("resume_scope")
        harness.execute(run)
        record = {"snapshot_id": beta["snapshot_id"], "source_id": "BETA", "outcome": "changed_needs_review"}
        (run.state_root / "outcomes" / f"{beta['snapshot_id']}.json").write_bytes(encoded_json(record))
        try:
            harness.resume_source(run, "BETA", "synthetic decision")
        except ValueError:
            require(not list((run.state_root / "resumes").glob("BETA__*.json")), "A refused resume still wrote a record")
            return
        raise ValueError("Resume accepted a source outside the reviewed scope")

    scenario("resume_refuses_a_source_outside_the_reviewed_scope", resume_scope)

    def report_binding() -> None:
        run, _alpha, _beta, _web = scoped("report_binding")
        harness.execute(run)
        second_queue = run.queue_path.parent / "second" / "queue.json"
        second_queue.parent.mkdir()
        for name in ("queue.json", "queue.lock.json", "scope.json"):
            second_queue.with_name(name).write_bytes(run.queue_path.with_name(name).read_bytes())
        second = harness.Run(second_queue, run.base / "data/redownload_checks/second_run", base=run.base, opener=run.opener, sleep=lambda _n: None)
        approve_fixture(second)
        before = sorted(path.relative_to(run.state_root) for path in run.state_root.rglob("*"))
        crossed = harness.Run(second_queue, run.state_root, base=run.base)
        refused = False
        try:
            harness.write_report(crossed)
        except ValueError:
            refused = True
        after = sorted(path.relative_to(run.state_root) for path in run.state_root.rglob("*"))
        require(refused and before == after, "A report used another run's state root or wrote into it")
        own = harness.Run(run.queue_path, run.state_root, base=run.base)
        document, name = harness.write_report(own)
        require(document["active_units"] == 2 and (run.state_root / "reports" / name).is_file(), "A same-run report no longer works")

    scenario("report_refuses_a_state_root_owned_by_another_run", report_binding)

    def second_run(label: str, frozen: bool = True) -> tuple[Any, Any]:
        """A first run with outcomes, and a second queue byte-identical to it with its own controls and no state yet."""
        run, _alpha, _beta, _web = scoped(label)
        harness.execute(run)
        second_queue = run.queue_path.parent / "second" / "queue.json"
        second_queue.parent.mkdir()
        for name in ("queue.json", "queue.lock.json", "scope.json"):
            second_queue.with_name(name).write_bytes(run.queue_path.with_name(name).read_bytes())
        second = harness.Run(second_queue, run.base / "data/redownload_checks/second_run", base=run.base)
        if frozen:
            approve_fixture(second)
        return run, second

    def tree(root: Path) -> dict[str, str]:
        return {str(path.relative_to(root)): harness.digest(path.read_bytes()) for path in root.rglob("*") if path.is_file()}

    def preview_binding() -> None:
        run, second = second_run("preview_binding")
        before = tree(run.state_root)
        refused = []
        for root in (run.state_root, run.base / "data/redownload_checks/third_run"):
            try:
                harness.execute(harness.Run(second.queue_path, root, base=run.base), allow_network=False)
            except ValueError:
                refused.append(root.name)
        output = io.StringIO()
        original = harness.Run
        argv = ["redownload", "--queue", str(second.queue_path), "--state-root", str(run.state_root)]
        with (
            patch.object(harness, "Run", side_effect=lambda *a, **kw: original(*a, **dict(kw, base=run.base))),
            patch.object(sys, "argv", argv),
            patch.object(sys, "stdout", output),
        ):
            try:
                harness.main()
            except ValueError:
                refused.append("command_line")
        require(refused == ["run", "third_run", "command_line"], f"A preview read a root its queue's controls do not bind: refused {refused}")
        own = harness.execute(second, allow_network=False)
        require(own.get("planned") == 1 and not second.state_root.exists(), f"A fresh own-root preview changed: {own}")
        require(harness.execute(run, allow_network=False).get("planned") == 0, "A same-run preview no longer reads its own outcomes")
        require(tree(run.state_root) == before and not output.getvalue(), "A refused preview wrote state or printed a plan")

    scenario("preview_refuses_a_state_root_owned_by_another_run", preview_binding)

    def unfrozen_preview_binding() -> None:
        run, second = second_run("unfrozen_preview_binding", frozen=False)
        try:
            harness.execute(harness.Run(second.queue_path, run.state_root, base=run.base), allow_network=False)
        except ValueError:
            require(harness.execute(second, allow_network=False).get("planned") == 1, "A fresh unfrozen preview no longer works")
            return
        raise ValueError("An unfrozen preview read an existing state root it cannot prove it owns")

    scenario("unfrozen_preview_refuses_an_existing_owned_root", unfrozen_preview_binding)

    def report_reader_binding() -> None:
        run, second = second_run("report_reader_binding")
        try:
            harness.report(harness.Run(second.queue_path, run.state_root, base=run.base))
        except ValueError:
            own = harness.report(harness.Run(run.queue_path, run.state_root, base=run.base))
            require(own["outcomes"] == {"exact_match": 1}, f"A same-run report no longer reads its outcomes: {own['outcomes']}")
            return
        raise ValueError("A direct report call aggregated another run's outcomes")

    scenario("report_reader_refuses_a_state_root_owned_by_another_run", report_reader_binding)

    def continuation(label: str) -> tuple[Any, str]:
        """A finished first run, and the digest of the controls that own its state root."""
        run, unit, web = build(label)
        web.serve(unit["url"], (200, b"a\n1\n"))
        harness.execute(run)
        return run, read_json(run.state_root / "run.json")["controls_sha256"]

    def freeze_next(run: Any, named: Any = None, scope: bool = False) -> str:
        """Freeze the next implementation's controls with a passing review. A scope file changes them the way new code does."""
        if scope:
            run.queue_path.with_name("scope.json").write_bytes(encoded_json({"sources": ["ALPHA"]}))
        frozen = harness.runtime_controls(run) | ({} if named is None else {"continues_controls_sha256": named})
        run.queue_path.with_name("controls.json").write_bytes(encoded_json(frozen))
        sha = harness.digest(encoded_json(frozen))
        run.queue_path.with_name("independent_review.json").write_bytes(
            encoded_json({"status": "passed", "reviewer": "synthetic E2E fixture", "reviewed_controls_sha256": sha})
        )
        return sha

    def restored(run: Any, named: bool = True, key: str = "raw/run3_state/synthetic/state.tar.gz") -> Any:
        """The task's next run over the same state root, with the state it restored from the prior state the request named."""
        again = harness.Run(run.queue_path, run.state_root, base=run.base, opener=run.opener, sleep=lambda _n: None)
        again.restored_from = key if named else None
        return again

    def through_the_task(run: Any, malform: Any = None) -> str:
        """Save the finished root as the task does, with the ownership record altered first, then restore it into the empty root the next task starts with."""
        if malform is not None:
            (run.state_root / "run.json").write_bytes(encoded_json(malform(read_json(run.state_root / "run.json"))))
        cloud, settings = StateCloud(), TASK_SETTINGS
        saved = publisher_run.save_state(cloud, run.state_root, settings)
        run.state_root.rename(run.state_root.with_name("run_saved"))
        key = publisher_run.restore_state(cloud, run.state_root, settings | {"PUBLISHER_PRIOR_STATE": json.dumps(saved)})
        require(key == saved["key"], "The task did not restore the named prior state")
        return saved["key"]

    def history_digests(run: Any) -> list[str]:
        return [item["controls_sha256"] for item in read_json(run.state_root / "run.json").get("controls_history", [])]

    def refuses(run: Any, text: str, preview: bool = False) -> None:
        """The run is refused for this reason, and nothing in the state root changes."""
        before = tree(run.state_root)
        try:
            harness.execute(run, allow_network=not preview)
        except ValueError as failure:
            require(text in str(failure), f"Refused for another reason: {failure}")
            require(tree(run.state_root) == before, "A refused continuation changed the state root")
            return
        raise ValueError("A continuation that must be refused was accepted")

    def named_predecessor_continues() -> None:
        run, first = continuation("continues")
        before = read_json(run.state_root / "run.json")
        second = freeze_next(run, [first])
        harness.execute(restored(run))
        after = read_json(run.state_root / "run.json")
        require(after["controls_sha256"] == second, f"The current controls do not bind the root: {after}")
        require(
            after["queue_sha256"] == before["queue_sha256"] and after["started_at_utc"] == before["started_at_utc"],
            "The transition changed the queue or start time",
        )
        require(history_digests(run) == [first, second], f"The controls history is wrong: {after.get('controls_history')}")
        require(after["controls_history"][0]["bound_at_utc"] == before["started_at_utc"], "The history lost the first binding time")
        datetime.fromisoformat(after["controls_history"][1]["bound_at_utc"])

    scenario("a_named_predecessor_and_prior_state_let_new_controls_continue_a_saved_root", named_predecessor_continues)

    def predecessor_not_listed() -> None:
        run, _first = continuation("not_listed")
        freeze_next(run, scope=True)
        refuses(restored(run), "State root belongs to another reviewed implementation")

    scenario("new_controls_without_the_predecessor_are_refused", predecessor_not_listed)

    def no_prior_state() -> None:
        run, first = continuation("no_prior")
        freeze_next(run, [first])
        refuses(restored(run, named=False), "State root belongs to another reviewed implementation")
        refuses(
            harness.Run(run.queue_path, run.state_root, base=run.base, opener=run.opener, sleep=lambda _n: None),
            "State root belongs to another reviewed implementation",
        )

    scenario("a_listed_predecessor_without_a_named_prior_state_is_refused", no_prior_state)

    def other_queue() -> None:
        run, first = continuation("other_queue")
        record = read_json(run.state_root / "run.json")
        (run.state_root / "run.json").write_bytes(encoded_json(record | {"queue_sha256": "c" * 64}))
        freeze_next(run, [first])
        refuses(restored(run), "State root belongs to another queue")

    scenario("a_different_queue_is_refused_even_with_a_listed_predecessor", other_queue)

    def unrelated_digest() -> None:
        run, first = continuation("unrelated")
        freeze_next(run, ["e" * 64])
        refuses(restored(run), "State root belongs to another reviewed implementation")
        require(first not in history_digests(run) and "controls_history" not in read_json(run.state_root / "run.json"), "A refusal wrote a history")

    scenario("a_third_unrelated_digest_is_refused", unrelated_digest)

    def malformed_predecessor() -> None:
        for label, named in (
            ("upper", ["A" * 64]),
            ("short", ["a" * 63]),
            ("nonhex", ["g" * 64]),
            ("number", [7]),
            ("text", "a" * 64),
            ("empty", []),
            ("repeat", ["a" * 64, "a" * 64]),
            ("padded", [" " + "a" * 63]),
        ):
            run, first = continuation(f"malformed_{label}")
            freeze_next(run, named)
            refuses(restored(run), "Malformed continuation controls")
            require(first == read_json(run.state_root / "run.json")["controls_sha256"], "A malformed predecessor changed the ownership record")

    scenario("a_malformed_predecessor_is_refused", malformed_predecessor)

    def rerun_is_idempotent() -> None:
        run, first = continuation("idempotent")
        second = freeze_next(run, [first])
        harness.execute(restored(run))
        saved = (run.state_root / "run.json").read_bytes()
        harness.execute(restored(run))
        harness.execute(restored(run, named=False))
        require((run.state_root / "run.json").read_bytes() == saved, "A rerun with the same controls changed the ownership record")
        require(history_digests(run) == [first, second], "A rerun added to the controls history")

    scenario("a_rerun_after_a_transition_changes_nothing", rerun_is_idempotent)

    def next_controls_list_the_newest() -> None:
        run, first = continuation("next_controls")
        second = freeze_next(run, [first])
        harness.execute(restored(run))
        third = freeze_next(run, [second])
        harness.execute(restored(run))
        require(read_json(run.state_root / "run.json")["controls_sha256"] == third, "The newest controls do not bind the root")
        require(history_digests(run) == [first, second, third], f"The controls history is wrong: {history_digests(run)}")

    scenario("a_later_run_listing_only_the_newest_predecessor_continues", next_controls_list_the_newest)

    def older_predecessor() -> None:
        run, first = continuation("older")
        second = freeze_next(run, [first])
        harness.execute(restored(run))
        freeze_next(run, [first, "d" * 64])
        refuses(restored(run), "State root belongs to another reviewed implementation")
        require(read_json(run.state_root / "run.json")["controls_sha256"] == second, "An older predecessor took over the root")

    scenario("a_predecessor_older_than_the_current_controls_is_refused", older_predecessor)

    def reader_predecessor_not_reviewed() -> None:
        run, first = continuation("reader_unreviewed")
        freeze_next(run, ["d" * 64])
        controls_path = run.queue_path.with_name("controls.json")
        controls_path.write_bytes(encoded_json(read_json(controls_path) | {"continues_controls_sha256": [first]}))
        saved = tree(run.state_root)
        refuses(restored(run), "Passing independent review missing or stale", preview=True)
        try:
            harness.report(restored(run))
        except ValueError as failure:
            require("Passing independent review missing or stale" in str(failure), f"A report was refused for another reason: {failure}")
        else:
            raise ValueError("A report accepted a predecessor list that no review covers")
        require(tree(run.state_root) == saved, "A refused reader wrote to the state root")

    scenario("readers_refuse_a_predecessor_list_changed_after_the_review", reader_predecessor_not_reviewed)

    def reader_without_a_review() -> None:
        run, first = continuation("reader_no_review")
        freeze_next(run, [first])
        run.queue_path.with_name("independent_review.json").write_bytes(encoded_json({"status": "failed"}))
        refuses(restored(run), "Passing independent review missing or stale", preview=True)

    scenario("readers_refuse_a_continuation_whose_review_did_not_pass", reader_without_a_review)

    def malformed_saved_metadata() -> None:
        history = {"controls_sha256": "a" * 64, "bound_at_utc": "2026-11-11T23:25:17+00:00"}
        for label, malform in (
            ("start_text", lambda record: record | {"started_at_utc": "not-a-time"}),
            ("start_number", lambda record: record | {"started_at_utc": 7}),
            ("start_missing", lambda record: {name: value for name, value in record.items() if name != "started_at_utc"}),
            ("history_text", lambda record: record | {"controls_history": "broken"}),
            ("history_empty", lambda record: record | {"controls_history": []}),
            ("history_text_items", lambda record: record | {"controls_history": ["a", "b"]}),
            ("history_extra_key", lambda record: record | {"controls_history": [history | {"extra": 1} | {"controls_sha256": record["controls_sha256"]}]}),
            ("history_bad_digest", lambda record: record | {"controls_history": [history | {"controls_sha256": "A" * 64}]}),
            (
                "history_bad_time",
                lambda record: record | {"controls_history": [history | {"controls_sha256": record["controls_sha256"], "bound_at_utc": "later"}]},
            ),
            ("history_not_current", lambda record: record | {"controls_history": [history]}),
        ):
            run, first = continuation(f"metadata_{label}")
            freeze_next(run, [first])
            key = through_the_task(run, malform)
            before = (run.state_root / "run.json").read_bytes()
            refuses(restored(run, key=key), "Malformed saved ownership record")
            require((run.state_root / "run.json").read_bytes() == before, f"{label}: a refusal replaced the ownership record")

    scenario("malformed_saved_metadata_is_refused_without_replacing_the_ownership_record", malformed_saved_metadata)

    def restored_continuation() -> None:
        run, first = continuation("through_restore")
        second = freeze_next(run, [first])
        key = through_the_task(run)
        harness.execute(restored(run, key=key))
        after = read_json(run.state_root / "run.json")
        require(
            after["controls_sha256"] == second and history_digests(run) == [first, second], f"A restored continuation did not bind the new controls: {after}"
        )

    scenario("a_state_restored_by_the_task_continues_under_the_listed_predecessor", restored_continuation)

    def valid_history_extends() -> None:
        run, first = continuation("valid_history")
        second = freeze_next(run, [first])
        harness.execute(restored(run))
        third = freeze_next(run, [second])
        key = through_the_task(run)
        harness.execute(restored(run, key=key))
        require(history_digests(run) == [first, second, third], f"A saved history was not extended: {history_digests(run)}")

    scenario("a_saved_history_is_extended_after_a_restore", valid_history_extends)

    def readers_follow_the_binding() -> None:
        run, first = continuation("readers")
        second = freeze_next(run, [first])
        saved = (run.state_root / "run.json").read_bytes()
        require(harness.execute(restored(run), allow_network=False).get("planned") == 0, "A preview refused a root the new controls continue")
        refuses(restored(run, named=False), "State root belongs to another run's controls", preview=True)
        require((run.state_root / "run.json").read_bytes() == saved, "A preview rewrote the ownership record")
        harness.execute(restored(run))
        require(harness.report(restored(run))["outcomes"] == {"exact_match": 1}, "A report no longer reads the continued root")
        require(read_json(run.state_root / "run.json")["controls_sha256"] == second, "The execution did not take over the root")

    scenario("readers_accept_a_continued_root_without_writing_to_it", readers_follow_the_binding)

    def cli_default_root() -> None:
        run, _alpha, _beta, _web = scoped("cli_default_root")
        approve_fixture(harness.Run(run.queue_path, run.queue_path.with_name("run"), base=run.base))
        seen: list[Any] = []
        original = harness.execute

        def capture(cli_run: Any, **options: Any) -> dict:
            seen.append(cli_run)
            local = harness.Run(cli_run.queue_path, cli_run.state_root, base=run.base, opener=run.opener, sleep=lambda _n: None)
            return original(local, **{key: value for key, value in options.items() if key != "log"})

        output = io.StringIO()
        with (
            patch.object(harness, "execute", capture),
            patch.object(sys, "argv", ["redownload", "--queue", str(run.queue_path)]),
            patch.object(sys, "stdout", output),
        ):
            harness.main()
        require(
            len(seen) == 1 and seen[0].state_root == run.queue_path.with_name("run"), "The command line does not default to the run folder beside the queue"
        )
        require(json.loads(output.getvalue().strip().splitlines()[-1]).get("planned") == 1, f"CLI preview count differs: {output.getvalue()[-200:]}")

    scenario("command_line_defaults_to_the_run_folder_beside_the_queue", cli_default_root)

    def mmd_binding() -> None:
        from scripts.acquisition import collect_mmd_api, mmd_api_contract

        class PastBinding(Exception):
            """Raised by the first step after the code binding checks, so reaching it proves the binding was accepted."""

        current = collect_mmd_api.current_code_hashes()
        historical = dict.fromkeys(mmd_api_contract.CODE_FILES, "0" * 64)

        def verify(code_sha256: dict) -> str:
            lineage = {
                "plan_sha256": mmd_api_contract.PLAN_SHA256,
                "mode": "mmd_api",
                "model_eligible": False,
                "review_decision": "hold_synthetic",
                "code_sha256": code_sha256,
                "year": 2023,
                "measure_id": "SYNTHETIC",
            }

            def past(*_args: Any) -> dict:
                raise PastBinding

            with (
                patch.object(mmd_api_contract, "load_plan", lambda _sha: {}),
                patch.object(mmd_api_contract, "reviewed_code_versions", lambda: [current, historical]),
                patch.object(mmd_api_contract, "condition_for", past),
            ):
                try:
                    mmd_api_contract.verify_capture({}, {"source_id": "MMD"}, lineage, root, evidence_only=False)
                except PastBinding:
                    return "accepted"
                except RegistryError as error:
                    return str(error)
            return "no error"

        require(verify(current) == "accepted", f"verify_capture rejects the current MMD fingerprint: {verify(current)}")
        require(verify(historical) == "accepted", "verify_capture rejects the historical MMD fingerprint")
        for changed in ({}, dict(list(historical.items())[1:]), historical | {"scripts/acquisition/extra.py": "0" * 64}):
            require(verify(changed) == "MMD code binding is incomplete", "An incomplete or widened MMD fingerprint was accepted")
        unreviewed = dict.fromkeys(current, "1" * 64)
        require(verify(unreviewed) == "MMD capture implementation changed; review before reuse", "An unreviewed MMD fingerprint was accepted")

    scenario("mmd_collector_fingerprint_is_accepted_by_verify_capture", mmd_binding)

    def live_rate_limit(mode: str) -> None:
        from scripts.acquisition import census_acs_api_transport, collect_census_acs_detailed, collect_mmd_api, hud_api_transport
        from scripts.acquisition import redownload_controls as controls

        run, unit, _web = build(f"live_429_{mode}")
        guard = controls.Boundary(run.state_root, run.base, unit["snapshot_id"], run.byte_cap)
        calls: list[int] = []

        class Response(io.BytesIO):
            status = 429

            def getheader(self, _name: str, default: str = "") -> str:
                return default

        class Connection:
            def __init__(self, *_args: Any, **_options: Any) -> None:
                pass

            def request(self, *_args: Any, **_options: Any) -> None:
                calls.append(1)

            def getresponse(self) -> Response:
                return Response(b"private response must not be read")

            def close(self) -> None:
                pass

        client = FakeS3()
        client.overrides["get-secret-value"] = {"SecretString": "s" * 24}
        with controls.active(guard), patch.object(http.client, "HTTPSConnection", Connection), patch.object(api_keys, "read", key_reader(client)):
            try:
                if mode == "bls":
                    bls_api_transport.fetch(
                        {
                            "endpoint": "https://api.bls.gov/publicAPI/v2/timeseries/data/",
                            "credential_reference": "bls_api_key",
                            "request_limit_24h": 450,
                            "request_spacing_seconds": 0,
                        },
                        {"id": "batch", "series_ids": [], "start_year": 2000, "end_year": 2000},
                        run.state_root,
                        True,
                        client,
                        sleep=lambda _n: None,
                    )
                elif mode == "census":
                    census_acs_api_transport.fetch(
                        {"request_spacing_seconds": 0, "endpoint": census_acs_api_transport.contract.ENDPOINT, "credential_reference": "census_api_key"},
                        {"id": "batch", "table": "DP02"},
                        run.state_root,
                        True,
                        client,
                        sleep=lambda _n: None,
                    )
                elif mode == "detailed":
                    collect_census_acs_detailed.fetch(
                        {"request_spacing_seconds": 0, "credential_reference": "census_api_key"},
                        {"id": "batch", "table": "B17001", "year": 2010},
                        run.state_root,
                        True,
                        client,
                        None,
                        sleep=lambda _n: None,
                    )
                elif mode == "hud":
                    hud_api_transport.fetch(
                        {"request_spacing_seconds": 0, "endpoint": hud_api_transport.contract.ENDPOINT, "credential_reference": "hud_api_key"},
                        {"id": "batch", "type": 2, "query": "All", "year": 2021, "quarter": 1},
                        run.state_root,
                        True,
                        client,
                        sleep=lambda _n: None,
                    )
                else:
                    collect_mmd_api.fetch(run.state_root, "primary", "https://data.cms.gov/data-api/v1/mmd-tool/?year=2020", True)
            except controls.Pause:
                require(len(calls) == 1, "Real live API retried 429")
                require(not list((run.state_root / ".budgets").glob("*.settled.json")), "Rate-limit response body was read")
                return
        raise ValueError("Real live API did not pause")

    for mode in ("bls", "census", "detailed", "hud", "mmd"):
        scenario(f"real_{mode}_live_transport_pauses_before_retry_or_body", lambda mode=mode: live_rate_limit(mode))

    def detailed_attempt_cap() -> None:
        from scripts.acquisition import collect_census_acs_detailed as collector
        from scripts.acquisition import redownload_controls as controls

        run, unit, _web = build("detailed_attempts")
        calls: list[int] = []

        def failing(*_args: Any) -> bytes:
            calls.append(1)
            raise bls_api_transport.RetryableRequest("synthetic transient error")

        guard = controls.Boundary(run.state_root, run.base, unit["snapshot_id"], run.byte_cap)
        with controls.active(guard), patch.object(collector, "live_request", failing):
            try:
                collector.fetch({"request_spacing_seconds": 0}, {"id": "primary"}, run.state_root, True, FakeS3(), None, sleep=lambda _n: None)
            except controls.BudgetExceeded:
                require(len(calls) == 2, "Default detailed Census made its native third request")
                return
        raise ValueError("Detailed attempt cap did not refuse")

    scenario("real_detailed_census_default_request_has_a_durable_two_attempt_cap", detailed_attempt_cap)

    def artifact_identity() -> None:
        run, unit, _web = build("artifact_identity")
        stored_path = run.base / unit["receipt"]
        stored = read_json(stored_path)
        stored["artifacts"].append(stored["artifacts"][0] | {"stored_file_name": "b.csv", "sha256": harness.digest(b"b\n2\n")})
        stored_path.write_bytes(encoded_json(stored))

        def swapped(*_args: Any) -> Path:
            path = run.state_root / "collector.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            artifacts = [
                stored["artifacts"][0] | {"sha256": stored["artifacts"][1]["sha256"]},
                stored["artifacts"][1] | {"sha256": stored["artifacts"][0]["sha256"]},
            ]
            path.write_bytes(encoded_json({"artifacts": artifacts}))
            return path

        result = harness.collector_unit(unit, run, swapped)
        require(
            result["outcome"] == "changed_needs_review" and result["differing_data_files"] == ["a.csv", "b.csv"], "Swapped artifacts passed by hash multiset"
        )

    scenario("swapped_equal_hash_multiset_is_a_changed_capture", artifact_identity)

    def operational_job() -> None:
        run, unit, web = build("operational_job")
        job = (run.base / unit["receipt"]).parent / "job.json"
        job.write_bytes(encoded_json({"plan": {"expected_format": "csv"}}))
        approve_fixture(run)
        job.write_bytes(encoded_json({"plan": {"expected_format": "zip"}}))
        try:
            harness.execute(run)
        except ValueError:
            require(not web.requests and not run.state_root.exists(), "Changed operational job sent a request")
            return
        raise ValueError("Changed operational job accepted")

    scenario("operational_job_change_invalidates_independent_review", operational_job)

    def response_cap() -> None:
        from scripts.acquisition import redownload_controls as controls

        run, unit, _web = build("response_cap")
        guard = controls.Boundary(run.state_root, run.base, unit["snapshot_id"], 8)
        with controls.active(guard):
            raw = controls.read(io.BytesIO(b"123456789"), 32)
            require(raw == b"12345678", "Read exceeded remaining byte budget")
            controls.writing(run.state_root / "cache.json", len(raw))

    scenario("received_collector_bytes_and_cache_copies_share_one_cap", response_cap, "Byte cap would be exceeded")

    def mmd_browser_identity() -> None:
        run, unit, _web = build("mmd_browser_identity")
        unit["flags"] = [harness.MMD_API_FLAG]
        stored_path = run.base / unit["receipt"]
        stored = read_json(stored_path)
        stored["artifacts"][0]["stored_file_name"] = "mmd_data.csv"
        stored_path.write_bytes(encoded_json(stored))

        def reconstructed(_unit: dict, _run: Any) -> Path:
            path = run.state_root / "receipt.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(
                encoded_json(
                    {"artifacts": [{"role": "data", "stored_file_name": "mmd_ffs_county_c258_01_prevalence_2023.csv", "sha256": harness.digest(b"a\n1\n")}]}
                )
            )
            return path

        with patch.object(harness, "mmd_selection", return_value=("C258.01", 2023)):
            result = harness.collector_unit(unit, run, reconstructed)
        require(result["outcome"] == "exact_match", "Approved MMD browser-to-API mapping rejected equal derived content")

    scenario("approved_mmd_browser_api_mapping_uses_the_same_measure_year_identity", mmd_browser_identity)

    def all_mmd_browser_identities() -> None:
        run, unit, _web = build("all_mmd_browser_identities")
        unit["flags"] = [harness.MMD_API_FLAG]
        cases = [("C258.01", 2023, "mmd_data.csv")]
        cases += [("C258.01", year, f"mmd_ffs_county_ami_prevalence_{year}.csv") for year in range(2012, 2023)]
        for measure, years in (
            ("C258.02", range(2012, 2024)),
            ("C258.03", range(2022, 2024)),
            ("C258.04", range(2012, 2024)),
            ("C258.05", range(2012, 2024)),
            ("C258.06", range(2022, 2024)),
        ):
            cases += [(measure, year, f"mmd_ffs_county_{measure.lower().replace('.', '_')}_prevalence_{year}.csv") for year in years]
        require(len(cases) == 52, "Frozen MMD metadata contract changed")

        def compare(case_unit: dict, case_run: Any, measure: str, year: int) -> dict:
            old = harness.stored_receipt(case_unit, case_run)
            canonical = f"mmd_ffs_county_{measure.lower().replace('.', '_')}_prevalence_{year}.csv"

            def reconstructed(_unit: dict, _run: Any) -> Path:
                target = run.state_root / "receipt.json"
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(encoded_json({"artifacts": [{"role": "data", "stored_file_name": canonical, "sha256": old["artifacts"][0]["sha256"]}]}))
                return target

            return harness.collector_unit(case_unit, case_run, reconstructed)

        for measure, year, name in cases:
            old_path = run.base / unit["receipt"]
            old = read_json(old_path)
            old["artifacts"][0]["stored_file_name"] = name
            old_path.write_bytes(encoded_json(old))
            with patch.object(harness, "mmd_selection", return_value=(measure, year)):
                result = compare(unit, run, measure, year)
            require(result["outcome"] == "exact_match", "Approved frozen MMD identity failed comparison")
        # On the acquisition Mac also verify actual immutable receipt metadata, without source bodies.
        frozen = harness.REPO_ROOT / "data/redownload_checks/20260929/queue.json"
        if frozen.is_file():
            real_run = harness.Run(frozen, run.state_root, base=harness.REPO_ROOT)
            mapped = [item for item in harness.load_queue(real_run) if any(flag.startswith(harness.MMD_API_FLAG) for flag in item["flags"])]
            require(len(mapped) == 52, "Actual frozen MMD scope changed")
            for item in mapped:
                measure, year = harness.mmd_selection(item, real_run)
                require(compare(item, real_run, measure, year)["outcome"] == "exact_match", "Actual frozen MMD receipt failed comparison")

    scenario("all_52_frozen_mmd_browser_receipt_identities_compare_without_network", all_mmd_browser_identities)

    def unapproved_mmd_name() -> None:
        run, unit, _web = build("unapproved_mmd_name")
        unit["flags"] = [harness.MMD_API_FLAG]
        path = run.base / unit["receipt"]
        old = read_json(path)
        old["artifacts"][0]["stored_file_name"] = "unapproved.csv"
        path.write_bytes(encoded_json(old))
        with patch.object(harness, "mmd_selection", return_value=("C258.01", 2023)):
            harness.collector_unit(unit, run, lambda *_args: (_ for _ in ()).throw(ValueError("Adapter should not run")))

    scenario("unapproved_mmd_browser_filename_is_rejected_before_adapter", unapproved_mmd_name, "MMD browser artifact")

    def mmd_template_changed() -> None:
        from scripts.acquisition.collect_mmd_api import TEMPLATE

        run, unit, web = build("mmd_template_changed")
        template = run.base / TEMPLATE
        template.parent.mkdir(parents=True, exist_ok=True)
        template.write_bytes(encoded_json({"metadata": "original"}))
        approve_fixture(run)
        template.write_bytes(encoded_json({"metadata": "changed"}))
        web.serve(unit["url"], (200, b"a\n1\n"))
        try:
            harness.execute(run)
        except ValueError:
            require(not web.requests and not run.state_root.exists(), "Changed MMD template was used before review")
            return
        raise ValueError("MMD template was not bound to review")

    scenario("mmd_template_metadata_change_invalidates_review", mmd_template_changed)

    def alternate_state_root() -> None:
        run, unit, web = build("alternate_state")
        web.serve(unit["url"], (200, b"a\n1\n"))
        run.state_root = run.state_root.with_name("another_run")
        try:
            harness.execute(run)
        except ValueError:
            require(not web.requests and not run.state_root.exists(), "Different root reset the frozen run")
            return
        raise ValueError("Alternate state root was accepted without an amended review")

    scenario("changing_state_root_requires_an_amended_execution_review", alternate_state_root)

    def unsafe_report_root() -> None:
        run, _unit, _web = build("unsafe_report")
        run.state_root = run.base / "stored"
        with (
            patch.object(harness, "Run", return_value=run),
            patch("sys.argv", ["redownload", "--queue", str(run.queue_path), "--state-root", str(run.state_root), "--report"]),
        ):
            try:
                harness.main()
            except ValueError:
                require(not (run.state_root / "reports").exists(), "Report mutated an original collection")
                return
        raise ValueError("Report wrote outside an owned redownload root")

    scenario("report_cli_cannot_write_into_an_original_collection", unsafe_report_root)

    def shared_code_change(name: str) -> None:
        run, unit, web = build(f"shared_code_change_{Path(name).stem}")
        web.serve(unit["url"], (200, b"a\n1\n"))
        original_read = Path.read_bytes
        shared = harness.REPO_ROOT / name

        def read_changed(path: Path) -> bytes:
            return original_read(path) + b"\n# synthetic change\n" if path == shared else original_read(path)

        with patch.object(Path, "read_bytes", read_changed):
            try:
                harness.execute(run)
            except ValueError:
                require(not web.requests and not run.state_root.exists(), f"Changed {name} was used without a new review")
                return
        raise ValueError(f"Changed {name} was not bound to the review")

    def loaded_code_is_bound() -> None:
        """A new process loads the runner, every collector module and all that they import, also later. The reviewed controls hold each project module that
        is then loaded, and no shared module that nothing loads."""
        run, _unit, _web = build("loaded_code")
        bound = set(harness.runtime_controls(run)["code_sha256"])
        loaded = run_command(sys.executable, ["-c", LOADED_CODE], cwd=harness.REPO_ROOT, timeout=120, check=True).stdout.split()
        missing = sorted(set(loaded) - bound)
        require("scripts/acquisition/redownload.py" in loaded and not missing, f"Loaded code is not bound to the review: {missing}")
        unused = sorted(name for name in bound - set(loaded) if name.endswith(".py") and not name.startswith("scripts/acquisition/"))
        require(not unused, f"Reviewed shared code that nothing loads: {unused}")

    def wrong_plan_loader_stops_the_check(entry: tuple[str, str], error: str) -> None:
        """The table of the plan loaders holds names as text, so a wrong name there shows only when the runner looks it up."""
        planted = f'from scripts.acquisition import redownload\nredownload.PLANNED["bls_api_v2"] = {(*entry, "batches", "batch_id")!r}\n'
        result = run_command(sys.executable, ["-c", planted + LOADED_CODE], cwd=harness.REPO_ROOT, timeout=120)
        require(result.returncode != 0 and error in result.stderr, f"A wrong plan loader was not named: {result.returncode}: {result.stderr[-300:]}")

    def late_import_is_bound(form: str, statement: str) -> None:
        """A collector function that starts to import another project module brings that module into the reviewed controls, with the import never run."""
        run, _unit, _web = build(f"late_{form}")
        original_read = Path.read_bytes
        collector = harness.REPO_ROOT / "scripts/acquisition/collect_bls_api.py"
        require("scripts/phase_failure.py" not in harness.runtime_controls(run)["code_sha256"], "The planted module is bound without the import")

        def read_changed(path: Path) -> bytes:
            return original_read(path) + f"\n\ndef late() -> None:\n    {statement}\n".encode() if path == collector else original_read(path)

        with patch.object(Path, "read_bytes", read_changed):
            require("scripts/phase_failure.py" in harness.runtime_controls(run)["code_sha256"], f"A module behind a late import is not bound: {statement}")

    def package_of_a_late_import_is_bound() -> None:
        """Python runs the initializer of each package on the way to a module, so each one is in the reviewed controls."""
        run, _unit, _web = build("late_package")
        original_read = Path.read_bytes
        collector = harness.REPO_ROOT / "scripts/acquisition/collect_bls_api.py"

        def read_changed(path: Path) -> bytes:
            return original_read(path) + b"\n\ndef late() -> None:\n    import scripts.training.models.refusal\n" if path == collector else original_read(path)

        packages = {"scripts/training/__init__.py", "scripts/training/models/__init__.py"}
        with patch.object(Path, "read_bytes", read_changed):
            missing = packages - set(harness.runtime_controls(run)["code_sha256"])
        require(not missing, f"A package initializer is not bound: {sorted(missing)}")

    scenario("package_initializers_of_a_late_import_are_bound_to_the_review", package_of_a_late_import_is_bound)
    for part, entry, error in (
        ("module", ("bls_api_contracts", "load_plan"), "No module named 'scripts.acquisition.bls_api_contracts'"),
        ("function", ("bls_api_contract", "load_pln"), "has no attribute 'load_pln'"),
    ):
        scenario(f"a_misspelled_{part}_of_a_plan_loader_is_named", lambda entry=entry, error=error: wrong_plan_loader_stops_the_check(entry, error))
    for form, statement in (("import", "import scripts.phase_failure"), ("from_import", "from scripts import phase_failure")):
        scenario(f"module_behind_a_late_{form}_is_bound_to_the_review", lambda form=form, statement=statement: late_import_is_bound(form, statement))
    for shared_name in ("command_flags", "data_key", "infrastructure/render_project_config", "process", "s3_listing", "sdk_logs"):
        scenario(f"changed_{Path(shared_name).stem}_invalidates_review", lambda name=f"scripts/{shared_name}.py": shared_code_change(name))
    scenario("every_loaded_project_module_is_bound_to_the_review", loaded_code_is_bound)

    def environment_change() -> None:
        run, unit, web = build("environment_change")
        settings = run.base / ".env"
        settings.write_text("PROJECT_NAME=synthetic_project\n")
        approve_fixture(run)
        settings.write_text("PROJECT_NAME=another_synthetic_project\n")
        web.serve(unit["url"], (200, b"a\n1\n"))
        try:
            harness.execute(run)
        except ValueError:
            require(not web.requests and not run.state_root.exists(), "Changed runtime settings were not bound")
            return
        raise ValueError("Changed runtime settings were accepted")

    scenario("runtime_settings_change_invalidates_review_without_logging_values", environment_change)

    def path_map_change(after_gate: bool) -> None:
        run, unit, web = build(f"path_map_{'after_gate' if after_gate else 'before_gate'}")
        web.serve(unit["url"], (200, b"a\n1\n"))
        original_read = Path.read_bytes
        map_path = harness.data_paths.MAP_PATH
        changed = {"on": not after_gate}
        original_gate = harness.review_gate

        def read_changed(path: Path) -> bytes:
            body = original_read(path)
            if path == map_path and changed["on"]:
                document = json.loads(body)
                document["moved"] = {**document["moved"], "data/synthetic_old": "data/synthetic_new"}
                return json.dumps(document).encode()
            return body

        def gate_then_change(run_: Any) -> str:
            sha = original_gate(run_)
            changed["on"] = True
            return sha

        with patch.object(Path, "read_bytes", read_changed), patch.object(harness, "review_gate", gate_then_change):
            try:
                harness.execute(run)
            except ValueError as error:
                expected = "Path map changed" if after_gate else "Execution controls changed"
                require(expected in str(error), f"Unexpected refusal: {error}")
                require(not web.requests, "Changed path map was used for a request")
                if not after_gate:
                    require(not run.state_root.exists(), "Changed path map created state")
                return
        raise ValueError("Changed path map was accepted")

    scenario("path_map_changed_before_the_gate_invalidates_review", lambda: path_map_change(False))
    scenario("path_map_changed_after_the_gate_stops_before_dispatch", lambda: path_map_change(True))
