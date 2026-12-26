"""E2E proof of where a secret value lands when Terraform owns a Parameter Store parameter through an ``import`` block (provider hashicorp/aws 6.66.0).

    .venv/bin/python -m scripts.infrastructure.run_secret_metadata_e2e --out <new folder> [--only NAME,NAME ...] [--plugin-dir <providers folder>]
    .venv/bin/python -m scripts.infrastructure.run_secret_metadata_e2e --out <run folder> --shard <K/N> [--plugin-dir <providers folder>]
    .venv/bin/python -m scripts.infrastructure.run_secret_metadata_e2e --out <run folder> --combine <N>

Real Terraform runs against the loopback stand-in of Parameter Store (``secret_store_stand_in``), which answers the calls the provider makes. The parameter is
created first through the project's own setup path (``SecretStore.ensure``) with a synthetic sentinel value. Each scenario then imports it, plans, applies and
refreshes, and after each stage scans every file of the working folder (state, state backups, plan files including the state inside a plan file, plan JSON)
and every line Terraform printed for the sentinel. Nothing leaves the machine and no real AWS file is read.

The scenarios cover the metadata-only design (``value`` ignored) and the ``value_wo`` design (the value read by the ephemeral ``aws_ssm_parameter`` resource and
passed through the write-only argument), each with a saved plan or a direct apply, and a ``value_wo`` apply whose write fails after the import. Each
scenario names the stages where the sentinel must not appear and the stages where it is known to appear. The run passes when every observation equals its
expectation, so a change in the provider or in the design that moves a leak shows up as a failure.

``--shard`` runs the scenarios and root cases of one shard, packed by their saved costs (suite ``secret_metadata`` of ``config/quality/shard_costs.json``,
``scripts/quality/case_shards.py``), one after another. It writes ``shard_<K>/manifest.json`` in the run folder and the Terraform folders in ``work_<K>``.
``--combine`` requires every name in exactly one passing shard. The root cases list the temporary folder of the machine, so two runs on one machine each need
a ``TMPDIR`` of their own.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import zipfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from scripts import data_key
from scripts.command_flags import Once
from scripts.infrastructure import secret_metadata_root_cases, secret_store
from scripts.infrastructure.case_cleanup import exit_code
from scripts.infrastructure.secret_store_stand_in import ACCOUNT, StandIn
from scripts.process import TimeoutExpired, run_command
from scripts.quality import case_shards

SUITE = "secret_metadata"
SENTINEL = "SENTINEL-secret-value-4f9d2c71a8e3"
NAME = secret_store.POSTGRES_PASSWORD
STEP_SECONDS = 150
PROVIDER_VERSION = "6.66.0"
PLAN_FILE = "plan.bin"


def provider_block(endpoint: str) -> str:
    return f"""terraform {{
  required_providers {{
    aws = {{
      source  = "hashicorp/aws"
      version = "{PROVIDER_VERSION}"
    }}
  }}
}}

provider "aws" {{
  region                      = "us-west-2"
  access_key                  = "stand-in"
  secret_key                  = "stand-in"
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  skip_region_validation      = true

  endpoints {{
    ssm = "{endpoint}"
  }}
}}

import {{
  to = aws_ssm_parameter.secret
  id = "{NAME}"
}}
"""


NAIVE = f"""
resource "aws_ssm_parameter" "secret" {{
  name  = "{NAME}"
  type  = "SecureString"
  value = "placeholder-never-written"

  lifecycle {{
    ignore_changes = [value]
  }}
}}
"""

WRITE_ONLY = f"""
ephemeral "aws_ssm_parameter" "secret" {{
  arn             = "arn:aws:ssm:us-west-2:{ACCOUNT}:parameter{NAME}"
  with_decryption = true
}}

resource "aws_ssm_parameter" "secret" {{
  name             = "{NAME}"
  type             = "SecureString"
  value_wo         = ephemeral.aws_ssm_parameter.secret.value
  value_wo_version = 1
}}
"""


@dataclass
class Scenario:
    """One design and flow, with the stages where the sentinel is expected (known leak) and the stages where it must be absent."""

    name: str
    design: str
    flow: str
    deny_put: bool = False
    leaks: set[str] = field(default_factory=set)
    state_clean: bool = False
    terraform_puts: int = 0


SCENARIOS = (
    Scenario("naive_saved_plan", NAIVE, "saved", leaks={"plan", "apply", "refresh"}),
    Scenario("naive_direct_apply", NAIVE, "direct", leaks={"apply", "refresh"}),
    Scenario("value_wo_saved_plan", WRITE_ONLY, "saved", leaks={"plan", "apply", "refresh"}, state_clean=True, terraform_puts=1),
    Scenario("value_wo_direct_apply", WRITE_ONLY, "direct", state_clean=True, terraform_puts=1),
    Scenario("value_wo_direct_apply_write_denied", WRITE_ONLY, "direct", deny_put=True, leaks={"apply", "refresh"}, terraform_puts=1),
)


class Run:
    """One scenario's folder, its stand-in and the sentinel scan."""

    def __init__(self, scenario: Scenario, folder: Path) -> None:
        self.scenario = scenario
        self.folder = folder
        self.printed = ""
        self.plan_json = ""
        self.commands: list[dict[str, object]] = []

    def terraform(self, *arguments: str) -> int:
        """One Terraform command under a deadline; the printed text is kept for the scan, never written to the report."""
        environment = dict(os.environ) | {"TF_IN_AUTOMATION": "1", "TF_INPUT": "0"}
        try:
            result = run_command("terraform", [f"-chdir={self.folder}", *arguments], env=environment, timeout=STEP_SECONDS)
        except TimeoutExpired:
            self.commands.append({"command": " ".join(arguments), "exit": "timeout"})
            return 124
        self.printed += result.stdout + result.stderr
        self.commands.append({"command": " ".join(arguments), "exit": result.returncode})
        return result.returncode

    def terraform_json(self, *arguments: str) -> str:
        """The JSON Terraform prints, held in memory for the scan only."""
        result = run_command("terraform", [f"-chdir={self.folder}", *arguments], env=dict(os.environ), timeout=STEP_SECONDS)
        return result.stdout

    def holders(self) -> list[str]:
        """Every file under the folder (the provider cache excluded), the entries inside a plan file and the printed text that hold the sentinel."""
        found: list[str] = []
        for path in sorted(self.folder.rglob("*")):
            if not path.is_file() or ".terraform" in path.relative_to(self.folder).parts:
                continue
            relative = str(path.relative_to(self.folder))
            if SENTINEL.encode() in path.read_bytes():
                found.append(relative)
            if zipfile.is_zipfile(path):
                with zipfile.ZipFile(path) as archive:
                    found.extend(f"{relative}:{entry}" for entry in archive.namelist() if SENTINEL.encode() in archive.read(entry))
        if SENTINEL in self.printed:
            found.append("printed output")
        if SENTINEL in self.plan_json:
            found.append("plan json and show output")
        return found


def run_scenario(scenario: Scenario, out: Path) -> dict[str, object]:
    """Run one scenario and return, for each stage, the holders of the sentinel and whether they match the expectation."""
    folder = out / scenario.name
    folder.mkdir(parents=True)
    stages: dict[str, list[str]] = {}
    with StandIn() as stand_in:
        store = secret_store.open_store(Path("."), stand_in.endpoint)
        value, created = store.ensure(NAME, lambda: SENTINEL)
        if value != SENTINEL or not created:
            raise RuntimeError("the setup path did not create the parameter with the sentinel")
        run = Run(scenario, folder)
        (folder / "main.tf").write_text(provider_block(stand_in.endpoint) + scenario.design)
        if run.terraform("init", "-no-color") != 0:
            raise RuntimeError("terraform init failed; check TF_CLI_ARGS_init names the plugin directory")
        stand_in.denied = {"PutParameter"} if scenario.deny_put else set()
        versions_before = stand_in.versions.get(NAME)
        if scenario.flow == "saved":
            code = run.terraform("plan", "-no-color", f"-out={PLAN_FILE}")
            run.plan_json = run.terraform_json("show", "-json", PLAN_FILE) + run.terraform_json("show", "-no-color", PLAN_FILE)
            stages["plan"] = run.holders()
            code = code or run.terraform("apply", "-no-color", PLAN_FILE)
        else:
            code = run.terraform("plan", "-no-color")
            stages["plan"] = run.holders()
            code = code or run.terraform("apply", "-no-color", "-auto-approve")
        stages["apply"] = run.holders()
        apply_exit = code
        refresh_exit = run.terraform("plan", "-no-color", "-refresh-only")
        stages["refresh"] = run.holders()
        repeat_exit = run.terraform("apply", "-no-color", "-auto-approve") if not scenario.deny_put else None
        terraform_puts = len([1 for action, name in stand_in.requests() if action == "PutParameter" and name == NAME]) - 1
        stored_intact = stand_in.values.get(NAME) == SENTINEL
        versions_after = stand_in.versions.get(NAME)
    observed = {stage: bool(holders) for stage, holders in stages.items()}
    expected = {stage: stage in scenario.leaks for stage in observed}
    state_file_holds = "terraform.tfstate" in stages["refresh"]
    return {
        "scenario": scenario.name,
        "stages_holding_the_sentinel": stages,
        "expected_to_hold": sorted(scenario.leaks),
        "matches_expectation": observed == expected
        and state_file_holds == (not scenario.state_clean and bool(scenario.leaks))
        and terraform_puts == scenario.terraform_puts,
        "state_file_holds_the_sentinel": state_file_holds,
        "apply_exit": apply_exit,
        "refresh_exit": refresh_exit,
        "repeat_apply_exit": repeat_exit,
        "put_calls_by_terraform_including_denied": terraform_puts,
        "version_before_after": [versions_before, versions_after],
        "stored_value_intact": stored_intact,
        "commands": run.commands,
    }


def scenario_result(scenario: Scenario, out: Path) -> dict[str, object]:
    """The result of one scenario; a scenario that raises has a failed result with the exception type."""
    try:
        return run_scenario(scenario, out)
    except (Exception, SystemExit) as error:
        return {"scenario": scenario.name, "matches_expectation": False, "error": type(error).__name__}


def result_lines(result: dict[str, object]) -> str:
    return f"{'PASS' if result['matches_expectation'] else 'FAIL'} {result['scenario']}: {result.get('stages_holding_the_sentinel', result.get('error'))}\n"


def check_lines(name: str, checks: dict[str, bool]) -> str:
    return "".join(f"{'PASS' if ok else 'FAIL'} {name}: {check}\n" for check, ok in checks.items())


def inventory() -> list[str]:
    """The names that the shards share out: every scenario, then every root case."""
    return [scenario.name for scenario in SCENARIOS] + list(secret_metadata_root_cases.CASES)


def shows_a_pass(name: str, result: object) -> bool:
    """The recorded result itself shows that the scenario matched its expectation or that every check of the root case, and at least one, passed."""
    if not isinstance(result, dict) or not result:
        return False
    if name in {scenario.name for scenario in SCENARIOS}:
        return result.get("scenario") == name and result.get("matches_expectation") is True
    return all(ok is True for ok in result.values())


def run_name(name: str, work: Path) -> tuple[dict[str, object], str]:
    """Run one scenario or root case alone and return its result and its printed lines."""
    for scenario in SCENARIOS:
        if scenario.name == name:
            result = scenario_result(scenario, work)
            return result, result_lines(result)
    checks = {check: bool(ok) for check, ok in secret_metadata_root_cases.run_all(work / "root", {name}).get(name, {}).items()}
    return dict(checks), check_lines(name, checks) or f"FAIL {name}: the case made no check\n"


def run_shard(out: Path, shard: str) -> int:
    """Run the names of one-based ``shard`` K/N in order and write its manifest, which says fail until every name has its result."""
    names = inventory()
    selected = case_shards.select(names, shard, case_shards.saved_costs(SUITE))
    index = case_shards.parse_shard(shard)[0]
    folder, work = out / f"shard_{index}", out / f"work_{index}"
    if folder.exists() or work.exists():
        raise ValueError(f"{out} holds a run of shard {index}; give a new folder")
    case_shards.write_started(folder, SUITE, shard)
    work.mkdir()
    rows = []
    for name in selected:
        started = time.monotonic()
        result, printed = run_name(name, work)
        rows.append({"case": name, "ok": shows_a_pass(name, result), "seconds": round(time.monotonic() - started, 1), "result": result})
        sys.stdout.write(f"{printed}TIME {name}: {rows[-1]['seconds']} s\n")
        sys.stdout.flush()
    manifest = case_shards.write_manifest(folder, SUITE, shard, names, selected, rows, {"provider": PROVIDER_VERSION})
    sys.stdout.write(f"secret metadata shard {shard}: {manifest['status']}, {len(rows)} of {len(names)} names\n")
    return 0 if manifest["status"] == "pass" else 1


def combine(out: Path, count: int) -> int:
    """Require every shard of ``count`` and every name in exactly one of them, passed by its flag and by its recorded result, and write ``combined.json``."""
    names = inventory()
    case_shards.check_count(names, count)
    case_shards.write_unfinished(out, {"suite": SUITE, "shards": count})
    result = case_shards.collect(SUITE, names, count, out, case_shards.saved_costs(SUITE))
    problems = result["problems"]
    for row in result["cases"]:
        if row.get("ok") is True and not shows_a_pass(str(row.get("case")), row.get("result")):
            problems.append(f"{row.get('case')}: its recorded checks do not show that it passed")
    result["status"] = "fail" if problems else "pass"
    case_shards.write_combined(out, result)
    for problem in problems:
        sys.stderr.write(f"{problem}\n")
    sys.stdout.write(f"secret metadata shards: {result['status']}, {len(result['cases'])} rows for {len(names)} names in {count} shards\n")
    return 1 if problems else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0], epilog=case_shards.RUN_HELP)
    parser.add_argument("--out", type=Path, required=True, help="a new folder for the run record")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--only", action="append", help="comma-separated names of scenarios and root cases (repeatable); the default runs all of them")
    selection.add_argument("--shard", action=Once, help="one-based K/N: run only the names of this shard and write their manifest under --out")
    selection.add_argument("--combine", type=int, metavar="N", help="run nothing: require the manifests of N shards under --out to hold every name once")
    parser.add_argument("--plugin-dir", type=Path, help="a folder with the pinned provider package (a filesystem mirror or a plugin cache) for every init")
    arguments = parser.parse_args(argv)
    os.environ[data_key.VARIABLE] = data_key.MANAGED_KEY  # a write of a secret names its key
    # Terraform starts in a private folder of its own, so a relative run folder would name another place there.
    arguments.out = arguments.out.resolve()
    if arguments.plugin_dir is not None:
        if not arguments.plugin_dir.is_dir():
            sys.stderr.write(f"{arguments.plugin_dir} is no folder\n")
            return 2
        # The wrapper under test refuses every inherited Terraform option but this one, so a plugin cache of the caller becomes the provider folder of init.
        os.environ.update({"TF_CLI_ARGS_init": f"-plugin-dir={arguments.plugin_dir.resolve()}"})
        os.environ.pop("TF_PLUGIN_CACHE_DIR", None)
    if arguments.shard is not None or arguments.combine is not None:
        os.environ.pop("AWS_PROFILE", None)
        try:
            return combine(arguments.out, arguments.combine) if arguments.shard is None else run_shard(arguments.out, arguments.shard)
        except ValueError as error:
            sys.stderr.write(f"{error}\n")
            return 2
    known = set(inventory())
    given = [{name for name in value.split(",") if name} for value in arguments.only or []]
    chosen = known if arguments.only is None else set().union(*given)
    if not all(given):
        sys.stderr.write("--only needs at least one scenario or case name\n")
        return 2
    if chosen - known:
        sys.stderr.write(f"--only names no scenario or case: {', '.join(sorted(chosen - known))}\n")
        return 2
    if arguments.out.exists():
        sys.stderr.write(f"{arguments.out} exists; give a new folder\n")
        return 2
    os.environ.pop("AWS_PROFILE", None)
    arguments.out.mkdir(parents=True)
    started = datetime.now(UTC)
    results = [scenario_result(scenario, arguments.out) for scenario in SCENARIOS if scenario.name in chosen]
    root_results = secret_metadata_root_cases.run_all(arguments.out / "root", None if arguments.only is None else chosen)
    passed = all(result["matches_expectation"] for result in results) and all(all(checks.values()) for checks in root_results.values())
    record = {
        "run_at_utc": started.strftime("%Y%m%dT%H%M%SZ"),
        "provider": PROVIDER_VERSION,
        "sentinel_is_synthetic": True,
        "passed": passed,
        "results": results,
        "root_results": root_results,
    }
    (arguments.out / "result.json").write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    for result in results:
        sys.stdout.write(result_lines(result))
    for name, checks in root_results.items():
        sys.stdout.write(check_lines(name, checks))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(exit_code(main, secret_metadata_root_cases.without_values))
