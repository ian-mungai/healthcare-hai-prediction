"""The GitHub sign-in roles trust the repository that ``.env`` names, never a committed one.

The cases run the real renderer and the real wrapper in a copy of the scripts, with a real Git checkout and inert terraform, aws and gh programs, so no case
reaches AWS or GitHub.
"""

import json
import os
import re
import shlex
import shutil
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import github_code_staging_bootstrap, render_project_config
from scripts.infrastructure.github_stand_in import ANSWER, ORIGIN, REPOSITORY, subject_read
from scripts.infrastructure.render_project_config import with_project_names
from scripts.process import CompletedProcess, run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
SETTING = "GITHUB_REPOSITORY"
VARIABLE = "github_oidc_subject_prefix"
PREFIX = str(ANSWER["sub_claim_prefix"])
HOST = "github.com"
ACCOUNT = "111111111111"
KEY = f"arn:aws:kms:eu-west-1:{ACCOUNT}:key/00000000-0000-0000-0000-000000000000"
SETTINGS = {
    "AWS_ACCOUNT_ID": ACCOUNT,
    "AWS_PROFILE": "example_project_dev",
    "AWS_REGION": "eu-west-1",
    "ENVIRONMENT": "dev",
    "PROJECT_NAME": "example_project",
    "S3_BUCKET": "example-project-ci-bucket",
}
ADMINISTRATOR = ("--admin-profile", "example_admin")
# The renders whose stack names the GitHub roles: the IAM stack creates them, and the key policy of the storage stack names them from the step after the key.
NEEDING = {
    "iam": ("--stack", "iam"),
    "iam_administrator": ("--stack", "iam", *ADMINISTRATOR),
    "both": ("--stack", "both"),
    "storage": ("--stack", "storage"),
    "storage_cutover": ("--stack", "storage", "--data-key-cutover"),
}
# The storage renders of the steps before any project role exists, and the DVC remote.
EARLIER = {
    "storage_before_the_key": ("--stack", "storage", "--before-data-key"),
    "storage_key_plan": ("--stack", "storage", "--data-key-cutover", *ADMINISTRATOR),
    "dvc": ("--stack", "dvc"),
}
IAM_INPUTS = ("infra/iam/deployment.auto.tfvars.json", "infra/iam/preparation.auto.tfvars.json")
STORAGE_INPUTS = "infra/deployment.auto.tfvars.json"
# The two variables as infra/iam/github_oidc_variables.tf declared them while the repository was a committed default, for a synthetic repository.
# A saved plan holds no validation, so they are left out.
COMMITTED_REPOSITORY = f'variable "github_repository" {{\n  type     = string\n  default  = "{REPOSITORY}"\n  nullable = false\n}}\n'
COMMITTED_PREFIX = f'variable "{VARIABLE}" {{\n  type     = string\n  default  = "{PREFIX}"\n  nullable = false\n}}\n'
PRESENT_PREFIX = f'variable "{VARIABLE}" {{\n  type     = string\n  nullable = false\n}}\n'
PLACEHOLDER = "your-github-name/your-repository"
MALFORMED = {
    "empty": "",
    "a_name_alone": "example-repository",
    "a_pattern": "example-owner/*",
    "a_placeholder_of_gh": "{owner}/{repo}",
    "a_deeper_path": f"{REPOSITORY}/issues",
    "an_address": ORIGIN,
    "the_subject_prefix": PREFIX,
    "a_line_break": f'"{REPOSITORY}\\n"',
}


def answers(text: str, code: int = 0) -> str:
    """The shell text of a ``gh`` that prints ``text`` and ends with ``code``."""
    return f"printf '%s' {shlex.quote(text)}\nprintf 'example private diagnostic' >&2\nexit {code}\n"


def changed(**fields: object) -> str:
    return answers(json.dumps({**ANSWER, **fields}))


def without(field: str) -> str:
    return answers(json.dumps({name: value for name, value in ANSWER.items() if name != field}))


GOOD = answers(json.dumps(ANSWER))
# What gh does (None: it is not installed) and the words of the refusal that say what to do.
UNUSABLE = {
    "gh_is_missing": (None, ("Install", "gh auth login")),
    "gh_is_not_signed_in": (answers("", 4), ("gh auth login", SETTING)),
    "the_repository_is_not_found": (answers('{"message": "Not Found", "status": "404"}', 1), ("gh auth login", SETTING)),
    "a_failed_call_with_a_good_text": (answers(json.dumps(ANSWER), 1), ("gh auth login", SETTING)),
    "no_text": (answers(""), ("gh api",)),
    "no_json": (answers("<html></html>"), ("gh api",)),
    "a_list": (answers(json.dumps([ANSWER])), ("gh api",)),
    "a_text": (answers(json.dumps(PREFIX)), ("gh api",)),
    "no_immutable_field": (without("use_immutable_subject"), ("use_immutable_subject=true",)),
    "immutable_is_off": (changed(use_immutable_subject=False), ("use_immutable_subject=true",)),
    "immutable_is_a_text": (changed(use_immutable_subject="true"), ("use_immutable_subject=true",)),
    "no_default_field": (without("use_default"), ("use_default=true",)),
    "a_changed_claim_form": (changed(use_default=False, include_claim_keys=["repo", "context"]), ("use_default=true",)),
    "no_prefix_field": (without("sub_claim_prefix"), ("gh api",)),
    "a_null_prefix": (changed(sub_claim_prefix=None), ("gh api",)),
    "the_name_form": (changed(sub_claim_prefix=f"repo:{REPOSITORY}"), ("gh api",)),
    "no_repository_id": (changed(sub_claim_prefix="repo:example-owner@111/example-repository"), ("gh api",)),
    "a_pattern": (changed(sub_claim_prefix="repo:example-owner@111/*@222"), ("gh api",)),
    "a_trailing_claim": (changed(sub_claim_prefix=f"{PREFIX}:ref:refs/heads/main"), ("gh api",)),
    "a_trailing_line": (changed(sub_claim_prefix=f"{PREFIX}\n"), ("gh api",)),
    "another_owner": (changed(sub_claim_prefix="repo:other-owner@111/example-repository@222"), ("another repository", SETTING)),
    "another_name": (changed(sub_claim_prefix="repo:example-owner@111/other-repository@222"), ("another repository", SETTING)),
    "a_repeated_field": (answers('{"use_default": false, ' + json.dumps(ANSWER)[1:]), ("gh api",)),
    "a_repeated_prefix": (answers('{"sub_claim_prefix": "repo:other-owner@111/other-repository@222", ' + json.dumps(ANSWER)[1:]), ("gh api",)),
}


class Checkout:
    """A copy of the scripts and the configuration in a Git checkout, with inert programs that record their calls."""

    def __init__(self, base: Path) -> None:
        self.root = base / "checkout"
        self.tools = base / "tools"
        self.calls = base / "calls"
        self.reads = base / "reads"
        self.plan = base / "plan.json"
        for folder in ("scripts", "orchestration", "config"):
            shutil.copytree(ROOT / folder, self.root / folder, ignore=shutil.ignore_patterns("__pycache__"))
        # No service on the key: the renderer would read the cutover record from the bucket.
        preparation = self.root / "config/aws/iam_preparation.json"
        preparation.write_text(json.dumps({**json.loads(preparation.read_text(encoding="utf-8")), "data_key_services": []}), encoding="utf-8")
        self.tools.mkdir()
        state = json.dumps({"outputs": {"bucket_name": {"value": SETTINGS["S3_BUCKET"]}}, "resources": []})
        identity = json.dumps({"Account": ACCOUNT, "Arn": f"arn:aws:iam::{ACCOUNT}:user/{SETTINGS['AWS_PROFILE']}"})
        programs = {
            "terraform": f"""printf '%s\\n' "$2" >> "{self.calls}"
case "$2" in
  output) printf '%s' '"{KEY}"' ;;
  state) printf '%s' '{state}' ;;
  show) cat "{self.plan}" ;;
  plan | apply) ;;
  *) exit 9 ;;
esac
""",
            "aws": f"printf '%s' '{identity}'\n",
        }
        for name, body in programs.items():
            (self.tools / name).write_text(f"#!/bin/bash\n{body}", encoding="utf-8")
            (self.tools / name).chmod(0o700)
        for name in ("bash", "cat", "dirname", "git", "mkdir"):
            (self.tools / name).symlink_to(shutil.which(name) or "")
        # Only the tools folder: a runner of GitHub has a real gh in /usr/bin and sets GITHUB_REPOSITORY.
        self.environment = {
            "PATH": str(self.tools),
            SETTING: "other-owner/other-repository",
            "HOME": str(base),
            "PYTHON_BIN": sys.executable,
            "PYTHONDONTWRITEBYTECODE": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
        }
        self.git("init", "--quiet")

    def git(self, *arguments: str) -> None:
        result = run_command("git", ["-C", str(self.root), *arguments], env=self.environment, timeout=60)
        check(result.returncode == 0, result.stderr)

    def github(self, body: str | None) -> None:
        """The stand-in ``gh`` records its arguments and runs ``body``; ``None`` takes the program away."""
        program = self.tools / "gh"
        program.unlink(missing_ok=True)
        if body is not None:
            program.write_text(f'#!/bin/bash\nprintf \'%s\\n\' "$*" >> "{self.reads}"\n{body}', encoding="utf-8")
            program.chmod(0o700)

    def prepare(self, setting: str | None, origin: str | None, github: str | None = GOOD) -> None:
        """A fresh checkout state: the settings, the origin remote, the answer of GitHub and no rendered input."""
        self.github(github)
        self.reads.unlink(missing_ok=True)
        shutil.rmtree(self.root / "infra", ignore_errors=True)
        (self.root / "infra/iam").mkdir(parents=True)
        # The renderer moves the parameter names that the IAM variables default to.
        for source in (ROOT / "infra/iam").glob("*.tf"):
            shutil.copy(source, self.root / "infra/iam" / source.name)
        self.calls.unlink(missing_ok=True)
        lines = [f"{name}={value}" for name, value in SETTINGS.items()] + ([] if setting is None else [f"{SETTING}={setting}"])
        (self.root / ".env").write_text("\n".join(lines) + "\n", encoding="utf-8")
        run_command("git", ["-C", str(self.root), "remote", "remove", "origin"], env=self.environment, timeout=60)
        if origin is not None:
            self.git("remote", "add", "origin", origin)

    def render(self, *arguments: str) -> CompletedProcess:
        module = ["-m", "scripts.infrastructure.render_project_config", *arguments]
        if "dvc" in arguments:
            module += ["--dvc-config", str(self.root / "infra/dvc_remote")]
        return run_command(sys.executable, module, cwd=self.root, env=self.environment, timeout=120)

    def wrapper(self, *arguments: str) -> CompletedProcess:
        script = self.root / "call_wrapper.sh"
        script.write_text(f"exec bash scripts/infrastructure/terraform.sh {shlex.join(arguments)}\n", encoding="utf-8")
        return run_command("bash", ["call_wrapper.sh"], cwd=self.root, env=self.environment, timeout=120)

    def called(self) -> list[str]:
        return self.calls.read_text(encoding="utf-8").split() if self.calls.exists() else []

    def asked(self) -> list[str]:
        return self.reads.read_text(encoding="utf-8").splitlines() if self.reads.exists() else []

    def written(self) -> list[str]:
        return sorted(path.relative_to(self.root).as_posix() for path in (self.root / "infra").rglob("*") if path.is_file() and path.suffix != ".tf")

    def inputs(self, *names: str) -> dict[str, Any]:
        return {name: value for path in names for name, value in json.loads((self.root / path).read_text(encoding="utf-8")).items()}

    def iam_inputs(self) -> dict[str, Any]:
        return self.inputs(IAM_INPUTS[0])

    def save_plan(self, folder: Path, declarations: str, values: Mapping[str, object]) -> None:
        """Plan ``values`` with the real Terraform for a stack that declares its variables as ``declarations``, without a provider. The stand-in shows it."""
        (folder / "variables.tf").write_text(declarations, encoding="utf-8")
        (folder / "inputs.auto.tfvars.json").write_text(json.dumps(values), encoding="utf-8")
        environment = {**os.environ, "CHECKPOINT_DISABLE": "1", "TF_IN_AUTOMATION": "1"}
        for arguments in (["plan", "-input=false", "-lock=false", "-no-color", "-out=saved.tfplan"], ["show", "-json", "saved.tfplan"]):
            result = run_command("terraform", [f"-chdir={folder}", *arguments], env=environment, timeout=120)
            check(result.returncode == 0, result.stderr[-900:])
        self.plan.write_text(result.stdout, encoding="utf-8")


@pytest.fixture(scope="module")
def checkout(tmp_path_factory: pytest.TempPathFactory) -> Checkout:
    return Checkout(tmp_path_factory.mktemp("github_trust"))


def refused(checkout: Checkout, result: CompletedProcess, *parts: str) -> None:
    """The renderer stopped with one plain message that holds ``parts``, wrote no input and started no Terraform plan or apply."""
    check(result.returncode == 2 and not result.stdout, f"the render stops: {result.returncode} {result.stdout} {result.stderr[-900:]}")
    check(all(part in result.stderr for part in parts), f"the message holds {parts}: {result.stderr[-900:]}")
    check(checkout.written() == [], f"no input is written: {checkout.written()}")
    check(not {"plan", "apply"} & set(checkout.called()), f"no plan and no apply runs: {checkout.called()}")


@pytest.mark.parametrize("name", NEEDING)
def test_a_render_that_names_the_github_roles_stops_without_the_setting(checkout: Checkout, name: str) -> None:
    checkout.prepare(None, ORIGIN)
    refused(checkout, checkout.render(*NEEDING[name]), f"{SETTING}=<owner>/<name>", ".env")
    check(checkout.asked() == [], "GitHub is not asked")


@pytest.mark.parametrize("name", NEEDING)
def test_a_render_that_names_the_github_roles_asks_github_once(checkout: Checkout, name: str) -> None:
    checkout.prepare(REPOSITORY, ORIGIN)
    result = checkout.render(*NEEDING[name])
    check(result.returncode == 0, result.stderr[-900:])
    check(checkout.asked() == [subject_read(REPOSITORY)], f"one read: {checkout.asked()}")
    rendered = {"both": (IAM_INPUTS[0], STORAGE_INPUTS)}.get(name, (STORAGE_INPUTS if "storage" in name else IAM_INPUTS[0],))
    check(all(checkout.inputs(path).get(VARIABLE) == PREFIX for path in rendered), f"each rendered input is the prefix that GitHub sends: {rendered}")


@pytest.mark.parametrize("name", EARLIER)
@pytest.mark.parametrize("setting", [None, PLACEHOLDER, MALFORMED["a_pattern"]], ids=["not_set", "the_placeholder", "a_pattern"])
def test_the_steps_before_the_roles_need_no_setting_no_origin_and_no_gh(checkout: Checkout, name: str, setting: str | None) -> None:
    checkout.prepare(setting, None, None)
    result = checkout.render(*EARLIER[name])
    check(result.returncode == 0 and len(checkout.written()) == 1, f"{name} renders: {result.stderr[-900:]} {checkout.written()}")
    check(PREFIX.encode() not in (checkout.root / checkout.written()[0]).read_bytes(), "no input names a repository")


@pytest.mark.parametrize("name", MALFORMED)
def test_a_malformed_setting_is_refused_and_not_echoed(checkout: Checkout, name: str) -> None:
    checkout.prepare(MALFORMED[name], ORIGIN)
    result = checkout.render("--stack", "iam")
    refused(checkout, result, f"{SETTING}=<owner>/<name>", ".env")
    check(not MALFORMED[name] or MALFORMED[name] not in result.stderr, "the value is not echoed")
    check(checkout.asked() == [], "GitHub is not asked")


@pytest.mark.parametrize("name", UNUSABLE)
def test_an_answer_that_no_trust_can_be_built_on_is_refused(checkout: Checkout, name: str) -> None:
    body, parts = UNUSABLE[name]
    checkout.prepare(REPOSITORY, ORIGIN, body)
    result = checkout.render("--stack", "iam")
    refused(checkout, result, *parts)
    check(checkout.asked() == ([] if body is None else [subject_read(REPOSITORY)]), f"at most one read: {checkout.asked()}")
    check(not any(text in result.stderr for text in ("example private diagnostic", "@111", "other-", "Traceback")), "the answer is not echoed")


@pytest.mark.parametrize("name", NEEDING)
def test_no_render_that_names_the_roles_goes_on_without_the_answer(checkout: Checkout, name: str) -> None:
    checkout.prepare(REPOSITORY, ORIGIN, changed(use_immutable_subject=False))
    refused(checkout, checkout.render(*NEEDING[name]), "use_immutable_subject=true")


def test_an_answer_that_does_not_come_is_bounded(checkout: Checkout, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """The real call has a limit of at most two minutes; the case shortens it."""
    checkout.prepare(REPOSITORY, ORIGIN, "exec /bin/sleep 60\n")
    limits = []

    def shortened(program: str, arguments: list[str], timeout: float) -> CompletedProcess:
        limits.append((program, timeout))
        return run_command("gh", arguments, timeout=1)

    monkeypatch.setattr(github_code_staging_bootstrap, "run_command", shortened)
    monkeypatch.setattr(render_project_config, "REPO_ROOT", checkout.root)
    monkeypatch.setenv("PATH", checkout.environment["PATH"])
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "iam", "--env-file", str(checkout.root / ".env")])
    started = time.monotonic()
    with pytest.raises(SystemExit) as stopped:
        render_project_config.main()
    message = capsys.readouterr().err
    check(stopped.value.code == 2 and "in time" in message, message[-900:])
    check(len(limits) == 1 and limits[0][0] == "gh" and 0 < limits[0][1] <= 120 and time.monotonic() - started < 30, f"the call is bounded: {limits}")
    check(checkout.written() == [], f"no input is written: {checkout.written()}")


@pytest.mark.parametrize(
    "origin",
    [
        ORIGIN,
        f"https://example-user:example-token@{HOST}/example-owner/example-repository.git",
        "https://github.com/example-owner/example-repository",
        "https://github.com/Example-Owner/example-repository.git",
        f"git@{HOST}:example-owner/example-repository.git",
        f"ssh://git@{HOST}/example-owner/example-repository.git",
    ],
)
def test_the_iam_plan_trusts_the_repository_of_the_setting_and_the_origin(checkout: Checkout, origin: str) -> None:
    checkout.prepare(REPOSITORY, origin)
    result = checkout.wrapper("--iam", "plan")
    check(result.returncode == 0 and checkout.called()[-1:] == ["plan"], f"the plan runs: {result.stderr[-900:]} {checkout.called()}")
    check(checkout.iam_inputs().get(VARIABLE) == PREFIX, "the rendered input is the prefix that GitHub sends")


@pytest.mark.parametrize("setting", [REPOSITORY, "Example-Owner/EXAMPLE-repository"])
def test_the_letter_case_of_the_answer_is_rendered(checkout: Checkout, setting: str) -> None:
    sent = "repo:Example-owner@111/Example-Repository@222"
    checkout.prepare(setting, ORIGIN, changed(sub_claim_prefix=sent))
    result = checkout.render("--stack", "iam")
    check(result.returncode == 0 and checkout.iam_inputs().get(VARIABLE) == sent, f"GitHub decides the letter case: {result.stderr[-900:]}")


def test_the_present_deployment_renders_its_present_trust(checkout: Checkout) -> None:
    """The prefix whose trusts infra/iam/tests/github_oidc.tftest.hcl holds as literals comes back from the name of its repository."""
    golden = (ROOT / "infra/iam/tests/github_oidc.tftest.hcl").read_text(encoding="utf-8")
    found = re.search(r'^variables \{[^}]*^  github_oidc_subject_prefix *= *"(repo:[^"]+)"$', golden, re.M)
    prefix = found.group(1) if found else ""
    repository = re.sub(r"@[0-9]+", "", prefix).removeprefix("repo:")
    checkout.prepare(repository, f"https://{HOST}/{repository}.git", changed(sub_claim_prefix=prefix))
    with (checkout.root / ".env").open("a", encoding="utf-8") as settings:
        settings.write("GLUE_SHORT_NAMES=true\n")
    result = checkout.render("--stack", "both")
    check(result.returncode == 0, result.stderr[-900:])
    common = {
        "aws_profile": SETTINGS["AWS_PROFILE"],
        "aws_region": SETTINGS["AWS_REGION"],
        "data_bucket_name": SETTINGS["S3_BUCKET"],
        "environment": SETTINGS["ENVIRONMENT"],
        "expected_account_id": ACCOUNT,
        "project_name": SETTINGS["PROJECT_NAME"],
    }
    check(checkout.iam_inputs() == {**with_project_names(common), VARIABLE: prefix}, "the IAM inputs are the settings, their names and the present prefix")
    check(checkout.inputs(STORAGE_INPUTS) == {**common, VARIABLE: prefix}, "the storage inputs are the settings and the present prefix")


@pytest.mark.parametrize("name", ["iam", "storage"])
@pytest.mark.parametrize(
    "origin",
    [
        "https://github.com/other-owner/example-repository.git",
        "https://github.com/example-owner/other-repository.git",
        "https://github.com/example-owner/example-repository-two.git",
        "https://github.com.example.org/example-owner/example-repository.git",
        "https://example.org/github.com/example-owner/example-repository.git",
        f"https://example-token@{HOST}/other-owner/example-repository.git",
        f"https://example.org?example-token=@{HOST}/example-owner/example-repository.git",
        f"https://example.org#example-token@{HOST}/example-owner/example-repository.git",
        f"https://example.org\\@{HOST}/example-owner/example-repository.git",
        f"https://example-token@[example.org/@{HOST}/example-owner/example-repository.git",
        f"https://example-token@example.org@{HOST}/example-owner/example-repository.git",
        f"https://example-token@{HOST}:8443/example-owner/example-repository.git",
        "https://github.com/example-owner/example-repository.git?example-token",
        "https://github.com/example-owner/example-repository.git#example-token",
        "https://github.com/example-owner/example-repository/other-owner",
        "https://github.com/example-owner/example-repository/",
        "http://github.com/example-owner/example-repository.git",
        "/srv/git/example-owner/example-repository.git",
        "git@g\u0131thub.com:example-owner/example-repository.git",
        "ssh://git@g\u0130thub.com/example-owner/example-repository.git",
        "https://g\u0131thub.com/example-owner/example-repository.git",
        None,
    ],
)
def test_an_origin_of_another_repository_is_refused_and_not_echoed(checkout: Checkout, name: str, origin: str | None) -> None:
    checkout.prepare(REPOSITORY, origin)
    result = checkout.render(*NEEDING[name])
    refused(checkout, result, SETTING, "origin")
    check(not any(text in result.stderr for text in (REPOSITORY, "other-owner", "example-token", "example.org", "/srv/git")), "no value is echoed")
    check(checkout.asked() == [], "GitHub is not asked")


def test_a_plan_without_the_setting_never_reaches_the_delivery_roles(checkout: Checkout) -> None:
    """A deployment whose settings lack the line stops before Terraform, so no plan can remove its roles."""
    checkout.prepare(None, ORIGIN)
    refused(checkout, checkout.wrapper("--iam", "plan"), SETTING)
    checkout.prepare(None, ORIGIN)
    refused(checkout, checkout.wrapper("--iam", "apply", "reviewed.tfplan"), SETTING)


@pytest.mark.parametrize(
    ("saved", "applied"),
    [(PREFIX, True), ("repo:other-owner@111/example-repository@222", False), ("repo:example-owner@111/example-repository@223", False), (None, False)],
    ids=["the_setting", "another_owner", "another_repository_id", "no_value"],
)
def test_only_a_saved_plan_of_the_same_repository_is_applied(checkout: Checkout, saved: str | None, applied: bool) -> None:
    checkout.prepare(REPOSITORY, ORIGIN)
    first = checkout.render("--stack", "iam")
    check(first.returncode == 0, first.stderr[-900:])
    inputs = {**checkout.iam_inputs(), **json.loads((checkout.root / "infra/iam/preparation.auto.tfvars.json").read_text(encoding="utf-8")), VARIABLE: saved}
    variables = {name: {"value": value} for name, value in inputs.items() if value is not None or name != VARIABLE}
    checkout.plan.write_text(json.dumps({"complete": True, "variables": variables}), encoding="utf-8")
    checkout.calls.unlink()
    result = checkout.wrapper("--iam", "apply", str(checkout.plan))
    check((result.returncode == 0) == applied, f"applied {applied}: {result.stderr[-900:]}")
    check(("apply" in checkout.called()) == applied, f"terraform apply runs only for the plan of the setting: {checkout.called()}")
    if not applied:
        check("Saved plan inputs differ from .env" in result.stderr, result.stderr[-900:])


def test_an_id_that_changed_later_is_never_applied_from_an_older_plan(checkout: Checkout) -> None:
    """Another repository under the same name has another ID: the rendered inputs are stale and the older plan is refused, and a new plan gets the new ID."""
    checkout.prepare(REPOSITORY, ORIGIN)
    check(checkout.render("--stack", "iam").returncode == 0, "the first render passes")
    inputs = {**checkout.iam_inputs(), **json.loads((checkout.root / "infra/iam/preparation.auto.tfvars.json").read_text(encoding="utf-8"))}
    checkout.plan.write_text(json.dumps({"complete": True, "variables": {name: {"value": value} for name, value in inputs.items()}}), encoding="utf-8")
    check(checkout.render("--stack", "iam", "--check").returncode == 0, "the same answer matches the rendered inputs")
    later = "repo:example-owner@111/example-repository@999"
    checkout.github(changed(sub_claim_prefix=later))
    stale = checkout.render("--stack", "iam", "--check")
    check(stale.returncode == 2 and "Generated configuration is stale" in stale.stderr, stale.stderr[-900:])
    checkout.calls.unlink()
    result = checkout.wrapper("--iam", "apply", str(checkout.plan))
    check(result.returncode != 0 and "Saved plan inputs differ from .env" in result.stderr, result.stderr[-900:])
    check("apply" not in checkout.called(), f"nothing is applied: {checkout.called()}")
    check(checkout.wrapper("--iam", "plan").returncode == 0 and checkout.iam_inputs().get(VARIABLE) == later, "a new plan holds the new ID")


DECLARATIONS = {
    "the_present_ones": (PRESENT_PREFIX, True),
    "the_ones_of_a_committed_repository": (COMMITTED_REPOSITORY + COMMITTED_PREFIX, False),
    "the_deleted_variable": (COMMITTED_REPOSITORY + PRESENT_PREFIX, False),
    "a_default_prefix": (COMMITTED_PREFIX, False),
}


@pytest.mark.parametrize("name", DECLARATIONS)
def test_a_plan_of_a_committed_repository_is_never_applied(checkout: Checkout, tmp_path: Path, name: str) -> None:
    """A plan that was saved while the repository was a committed default holds the same values as a plan of today, so only its declarations tell it apart."""
    declarations, applied = DECLARATIONS[name]
    checkout.prepare(REPOSITORY, ORIGIN)
    check(checkout.render("--stack", "iam").returncode == 0, "the render passes")
    values = checkout.inputs(*IAM_INPUTS)
    others = "".join(f'variable "{key}" {{\n  type = any\n}}\n' for key in values if key != VARIABLE)
    checkout.save_plan(tmp_path, declarations + others, {key: value for key, value in values.items() if key != VARIABLE or PRESENT_PREFIX in declarations})
    checkout.calls.unlink()
    result = checkout.wrapper("--iam", "apply", str(checkout.plan))
    check((result.returncode == 0) == applied, f"applied {applied}: {result.stderr[-900:]}")
    check(("apply" in checkout.called()) == applied, f"terraform apply runs only for a plan of the setting: {checkout.called()}")
    check(applied or SETTING in result.stderr, f"the refusal names the setting: {result.stderr[-900:]}")


def storage_check(checkout: Checkout, *arguments: str) -> CompletedProcess:
    return checkout.render(*arguments, "--check", "--check-plan", str(checkout.plan))


@pytest.mark.parametrize("name", ["storage", "storage_cutover"])
def test_a_storage_plan_that_names_the_roles_is_bound_to_the_repository(checkout: Checkout, tmp_path: Path, name: str) -> None:
    declarations = (ROOT / "infra/variables.tf").read_text(encoding="utf-8")
    checkout.prepare(REPOSITORY, ORIGIN)
    check(checkout.render(*NEEDING[name]).returncode == 0, "the render passes")
    values = checkout.inputs(STORAGE_INPUTS)
    checkout.save_plan(tmp_path, declarations, values)
    same = storage_check(checkout, *NEEDING[name])
    check(same.returncode == 0, f"the same answer matches the inputs and the plan: {same.stderr[-900:]}")
    saved = json.loads(checkout.plan.read_text(encoding="utf-8"))
    checkout.github(changed(sub_claim_prefix="repo:example-owner@111/example-repository@999"))
    stale = checkout.render(*NEEDING[name], "--check")
    check(stale.returncode == 2 and "Generated configuration is stale" in stale.stderr, f"another ID makes the inputs stale: {stale.stderr[-900:]}")
    older = storage_check(checkout, *NEEDING[name])
    check(older.returncode == 2 and "Saved plan inputs differ from .env" in older.stderr, f"another ID refuses the older plan: {older.stderr[-900:]}")
    checkout.github(GOOD)
    saved["configuration"]["root_module"]["variables"][VARIABLE]["default"] = PREFIX
    checkout.plan.write_text(json.dumps(saved), encoding="utf-8")
    committed = storage_check(checkout, *NEEDING[name])
    check(committed.returncode == 2 and SETTING in committed.stderr, f"a plan of a committed prefix is refused: {committed.stderr[-900:]}")


@pytest.mark.parametrize("name", ["storage", "storage_cutover"])
def test_a_storage_plan_that_holds_no_repository_is_refused(checkout: Checkout, tmp_path: Path, name: str) -> None:
    """A plan that was saved before the storage stack took the prefix."""
    checkout.prepare(REPOSITORY, ORIGIN)
    check(checkout.render(*NEEDING[name]).returncode == 0, "the render passes")
    values = {key: value for key, value in checkout.inputs(STORAGE_INPUTS).items() if key != VARIABLE}
    checkout.save_plan(tmp_path, "".join(f'variable "{key}" {{\n  type = any\n}}\n' for key in values), values)
    result = storage_check(checkout, *NEEDING[name])
    check(result.returncode == 2 and "Saved plan inputs differ from .env" in result.stderr, f"{result.returncode}: {result.stderr[-900:]}")


@pytest.mark.parametrize("name", ["storage_before_the_key", "storage_key_plan"])
def test_a_storage_plan_before_the_roles_is_checked_without_github(checkout: Checkout, tmp_path: Path, name: str) -> None:
    checkout.prepare(None, None, None)
    check(checkout.render(*EARLIER[name]).returncode == 0, "the render passes")
    checkout.save_plan(tmp_path, (ROOT / "infra/variables.tf").read_text(encoding="utf-8"), checkout.inputs(STORAGE_INPUTS))
    result = storage_check(checkout, *EARLIER[name])
    check(result.returncode == 0, result.stderr[-900:])
    declared = checkout.inputs(STORAGE_INPUTS)
    check(VARIABLE in declared and declared[VARIABLE] is None, "the input says that this plan names no repository")
    values = {key: value for key, value in declared.items() if key != VARIABLE}
    checkout.save_plan(tmp_path, "".join(f'variable "{key}" {{\n  type = any\n}}\n' for key in values), values)
    older = storage_check(checkout, *EARLIER[name])
    check(older.returncode == 2 and "Saved plan inputs differ from .env" in older.stderr, f"a plan from before the input is refused: {older.stderr[-900:]}")


VARIABLE_FILES = {"iam": "infra/iam/github_oidc_variables.tf", "storage": "infra/variables.tf"}


def providerless_plan(folder: Path, stack: str, values: Mapping[str, str]) -> CompletedProcess:
    """Plan the committed variable file of the stack with Terraform, without a provider."""
    shutil.copy2(ROOT / VARIABLE_FILES[stack], folder)
    if stack == "iam":
        (folder / "account.tf").write_text('variable "expected_account_id" {\n  type = string\n}\n', encoding="utf-8")
    else:
        values = {
            "aws_profile": SETTINGS["AWS_PROFILE"],
            "aws_region": SETTINGS["AWS_REGION"],
            "data_bucket_name": SETTINGS["S3_BUCKET"],
            "environment": SETTINGS["ENVIRONMENT"],
            "project_name": SETTINGS["PROJECT_NAME"],
            **values,
        }
    (folder / "inputs.auto.tfvars.json").write_text(json.dumps({"expected_account_id": ACCOUNT, **values}), encoding="utf-8")
    environment = {**os.environ, "CHECKPOINT_DISABLE": "1", "TF_IN_AUTOMATION": "1"}
    return run_command("terraform", [f"-chdir={folder}", "plan", "-input=false", "-lock=false", "-no-color"], env=environment, timeout=120)


@pytest.mark.parametrize(("stack", "words"), [("iam", f'variable "{VARIABLE}" is not set'), ("storage", SETTING)], ids=["iam", "storage"])
def test_no_committed_default_names_a_repository(tmp_path: Path, stack: str, words: str) -> None:
    result = providerless_plan(tmp_path, stack, {})
    check(result.returncode != 0 and words in " ".join(result.stderr.split()), f"Terraform needs the value: {result.returncode} {result.stderr[-900:]}")
    given = providerless_plan(tmp_path, stack, {VARIABLE: PREFIX})
    check(given.returncode == 0, given.stderr[-900:])
    pattern = providerless_plan(tmp_path, stack, {VARIABLE: "repo:example-owner@111/*"})
    check(pattern.returncode != 0 and "ID form" in pattern.stderr, f"a pattern is refused: {pattern.returncode} {pattern.stderr[-900:]}")
