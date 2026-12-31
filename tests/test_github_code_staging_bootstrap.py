"""The code-staging bootstrap: the GitHub environment and variables the staging workflow needs, set from .env and Terraform and read back, and their removal.

The cases run the script in this process against a stand-in of the GitHub API, of Terraform and of the Git remote. One case runs the real command with the
stand-in as the ``gh`` on its path. No real ``gh`` or ``terraform`` call is made.
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import github_code_staging_bootstrap as bootstrap
from scripts.process import TimeoutExpired, run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]

PROJECT, REGION, REPOSITORY = "example_project", "us-west-2", "example-owner/example-repo"
HOST = "github.com"
ENV_TEXT = f'PROJECT_NAME={PROJECT}\nAWS_REGION="{REGION}"\nAWS_PROFILE=example_profile\nS3_BUCKET=example-bucket\n'
CONTRACT = {"enabled": True, "repository": REPOSITORY, "roles": {"code_staging": "example_role"}, "subjects": {}, "state_stack": {}}
WANTED = {"CODE_RUN_PARAMETER": f"/{PROJECT}/current_code_run", "AWS_REGION": REGION, "OIDC_DELIVERY_ENABLED": "true"}
ENVIRONMENT_PATH = f"repos/{REPOSITORY}/environments/code-staging"
PRIVATE = "EXAMPLE-PRIVATE-TEXT"


class Stopped(BaseException):
    """The command ends at one call, as when its terminal is closed."""


class Github:
    """A stand-in of GitHub's environment, branch policy and variable calls, and of ``terraform output``. It records every call in order."""

    def __init__(self, contract: Any = CONTRACT, signed_in: bool = True) -> None:
        self.contract, self.signed_in = contract, signed_in
        self.calls: list[list[str]] = []
        self.environment: dict[str, Any] | None = None
        self.policies: list[dict[str, Any]] = []
        self.variables: dict[str, str] = {}
        self.next_id = 1
        self.ignore_variable_writes = False
        self.keep_reviewers = False
        self.origin: str | None = f"https://github.com/{REPOSITORY}.git"
        self.other_environments: list[str] = []
        self.environment_name = "code-staging"
        self.inside: dict[str, list[str]] = {"secrets": [], "variables": [], "deployment_protection_rules": []}
        self.fail_at: int | None = None
        self.stop_at: tuple[int, bool] | None = None
        self.keep_after_delete: set[str] = set()
        self.miscount: tuple[str, int] | None = None
        self.silent_at: int | None = None
        self.reply_at: tuple[int, bytes] | None = None
        self.replies: list[str] = []
        self.new_fields = False
        self.same_page = False

    def __call__(self, program: str, args: list[str]) -> tuple[int, str]:
        self.calls.append([program, *args])
        number = len(self.calls)
        if number == self.fail_at:
            return 1, ""
        if number == self.silent_at:
            raise TimeoutExpired(program, 120.0)
        if self.stop_at == (number, False):
            raise Stopped
        answer = self.answer(program, args)
        if self.stop_at == (number, True):
            raise Stopped
        if self.reply_at and self.reply_at[0] == number:
            answer = 0, self.reply_at[1].decode()
        self.replies.append(answer[1])
        return answer

    def answer(self, program: str, args: list[str]) -> tuple[int, str]:
        if program == "git":
            return (0, f"{self.origin}\n") if args == ["remote", "get-url", "origin"] and self.origin else (2, "")
        if program == "terraform":
            return (0, json.dumps(self.contract)) if self.contract is not None else (1, "")
        if args[:2] == ["auth", "status"]:
            return (0, "") if self.signed_in else (1, "")
        if args[0] == "variable":
            return self.variable(args)
        return self.api(args)

    def variable(self, args: list[str]) -> tuple[int, str]:
        name = args[2]
        if args[1] == "set":
            if not self.ignore_variable_writes:
                self.variables[name] = args[args.index("--body") + 1]
            return 0, ""
        return (0, self.variables[name]) if name in self.variables else (1, "")

    def api(self, args: list[str]) -> tuple[int, str]:
        method = args[args.index("-X") + 1] if "-X" in args else "GET"
        path = next(item for item in args[1:] if item.startswith("repos/"))
        if "?" in path:
            return self.page(path)
        if method == "DELETE" and "/deployment-branch-policies/" not in path:
            return self.delete(path)
        body: dict[str, Any] = json.loads(Path(args[args.index("--input") + 1]).read_text()) if "--input" in args else {}
        if path.endswith("/deployment-branch-policies"):
            if method == "POST":
                self.policies.append({"id": self.next_id, "name": body["name"], "type": body["type"]})
                self.next_id += 1
                return 0, "{}"
            return 0, json.dumps({"total_count": len(self.policies), "branch_policies": self.policies})
        if "/deployment-branch-policies/" in path:
            self.policies = [item for item in self.policies if str(item["id"]) != path.rsplit("/", 1)[1]]
            return 0, ""
        if method == "PUT":
            reviewers = self.environment["reviewers"] if self.environment and self.keep_reviewers else body["reviewers"]
            self.environment = {"wait_timer": body["wait_timer"], "reviewers": reviewers, "policy": body["deployment_branch_policy"]}
            return 0, "{}"
        if self.environment is None:
            return 1, ""
        rules = [{"type": "wait_timer", "wait_timer": self.environment["wait_timer"]}] if self.environment["wait_timer"] else []
        rules += [{"type": "required_reviewers", "reviewers": self.environment["reviewers"]}] if self.environment["reviewers"] else []
        rules += [{"type": "branch_policy"}] if self.environment["policy"] else []
        return 0, json.dumps({"name": "code-staging", "protection_rules": rules, "deployment_branch_policy": self.environment["policy"]})

    def page(self, path: str) -> tuple[int, str]:
        """One page of a list, as GitHub gives it: the count of all entries and at most ``per_page`` of them."""
        where, _, query = path.partition("?")
        options = dict(item.split("=") for item in query.split("&"))
        size, number = int(options["per_page"]), 1 if self.same_page else int(options["page"])
        if len(self.calls) > 100:
            raise Stopped
        kind = where.rsplit("/", 1)[1]
        entries: list[dict[str, Any]]
        if where == f"repos/{REPOSITORY}/actions/variables":
            entries = [{"name": name, "value": value} for name, value in self.variables.items()]
        elif where == f"repos/{REPOSITORY}/environments":
            entries = [{"name": name, "protection_rules": [], "deployment_branch_policy": None} for name in self.other_environments]
            entries += [json.loads(self.api(["api", ENVIRONMENT_PATH])[1]) | {"name": self.environment_name}] if self.environment else []
        elif self.environment is None or not where.startswith(f"{ENVIRONMENT_PATH}/"):
            return 1, ""
        elif kind == "deployment-branch-policies":
            entries = self.policies
        elif kind == "deployment_protection_rules":
            entries = [{"id": index, "enabled": True, "app": {"slug": slug}} for index, slug in enumerate(self.inside[kind])]
        else:
            entries = [{"name": name} for name in self.inside[kind]]
        key = {"deployment-branch-policies": "branch_policies", "deployment_protection_rules": "custom_deployment_protection_rules"}.get(kind, kind)
        count = len(entries) + (self.miscount[1] if self.miscount and self.miscount[0] == kind else 0)
        text = json.dumps({"total_count": count, key: entries[size * (number - 1) : size * number]})
        return 0, json.dumps(json.loads(text, object_hook=lambda item: item | {"new_field": [PRIVATE]})) if self.new_fields else text

    def delete(self, path: str) -> tuple[int, str]:
        """The delete of one repository variable or of the environment with everything in it. What is not there is a failure, as in GitHub."""
        name = path.rsplit("/", 1)[1]
        if name in self.keep_after_delete:
            return 0, ""
        if path == ENVIRONMENT_PATH and self.environment is not None:
            self.environment, self.policies, self.inside = None, [], {kind: [] for kind in self.inside}
            return 0, ""
        if path == f"repos/{REPOSITORY}/actions/variables/{name}" and name in self.variables:
            del self.variables[name]
            return 0, ""
        return 1, '{"message": "Not Found", "status": "404"}'

    def writes(self) -> list[list[str]]:
        return [call for call in self.calls if call[0] == "gh" and (call[1] == "variable" and call[2] == "set" or "-X" in call and "GET" not in call)]


def run(tmp_path: Path, github: Github, env_text: str = ENV_TEXT) -> tuple[int, str]:
    env_file = tmp_path / ".env"
    env_file.write_text(env_text)
    lines: list[str] = []
    code = bootstrap.main(["--env-file", str(env_file)], github, lines.append)
    return code, "\n".join(lines)


def test_a_new_environment_gets_no_reviewers_no_wait_and_main_only_and_the_three_variables_from_env_and_terraform(tmp_path: Path) -> None:
    github = Github()
    code, shown = run(tmp_path, github)
    check(code == 0, f"the bootstrap failed: {shown}")
    check(
        github.environment == {"wait_timer": 0, "reviewers": [], "policy": {"protected_branches": False, "custom_branch_policies": True}},
        str(github.environment),
    )
    check([(item["name"], item["type"]) for item in github.policies] == [("main", "branch")], f"policies: {github.policies}")
    check(github.variables == WANTED, f"variables: {github.variables}")


def test_the_output_names_what_it_did_and_holds_no_value(tmp_path: Path) -> None:
    code, shown = run(tmp_path, Github())
    check(code == 0 and "code-staging" in shown and all(name in shown for name in WANTED), shown)
    check(
        all(secret not in shown for secret in (PROJECT, REGION, REPOSITORY, "example_profile", "example-bucket", "example_role")), f"a value is shown: {shown}"
    )


def test_a_second_run_changes_nothing_it_already_has(tmp_path: Path) -> None:
    github = Github()
    run(tmp_path, github)
    before = (json.dumps(github.environment), list(github.policies), dict(github.variables))
    seen = len(github.calls)
    code, shown = run(tmp_path, github)
    check(code == 0, shown)
    check((json.dumps(github.environment), github.policies, github.variables) == before, "the second run changed the state")
    check(not [call for call in github.calls[seen:] if "POST" in call or "DELETE" in call], "the main policy was created or deleted again")


def test_an_environment_with_reviewers_a_wait_timer_other_branches_and_wrong_variables_is_brought_to_the_wanted_state(tmp_path: Path) -> None:
    github = Github()
    github.environment = {"wait_timer": 30, "reviewers": [{"type": "User", "id": 1}], "policy": {"protected_branches": True, "custom_branch_policies": False}}
    github.policies = [{"id": 7, "name": "release/*", "type": "branch"}, {"id": 8, "name": "main", "type": "branch"}]
    github.next_id = 9
    github.variables = {"AWS_REGION": "eu-west-1", "OIDC_DELIVERY_ENABLED": "false", "OTHER": "keep"}
    code, shown = run(tmp_path, github)
    check(code == 0, shown)
    check(github.environment["wait_timer"] == 0 and github.environment["reviewers"] == [], f"{github.environment}")
    check([item["name"] for item in github.policies] == ["main"], f"policies: {github.policies}")
    check(github.variables == WANTED | {"OTHER": "keep"}, f"variables: {github.variables}")


def test_the_enabled_flag_of_terraform_gives_the_delivery_variable_and_nothing_is_typed(tmp_path: Path) -> None:
    github = Github(CONTRACT | {"enabled": False})
    code, _ = run(tmp_path, github)
    check(code == 0 and github.variables["OIDC_DELIVERY_ENABLED"] == "false", f"{github.variables}")


def test_a_difference_at_read_back_fails_names_the_variable_and_shows_no_value(tmp_path: Path) -> None:
    github = Github()
    github.ignore_variable_writes = True
    github.variables = {"AWS_REGION": "eu-west-1"}
    code, shown = run(tmp_path, github)
    check(code != 0 and "AWS_REGION" in shown and "differs" in shown and "eu-west-1" not in shown and REGION not in shown, f"{code}: {shown}")


def test_a_reviewer_that_stays_after_the_update_fails_the_read_back(tmp_path: Path) -> None:
    github = Github()
    github.environment = {"wait_timer": 0, "reviewers": [{"type": "User", "id": 1}], "policy": {"protected_branches": False, "custom_branch_policies": True}}
    github.keep_reviewers = True
    code, shown = run(tmp_path, github)
    check(code != 0 and "reviewers" in shown, f"{code}: {shown}")


@pytest.mark.parametrize(
    ("github", "env_text", "fragment"),
    [
        (Github(signed_in=False), ENV_TEXT, "gh"),
        (Github(contract=None), ENV_TEXT, "terraform"),
        (Github(contract={"enabled": "yes", "repository": REPOSITORY}), ENV_TEXT, "enabled"),
        (Github(contract={"enabled": True, "repository": "not a repository"}), ENV_TEXT, "repository"),
        (Github(contract=[1]), ENV_TEXT, "terraform"),
        (Github(), "AWS_REGION=us-west-2\n", "PROJECT_NAME"),
        (Github(), "PROJECT_NAME=has space\nAWS_REGION=us-west-2\n", "PROJECT_NAME"),
        (Github(), "PROJECT_NAME=example_project\nAWS_REGION=../x\n", "AWS_REGION"),
    ],
)
def test_a_missing_login_output_or_env_value_stops_before_any_write(tmp_path: Path, github: Github, env_text: str, fragment: str) -> None:
    code, shown = run(tmp_path, github, env_text)
    check(code != 0 and fragment in shown, f"{code}: {shown}")
    check(github.writes() == [] and github.environment is None, "something was written")


def test_the_environment_file_is_read_for_its_names_only_and_a_missing_file_stops_the_run(tmp_path: Path) -> None:
    github = Github()
    lines: list[str] = []
    check(bootstrap.main(["--env-file", str(tmp_path / "absent.env")], github, lines.append) != 0 and github.calls == [], f"{lines}: {github.calls}")


def test_the_default_runner_reports_a_program_it_does_not_run_as_a_failure() -> None:
    check(bootstrap.external("a-program-that-is-not-installed", [])[0] != 0, "an unknown program is not a failure")


SIGN_IN = [["terraform", "-chdir=infra/iam", "output", "-json", "github_oidc_contract"], ["gh", "auth", "status"]]
SET_ENVIRONMENT = [
    ["gh", "api", "-X", "PUT", ENVIRONMENT_PATH, "--input", "<body>"],
    ["gh", "api", "-X", "GET", f"{ENVIRONMENT_PATH}/deployment-branch-policies"],
]
ADD_MAIN = [["gh", "api", "-X", "POST", f"{ENVIRONMENT_PATH}/deployment-branch-policies", "--input", "<body>"]]
SET_VARIABLES = [["gh", "variable", "set", name, "--body", value, "--repo", REPOSITORY] for name, value in WANTED.items()]
READ_BACK = [
    ["gh", "api", "-X", "GET", ENVIRONMENT_PATH],
    ["gh", "api", "-X", "GET", f"{ENVIRONMENT_PATH}/deployment-branch-policies"],
    *[["gh", "variable", "get", name, "--repo", REPOSITORY] for name in WANTED],
]
SET_UP_LINES = [
    "environment code-staging: set with no reviewers, no wait timer and custom branch policies",
    "environment code-staging: the one branch policy is main",
    "variable CODE_RUN_PARAMETER: set",
    "variable AWS_REGION: set",
    "variable OIDC_DELIVERY_ENABLED: set",
    "read back: every part matches",
]


def without_body_files(calls: list[list[str]]) -> list[list[str]]:
    """The calls with the name of each temporary body file replaced, because it differs in every run."""
    return [[("<body>" if index and call[index - 1] == "--input" else item) for index, item in enumerate(call)] for call in calls]


def test_the_set_up_makes_exactly_these_calls_and_lines_and_a_second_run_adds_no_branch_policy(tmp_path: Path) -> None:
    github = Github()
    first = run(tmp_path, github)
    check(first == (0, "\n".join(SET_UP_LINES)), f"{first}")
    calls = without_body_files(github.calls)
    check(calls == [*SIGN_IN, *SET_ENVIRONMENT, *ADD_MAIN, *SET_VARIABLES, *READ_BACK], f"{calls}")
    github.calls.clear()
    second = run(tmp_path, github)
    check(second == first, f"{second}")
    calls = without_body_files(github.calls)
    check(calls == [*SIGN_IN, *SET_ENVIRONMENT, *SET_VARIABLES, *READ_BACK], f"{calls}")


REMOVAL_ENV = f"{ENV_TEXT}GITHUB_REPOSITORY={REPOSITORY}\n"
PARTS = ("variable OIDC_DELIVERY_ENABLED", "variable CODE_RUN_PARAMETER", "variable AWS_REGION", "environment code-staging")
KEPT_VARIABLES = {"DHI_TOKEN_SECRET_NAME": "example"} | {f"OTHER_{number}": "keep" for number in range(40)}
KEPT_ENVIRONMENTS = [f"other-{number}" for number in range(40)]


def set_up(tmp_path: Path) -> Github:
    """A repository after the set up, with variables and environments of its owner in front of the command's own, so that these are on a later page."""
    github = Github()
    github.variables, github.other_environments = dict(KEPT_VARIABLES), list(KEPT_ENVIRONMENTS)
    code, shown = run(tmp_path, github)
    check(code == 0 and github.variables == KEPT_VARIABLES | WANTED and github.environment is not None, f"the set up failed: {shown}")
    github.calls.clear()
    github.replies.clear()
    return github


def remove(tmp_path: Path, github: Github, typed: str | None = REPOSITORY, env_text: str = REMOVAL_ENV) -> tuple[int, str, list[str]]:
    """The exit code, the printed lines and what stood on the screen when the command asked. ``None`` is a closed input."""
    env_file = tmp_path / ".env"
    env_file.write_text(env_text)
    lines: list[str] = []
    asked: list[str] = []

    def ask(text: str) -> str:
        asked.append("\n".join([*lines, text]))
        if typed is None:
            raise EOFError
        return typed

    code = bootstrap.main(["--remove", "--env-file", str(env_file)], github, lines.append, ask)
    return code, "\n".join(lines), asked


def state(github: Github) -> str:
    return json.dumps([github.variables, github.environment, github.policies, github.other_environments, github.inside])


def check_only_the_own_parts_are_gone(github: Github, shown: str) -> None:
    check(github.variables == KEPT_VARIABLES and github.environment is None, f"{shown}: {github.variables} {github.environment}")
    check(github.other_environments == KEPT_ENVIRONMENTS, f"{github.other_environments}")


def test_the_removal_takes_back_exactly_what_the_set_up_made_after_it_showed_the_repository_and_the_list(tmp_path: Path) -> None:
    github = set_up(tmp_path)
    code, shown, asked = remove(tmp_path, github)
    check(code == 0, shown)
    check_only_the_own_parts_are_gone(github, shown)
    check(
        len(asked) == 1 and REPOSITORY in asked[0] and all(f"{part}: to remove" in asked[0] for part in PARTS), f"the question came without the list: {asked}"
    )
    check("removed" not in asked[0], f"something was removed before the question: {asked}")
    check([line for line in shown.splitlines() if line.endswith(": removed")] == [f"{part}: removed" for part in PARTS], shown)
    base = f"repos/{REPOSITORY}"
    paths = [f"{base}/actions/variables/{name}" for name in ("OIDC_DELIVERY_ENABLED", "CODE_RUN_PARAMETER", "AWS_REGION")] + [ENVIRONMENT_PATH]
    check(github.writes() == [["gh", "api", "--hostname", "github.com", "-X", "DELETE", path] for path in paths], f"{github.writes()}")
    check(not [call for call in github.calls if call[0] == "terraform"], "the removal needs the IAM stack")
    reads = [call[-1].partition("?")[0] for call in github.calls[-4:]]
    check(reads == [f"{base}/actions/variables"] * 2 + [f"{base}/environments"] * 2, f"the read back is not one list of each kind: {reads}")


def test_a_second_removal_reports_every_part_as_absent_and_asks_and_changes_nothing(tmp_path: Path) -> None:
    github = set_up(tmp_path)
    remove(tmp_path, github)
    github.calls.clear()
    code, shown, asked = remove(tmp_path, github)
    check(code == 0 and all(f"{part}: absent" in shown for part in PARTS) and "removed" not in shown, shown)
    check(asked == [] and github.writes() == [], f"{asked} {github.writes()}")


@pytest.mark.parametrize("gone", PARTS)
def test_a_part_that_is_already_gone_is_absent_and_the_others_are_removed(tmp_path: Path, gone: str) -> None:
    github = set_up(tmp_path)
    if gone.startswith("variable"):
        del github.variables[gone.split()[1]]
    else:
        github.environment, github.policies = None, []
    code, shown, _ = remove(tmp_path, github)
    check(code == 0 and f"{gone}: absent" in shown and f"{gone}: removed" not in shown, shown)
    check(all(f"{part}: removed" in shown for part in PARTS if part != gone), shown)
    check_only_the_own_parts_are_gone(github, shown)


@pytest.mark.parametrize(
    "typed", ["", "yes", "example-repo", "other-owner/example-repo", "example-owner/other-repo", f"{REPOSITORY} ", REPOSITORY.upper(), None]
)
def test_any_answer_but_the_exact_repository_name_is_refused_before_any_change(tmp_path: Path, typed: str | None) -> None:
    github = set_up(tmp_path)
    before = state(github)
    code, shown, asked = remove(tmp_path, github, typed)
    check(code == 1 and len(asked) == 1 and "typed" in shown, f"{code}: {shown}")
    check(state(github) == before and github.writes() == [], f"{github.writes()}")


@pytest.mark.parametrize(
    ("origin", "env_text", "signed_in", "fragment"),
    [
        ("https://github.com/other-owner/example-repo.git", REMOVAL_ENV, True, "origin"),
        ("https://github.com/example-owner/other-repo.git", REMOVAL_ENV, True, "origin"),
        (f"https://example.com/{REPOSITORY}.git", REMOVAL_ENV, True, "origin"),
        (f"https://github.com.example.com/{REPOSITORY}.git", REMOVAL_ENV, True, "origin"),
        (f"https://github.com/{REPOSITORY}/more", REMOVAL_ENV, True, "origin"),
        (None, REMOVAL_ENV, True, "origin"),
        (f"https://github.com/{REPOSITORY}.git", ENV_TEXT, True, "set GITHUB_REPOSITORY="),
        (f"https://github.com/{REPOSITORY}.git", f"{ENV_TEXT}GITHUB_REPOSITORY=\n", True, "set GITHUB_REPOSITORY="),
        (f"https://github.com/{REPOSITORY}.git", f"{ENV_TEXT}GITHUB_REPOSITORY=example-repo\n", True, "set GITHUB_REPOSITORY="),
        (f"https://github.com/{REPOSITORY}.git", REMOVAL_ENV, False, "gh auth login"),
    ],
)
def test_another_repository_a_missing_setting_or_no_sign_in_is_refused_before_the_question(
    tmp_path: Path, origin: str | None, env_text: str, signed_in: bool, fragment: str
) -> None:
    github = set_up(tmp_path)
    github.origin, github.signed_in = origin, signed_in
    before = state(github)
    code, shown, asked = remove(tmp_path, github, env_text=env_text)
    check(code == 1 and fragment in shown and asked == [], f"{code}: {shown} {asked}")
    check(state(github) == before and github.writes() == [], f"{github.writes()}")


@pytest.mark.parametrize("origin", [f"git@{HOST}:{{}}.git", f"ssh://git@{HOST}/{{}}.git", "https://github.com/{}", "https://github.com/{}/"])
def test_each_form_of_the_same_origin_is_taken_in_any_letter_case(tmp_path: Path, origin: str) -> None:
    github = set_up(tmp_path)
    github.origin = origin.format(REPOSITORY.title())
    code, shown, _ = remove(tmp_path, github)
    check(code == 0, shown)
    check_only_the_own_parts_are_gone(github, shown)


def with_reviewer(github: Github) -> None:
    check(github.environment is not None, "no environment")
    github.environment = (github.environment or {}) | {"reviewers": [{"type": "User", "id": 1}]}


def with_wait(github: Github) -> None:
    github.environment = (github.environment or {}) | {"wait_timer": 30}


def with_protected_branches(github: Github) -> None:
    github.environment = (github.environment or {}) | {"policy": {"protected_branches": True, "custom_branch_policies": False}}


def with_branch(github: Github) -> None:
    github.policies.append({"id": 90, "name": "release/*", "type": "branch"})


def with_tag(github: Github) -> None:
    github.policies.append({"id": 91, "name": "main", "type": "tag"})


def with_secret(github: Github) -> None:
    github.inside["secrets"].append("EXAMPLE_TOKEN")


def with_variable(github: Github) -> None:
    github.inside["variables"].append("EXAMPLE_SETTING")


def with_app(github: Github) -> None:
    github.inside["deployment_protection_rules"].append("example-gate")


@pytest.mark.parametrize(
    ("add", "named"),
    [
        (with_reviewer, "rule required_reviewers"),
        (with_wait, "rule wait_timer"),
        (with_protected_branches, "rule protected branches"),
        (with_branch, "branch rule release/*"),
        (with_tag, "tag rule main"),
        (with_secret, "secret EXAMPLE_TOKEN"),
        (with_variable, "variable EXAMPLE_SETTING"),
        (with_app, "rule of the app example-gate"),
    ],
)
def test_an_environment_with_a_part_of_its_owner_is_kept_and_the_part_is_named_before_the_question(
    tmp_path: Path, add: Callable[[Github], None], named: str
) -> None:
    github = set_up(tmp_path)
    add(github)
    before = state(github)
    code, shown, asked = remove(tmp_path, github)
    check(code == 1 and f"environment code-staging: holds {named}, which this command did not create" in shown.splitlines(), f"{code}: {shown}")
    check(shown.count("did not create") == 1, f"a part of the command is named as foreign: {shown}")
    check(asked == [] and state(github) == before and github.writes() == [], f"{asked} {github.writes()}")


@pytest.mark.parametrize("policy", [None, {"protected_branches": False, "custom_branch_policies": True}])
def test_an_environment_left_by_a_stopped_set_up_or_made_by_a_workflow_run_is_removed(tmp_path: Path, policy: dict[str, bool] | None) -> None:
    github = set_up(tmp_path)
    github.environment, github.policies = {"wait_timer": 0, "reviewers": [], "policy": policy}, []
    github.environment_name = "Code-Staging"
    code, shown, _ = remove(tmp_path, github)
    check(code == 0, shown)
    check_only_the_own_parts_are_gone(github, shown)


@pytest.mark.parametrize("name", ["OIDC_DELIVERY_ENABLED", "code-staging"])
def test_a_part_that_is_still_there_after_its_delete_fails_the_read_back(tmp_path: Path, name: str) -> None:
    github = set_up(tmp_path)
    github.keep_after_delete = {name}
    code, shown, _ = remove(tmp_path, github)
    check(code == 1 and "read back" in shown and name in shown.splitlines()[-1], f"{code}: {shown}")


COUNTED = ("variables", "environments", "deployment-branch-policies", "deployment_protection_rules", "secrets")
ONE_PAGE = [("variables", 30 - len(KEPT_VARIABLES | WANTED)), ("environments", 30 - len(KEPT_ENVIRONMENTS) - 1)]


@pytest.mark.parametrize(("kind", "difference"), [*[(kind, 1) for kind in COUNTED], *[(kind, -1) for kind in COUNTED], *ONE_PAGE])
def test_a_list_that_does_not_have_the_length_of_its_own_count_is_refused_before_the_question(tmp_path: Path, kind: str, difference: int) -> None:
    github = set_up(tmp_path)
    github.miscount = kind, difference
    before = state(github)
    code, shown, asked = remove(tmp_path, github)
    check(code == 1 and "complete list" in shown and asked == [] and state(github) == before, f"{code}: {shown}")


def removal_calls(tmp_path: Path) -> int:
    github = set_up(tmp_path)
    remove(tmp_path, github)
    return len(github.calls)


def test_a_stop_or_a_failure_at_every_call_leaves_a_state_that_the_next_run_finishes(tmp_path: Path) -> None:
    total = removal_calls(tmp_path)
    check(total > len(PARTS), f"only {total} calls")
    for number in range(1, total + 1):
        for after in (False, True):
            github = set_up(tmp_path)
            github.stop_at = (number, after)
            with pytest.raises(Stopped):
                remove(tmp_path, github)
            github.stop_at = None
            code, shown, _ = remove(tmp_path, github)
            check(code == 0, f"call {number}, after its effect {after}: {shown}")
            check_only_the_own_parts_are_gone(github, shown)
        for kind in ("fail_at", "silent_at"):
            github = set_up(tmp_path)
            setattr(github, kind, number)
            code, shown, _ = remove(tmp_path, github)
            check(code == 1 and shown.splitlines()[-1].startswith("stopped: "), f"{kind} {number} is no stop: {code} {shown}")
            setattr(github, kind, None)
            code, shown, _ = remove(tmp_path, github)
            check(code == 0, f"{kind} {number}: {shown}")
            check_only_the_own_parts_are_gone(github, shown)


def with_everything(tmp_path: Path) -> Github:
    """The set up with a part of the owner in every list and every kind of rule, so that each list has an entry."""
    github = set_up(tmp_path)
    for add in (with_reviewer, with_wait, with_branch, with_tag, with_secret, with_variable, with_app):
        add(github)
    return github


NOT_USED = {"id", "enabled", "value", "reviewers"}
Place = tuple[str | int, ...]


def places(value: Any, above: Place = ()) -> Iterator[tuple[Place, Any]]:
    """Each field that the command uses and the first and last entry of each list, with what stands there. A field is used unless ``NOT_USED`` names it."""
    parts: list[tuple[str | int, Any]] = []
    if isinstance(value, dict):
        parts = [(name, part) for name, part in value.items() if name not in NOT_USED]
    elif isinstance(value, list) and value:
        parts = [(index, value[index]) for index in sorted({0, len(value) - 1})]
    for name, part in parts:
        yield (*above, name), part
        yield from places(part, (*above, name))


def changed(text: str, place: Place, *new: Any) -> bytes:
    """The answer with ``new`` at one place, or without that field when ``new`` is not given."""
    answer = json.loads(text)
    where = answer
    for name in place[:-1]:
        where = where[name]
    if new:
        where[place[-1]] = new[0]
    else:
        del where[place[-1]]
    return json.dumps(answer).encode()


def not_json(text: str) -> list[bytes]:
    return [text[:-1].encode(), text[: len(text) // 2].encode(), (text + text).encode(), PRIVATE.encode(), text.encode() + b"\xff", b"[" * 200_000]


def another_value(text: str) -> list[bytes]:
    return [json.dumps(value).encode() for value in (None, 7, PRIVATE, [], [PRIVATE], [json.loads(text)], {}, {"message": PRIVATE})]


def missing_field(text: str) -> list[bytes]:
    """GitHub's own example of a branch policy has no type."""
    found = [place for place, _ in places(json.loads(text)) if isinstance(place[-1], str)]
    return [changed(text, place) for place in found if place[0] != "branch_policies" or place[-1] != "type"]


def null_field(text: str) -> list[bytes]:
    """GitHub documents null for the branch policy of an environment alone."""
    return [changed(text, place, None) for place, _ in places(json.loads(text)) if place[-1] != "deployment_branch_policy"]


def wrong_type(text: str) -> list[bytes]:
    wrong = ({PRIVATE: PRIVATE}, [PRIVATE], PRIVATE, "1", 1, 1.0, True)
    found = [(place, value, item) for place, value in places(json.loads(text)) for item in wrong if type(item) is not type(value)]
    return [changed(text, place, item) for place, _, item in found]


def empty_object(text: str) -> list[bytes]:
    return [changed(text, place, {}) for place, _ in places(json.loads(text))]


def wrong_text(text: str) -> list[bytes]:
    wrong = ("", f"{PRIVATE}\n", f"{PRIVATE}\x1b[31m\n", f"\n{PRIVATE}", f"{PRIVATE}\u202e\n")
    return [changed(text, place, item) for place, value in places(json.loads(text)) if isinstance(value, str) for item in wrong]


def wrong_number(text: str) -> list[bytes]:
    found = [(place, value) for place, value in places(json.loads(text)) if type(value) is int]
    counts = [(place, item) for place, value in found if place == ("total_count",) for item in (value - 1, value + 1, value + 30, 0, 10**12) if item != value]
    return [changed(text, place, item) for place, item in [*[(place, -1) for place, _ in found], *counts]]


def wrong_flags(text: str) -> list[bytes]:
    return [changed(text, place, not value) for place, value in places(json.loads(text)) if type(value) is bool]


def repeated_field(text: str) -> list[bytes]:
    """A later field that says the list is empty, and a second name inside an entry."""
    empty = json.dumps({name: 0 if name == "total_count" else [] for name in json.loads(text)})
    inside = [text.replace('"name": ', f'"name": "{PRIVATE}", "name": ', 1)] if '"name": ' in text else []
    return [item.encode() for item in (f"{text[:-1]}, {empty[1:]}", *inside)]


def no_number(text: str) -> list[bytes]:
    return [f'{text[:-1]}, "added": {item}}}'.encode() for item in ("NaN", "Infinity", "-Infinity")]


MALFORMED: dict[str, Callable[[str], list[bytes]]] = {
    "empty text": lambda text: [b"", b" ", b"\n"],
    "not JSON": not_json,
    "another value": another_value,
    "missing field": missing_field,
    "null": null_field,
    "wrong type": wrong_type,
    "empty object": empty_object,
    "wrong text": wrong_text,
    "wrong number": wrong_number,
    "wrong flags": wrong_flags,
    "repeated field": repeated_field,
    "no number": no_number,
}
SCENES = (set_up, with_everything)
ORIGIN_CALL = ["git", "remote", "get-url", "origin"]
SIGN_IN_CALL = ["gh", "auth", "status", "--hostname", "github.com"]


def refusal(call: list[str]) -> str:
    """The one line for a read that did not give what it must give. It depends on the call alone."""
    if call == ORIGIN_CALL:
        return "stopped: the origin remote of this checkout is not the github.com repository that GITHUB_REPOSITORY in .env names. Nothing further was changed."
    name = call[-1].partition("?")[0].removeprefix(f"repos/{REPOSITORY}/")
    form = "GitHub did not give the complete list {} in the form that it documents. The signed-in account must be an administrator of the repository"
    return f"stopped: {form.format(name)}. Nothing further was changed."


def malformed_answers(call: list[str], text: str, kind: str) -> list[bytes]:
    if call != ORIGIN_CALL:
        return MALFORMED[kind](text)
    return {"empty text": [b"", b"\n"], "not JSON": [PRIVATE.encode(), text.encode() * 2], "another value": [b"null", b"{}"]}.get(kind, [])


@pytest.mark.parametrize("scene", SCENES)
@pytest.mark.parametrize("kind", MALFORMED)
def test_a_malformed_answer_to_any_read_stops_the_removal_with_the_line_of_that_call_and_shows_none_of_it(
    tmp_path: Path, scene: Callable[[Path], Github], kind: str
) -> None:
    """The reads come from the record of an unchanged run, so a new read is in the table without a change here."""
    usual = scene(tmp_path)
    _, usual_lines, _ = remove(tmp_path, usual)
    first_write = next((index for index, call in enumerate(usual.calls) if "DELETE" in call), len(usual.calls))
    wrong, tried = [], 0
    for index, (call, text) in enumerate(zip(usual.calls, usual.replies, strict=True)):
        if "DELETE" in call or call == SIGN_IN_CALL:
            continue
        for answer in malformed_answers(call, text, kind):
            tried += 1
            github = scene(tmp_path)
            github.reply_at = index + 1, answer
            try:
                code, shown, asked = remove(tmp_path, github)
            except Exception as error:
                wrong.append(f"{' '.join(call)}: {answer[:200]!r}: {type(error).__name__}")
                continue
            lines = shown.splitlines()
            stopped = code == 1 and lines[-1] == refusal(call) and lines[:-1] == usual_lines.splitlines()[: len(lines) - 1] and PRIVATE not in shown
            before_question = index < first_write
            unchanged = github.writes() == ([] if before_question else usual.writes()) and bool(asked) is not before_question
            later = [item[-1].partition("?")[0] for item in github.calls[index + 1 :]]
            only_the_next_page = later == [] or (kind == "wrong number" and later == [call[-1].partition("?")[0]])
            if not (stopped and unchanged and only_the_next_page):
                wrong.append(f"{' '.join(call)}: {answer[:200]!r}: exit {code}, {len(github.writes())} writes: {lines[-1][:200]}")
    check(tried > 0 and not wrong, f"{len(wrong)} of {tried} answers were not refused:\n" + "\n".join(wrong[:12]))


def test_every_read_of_the_removal_is_in_the_table_of_malformed_answers_and_has_an_entry_in_one_scene(tmp_path: Path) -> None:
    filled = set()
    for scene in SCENES:
        github = scene(tmp_path)
        remove(tmp_path, github)
        for call, text in zip(github.calls, github.replies, strict=True):
            if "DELETE" not in call and call not in (ORIGIN_CALL, SIGN_IN_CALL):
                filled |= {call[-1].partition("?")[0] for place, _ in places(json.loads(text)) if len(place) > 1}
    inside = ("deployment-branch-policies", "deployment_protection_rules", "secrets", "variables")
    base = f"repos/{REPOSITORY}"
    check(filled == {f"{base}/actions/variables", f"{base}/environments", *[f"{ENVIRONMENT_PATH}/{name}" for name in inside]}, f"{sorted(filled)}")


UNEXPECTED = (b"{}", b"null", b" ", b"\n", json.dumps({"message": PRIVATE}).encode(), PRIVATE.encode(), b"\xff")


@pytest.mark.parametrize("answer", UNEXPECTED)
def test_an_answer_with_text_after_a_delete_stops_the_next_delete_and_the_next_run_finishes(tmp_path: Path, answer: bytes) -> None:
    usual = set_up(tmp_path)
    remove(tmp_path, usual)
    deletes = [index for index, call in enumerate(usual.calls) if "DELETE" in call]
    check(len(deletes) == len(PARTS), f"{deletes}")
    for done, (index, part) in enumerate(zip(deletes, PARTS, strict=True)):
        github = set_up(tmp_path)
        github.reply_at = index + 1, answer
        code, shown, _ = remove(tmp_path, github)
        line = f"stopped: GitHub did not confirm the delete of {part}. Run this command again: it goes on where it stopped. Nothing further was changed."
        check(code == 1 and shown.splitlines()[-1] == line and PRIVATE not in shown, f"{part}: {code}: {shown}")
        check(github.writes() == usual.writes()[: done + 1] and len(github.calls) == index + 1, f"{part}: a call came after the answer: {github.calls[index:]}")
        check([item for item in shown.splitlines() if item.endswith(": removed")] == [f"{item}: removed" for item in PARTS[:done]], shown)
        github.reply_at = None
        code, shown, _ = remove(tmp_path, github)
        check(code == 0, f"{part}: {shown}")
        check_only_the_own_parts_are_gone(github, shown)


def test_fields_that_github_adds_to_its_answers_change_nothing(tmp_path: Path) -> None:
    for scene in SCENES:
        usual, github = scene(tmp_path), scene(tmp_path)
        expected = remove(tmp_path, usual)
        github.new_fields = True
        got = remove(tmp_path, github)
        check(got == expected and github.calls == usual.calls, f"{got[:2]}")


def test_a_list_that_gives_the_same_full_page_for_ever_is_refused_before_the_question(tmp_path: Path) -> None:
    github = set_up(tmp_path)
    github.same_page = True
    code, shown, asked = remove(tmp_path, github)
    check(code == 1 and "complete list" in shown and asked == [] and github.writes() == [], f"{code}: {shown}")


def answered(
    tmp_path: Path, scene: Callable[[Path], Github], path: str, answer: Callable[[dict[str, Any]], dict[str, Any]]
) -> tuple[int, str, list[str], Github]:
    """The removal when GitHub gives another answer to the first read of ``path``."""
    usual, github = scene(tmp_path), scene(tmp_path)
    remove(tmp_path, usual)
    index = next(index for index, call in enumerate(usual.calls) if call[-1].partition("?")[0] == path)
    github.reply_at = index + 1, json.dumps(answer(json.loads(usual.replies[index]))).encode()
    return *remove(tmp_path, github), github


LISTS = {
    f"repos/{REPOSITORY}/actions/variables": "variables",
    f"repos/{REPOSITORY}/environments": "environments",
    f"{ENVIRONMENT_PATH}/deployment-branch-policies": "branch_policies",
    f"{ENVIRONMENT_PATH}/deployment_protection_rules": "custom_deployment_protection_rules",
    f"{ENVIRONMENT_PATH}/secrets": "secrets",
    f"{ENVIRONMENT_PATH}/variables": "variables",
}


@pytest.mark.parametrize(("path", "other_letters"), [*[(path, False) for path in LISTS], (f"repos/{REPOSITORY}/environments", True)])
def test_a_list_that_names_one_part_twice_is_refused_before_the_question(tmp_path: Path, path: str, other_letters: bool) -> None:
    key = LISTS[path]

    def twice(answer: dict[str, Any]) -> dict[str, Any]:
        entry = answer[key][-1]
        again = json.loads(json.dumps(entry))
        if other_letters:
            again |= {"name": entry["name"].upper(), "protection_rules": []}
        return {"total_count": 2, key: [entry, again]}

    code, shown, asked, github = answered(tmp_path, with_everything, path, twice)
    check(code == 1 and shown.splitlines()[-1] == refusal([path]) and asked == [] and github.writes() == [], f"{code}: {shown}")


OWN_FIELDS = {"branch_policies": {"name", "type"}, "custom_deployment_protection_rules": {"app"}}
OTHER_FIELDS: dict[str, list[Any]] = {"name": ["example-other", None], "type": ["example-other", []], "app": [{"slug": "example-other"}, None]}
EXTRA = [
    (path, field, value) for path, key in LISTS.items() for field in OTHER_FIELDS for value in OTHER_FIELDS[field] if field not in OWN_FIELDS.get(key, {"name"})
]


@pytest.mark.parametrize(("path", "field", "value"), EXTRA)
def test_a_field_that_only_other_lists_have_does_not_tell_two_entries_apart(tmp_path: Path, path: str, field: str, value: Any) -> None:
    key = LISTS[path]

    def twice(answer: dict[str, Any]) -> dict[str, Any]:
        entry = json.loads(json.dumps(answer[key][-1]))
        entry.pop(field, None)
        return {"total_count": 2, key: [entry, entry | {field: value}]}

    code, shown, asked, github = answered(tmp_path, with_everything, path, twice)
    check(code == 1 and shown.splitlines()[-1] == refusal([path]) and asked == [] and github.writes() == [], f"{code}: {shown}")


@pytest.mark.parametrize(("path", "field", "value"), EXTRA)
def test_a_field_that_only_other_lists_have_changes_nothing(tmp_path: Path, path: str, field: str, value: Any) -> None:
    key = LISTS[path]
    results = []
    for number, extra in enumerate(({}, {field: value})):
        folder = tmp_path / str(number)
        folder.mkdir()

        def more(answer: dict[str, Any], extra: dict[str, Any] = extra) -> dict[str, Any]:
            return answer | {key: [entry | extra for entry in answer[key]]}

        code, shown, asked, github = answered(folder, with_everything, path, more)
        results.append((code, shown, asked, github.writes()))
    check(results[0] == results[1] and results[0][0] == 1 and ": holds " in results[0][1], f"{results}")


@pytest.mark.parametrize("path", LISTS)
def test_a_page_with_more_entries_than_were_asked_for_is_refused_before_the_question(tmp_path: Path, path: str) -> None:
    key = LISTS[path]

    def long(answer: dict[str, Any]) -> dict[str, Any]:
        def named(number: int) -> dict[str, Any]:
            entry = json.loads(json.dumps(answer[key][-1]))
            if key == "custom_deployment_protection_rules":
                return entry | {"app": {"slug": f"gate-{number}"}}
            return entry | {"name": f"PART_{number}"}

        return {"total_count": 31, key: [named(number) for number in range(31)]}

    code, shown, asked, github = answered(tmp_path, with_everything, path, long)
    check(code == 1 and shown.splitlines()[-1] == refusal([path]) and asked == [] and github.writes() == [], f"{code}: {shown}")


@pytest.mark.parametrize("name", [f"https://example.com/{PRIVATE}", f"//example.com/{PRIVATE}", f"{PRIVATE}:8080", f"{PRIVATE}~1", f"{PRIVATE}^"])
def test_a_branch_rule_that_git_does_not_allow_as_a_name_is_refused_and_not_shown(tmp_path: Path, name: str) -> None:
    path = f"{ENVIRONMENT_PATH}/deployment-branch-policies"
    policy = {"id": 1, "name": name, "type": "branch"}
    code, shown, asked, github = answered(tmp_path, with_everything, path, lambda _: {"total_count": 1, "branch_policies": [policy]})
    check(code == 1 and shown.splitlines()[-1] == refusal([path]) and PRIVATE not in shown and asked == [] and github.writes() == [], f"{code}: {shown}")


def test_a_branch_rule_without_a_type_as_in_the_example_of_github_is_named_and_keeps_the_environment(tmp_path: Path) -> None:
    path = f"{ENVIRONMENT_PATH}/deployment-branch-policies"
    rules = {"total_count": 2, "branch_policies": [{"id": 1, "name": "release/*"}, {"id": 2, "name": "main"}]}
    code, shown, asked, github = answered(tmp_path, set_up, path, lambda _: rules)
    held = [line.partition(": holds ")[2].partition(",")[0] for line in shown.splitlines() if ": holds " in line]
    check(code == 1 and held == ["branch or tag rule release/*", "branch or tag rule main"] and asked == [] and github.writes() == [], f"{code}: {shown}")


def test_a_list_of_exactly_one_full_page_is_complete(tmp_path: Path) -> None:
    github = set_up(tmp_path)
    github.variables = {f"OTHER_{number}": "keep" for number in range(30 - len(WANTED))} | WANTED
    code, shown, _ = remove(tmp_path, github)
    check(code == 0 and not WANTED.keys() & github.variables.keys() and len(github.variables) == 30 - len(WANTED), f"{code}: {shown}")


def test_each_name_that_github_allows_is_named_in_full_and_the_name_of_another_environment_is_no_matter(tmp_path: Path) -> None:
    github = set_up(tmp_path)
    github.other_environments = ["Production \u2013 example/site (1)", "e" * 255]
    names = ["refs/pull/*/merge", "v[0-9]?.[!x]*", "release/\u00fc-1", "a@b+c#d", "A@b+c#d"]
    github.policies += [{"id": 100 + number, "name": name, "type": "branch"} for number, name in enumerate(names)]
    github.inside = {"secrets": ["_Example9"], "variables": ["e"], "deployment_protection_rules": ["example-gate_2"]}
    code, shown, _ = remove(tmp_path, github)
    parts = [*[f"branch rule {name}" for name in names], "rule of the app example-gate_2", "secret _Example9", "variable e"]
    held = [line.partition(": holds ")[2].removesuffix(", which this command did not create") for line in shown.splitlines() if ": holds " in line]
    check(code == 1 and held == parts, f"{code}: {shown}")


GH_PROGRAM = """#!{python}
import json, sys
from pathlib import Path
sys.path.insert(0, {root!r})
from tests.test_github_code_staging_bootstrap import Github
store = Path({store!r})
github = Github()
github.__dict__.update(json.loads(store.read_text()))
code, text = github("gh", sys.argv[1:])
store.write_text(json.dumps({{name: getattr(github, name) for name in ("variables", "environment", "policies", "other_environments", "inside")}}))
sys.stdout.write(text)
sys.exit(code)
"""

NOT_TEXT_PROGRAM = """#!{python}
import sys
sys.stdout.buffer.write(bytes([255]) if sys.argv[1] == "api" else b"")
"""


def test_the_real_command_removes_the_parts_through_the_programs_on_the_path_and_reads_the_name_from_its_input(tmp_path: Path) -> None:
    github = set_up(tmp_path)
    checkout, programs, store = tmp_path / "checkout", tmp_path / "programs", tmp_path / "github.json"
    checkout.mkdir()
    programs.mkdir()
    (checkout / ".env").write_text(REMOVAL_ENV)
    store.write_text(json.dumps({name: getattr(github, name) for name in ("variables", "environment", "policies", "other_environments", "inside")}))
    (programs / "gh").write_text(GH_PROGRAM.format(python=sys.executable, root=str(ROOT), store=str(store)))
    (programs / "gh").chmod(0o755)
    environment = {"PATH": f"{programs}:{os.environ['PATH']}", "PYTHONPATH": str(ROOT), "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull}
    run_command("git", ["init", "-q"], cwd=checkout, env=environment, check=True)
    run_command("git", ["remote", "add", "origin", f"git@{HOST}:{REPOSITORY}.git"], cwd=checkout, env=environment, check=True)

    def command(typed: str) -> tuple[int, str]:
        arguments = ["-m", "scripts.infrastructure.github_code_staging_bootstrap", "--remove"]
        done = run_command(sys.executable, arguments, cwd=checkout, env=environment, timeout=240, input_text=typed)
        return done.returncode, done.stdout + done.stderr

    before, program = store.read_text(), (programs / "gh").read_text()
    (programs / "gh").write_text(NOT_TEXT_PROGRAM.format(python=sys.executable))
    code, shown = command(f"{REPOSITORY}\n")
    check(code == 1 and shown.splitlines() == [refusal([f"repos/{REPOSITORY}/actions/variables"])], f"{code}: {shown}")
    (programs / "gh").write_text(program)
    code, shown = command("example-owner/other-repo\n")
    check(code == 1 and "typed" in shown and store.read_text() == before, f"{code}: {shown}")
    code, shown = command(f"{REPOSITORY}\n")
    check(code == 0 and all(f"{part}: removed" in shown for part in PARTS), f"{code}: {shown}")
    left = json.loads(store.read_text())
    check(left["variables"] == KEPT_VARIABLES and left["environment"] is None and left["other_environments"] == KEPT_ENVIRONMENTS, f"{left}")
    code, shown = command("")
    check(code == 0 and all(f"{part}: absent" in shown for part in PARTS), f"{code}: {shown}")
