"""Set up the GitHub side of the code-staging workflow with the owner's signed-in ``gh``: the ``code-staging`` environment and three repository
variables.

The environment has no reviewers and no wait timer and may deploy from ``main`` only (one branch policy, ``main``; every other policy is removed). The
variables are ``CODE_RUN_PARAMETER`` (the parameter that names the current code run), ``AWS_REGION`` and ``OIDC_DELIVERY_ENABLED``. Nothing is typed:
the project name and the region come from ``.env`` and the repository and the delivery flag come from the output ``github_oidc_contract`` of the IAM
stack. The script sets each thing and then reads all of it back, and fails when any part differs. Running it again changes nothing it already has. The
output names what it did and never shows a value.

    .venv/bin/python -m scripts.infrastructure.github_code_staging_bootstrap

``--remove`` takes the environment and the three variables away again, in the repository that ``GITHUB_REPOSITORY`` in ``.env`` and the ``origin`` remote both
name. It shows the repository and the list, asks for the typed repository name and reports each part as ``removed`` or ``absent``. An environment that holds
something this command did not create stops it before any change. It needs no Terraform, and running it again finishes a removal that stopped.

    .venv/bin/python -m scripts.infrastructure.github_code_staging_bootstrap --remove

"""

from __future__ import annotations

import argparse
import json
import re
import sys
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

from dotenv import dotenv_values

from scripts.process import TimeoutExpired, run_command

ENVIRONMENT = "code-staging"
BRANCH = "main"
ENV_FILE = Path(".env")
NAME = re.compile(r"[A-Za-z0-9_]+")
REGION = re.compile(r"[a-z]{2}(?:-[a-z]+)+-[0-9]")
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
ORIGIN = re.compile(
    r"(?:https://(?:[^@/\s]+@)?github\.com/|ssh://git@github\.com/|git@github\.com:)([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+?)(?:\.git)?/?", re.IGNORECASE
)
OWN_POLICY = {"protected_branches": False, "custom_branch_policies": True}
PAGE = 30
SETTING = {"name": re.compile(r"[A-Za-z_][A-Za-z0-9_]*")}
RULE = ({"type": re.compile("wait_timer"), "wait_timer": int}, {"type": re.compile(r"(?!wait_timer$)[A-Za-z0-9_-]+")})
POLICY = (OWN_POLICY, {"protected_branches": True, "custom_branch_policies": False}, None)
ENVIRONMENT_ENTRY = {"name": re.compile(".{1,255}"), "protection_rules": [RULE], "deployment_branch_policy": POLICY}
ABSENT = object()
BRANCH_POLICY = {"name": re.compile(r"(?!.*//)[\w!-9;-\]_-}]{1,255}"), "type": (re.compile("branch|tag"), ABSENT)}
APP_RULE = {"app": {"slug": re.compile("[A-Za-z0-9_-]+")}}
Runner = Callable[[str, list[str]], tuple[int, str]]
Say = Callable[[str], None]
Ask = Callable[[str], str]


class Stop(Exception):
    """The bootstrap cannot go on. The message names the part and never a value."""


def external(program: str, args: list[str]) -> tuple[int, str]:
    """Run ``gh``, ``git`` or ``terraform`` with the caller's environment and return its exit code and standard output. Its error output is not kept,
    because it can hold a value. A program that is not installed is a failure."""
    try:
        if program == "gh":
            result = run_command("gh", args, timeout=120.0)
        elif program == "terraform":
            result = run_command("terraform", args, timeout=120.0)
        elif program == "git":
            result = run_command("git", args, timeout=30.0)
        else:
            return 2, ""
    except FileNotFoundError:
        return 127, ""
    return result.returncode, result.stdout


def read_env(path: Path) -> dict[str, str]:
    """The project name and the region of ``.env``. Any other line is not read."""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        raise Stop("the environment file is not readable") from None
    found: dict[str, str] = {}
    for line in lines:
        name, _, value = line.partition("=")
        if name in {"PROJECT_NAME", "AWS_REGION"}:
            found[name] = value.strip().strip('"').strip("'")
    if not NAME.fullmatch(found.get("PROJECT_NAME", "")):
        raise Stop("PROJECT_NAME in .env is missing or not letters, digits and underscores")
    if not REGION.fullmatch(found.get("AWS_REGION", "")):
        raise Stop("AWS_REGION in .env is missing or not a region name")
    return found


def terraform_contract(runner: Runner) -> dict[str, Any]:
    code, text = runner("terraform", ["-chdir=infra/iam", "output", "-json", "github_oidc_contract"])
    try:
        contract = json.loads(text) if code == 0 else None
    except ValueError:
        contract = None
    if not isinstance(contract, dict):
        raise Stop("terraform did not give the output github_oidc_contract of the IAM stack")
    if not isinstance(contract.get("enabled"), bool):
        raise Stop("the output github_oidc_contract has no true or false value for enabled")
    if not isinstance(contract.get("repository"), str) or not REPOSITORY.fullmatch(contract["repository"]):
        raise Stop("the output github_oidc_contract has no repository in the form owner/name")
    return contract


def wanted_variables(env: dict[str, str], contract: dict[str, Any]) -> dict[str, str]:
    return {
        "CODE_RUN_PARAMETER": f"/{env['PROJECT_NAME']}/current_code_run",
        "AWS_REGION": env["AWS_REGION"],
        "OIDC_DELIVERY_ENABLED": "true" if contract["enabled"] else "false",
    }


def gh(runner: Runner, args: list[str]) -> str:
    code, text = runner("gh", args)
    if code != 0:
        raise Stop(f"gh {' '.join(args[:2])} failed")
    return text


def api(runner: Runner, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
    """One GitHub REST call through ``gh api``. A body goes in a file, so no value is on a command line that others can read."""
    args = ["api", "-X", method, path]
    if body is None:
        text = gh(runner, args)
    else:
        with tempfile.NamedTemporaryFile("w", suffix=".json", encoding="utf-8") as handle:
            handle.write(json.dumps(body))
            handle.flush()
            text = gh(runner, [*args, "--input", handle.name])
    return json.loads(text) if text.strip() else {}


def apply(runner: Runner, repository: str, variables: dict[str, str], say: Say) -> None:
    base = f"repos/{repository}/environments/{ENVIRONMENT}"
    api(
        runner,
        "PUT",
        base,
        {"wait_timer": 0, "reviewers": [], "deployment_branch_policy": OWN_POLICY},
    )
    say(f"environment {ENVIRONMENT}: set with no reviewers, no wait timer and custom branch policies")
    policies = api(runner, "GET", f"{base}/deployment-branch-policies").get("branch_policies", [])
    for policy in policies:
        if (policy.get("name"), policy.get("type")) != (BRANCH, "branch"):
            api(runner, "DELETE", f"{base}/deployment-branch-policies/{policy['id']}")
    if not any((policy.get("name"), policy.get("type")) == (BRANCH, "branch") for policy in policies):
        api(runner, "POST", f"{base}/deployment-branch-policies", {"name": BRANCH, "type": "branch"})
    say(f"environment {ENVIRONMENT}: the one branch policy is {BRANCH}")
    for name, value in variables.items():
        gh(runner, ["variable", "set", name, "--body", value, "--repo", repository])
        say(f"variable {name}: set")


def verify(runner: Runner, repository: str, variables: dict[str, str]) -> list[str]:
    """Everything the bootstrap set, read back. Each difference is named by its part, never by its value."""
    base = f"repos/{repository}/environments/{ENVIRONMENT}"
    problems = []
    environment = api(runner, "GET", base)
    rules = environment.get("protection_rules", [])
    if any(rule.get("type") == "required_reviewers" for rule in rules):
        problems.append("reviewers differs: the environment still has required reviewers")
    if any(rule.get("type") == "wait_timer" and rule.get("wait_timer") for rule in rules):
        problems.append("wait timer differs: the environment still has a wait timer")
    if environment.get("deployment_branch_policy") != OWN_POLICY:
        problems.append("deployment branch policy differs: it does not take custom branch policies only")
    policies = api(runner, "GET", f"{base}/deployment-branch-policies").get("branch_policies", [])
    if [(policy.get("name"), policy.get("type")) for policy in policies] != [(BRANCH, "branch")]:
        problems.append("branch policies differ: they are not main alone")
    for name, value in variables.items():
        code, text = runner("gh", ["variable", "get", name, "--repo", repository])
        if code != 0 or text.strip() != value:
            problems.append(f"variable {name} differs")
    return problems


def own_repository(runner: Runner, env_file: Path) -> str:
    repository = dotenv_values(env_file, interpolate=False).get("GITHUB_REPOSITORY") or ""
    if not REPOSITORY.fullmatch(repository):
        raise Stop("set GITHUB_REPOSITORY=<owner>/<name> in .env to your own GitHub repository")
    text = answer_of(runner, "git", ["remote", "get-url", "origin"], "git did not give the origin remote of this checkout")
    origin = ORIGIN.fullmatch(text.strip())
    if origin is None or origin.group(1).lower() != repository.lower():
        raise Stop("the origin remote of this checkout is not the github.com repository that GITHUB_REPOSITORY in .env names")
    return repository


def answer_of(runner: Runner, program: str, args: list[str], problem: str) -> str:
    """What ``program`` prints for ``args``. A failure, an answer that does not come in time or one that is not text stops the removal with ``problem``."""
    try:
        code, text = runner(program, args)
    except (TimeoutExpired, UnicodeDecodeError):
        code, text = 1, ""
    if code != 0:
        raise Stop(problem)
    return text


def fits(value: object, shape: object) -> bool:
    """Whether ``value`` has ``shape``: a tuple holds the shapes to choose from, a dictionary the fields that must be there, a list the shape of every entry,
    a pattern is a text that it matches in full, ``int`` is a whole number of 0 or more, ``ABSENT`` is a field that is not there and any other shape is that
    one value."""
    if isinstance(shape, tuple):
        return any(fits(value, choice) for choice in shape)
    if isinstance(shape, dict):
        return isinstance(value, dict) and all(fits(value.get(name, ABSENT), part) for name, part in shape.items())
    if isinstance(shape, list):
        return isinstance(value, list) and all(fits(item, shape[0]) for item in value)
    if isinstance(shape, re.Pattern):
        return isinstance(value, str) and shape.fullmatch(value) is not None
    if shape is int:
        return type(value) is int and value >= 0
    return value is shape


def known(value: Any, shape: object) -> Any:
    """``value``, which fits ``shape``, with the fields that ``shape`` names and no other: nothing can use a part of an answer that was not checked."""
    if isinstance(shape, tuple):
        return known(value, next(choice for choice in shape if fits(value, choice)))
    if isinstance(shape, dict):
        return {name: known(value[name], part) for name, part in shape.items() if name in value}
    if isinstance(shape, list):
        return [known(item, shape[0]) for item in value]
    return value


def one_of_each(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """The fields of a JSON object. A field that is there twice is an error: the later one would hide the first."""
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError
    return fields


def no_constant(_: str) -> None:
    """``NaN`` and the infinities are not JSON, but Python reads them."""
    raise ValueError


def read_answer(text: str, shape: object, problem: str) -> Any:
    """The fields that ``shape`` names of a JSON answer that has it. Any other text stops the removal with ``problem``, which shows nothing of the answer."""
    try:
        answer = json.loads(text, object_pairs_hook=one_of_each, parse_constant=no_constant)
    except (ValueError, RecursionError):
        raise Stop(problem) from None
    if not fits(answer, shape):
        raise Stop(problem)
    return known(answer, shape)


def identity(item: dict[str, Any], key: str) -> tuple[str, str | None]:
    """What tells the entries of one list apart. Only the branch policies tell a name apart by its letter case."""
    name = item["app"]["slug"] if "app" in item else item["name"]
    return (name if key == "branch_policies" else name.casefold()), item.get("type")


def listed(runner: Runner, path: str, key: str, entry: object) -> list[dict[str, Any]]:
    """Every entry of one GitHub list. A list that differs from its own count, names one part twice or has a page that is too long is refused, because a
    part that it leaves out would read as absent."""
    call = path.split("/", 3)[3]
    problem = f"GitHub did not give the complete list {call} in the form that it documents. The signed-in account must be an administrator of the repository"
    entries: list[dict[str, Any]] = []
    page = count = 0
    while PAGE * page == len(entries) <= count:
        page += 1
        text = answer_of(runner, "gh", ["api", "--hostname", "github.com", "-X", "GET", f"{path}?per_page={PAGE}&page={page}"], problem)
        answer = read_answer(text, {"total_count": int, key: [entry]}, problem)
        entries += answer[key]
        if page == 1:
            count = answer["total_count"]
        if answer["total_count"] != count or len(answer[key]) > PAGE:
            raise Stop(problem)
    if len(entries) != count or len({identity(item, key) for item in entries}) != count:
        raise Stop(problem)
    return entries


def present_parts(runner: Runner, base: str) -> dict[str, dict[str, Any]]:
    """The variables and environments of the repository. GitHub does not tell apart the letter case of an environment name."""
    variables = {f"variable {item['name']}": item for item in listed(runner, f"{base}/actions/variables", "variables", SETTING)}
    environments = listed(runner, f"{base}/environments", "environments", ENVIRONMENT_ENTRY)
    return variables | {f"environment {item['name'].lower()}": item for item in environments}


def foreign_parts(runner: Runner, base: str, environment: dict[str, Any]) -> Iterator[str]:
    """Each rule, secret and variable of the environment that ``apply`` did not set."""
    for rule in environment["protection_rules"]:
        if rule["type"] != "branch_policy" and not (rule["type"] == "wait_timer" and not rule["wait_timer"]):
            yield f"rule {rule['type']}"
    policy = environment["deployment_branch_policy"]
    if policy is not None and policy["custom_branch_policies"]:
        for item in listed(runner, f"{base}/deployment-branch-policies", "branch_policies", BRANCH_POLICY):
            if (item["name"], item.get("type")) != (BRANCH, "branch"):
                yield f"{item.get('type', 'branch or tag')} rule {item['name']}"
    elif policy is not None:
        yield "rule protected branches"
    for item in listed(runner, f"{base}/deployment_protection_rules", "custom_deployment_protection_rules", APP_RULE):
        yield f"rule of the app {item['app']['slug']}"
    for kind in ("secrets", "variables"):
        for item in listed(runner, f"{base}/{kind}", kind, SETTING):
            yield f"{kind[:-1]} {item['name']}"


def remove(runner: Runner, env_file: Path, say: Say, ask: Ask) -> None:
    """Delete what ``apply`` made and nothing else. The delivery flag goes first: a workflow run that it still lets start would make the environment again."""
    repository = own_repository(runner, env_file)
    answer_of(runner, "gh", ["auth", "status", "--hostname", "github.com"], "gh is not signed in to github.com: run gh auth login first")
    base = f"repos/{repository}"
    names = ("OIDC_DELIVERY_ENABLED", "CODE_RUN_PARAMETER", "AWS_REGION")
    environment = f"environment {ENVIRONMENT}"
    paths = {f"variable {name}": f"{base}/actions/variables/{name}" for name in names} | {environment: f"{base}/environments/{ENVIRONMENT}"}
    present = present_parts(runner, base)
    say(f"repository: {repository}")
    for part in paths:
        say(f"{part}: {'to remove' if part in present else 'absent'}")
    if environment in present:
        foreign = list(foreign_parts(runner, paths[environment], present[environment]))
        for part in foreign:
            say(f"{environment}: holds {part}, which this command did not create")
        if foreign:
            raise Stop(f"the {environment} is not empty. Delete each named part yourself when you no longer need it, then run this command again")
    if not present.keys() & paths.keys():
        return
    try:
        typed = ask("Type the name of the repository to remove these parts from it: ")
    except EOFError:
        typed = ""
    if typed != repository:
        raise Stop("the typed name is not the name of the repository")
    for part, path in paths.items():
        if part in present:
            problem = f"GitHub did not confirm the delete of {part}. Run this command again: it goes on where it stopped"
            if answer_of(runner, "gh", ["api", "--hostname", "github.com", "-X", "DELETE", path], problem):
                raise Stop(problem)
            say(f"{part}: removed")
    still = present_parts(runner, base)
    left = [part for part in paths if part in still]
    if left:
        raise Stop(f"read back: GitHub still lists {', '.join(left)}. Run this command again")
    say("read back: every part is gone")


def main(argv: list[str] | None = None, runner: Runner | None = None, say: Say = print, ask: Ask = input) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env-file", type=Path, default=ENV_FILE)
    parser.add_argument("--remove", action="store_true", help="delete the environment and the variables that this command made")
    args = parser.parse_args(argv)
    if runner is None:

        def direct(program: str, arguments: list[str]) -> tuple[int, str]:
            return external(program, arguments)

        runner = direct
    try:
        if args.remove:
            remove(runner, args.env_file, say, ask)
            return 0
        env = read_env(args.env_file)
        contract = terraform_contract(runner)
        variables = wanted_variables(env, contract)
        code, _ = runner("gh", ["auth", "status"])
        if code != 0:
            raise Stop("gh is not signed in: run gh auth login first")
        apply(runner, contract["repository"], variables, say)
        problems = verify(runner, contract["repository"], variables)
    except Stop as error:
        say(f"stopped: {error}. Nothing further was changed.")
        return 1
    for problem in problems:
        say(f"read back: {problem}")
    say("read back: every part matches" if not problems else "read back: FAILED")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
