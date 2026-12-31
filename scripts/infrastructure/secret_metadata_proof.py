"""Prove, with one throwaway parameter, that Terraform takes over a SecureString's metadata without its value ever reaching state, plan text or a file.

    CONFIRM_SECRET_METADATA_PROOF=run-<PROJECT WITH HYPHENS>-secret-metadata-proof \\
        .venv/bin/python -m scripts.infrastructure.secret_metadata_proof --profile <PROFILE> --out <NEW FOLDER> [--run-id <8 HEX>]

This is the live proof for the owner's admin apply of ``infra/secrets``. It is not run by any check. The lead runs it once, with the owner's approval, and only
with ``--profile`` set to a profile that may put and delete the throwaway name (the project user holds no grant on it, so the administrator profile). It
calls AWS in the project's account and region from ``.env`` and refuses a profile of another account. The same code runs offline against the loopback
stand-in in ``run_secret_metadata_e2e`` (cases ``live_proof_script``), so every step here has run before.

Steps. One time budget (``TOTAL_SECONDS``, minus a reserve that only the cleanup may use) covers every step, AWS calls and every Terraform command; a step that
finds the budget used up does not start. The cleanup is armed before the first step, so a failure anywhere, even in creating the client, ends in it.

1. Create the throwaway SecureString ``/<project>/zz_metadata_proof_<RUN ID>`` with a synthetic sentinel value, as the setup code does: a put
   that never overwrites. A lost reply is settled by reading the exact name back: this run's own value (it is derived from the run ID) means the parameter is
   ours, no parameter means the create failed, and another value is refused and left alone.
2. Write a one-parameter root that calls the same module as ``infra/secrets`` (``infra/modules/secret_metadata``), with an import block for the name.
3. Plan, then one direct apply with no saved plan, through the same wrapper functions as the real apply (digest, confirmation, private state, state check).
4. Check: no sentinel in any file of the folder or in the captured text of every Terraform command, the apply's too; the state check passes; the stored
   value is unchanged; the parameter's version rose once; the tags are Project and Environment; a refresh-only plan and a repeat apply change nothing.
5. Always, also after a failure, a spent budget or an interrupt: remove the resource from the state, delete the throwaway parameter when the exact name holds
   this run's own value (read back at that moment), check that it is gone and delete the folder. Whenever that deletion is not confirmed, for whatever reason,
   the output names the exact parameter and the ``--run-id`` of the rerun that checks ownership again. It never asks for a deletion by hand.

The proof works only in a folder that its own exclusive create made, or in the folder of an earlier run that carries the proof's marker. Any other folder
of that name, also one that another writer makes at the same moment, is left untouched and nothing is run.

The run ID makes a rerun after a stop resume on the same name. Output holds check names and pass or fail only, never a value.

Exit codes: 0 every check passed and the cleanup is complete, 1 a check or the cleanup failed, 2 refused before any AWS call.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import secrets
import shutil
import sys
import threading
import time
import zipfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from botocore.config import Config
from botocore.exceptions import ClientError

from scripts import project_names
from scripts.infrastructure import secret_metadata_apply as wrapper
from scripts.infrastructure.render_project_config import REPO_ROOT, ConfigurationError, load_configuration
from scripts.infrastructure.secret_store import STAND_IN_CREDENTIAL, SecretStoreError, client_config, within

MODULE = REPO_ROOT / "infra" / "modules" / "secret_metadata"
LOCK_FILE = REPO_ROOT / "infra" / "secrets" / ".terraform.lock.hcl"
CONFIRM_VARIABLE = "CONFIRM_SECRET_METADATA_PROOF"
PROOF_LEAF = "zz_metadata_proof_"
MARKER = ".secret_metadata_proof"
TOTAL_SECONDS = 1200
CLEANUP_RESERVE_SECONDS = 180
PROOF_ADDRESS = 'module.secret_metadata.aws_ssm_parameter.secret["proof"]'
RUN_ID = re.compile(r"^[0-9a-f]{8}$")
ENVIRONMENT = "dev"
REFUSED = wrapper.REFUSED


@dataclass(frozen=True)
class Connection:
    """How the proof reaches Parameter Store: a profile in the project account (live), or a loopback endpoint with dummy credentials (offline)."""

    region: str
    project: str
    profile: str | None = None
    account_id: str | None = None
    endpoint: str | None = None


def proof_name(run_id: str, project: str) -> str:
    if not RUN_ID.fullmatch(run_id):
        raise wrapper.MetadataApplyError("the run ID is eight lower-case hex digits")
    return f"/{project}/{PROOF_LEAF}{run_id}"


def confirm_word(project: str) -> str:
    """The word that the live proof needs for ``project``."""
    return project_names.confirmation(project, "secret-metadata-proof", action="run")


def proof_value(run_id: str) -> str:
    """The synthetic sentinel of one run: derived from the run ID, so a rerun recognizes its own parameter, and never a real secret."""
    return "PROOF-" + hashlib.sha256(f"secret-metadata-proof-{run_id}".encode()).hexdigest()[:40]


PROVIDER_TEMPLATE = """terraform {{
  required_providers {{
    aws = {{
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }}
  }}
}}

provider "aws" {{
  region = "{region}"
{connection}
  default_tags {{
    tags = {{
      Project     = "{project}"
      Environment = "{environment}"
    }}
  }}
}}
"""
LIVE_CONNECTION = """  profile             = "{profile}"
  allowed_account_ids = ["{account}"]
"""
STAND_IN_CONNECTION = """  access_key                  = "stand-in"
  secret_key                  = "stand-in"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_region_validation      = true

  endpoints {{
    ssm = "{endpoint}"
    sts = "{endpoint}"
  }}
"""


def provider_block(connection: Connection) -> str:
    """The provider of the proof root: the profile and account of the live run, or the stand-in endpoint with dummy credentials."""
    if connection.endpoint:
        details = STAND_IN_CONNECTION.format(endpoint=connection.endpoint)
    else:
        details = LIVE_CONNECTION.format(profile=connection.profile, account=connection.account_id)
    return PROVIDER_TEMPLATE.format(region=connection.region, connection=details, project=connection.project, environment=ENVIRONMENT)


def config_text(connection: Connection, name: str, account_id: str) -> str:
    """The proof root: the provider, the module of ``infra/secrets`` for the one name, and its import block."""
    return (
        provider_block(connection)
        + f"""
module "secret_metadata" {{
  source              = "./module"
  secret_names        = {{ proof = "{name}" }}
  project_name        = "{connection.project}"
  aws_region          = "{connection.region}"
  expected_account_id = "{account_id}"
}}

import {{
  to = module.secret_metadata.aws_ssm_parameter.secret["proof"]
  id = "{name}"
}}
"""
    )


def capped_config(seconds: float | None) -> Config:
    """The client configuration; with ``seconds`` its connect and read timeouts are cut to that time and it makes one attempt."""
    config = client_config()
    if seconds is None:
        return config
    return config.merge(Config(connect_timeout=max(0.5, min(5.0, seconds)), read_timeout=max(0.5, seconds), retries={"total_max_attempts": 1}))


def verify_account(budget: Budget, expected: str, make_sts: Callable[[float], Any]) -> None:
    """Check that the profile belongs to the account of ``.env`` inside the deadline: the client build and the request each run under what is left."""
    seconds = budget.step(10.0)
    started = time.monotonic()
    try:
        client = within(seconds, lambda: make_sts(seconds), "building the account check client")
        left = max(0.5, seconds - (time.monotonic() - started))
        account = wrapper.member(
            within(left, client.get_caller_identity, "the account check"), "Account", str, "the account check failed: the answer names no account"
        )
    except SecretStoreError:
        raise ClientTimedOut("the account check did not finish in time") from None
    except wrapper.MetadataApplyError:
        raise
    except Exception as error:
        raise wrapper.MetadataApplyError(f"the account check failed: {wrapper.failure_code(error)}") from None
    if account != expected:
        raise wrapper.MetadataApplyError("the profile belongs to another account than .env names")


def ssm_client(connection: Connection, seconds: float | None = None) -> Any:
    """A Parameter Store client. With seconds its connect and read timeouts are cut to that time and it makes one attempt, so one call cannot outlive it."""
    import boto3

    config = capped_config(seconds)
    if connection.endpoint:
        session = boto3.Session(aws_access_key_id=STAND_IN_CREDENTIAL, aws_secret_access_key=STAND_IN_CREDENTIAL, region_name=connection.region)
        return session.client("ssm", config=config, endpoint_url=connection.endpoint)
    return boto3.Session(profile_name=connection.profile, region_name=connection.region).client("ssm", config=config)


def is_server_error(error: ClientError) -> bool:
    """True for an HTTP 5xx answer: the service failed, which says nothing about whether it carried the request out."""
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return type(status) is int and status >= 500


class BudgetExhausted(wrapper.MetadataApplyError):
    """The time budget of the proof, less the reserve for its cleanup, is used up."""


class Budget:
    """One absolute deadline for the whole run. Every step takes what is left of it less a reserve that only the cleanup may use, and the cleanup ends
    by the deadline too."""

    def __init__(self, total: float) -> None:
        self.end = time.monotonic() + total
        self.reserve = min(CLEANUP_RESERVE_SECONDS, total * 0.4)

    def remaining(self) -> float:
        return self.end - self.reserve - time.monotonic()

    def step(self, limit: float) -> float:
        """The seconds a step may take: its own limit or what is left; a step with nothing left does not start."""
        left = self.remaining()
        if left < 1:
            raise BudgetExhausted("the time budget of the proof is used up")
        return min(limit, left)

    def check(self) -> None:
        """Raise when the deadline for the steps of the run has passed."""
        if self.remaining() <= 0:
            raise BudgetExhausted("the time budget of the proof is used up")

    def cleanup_step(self) -> float:
        """The seconds of one cleanup step: an eighth of the reserve, at most what is left before the deadline; none left means the step does not start."""
        left = self.end - time.monotonic()
        if left < 0.5:
            raise BudgetExhausted("the deadline of the proof has passed")
        return min(max(2.0, self.reserve / 8), left)


class ClientTimedOut(wrapper.MetadataApplyError):
    """The client for a call could not be built in the time left, so the request was never sent."""


class RequestTimedOut(wrapper.MetadataApplyError):
    """A request did not finish in the time left: it may still land."""


class UncertainCreate(wrapper.MetadataApplyError):
    """The put that creates the throwaway parameter gave no answer and the exact name did not hold it when read back: it may still appear."""


class Api:
    """Parameter Store calls of one run: each call gets a new client, built and used inside the time the budget leaves for the call, with no retry.

    ``make_client`` builds the client (a seam for the build itself, which can take long). The build and the request each run under the same absolute
    limit, so neither can outlive the deadline of the run.
    """

    def __init__(self, connection: Connection, budget: Budget, make_client: Callable[[Connection, float | None], Any] | None = None) -> None:
        self.connection = connection
        self.budget = budget
        self.make_client = make_client or ssm_client

    def __call__(self, operation: str, cleanup: bool = False, **arguments: Any) -> Any:
        seconds = self.budget.cleanup_step() if cleanup else self.budget.step(10.0)
        end = time.monotonic() + seconds
        try:
            client = within(seconds, lambda: self.make_client(self.connection, seconds), "building the Parameter Store client")
        except SecretStoreError:
            raise ClientTimedOut(f"building the client for {operation} did not finish within {seconds:g} s") from None
        left = end - time.monotonic()
        if left <= 0.05:
            raise ClientTimedOut(f"the {seconds:g} s for {operation} were used up while its client was built, so the request was not sent")
        try:
            return within(left, lambda: getattr(client, operation)(**arguments), operation)
        except SecretStoreError:
            raise RequestTimedOut(f"{operation} did not finish within {left:g} s") from None


def parameter_of(reply: Any) -> dict[str, Any]:
    """The ``Parameter`` of a ``get_parameter`` reply; a reply of any other shape (an empty 200, a list) is an error, never a crash."""
    return wrapper.member(reply, "Parameter", dict, "Parameter Store answered in a form that this proof does not know")


def read_back(api: Api, name: str, cleanup: bool = False) -> str | None:
    """The value stored under the exact name, or None when there is no such parameter."""
    try:
        parameter = parameter_of(api("get_parameter", cleanup, Name=name, WithDecryption=True))
        return wrapper.member(parameter, "Value", str, "Parameter Store answered without a value for the throwaway parameter")
    except wrapper.MetadataApplyError:
        raise
    except Exception as error:
        if wrapper.failure_code(error) == "ParameterNotFound":
            return None
        raise wrapper.MetadataApplyError(f"reading the throwaway parameter failed: {wrapper.failure_code(error)}") from None


def create_throwaway(api: Api, name: str, value: str) -> None:
    """Create the parameter as the setup code does (a put without overwrite) and make sure that this run's value is stored under the exact name.

    A reply can be lost after the parameter was made, so any failed put is settled by reading the exact name back: this run's own value (it is derived from
    the run ID) is ownership, no parameter means the create failed, and another value is refused and left alone.
    """
    certain = False
    try:
        api("put_parameter", Name=name, Value=value, Type="SecureString", Tier="Standard", Overwrite=False)
        return
    except ClientError as error:
        # A refusal means no create unless the name exists; a server error means nothing.
        outcome, certain = wrapper.failure_code(error), not is_server_error(error)
    except (ClientTimedOut, BudgetExhausted):
        raise
    except Exception as error:
        outcome = wrapper.failure_code(error)
    try:
        stored = read_back(api, name)
    except wrapper.MetadataApplyError:
        if certain:
            raise
        raise UncertainCreate(f"creating the throwaway parameter gave no answer ({outcome}) and the name could not be read back") from None
    if stored == value:
        return
    if stored is None:
        if certain:
            raise wrapper.MetadataApplyError(f"creating the throwaway parameter failed: {outcome}")
        raise UncertainCreate(f"creating the throwaway parameter gave no answer ({outcome}) and the name does not hold it yet")
    raise wrapper.MetadataApplyError("the throwaway name already holds a value that this run did not write; pick another run ID")


def version_of(api: Api, name: str, cleanup: bool = False) -> int | None:
    try:
        parameter = parameter_of(api("get_parameter", cleanup, Name=name, WithDecryption=False))
        return wrapper.member(parameter, "Version", int, "Parameter Store answered without a version for the throwaway parameter")
    except wrapper.MetadataApplyError:
        raise
    except Exception as error:
        if wrapper.failure_code(error) == "ParameterNotFound":
            return None
        raise wrapper.MetadataApplyError(f"reading the throwaway parameter failed: {wrapper.failure_code(error)}") from None


def holders(folder: Path, value: str, printed: str, budget: Budget | None = None) -> list[str]:
    """Every file under the folder (the provider cache excluded), plan-file entry and text that holds the value. With a ``budget`` the scan stops, as an
    error, when the deadline of the run has passed, so a scan never counts as a clean result that it did not finish."""
    needle = value.encode()
    found: list[str] = []
    for path in sorted(folder.rglob("*")):
        if budget is not None:
            budget.check()
        if not path.is_file() or ".terraform" in path.relative_to(folder).parts:
            continue
        relative = str(path.relative_to(folder))
        if needle in path.read_bytes():
            found.append(relative)
        if zipfile.is_zipfile(path):
            with zipfile.ZipFile(path) as archive:
                found.extend(f"{relative}:{entry}" for entry in archive.namelist() if needle in archive.read(entry))
    return [*found, "printed text"] if value in printed else found


class Setup:
    """The files of the proof folder are copied by a thread that the deadline can abandon: it checks ``cancel`` before every file, so an abandoned copy stops
    at the file it is in and never writes into a folder that the cleanup has removed."""

    def __init__(self) -> None:
        self.cancel = threading.Event()
        self.thread: threading.Thread | None = None

    def run(self, seconds: float, work: Callable[[threading.Event], None]) -> None:
        failure: list[BaseException] = []

        def target() -> None:
            try:
                work(self.cancel)
            except BaseException as error:
                failure.append(error)

        self.thread = threading.Thread(target=target, name="proof-setup", daemon=True)
        self.thread.start()
        self.thread.join(seconds)
        if self.thread.is_alive():
            self.cancel.set()
            raise BudgetExhausted("preparing the proof folder did not finish inside the deadline")
        if failure:
            raise failure[0]


def copy_files(folder: Path, module: Path, connection: Connection, name: str, account_id: str, cancel: threading.Event) -> None:
    """Copy the module and the lock file and write the proof root, one file at a time, stopping at once when cancelled."""
    (folder / "module").mkdir(exist_ok=True)
    for source in sorted(module.iterdir()):
        if cancel.is_set():
            return
        shutil.copy(source, folder / "module" / source.name)
    if cancel.is_set():
        return
    shutil.copy(LOCK_FILE, folder)
    if not cancel.is_set():
        (folder / "main.tf").write_text(config_text(connection, name, account_id))


def take_folder(folder: Path) -> bool:
    """Make the proof folder with an exclusive create; true when it is the proof's: this create succeeded, or the folder that is already there carries the
    marker of an earlier run."""
    folder.parent.mkdir(parents=True, exist_ok=True)
    try:
        folder.mkdir()
    except FileExistsError:
        return not folder.is_symlink() and (folder / MARKER).is_file()
    return True


def remove_folder(folder: Path, budget: Budget, setup: Setup | None, report: Callable[[str], None]) -> bool:
    """Delete the proof's own folder, bounded by the deadline: wait for an abandoned copy to stop, then delete in a thread that the deadline can abandon."""
    try:
        seconds = budget.cleanup_step()
    except BudgetExhausted:
        seconds = 0.5  # the deadline has passed: one short attempt, because a leftover folder is worse than a late return
    if setup is not None:
        setup.cancel.set()
        if setup.thread is not None:
            setup.thread.join(seconds)
    try:
        within(seconds, lambda: shutil.rmtree(folder, ignore_errors=True), "deleting the proof folder")
    except SecretStoreError:
        report("deleting the proof folder did not finish inside the deadline")
    return not folder.exists()


def cleanup(
    api: Api, root: wrapper.Root | None, folder: Path, name: str, value: str, budget: Budget, report: Callable[[str], None], setup: Setup
) -> dict[str, bool]:
    """Remove the proof's state entry, delete the throwaway parameter, check that it is gone and delete the folder; every step runs whatever the others did,
    each is cut to what is left before the deadline, and the folder is removed in a ``finally`` of its own.

    The parameter is deleted only when the exact name holds this run's own value, read back now; a name that holds anything else is left alone, and a read
    that fails (also an answer of an unknown shape) is recorded as a failed ownership read.
    """
    results: dict[str, bool] = {}
    foreign = False
    try:
        if root is not None and (root.directory / "main.tf").is_file():
            try:
                addresses = wrapper.state_addresses(root, seconds=budget.cleanup_step())
                results["cleanup: the state holds no resource"] = addresses is not None and wrapper.scrub(root, addresses, seconds=budget.cleanup_step()) == []
            except Exception as error:
                report(f"state cleanup ended with {type(error).__name__}")
                results["cleanup: the state holds no resource"] = False
        try:
            stored = read_back(api, name, True)
            foreign = stored is not None and stored != value
            if stored == value:
                api("delete_parameter", True, Name=name)
                results["cleanup: the throwaway parameter is gone"] = version_of(api, name, True) is None
        except Exception as error:
            report(f"the ownership read or the delete of the throwaway parameter ended with {type(error).__name__}")
            results["cleanup: the throwaway parameter is gone"] = False
    finally:
        if results.get("cleanup: the throwaway parameter is gone") is not True:
            report(foreign_report(name) if foreign else unconfirmed_report(name))
        results["cleanup: the folder is deleted"] = remove_folder(folder, budget, setup, report)
    return results


def rerun_advice(name: str) -> str:
    return f"run this proof again with --run-id {name.rpartition(PROOF_LEAF)[2]}; the rerun deletes the name only when it holds this run's own value"


def unconfirmed_report(name: str) -> str:
    return f"THE THROWAWAY PARAMETER IS NOT CONFIRMED DELETED: {name} may exist now or appear after this run. To settle it, {rerun_advice(name)}"


def foreign_report(name: str) -> str:
    return f"THE RESERVED NAME {name} holds a value that this run did not write, so it was left as it is. Keep the name and the run ID: {rerun_advice(name)}"


def uncertain_create_report(name: str, run_id: str) -> str:
    return (
        f"THE CREATE OUTCOME IS UNCERTAIN: {name} may still appear after this run. Reconcile that exact name with the same run ID: "
        f"run this proof again with --run-id {run_id} (it deletes the name only when it holds this run's own value)"
    )


def run_proof(
    connection: Connection,
    out: Path,
    run_id: str,
    account_id: str,
    environment: Mapping[str, str],
    report: Callable[[str], None] = print,
    module: Path = MODULE,
    seconds: float = TOTAL_SECONDS,
    budget: Budget | None = None,
    make_client: Callable[[Connection, float | None], Any] | None = None,
) -> dict[str, bool]:
    """Run every step for one throwaway name before one absolute deadline and return the checks by name. A caller that started its deadline earlier (the
    account check comes first) passes that ``budget``.

    SIGTERM and SIGHUP are interrupts for the whole run. The cleanup is armed before the first step and runs with signals ignored, so it finishes inside
    the reserve whatever stops the run: a failure, a spent budget or a signal.
    """
    name, value = proof_name(run_id, connection.project), proof_value(run_id)
    budget = budget or Budget(seconds)
    api = Api(connection, budget, make_client)
    folder = out / f"proof_{run_id}"
    checks: dict[str, bool] = {}
    root: wrapper.Root | None = None
    seen: list[str] = []
    setup = Setup()
    creating = False
    ours = False
    with wrapper.signals_as_interrupts():
        try:
            with wrapper.signals_deferred():
                ours = take_folder(folder)
            if not ours:
                report(f"{folder} was there before this run without the proof's marker, so it was left untouched and nothing was run; give another folder")
                return {"the proof ran to the end": False}
            (folder / MARKER).write_text("the secret metadata proof folder; safe to delete\n")
            creating = True  # tracked from the dispatch of the create to its acknowledgement
            create_throwaway(api, name, value)
            creating = False
            report("throwaway parameter present with this run's value")
            before = version_of(api, name)
            setup.run(budget.step(wrapper.STATE_SECONDS), lambda cancel: copy_files(folder, module, connection, name, account_id, cancel))
            record = {"aws_region": connection.region, "expected_account_id": account_id, "project_name": connection.project, "environment": ENVIRONMENT}
            root = wrapper.Root(folder, dict(environment), (PROOF_ADDRESS,), expected_names={PROOF_ADDRESS: name}, expected_record=record)
            code, output = wrapper.terraform(root, ["init", "-input=false"], budget.step(wrapper.INIT_SECONDS))
            seen.append(output)
            checks["terraform init"] = code == 0
            if code != 0:
                return checks
            code, text = wrapper.plan(root, budget.step(wrapper.PLAN_SECONDS), seen)
            checks["the plan imports the parameter"] = code == 0 and "Plan: 1 to import, 0 to add, 1 to change, 0 to destroy." in text
            applied = wrapper.apply(
                root,
                wrapper.digest_of(text),
                wrapper.confirm_word(connection.project),
                reads=None,
                report=report,
                seconds=budget.step(wrapper.APPLY_SECONDS),
                captured=seen,
                plan_seconds=budget.step(wrapper.STATE_SECONDS),
                deadline=budget.end - budget.reserve,
            )
            checks["the direct apply finishes"] = applied == wrapper.DONE
            code, refresh = wrapper.terraform(root, ["plan", "-refresh-only", "-input=false"], budget.step(wrapper.PLAN_SECONDS))
            seen.append(refresh)
            checks["a refresh-only plan finds no change"] = code == 0 and "No changes" in refresh
            again_code, again = wrapper.plan(root, budget.step(wrapper.PLAN_SECONDS), seen)
            repeated = (
                wrapper.apply(
                    root,
                    wrapper.digest_of(again),
                    wrapper.confirm_word(connection.project),
                    reads=None,
                    report=report,
                    seconds=budget.step(wrapper.APPLY_SECONDS),
                    captured=seen,
                    plan_seconds=budget.step(wrapper.STATE_SECONDS),
                    deadline=budget.end - budget.reserve,
                )
                if again_code == 0
                else wrapper.FAILED
            )
            after = version_of(api, name)
            checks["a repeat apply changes nothing"] = repeated == wrapper.DONE and "No changes" in again and version_of(api, name) == after
            checks["the parameter was rewritten once"] = before is not None and after == before + 1
            checks["no file or text holds the sentinel"] = holders(folder, value, "\n".join(seen), budget) == []
            checks["the state check passes"] = wrapper.read_state(root, seconds=budget.step(wrapper.STATE_SECONDS)).status == wrapper.VERIFIED
            checks["the stored value is unchanged"] = read_back(api, name) == value
            untagged = "Parameter Store answered without the tags of the throwaway parameter"
            listed = wrapper.member(api("list_tags_for_resource", ResourceType="Parameter", ResourceId=name), "TagList", list, untagged)
            tags = {wrapper.member(item, "Key", str, untagged): wrapper.member(item, "Value", str, untagged) for item in listed}
            checks["the tags are Project and Environment"] = tags == {"Project": connection.project, "Environment": ENVIRONMENT}
            checks["the run stayed within its time budget"] = budget.remaining() > -budget.reserve
        except BaseException as error:
            report(f"the proof stopped with {type(error).__name__}")
            checks["the proof ran to the end"] = False
            if isinstance(error, UncertainCreate) or (creating and not isinstance(error, wrapper.MetadataApplyError)):
                checks["the create outcome is settled"] = False
                report(uncertain_create_report(name, run_id))
            if value in "\n".join(seen):
                checks["no file or text holds the sentinel"] = False
            if isinstance(error, KeyboardInterrupt):
                raise
        finally:
            if ours:
                with wrapper.signals_ignored():
                    checks.update(cleanup(api, root, folder, name, value, budget, report, setup))
    return checks


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--profile", required=True, help="a profile that may put and delete the throwaway name: the administrator profile")
    parser.add_argument("--out", type=Path, required=True, help="a new folder for the run record")
    parser.add_argument("--run-id", default="", help="eight hex digits; a rerun with the same ID resumes on the same name")
    parser.add_argument("--env-file", type=Path, default=REPO_ROOT / ".env")
    arguments = parser.parse_args(argv)
    with wrapper.fails_closed():
        return run(arguments)


def run(arguments: argparse.Namespace) -> int:
    """The proof of the command line: its checks are written to the record and printed; a refusal before the first step gives ``REFUSED``."""
    budget = Budget(TOTAL_SECONDS)
    try:
        environment = {name: value for name, value in os.environ.items() if name != "AWS_PROFILE"}
        wrapper.check_environment(os.environ)
        storage, _ = load_configuration(arguments.env_file)
        wanted = confirm_word(storage["project_name"])
        if os.environ.get(CONFIRM_VARIABLE) != wanted:
            raise wrapper.MetadataApplyError(f"set {CONFIRM_VARIABLE}={wanted} to run the live proof")
        connection = Connection(
            region=storage["aws_region"], project=storage["project_name"], profile=arguments.profile, account_id=storage["expected_account_id"]
        )
        run_id = arguments.run_id or secrets.token_hex(4)
        proof_name(run_id, connection.project)
        if arguments.out.exists():
            raise wrapper.MetadataApplyError(f"{arguments.out} exists; give a new folder")
        import boto3

        verify_account(
            budget,
            storage["expected_account_id"],
            lambda seconds: boto3.Session(profile_name=arguments.profile, region_name=connection.region).client("sts", config=capped_config(seconds)),
        )
    except (wrapper.MetadataApplyError, ConfigurationError) as error:
        sys.stderr.write(f"refused: {error}\n")
        return REFUSED
    arguments.out.mkdir(parents=True)
    environment["AWS_PROFILE"] = arguments.profile
    environment["AWS_REGION"] = connection.region
    checks = run_proof(connection, arguments.out, run_id, storage["expected_account_id"], environment, budget=budget)
    (arguments.out / "result.json").write_text(
        json.dumps({"run_id": run_id, "passed": all(checks.values()), "checks": checks}, indent=2, sort_keys=True) + "\n"
    )
    for check, ok in checks.items():
        sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {check}\n")
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
