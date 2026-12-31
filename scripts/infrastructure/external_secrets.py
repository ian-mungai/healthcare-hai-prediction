"""Ask for the Docker ID and the names of the five shared secrets, keep them in the checkout's own .env and check that each secret can be read.

Run it in the project bootstrap: ``.venv/bin/python -m scripts.infrastructure.external_secrets``.

The five shared secrets are the Docker Hardened Images read token (``dhi_token``) and the BLS, Census, HUD and Jev API keys. The owner creates each
one by hand in Secrets Manager, because several projects share them and no project's teardown may delete one (project rule 35, amended Dec 15 2026).
This step never asks for a value, never creates or writes a secret and never prints one. It asks for six non-secret answers, each with the current
value (or the committed default) as the answer to keep: the Docker ID and the five secret names.

The order is fixed, and ``ORDER`` below is its one list: the names, the project key, the render, the owner's applies and this step again.
Without rendered inputs, or with rendered inputs that hold other names than ``.env``, the step records the
names, makes no call and says the order.

It writes only the ``.env`` of the checkout that ``--root`` names (default: this repository): there is no option for another file. A ``.env`` that is
a link, or a checkout folder that is a link, is refused, so that nothing is written outside the checkout. The file is replaced in one step with its
mode kept (owner only when it is new), and a rerun with the same answers changes nothing. It reads each named secret with the project profile, drops
the value and prints one line for each name: ``readable``, ``missing`` or ``not readable``. When one is not readable it stops with its name and the
steps to create it by hand.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from collections.abc import Callable, Mapping
from functools import partial
from io import StringIO
from pathlib import Path
from typing import Any, Protocol

from dotenv import dotenv_values
from dotenv.parser import parse_stream

from scripts.infrastructure import secret_store
from scripts.infrastructure.aws_answers import error_code, member, refusal_code
from scripts.infrastructure.render_project_config import DOCKER_ID, DOCKER_ID_KEY, SECRET_NAME, SECRET_NAME_SETTINGS, ConfigurationError, require_distinct_names
from scripts.sdk_logs import quiet_sdk_logs

REPO_ROOT = Path(__file__).resolve().parents[2]
SETTINGS = (DOCKER_ID_KEY, *SECRET_NAME_SETTINGS)
LABELS = {
    DOCKER_ID_KEY: "Docker ID that signs in to dhi.io (your Docker username; it names a person, so it is kept out of public logs)",
    "DHI_TOKEN_SECRET_NAME": "Secrets Manager name of the Docker read token",
    "BLS_SECRET_NAME": "Secrets Manager name of the BLS API key",
    "CENSUS_SECRET_NAME": "Secrets Manager name of the Census API key",
    "HUD_SECRET_NAME": "Secrets Manager name of the HUD API key",
    "JEV_SECRET_NAME": "Secrets Manager name of the Jev API key",
}
MISSING = "ResourceNotFoundException"
CREATE_STEPS = (
    "Create each missing secret by hand, then run this step again. The project never creates or writes a shared secret.",
    "  1. In the AWS console open Secrets Manager in the project region, then Store a new secret, then Other type of secret, then Plaintext.",
    "  2. Paste the value of that secret only: the Docker read token or the API key. Use the name shown above exactly.",
    "  3. Save it under that name. Nothing else about the secret is needed.",
)


ORDER = (
    "The order is fixed:",
    "  1. Record the names in .env. This step does it, and stops after it when the rendered inputs are missing or hold other names.",
    "  2. Create the project key when it does not exist yet: docs/terraform_state_migration.md, the owner order and then data key cutover step 1.",
    "     The IAM inputs name the key. Both parts need an applied storage stack.",
    "  3. Render the Terraform inputs from .env: .venv/bin/python -m scripts.infrastructure.render_project_config --stack both",
    "  4. The owner applies the project user's policies with the administrator profile, then the IAM stack: the first time with the administrator profile",
    "     (data key cutover step 2), later with the project profile.",
    "     The project user may then read all five secrets, the image push role only the Docker read token.",
    "  5. Run this step again. It checks that each secret exists and can be read.",
)
RENDERED = ("infra/deployment.auto.tfvars.json", "infra/iam/deployment.auto.tfvars.json")


class SettingError(ValueError):
    """An answer or the state of the checkout is not usable; the message names the setting or the file and never a value."""


class SecretReader(Protocol):
    """The one call of the Secrets Manager client that this step makes: ``get_secret_value(SecretId=name)``."""

    def get_secret_value(self, **request: str) -> Mapping[str, Any]: ...


def defaults(root: Path) -> dict[str, str]:
    """The committed default name of each secret name setting, from the variable defaults of the IAM stack."""
    declared = secret_store.terraform_variables(root / secret_store.VARIABLES)
    return {key: declared[variable] for key, variable in SECRET_NAME_SETTINGS.items() if variable in declared}


def prompt(key: str, shown: str) -> str:
    """The question for one setting: it names the setting, asks for a name and not a value, and shows the answer that Enter keeps."""
    if key == DOCKER_ID_KEY:
        return f"{LABELS[key]}. " + (f"Current: {shown}. Press Enter to keep it: " if shown else "Type it: ")
    return f"{LABELS[key]} (the name only, never the value). Current: {shown}. Press Enter to keep it: "


def prompt_plain(text: str) -> str:
    """Ask for one non-secret answer, on a terminal only: the answers are names, so the input is shown."""
    if not sys.stdin.isatty():
        raise SettingError("this step asks questions and needs a terminal; run it in an interactive shell")
    return input(text)


def check_answer(key: str, value: str) -> None:
    """Refuse an answer that is not a Docker ID or a plain secret name, naming the setting only."""
    if not value:
        raise SettingError(f"{key} has no answer and no current value; type one")
    rule = DOCKER_ID if key == DOCKER_ID_KEY else SECRET_NAME
    if not rule.fullmatch(value):
        what = (
            "a Docker ID: 4 to 30 lower-case letters and digits"
            if key == DOCKER_ID_KEY
            else "one secret name of 1 to 60 letters, digits and /_+=.@- (no wildcard, space or ARN)"
        )
        raise SettingError(f"{key} must be {what}")


def ask_all(current: Mapping[str, str | None], fallback: Mapping[str, str], ask: Callable[[str], str]) -> dict[str, str]:
    """The six settings: each answer, or the current value, or the committed default when the answer is empty. Every answer is checked as it is given."""
    chosen: dict[str, str] = {}
    for key in SETTINGS:
        shown = current.get(key) or fallback.get(key, "")
        typed = ask(prompt(key, shown)).strip()
        chosen[key] = typed or shown
        check_answer(key, chosen[key])
    try:
        require_distinct_names({key: value for key, value in chosen.items() if key in SECRET_NAME_SETTINGS})
    except ConfigurationError as error:
        raise SettingError(str(error)) from None
    return chosen


def updated_text(text: str, chosen: Mapping[str, str]) -> str:
    """The dotenv ``text`` with each setting of ``chosen`` holding its answer, split into records by the parser that ``dotenv_values`` reads it with.

    Only an assignment of one of the settings whose value differs is rewritten, so a line inside a quoted multi-line value stays part of that value,
    and every other record stays as it was, with its quoting, comments and line ending. A setting with no assignment is added at the end. A leading
    byte-order mark is kept apart, because the parser leaves it out of its records, and is put back in front.
    """
    mark = "\ufeff" if text.startswith("\ufeff") else ""
    body_text = text.removeprefix(mark)
    bindings = list(parse_stream(StringIO(body_text)))
    if "".join(binding.original.string for binding in bindings) != body_text:
        raise SettingError(".env cannot be split into its records by the dotenv parser; nothing was written")
    records: list[str] = []
    for binding in bindings:
        record = binding.original.string
        if binding.key is not None and binding.key in chosen and binding.value != chosen[binding.key]:
            body = record.lstrip()
            ending = next((end for end in ("\r\n", "\n", "\r") if record.endswith(end)), "\n")
            record = f"{record[: len(record) - len(body)]}{binding.key}={chosen[binding.key]}{ending}"
        records.append(record)
    result = "".join(records)
    assigned = {binding.key for binding in bindings}
    added = "".join(f"{key}={value}\n" for key, value in chosen.items() if key not in assigned)
    if added and result and not result.endswith(("\n", "\r")):
        result += "\n"
    return mark + result + added


def write_settings(path: Path, chosen: Mapping[str, str]) -> dict[str, bool]:
    """Set the settings of ``chosen`` in the dotenv file and say for each whether its value changed.

    The new text is read with the project's reader before it is written: each setting must hold its answer and every other key the value it had, or
    nothing is written. The file is then replaced in one step with its mode kept (owner only when it is new) and read again with the same reader, so
    the step reports success only for settings that the project's readers see. A rerun with the same answers writes nothing. A message names settings
    and keys, never a value.
    """
    original = path.read_bytes().decode("utf-8") if path.exists() else ""
    before = dict(dotenv_values(stream=StringIO(original), interpolate=False))
    text = updated_text(original, chosen)
    after = dict(dotenv_values(stream=StringIO(text), interpolate=False))
    expected = {**before, **chosen}
    wrong = sorted(key for key in {*expected, *after} if after.get(key) != expected.get(key))
    if wrong:
        raise SettingError(f".env would not read back as answered for: {', '.join(wrong)}. Look for an unclosed quote in .env; nothing was written")
    if text != original:
        mode = path.stat().st_mode & 0o777 if path.exists() else 0o600
        with tempfile.NamedTemporaryFile(mode="wb", dir=path.parent, prefix=".env_", delete=False) as handle:
            temporary = Path(handle.name)
            try:
                os.chmod(temporary, mode)
                handle.write(text.encode("utf-8"))
                handle.flush()
                os.fsync(handle.fileno())
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)
    written = dict(dotenv_values(path, interpolate=False)) if path.is_file() else {}
    unread = [key for key, value in chosen.items() if written.get(key) != value]
    if unread:
        raise SettingError(f".env does not read back as answered for: {', '.join(unread)}. No secret was checked")
    return {key: before.get(key) != value for key, value in chosen.items()}


def checkout_env(root: Path) -> Path:
    """The ``.env`` of the checkout ``root``, after refusing every link that could send the write elsewhere: the checkout folder, the file and a file that
    resolves outside the folder. A file that is not a regular file is refused too."""
    if not root.is_dir():
        raise SettingError(f"{root.name} is not a folder: name the checkout with --root")
    if root.is_symlink():
        raise SettingError("the checkout folder is a symbolic link; name the real folder with --root")
    env = root / ".env"
    if env.is_symlink():
        raise SettingError(".env is a symbolic link; replace it with a regular file, and this step will not write through it")
    if env.exists() and not env.is_file():
        raise SettingError(".env is not a regular file")
    if env.resolve().parent != root.resolve():
        raise SettingError(".env resolves outside the checkout folder")
    return env


def require_rendered(root: Path, chosen: Mapping[str, str], fallback: Mapping[str, str]) -> None:
    """Stop with the order unless the rendered inputs exist and hold the names of ``.env``: an unset name is the committed default. No name is echoed."""
    absent = [name for name in RENDERED if not (root / name).is_file()]
    if absent:
        raise SettingError("The rendered inputs are missing: " + ", ".join(absent) + ".\n" + "\n".join(ORDER))
    try:
        rendered = json.loads((root / RENDERED[1]).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        rendered = None
    if not isinstance(rendered, dict):
        raise SettingError(f"{RENDERED[1]} is not a JSON object; render the inputs again.\n" + "\n".join(ORDER))
    stale = [key for key, variable in SECRET_NAME_SETTINGS.items() if rendered.get(variable, fallback.get(key)) != chosen[key]]
    if stale:
        raise SettingError("The rendered inputs hold other names than .env for: " + ", ".join(stale) + ".\n" + "\n".join(ORDER))


def probe(client: SecretReader, name: str) -> str:
    """Read one secret with the project profile and drop the value: ``readable``, ``missing`` or ``not readable (<error code>)``. The reply is never kept."""
    try:
        with quiet_sdk_logs():
            member(client.get_secret_value(SecretId=name), "SecretString", str)
    except Exception as error:
        return "missing" if refusal_code(error) == MISSING else f"not readable ({error_code(error)})"
    return "readable"


def check_secrets(root: Path, endpoint: str | None, names: list[str]) -> dict[str, str]:
    """The state of each named secret, each read under its own deadline."""
    client = secret_store.open_store(root, endpoint).secrets_manager()
    states: dict[str, str] = {}
    for name in names:
        try:
            states[name] = secret_store.within(secret_store.FETCH_DEADLINE_SECONDS, partial(probe, client, name), f"reading secret {name}")
        except secret_store.SecretStoreError:
            states[name] = "not readable (timeout)"
    return states


def build_parser() -> argparse.ArgumentParser:
    """The options of this command."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument(
        "--root", type=Path, default=REPO_ROOT, help="the checkout whose own .env is updated; it holds the IAM variables and the rendered inputs"
    )
    return parser


def main(argv: list[str] | None = None, endpoint: str | None = None, ask: Callable[[str], str] | None = None) -> int:
    """Ask, write .env, check the secrets and return 0 when all five are readable, else 1.

    ``endpoint`` is only for a loopback stand-in in tests, and ``ask`` replaces the terminal question there.
    """
    arguments = build_parser().parse_args(sys.argv[1:] if argv is None else argv)
    try:
        env_file = checkout_env(arguments.root)
        current = dict(dotenv_values(env_file, interpolate=False)) if env_file.is_file() else {}
        fallback = defaults(arguments.root)
        chosen = ask_all(current, fallback, ask or prompt_plain)
        changed = write_settings(env_file, chosen)
        names = [chosen[key] for key in SECRET_NAME_SETTINGS]
        for key in SETTINGS:
            shown = "" if key == DOCKER_ID_KEY else f" = {chosen[key]}"
            sys.stdout.write(f"{key}{shown}: {'written' if changed[key] else 'kept'}\n")
        require_rendered(arguments.root, chosen, fallback)
        states = check_secrets(arguments.root, endpoint, names)
    except (SettingError, secret_store.SecretStoreError, OSError) as error:
        sys.stderr.write(f"{error}\n")
        return 1
    for name, state in states.items():
        sys.stdout.write(f"{name}: {state}\n")
    if all(state == "readable" for state in states.values()):
        sys.stdout.write("All five shared secrets are readable. Render the Terraform inputs from .env so the IAM stack takes the same names.\n")
        return 0
    if any(state == "missing" for state in states.values()):
        sys.stdout.write("\n".join(CREATE_STEPS) + "\n")
    if any(state.startswith("not readable") for state in states.values()):
        sys.stdout.write(
            "The project profile cannot read the secrets marked not readable. If you changed a name, apply the policies for it, then run this step again.\n"
        )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
