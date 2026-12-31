"""The first storage apply of a new, empty account, as ``docs/terraform_state_migration.md`` gives it, for the state migration E2E.

A scratch copy of this checkout (``owner_order_case.OwnerCheckout``) runs the committed wrapper, renderers and sheets with real Terraform and the pinned AWS
provider against loopback stand-ins. Nothing reaches AWS. An empty account is a stand-in without a bucket: it answers ``NoSuchBucket`` for the bucket of
``.env``, as S3 does, and it takes the create of that bucket, its settings and its removal.

The guide drives the cases. ``WRITTEN`` is this test's own copy of the commands and the answers of its four lists for the owner, written by hand. All four
lists are read with a Markdown parser, as the page shows them, and compared whole with that copy (``guide_steps``) before the first command runs. Any other
paragraph, bullet or table cell of a list that names an answer must stand word for word in ``NAMING``. So a changed command or answer runs nothing, and a
wanted change is made in both places. The cases then run each command of the steps that they walk, as written (``done``):

- the first storage: steps 3, 4 and 5. Steps 1 and 2 need the administrator of a real account.
- the way back: steps 1 to 3, with the answers of step 1, after each of three applies that stop because the stand-in denies two setting writes.
- another bucket name: no step holds a command of its own. The case takes step 2 of the way back for step 1, changes the name in ``.env`` for step 2 and
  takes step 4 of the first storage for step 4. Step 3 needs the administrator of a real account.
- the order of a new account: steps 1 to 4, then steps 8 and 9 on a state that holds a made-up key. Step 5 creates the key, which needs AWS.

What this does not prove: that AWS accepts the creates under the policies of the project user, and how long S3 refuses the name of a removed bucket. The AWS
CLI is a stand-in too: it sends the removal with botocore. The comparison does not cover a command in plain words or as one word of code, a sentence that
contradicts an answer without its name, the target of a link, and what the guide says outside the four lists. So the emptying of a bucket in use, which the
answer ``BucketNotEmpty`` gives in words, is not a command of the guide here: the stand-in drops what the bucket holds.
"""

import json
import re
import textwrap
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from itertools import chain, pairwise, zip_longest
from pathlib import Path

from markdown_it import MarkdownIt
from markdown_it.token import Token
from markdown_it.tree import SyntaxTreeNode

from scripts.infrastructure import access_logging, data_key_cutover, state_migration, state_protection
from scripts.infrastructure.owner_order_case import (
    ADMIN_PROFILE,
    GUIDE,
    IDENTITIES,
    KEPT_TAGS,
    KEYS,
    PROJECT_PROFILE,
    READER,
    TRANSPORT,
    OwnerCheckout,
    missing_principals,
    prefix_sheet,
    refusal_problems,
    stand_in_client,
    state_resource,
)
from scripts.infrastructure.state_migration_s3_stand_in import ACCOUNT, BUCKET, PUT_WHOLE, StateBucket

WRAPPER = "scripts/infrastructure/terraform.sh"
INPUTS = Path("infra/deployment.auto.tfvars.json")
STATE = Path("infra/terraform.tfstate")
# The resources that infra/main.tf declares, written out here and not read from the code that checks them.
CREATES = {
    "aws_s3_bucket.data",
    "aws_s3_bucket_lifecycle_configuration.data",
    "aws_s3_bucket_ownership_controls.data",
    "aws_s3_bucket_policy.tls",
    "aws_s3_bucket_public_access_block.data",
    "aws_s3_bucket_server_side_encryption_configuration.data",
    "aws_s3_bucket_versioning.data",
}
# The setting writes that the stand-in denies in the apply that stops, by their query.
DENIED = {"publicAccessBlock", "lifecycle"}
ALONE = "takes no other option"
OWN_PLAN = "makes the plan itself"
FIRST = ("--new-account", "apply")
# What every refusal of the option says beside what it found, and the way on that belongs to it. Only a stopped apply takes the way back.
ONLY_FROM_NOTHING = ("works only from nothing", "Nothing was applied", "docs/terraform_state_migration.md")
WAY_BACK = "way back after a first apply that stopped"
APPLIED_ALREADY, UNTRACKED, DEFAULT_WORKSPACE = "The storage stack is applied already", "Move infra/backend.tf aside", "Use the default workspace"
FIRST_STORAGE, STOPPED = "### First storage of a new account", "#### Way back after a first apply that stopped"
OTHER_NAME, ORDER = "#### Another bucket name", "### Order of a new account"


class Step:
    """One numbered step: its commands, byte for byte without their indentation, and each answer that it lists with ``Go on`` or ``Stop``."""

    def __init__(self, *commands: str, answers: tuple[tuple[str, str], ...] = ()) -> None:
        self.commands, self.answers = commands, answers


# The commands and the answers of the four lists, written by hand and never made from the guide.
WRITTEN = {
    FIRST_STORAGE: {
        1: Step(),
        2: Step(
            ".venv/bin/python -m infra.iam.scripts.manage_policies plan --admin-profile <admin> --before-data-key",
            "CONFIRM_IAM_POLICIES=apply-<project-name>-policies .venv/bin/python -m infra.iam.scripts.manage_policies apply "
            "--admin-profile <admin> --before-data-key --digest <digest>",
        ),
        3: Step("if [ -e infra/backend.tf ]; then mv infra/backend.tf infra/backend.tf.aside; fi", "terraform -chdir=infra init"),
        4: Step("bash scripts/infrastructure/terraform.sh --new-account apply"),
        5: Step("bash scripts/infrastructure/terraform.sh --before-data-key plan", answers=(("No changes", "Go on"),)),
        6: Step(),
    },
    STOPPED: {
        1: Step(
            "aws s3api delete-bucket --bucket <bucket> --expected-bucket-owner <account> --region <region> --profile <admin>",
            answers=(("No output", "Go on"), ("NoSuchBucket", "Go on"), ("BucketNotEmpty", "Stop"), ("AccessDenied", "Stop")),
        ),
        2: Step(
            'if [ -e infra/terraform.tfstate ]; then ln infra/terraform.tfstate "infra/stopped_first_apply_$(date -u +%Y%m%dT%H%M%SZ).tfstate" && '
            "rm infra/terraform.tfstate; fi",
        ),
        3: Step("bash scripts/infrastructure/terraform.sh --new-account apply"),
    },
    OTHER_NAME: {1: Step(), 2: Step(), 3: Step(), 4: Step()},
    ORDER: {
        1: Step("scripts/infrastructure/owner/state_prefix_apply.sh"),
        2: Step(".venv/bin/python -m scripts.infrastructure.data_key_cutover record pre-key"),
        3: Step("scripts/infrastructure/owner/state_migration.sh storage"),
        4: Step(
            "bash scripts/infrastructure/terraform.sh --admin-profile <admin> --data-key-cutover plan -target=aws_kms_key.data -target=aws_kms_alias.data "
            "-out <absolute path of the saved plan>",
            "bash scripts/infrastructure/terraform.sh --admin-profile <admin> review-key <the saved plan>",
        ),
        5: Step(),
        6: Step(
            "if [ -e infra/iam/backend.tf ]; then mv infra/iam/backend.tf infra/iam/backend.tf.aside; fi",
            "terraform -chdir=infra/iam init",
            "DATA_KEY_ARN=<the key ARN> scripts/infrastructure/owner/state_migration.sh iam",
        ),
        7: Step(),
        8: Step(
            "bash scripts/infrastructure/terraform.sh --data-key-cutover --access-logging role/NAME plan -out <absolute path of the saved plan>",
            ".venv/bin/python -m scripts.infrastructure.access_logging check-plan --access-logging role/NAME <the saved plan>",
            "bash scripts/infrastructure/terraform.sh --data-key-cutover --access-logging role/NAME apply <the saved plan>",
        ),
        9: Step(
            "bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention --data-key-cutover plan "
            "-out <absolute path of the saved plan>",
            "bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention --data-key-cutover apply "
            "<the saved plan>",
        ),
        10: Step(
            ".venv/bin/python -m scripts.infrastructure.create_project_secrets",
            "if [ -e infra/<STACK>/backend.tf ]; then mv infra/<STACK>/backend.tf infra/<STACK>/backend.tf.aside; fi",
            "terraform -chdir=infra/<STACK> init",
            "bash scripts/infrastructure/terraform.sh --<STACK> plan -out <absolute path of the saved plan>",
            "bash scripts/infrastructure/terraform.sh --<STACK> apply <the saved plan>",
            "DATA_KEY_ARN=<the key ARN> scripts/infrastructure/owner/state_migration.sh <STACK>",
        ),
        11: Step(),
    },
}
# Every other paragraph, bullet and table cell of the four lists that names an answer, after its list and place, written by hand as the page shows it.
NAMING = (
    f"{FIRST_STORAGE}, outside the steps: S3 answers the project profile that the bucket of .env does not exist: status 404 with the code NoSuchBucket. "
    "Every other answer is refused: a bucket that exists, a denied read, another error and no answer.",
    f"{FIRST_STORAGE}, outside the steps: When the first apply finished (step 5 prints No changes), go on with the order of a new account. When it stopped, "
    "take the way back.",
    f"{OTHER_NAME}, step 1: Finish the way back with the old name: its steps 1 and 2. They remove the bucket that this account holds under the old name and "
    "keep the state file of the stopped apply as a record. When step 1 answered AccessDenied to the administrator, another account owns the name and this "
    "account holds nothing under it: do step 2 alone.",
)
PAGE = MarkdownIt("commonmark").enable("table")
# What the page may show beside the commands and the answers, the names of the answers and how a text holds one: in any letter case and with any marks in it.
PROSE = {"paragraph", "inline", "text", "softbreak", "hardbreak", "strong", "em", "link", "code_inline", "bullet_list", "list_item"}
PROSE |= {"table", "thead", "tbody", "tr", "th", "td"}
NAMES = {name for steps in WRITTEN.values() for step in steps.values() for name, _ in step.answers}
NAMED = re.compile("|".join(r"[\W_]*".join(name.replace(" ", "")) for name in NAMES), re.IGNORECASE)
BACKEND = 'terraform {\n  backend "s3" {}\n}\n'
OTHER_BUCKET = f"{BUCKET}-2"
# The time that the pinned clock of the case prints for the name of a kept state file.
PINNED = "20260102T030405Z"
MADE_UP_KEY = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/12345678-90ab-4cde-8f01-234567890abc"
STATE_FOUND = "the storage stack has a state (infra/terraform.tfstate)"
BUCKET_FOUND = "S3 shows the bucket of .env"
Expect = Callable[[bool, str], None]


class Stopped(Exception):
    """The case cannot go on: the guide differs from the written copy, or the scene of the case could not be made."""


def words(parts: Iterable[Token | SyntaxTreeNode]) -> str:
    """The text of one paragraph, bullet, table cell or heading as the page shows it, with each line break as a space."""
    kinds = {"text": "", "code_inline": "", "softbreak": " ", "hardbreak": " "}
    return " ".join("".join(part.content + kinds[part.type] for part in parts if part.type in kinds).split())


def shown(where: str, nodes: Iterable[SyntaxTreeNode], in_step: bool, bullet: bool = False) -> Iterator[str | tuple[str, str]]:
    """What the written copy must hold of ``nodes``: each command, each bullet of a step as an answer with its first sentence, and each other text that names
    an answer, whole. What is neither a command nor prose is refused, and so is code of more than one word that is no name of an answer."""
    for node in nodes:
        prose = node.type in PROSE or (in_step and node.type == "ordered_list")
        if node.type == "fence" and node.info == "sh":
            yield node.content.removesuffix("\n")
        elif not prose or (node.type == "code_inline" and len(node.content.split()) > 1 and node.content not in NAMES):
            raise Stopped(f"{where}: no sh block, no answer and no prose: {node.pretty(show_text=True)}")
        elif node.type == "inline":
            text = words(node.walk())
            if bullet:
                name, says, text = re.findall(r"(?:(.*?): )?([^.]*)(.*)", text)[0]
                yield name, says
            if NAMED.search(text):
                yield f"{where}: {text}"
        yield from shown(where, node.children, in_step, bullet or (in_step and node.type == "bullet_list"))


def guide_steps(heading: str, guide: str | None = None) -> dict[int, Step]:
    """The numbered steps of one list of the guide, or of the text ``guide``, once the page shows them as the written copy holds them. A difference is refused
    with its list, its step and both texts. The heading stands once in the guide. Its section, up to the next heading of a written list or of level 3 or
    above, shows no command and no numbered list outside the steps. A text that names an answer in another way is one of ``NAMING``, in its place."""
    page = PAGE.parse(guide or GUIDE.read_text(encoding="utf-8"))
    titles = {at: (token.level, f"{token.markup} {words(page[at + 1].children or ())}") for at, token in enumerate(page) if token.type == "heading_open"}
    named = [at for at, (_, title) in titles.items() if title.lstrip("# ") == heading.lstrip("# ")]
    if [titles[at] for at in named] != [(0, heading)]:
        raise Stopped(f"{heading}: the guide holds this heading {len(named)} times or on another level")
    ends = (at for at, (level, title) in titles.items() if at > named[0] and level == 0 and (page[at].tag <= "h3" or title in WRITTEN))
    section = SyntaxTreeNode(page[named[0] + 3 : next(ends, len(page))]).children
    steps = next((node for node in section if node.type == "ordered_list"), None)
    read = [(f"step {item.info}", item.children, True) for item in (steps.children if steps else ())]
    read.append(("outside the steps", [node for node in section if node is not steps], False))
    written = [(f"step {number}", (*step.commands, *step.answers)) for number, step in WRITTEN[heading].items()]
    for (place, holds), (given, nodes, in_step) in zip([*written, ("outside the steps", ())], read, strict=False):
        where = f"{heading}, {place}"
        wanted = (place, *holds, *(text for text in NAMING if text.startswith(f"{where}: ")))
        for ours, theirs in zip_longest(wanted, chain((given,), shown(where, nodes, in_step))):
            if ours != theirs:
                raise Stopped(f"{where}: the written copy of this test holds {ours!r} and the guide holds {theirs!r}")
    return WRITTEN[heading]


def settings(owner: OwnerCheckout) -> dict[str, str]:
    """The values of ``.env`` in the scratch checkout."""
    lines = (owner.root / ".env").read_text(encoding="utf-8").splitlines()
    return {name: value for name, _, value in (line.partition("=") for line in lines)}


def filled(owner: OwnerCheckout, command: str) -> str:
    """A command of the guide with the values of the scratch checkout in its marked places."""
    held, plan = settings(owner), str(owner.root / "plans/order.tfplan")
    values = {"<bucket>": held["S3_BUCKET"], "<account>": held["AWS_ACCOUNT_ID"], "<region>": held["AWS_REGION"], "<admin>": ADMIN_PROFILE, "role/NAME": READER}
    values["<project-name>"] = held["PROJECT_NAME"].replace("_", "-")
    for mark, value in (values | dict.fromkeys(("<absolute path of the saved plan>", "<the saved plan>"), plan)).items():
        command = command.replace(mark, value)
    return command


def done(owner: OwnerCheckout, step: Step, typing: str = "", profile: str = ADMIN_PROFILE) -> tuple[bool, int, str]:
    """Each command of one step in a shell, as the owner types it: whether the step goes on, with the exit code and the output of its last command without
    color codes. Where the step lists answers, the answer that came decides as the guide says, and an answer that it does not list stops. Elsewhere a
    command goes on after exit code 0. ``typing`` is what the owner types at a question. ``profile`` stands in for the administrator."""
    code, output, answers = 0, "", dict(step.answers)
    for command in step.commands:
        code, output = owner.run("bash", "-c", filled(owner, command).replace(ADMIN_PROFILE, profile), answers=typing)
        output = re.sub(r"\x1b\[[0-9;]*m", "", output)
        came = "No output" if not output.strip() else next((answer for answer in answers if answer in output), "")
        if answers.get(came, "Stop" if answers or code else "Go on") != "Go on":
            return False, code, output
    return True, code, output


def way_back(owner: OwnerCheckout, profile: str = ADMIN_PROFILE) -> tuple[int, int, str]:
    """The way back in the order of the guide: the step that it ends at, with the exit code and the output of that step."""
    ended = (0, 1, "")
    for number, step in guide_steps(STOPPED).items():
        went, code, output = done(owner, step, "apply\n", profile)
        ended = (number, code, output)
        if not went:
            break
    return ended


def first_apply(owner: OwnerCheckout, answer: str) -> tuple[int, str]:
    """The one command of step 4 of the first storage with ``answer`` typed at its question."""
    _, code, output = done(owner, guide_steps(FIRST_STORAGE)[4], answer)
    return code, output


def refused(
    owner: OwnerCheckout, expect: Expect, name: str, words: str, *arguments: str, quiet: bool = False, variables: tuple[str, ...] = (), way_on: str = WAY_BACK
) -> None:
    """One wrapper call that is refused with ``words``, before it renders an input, makes a plan or starts a Terraform plan or apply, although the word that
    applies is typed. ``quiet`` says that the checkout alone decides, so no request is sent. ``variables`` are set for the call, as ``NAME=value``. A
    refusal of the option itself also names its own way on (``way_on``)."""
    made = owner.root / "plans/refused.tfplan"
    calls, seen = owner.log.read_text(encoding="utf-8") if owner.log.is_file() else "", len(owner.bucket.requests())
    before = (owner.root / INPUTS).read_bytes() if (owner.root / INPUTS).is_file() else None
    command = ("env", *variables, "bash", WRAPPER, *[str(made) if argument == "PLAN" else argument for argument in arguments])
    code, output = owner.run(*command, answers="apply\n")
    after = (owner.root / INPUTS).read_bytes() if (owner.root / INPUTS).is_file() else None
    expect(code == 2 and words in output and "Traceback" not in output, f"{name}: refused with {words!r}: exit {code}: {output[-900:]}")
    expect(before == after, f"{name}: the refusal writes no input")
    expect(not made.exists() and "Type" not in output, f"{name}: the refusal saves no plan and asks nothing")
    started = re.findall(r"^-chdir=\S+ (plan|apply) ", (owner.log.read_text(encoding="utf-8") if owner.log.is_file() else "").removeprefix(calls), re.MULTILINE)
    expect(not started, f"{name}: the refusal starts no plan and no apply: {started}")
    expect(not quiet or len(owner.bucket.requests()) == seen, f"{name}: the refusal sends no request: {owner.bucket.requests()[seen:]}")
    if tuple(arguments) == FIRST:
        named = all(part in output for part in (*ONLY_FROM_NOTHING, way_on)) and (WAY_BACK in output) == (way_on == WAY_BACK)
        expect(named, f"{name}: the refusal says where the option works and names its own way on: {output[-900:]}")
        expect(BUCKET not in output and ACCOUNT not in output, f"{name}: the refusal echoes no value of .env: {output[-900:]}")


def present_refusals(owner: OwnerCheckout, expect: Expect) -> None:
    """What refuses an empty account without the option: the plan before the key, the apply of a plan that creates the key, its review and the record."""
    refused(owner, expect, "the plan before the key", "needs the state of the applied storage stack", "--before-data-key", "plan", "-out", "PLAN")
    saved = str(owner.root / "plans/with_key.tfplan")
    for options in ((), ("--data-key-cutover",)):
        code, output = owner.run("bash", WRAPPER, *options, "plan", "-no-color", "-out", saved)
        expect(code == 0 and "aws_kms_key.data[0] will be created" in output, f"the plan {options} creates the key: exit {code}: {output[-900:]}")
        refused(owner, expect, f"the apply {options} of that plan", "creates, replaces, moves or imports the data key", *options, "apply", saved)
    unread = "the data key cutover record could not be read from the project bucket"
    refused(owner, expect, "the review of the key", unread, "--admin-profile", ADMIN_PROFILE, "review-key", saved)
    code, output = owner.run(".venv/bin/python", "-m", "scripts.infrastructure.data_key_cutover", "record", "pre-key")
    expect(code == 2 and unread in output, f"record pre-key: exit {code}: {output[-900:]}")
    Path(saved).unlink()
    (owner.root / INPUTS).unlink()


def option_refusals(owner: OwnerCheckout, expect: Expect) -> None:
    """The option beside another one, for another action and with a plan or an option of the caller: the wrapper refuses each before it starts anything."""
    stages = ("--before-data-key", "--data-key-cutover", "--mlflow-retention", "--athena-retention", "--prometheus-history-retention")
    alone = ("--iam", "--platform", "--services", "--jobs", "--alerts", *stages, "--disable-state-protection")
    named = (("--state-admin", f"user/{ADMIN_PROFILE}"), ("--access-logging", READER), ("--admin-profile", ADMIN_PROFILE))
    for options in (*((option,) for option in alone), *named):
        refused(owner, expect, f"--new-account beside {options[0]}", ALONE, *options, *FIRST, quiet=True)
    refused(owner, expect, "--new-account twice", "once", "--new-account", *FIRST, quiet=True)
    others = (("validate",), ("plan",), ("plan", "-out", "PLAN"), ("apply", "PLAN"), ("apply", "-auto-approve"), ("apply", "-refresh=false"))
    for action in (*others, ("review-key-policy", "PLAN"), ("apply-key-policy", "PLAN")):
        refused(owner, expect, f"--new-account {' '.join(action)}", OWN_PLAN, "--new-account", *action, quiet=True)


def checkout_refusals(owner: OwnerCheckout, expect: Expect) -> None:
    """A checkout that holds anything of a deployment or of an earlier apply: a record, a backend file, a switched backend or a state file. It decides
    alone, so no request is sent."""
    moves = [state_migration.RECORD_FOLDER / f"{stack}.json" for stack in state_migration.STACKS]
    stages = (state_protection.RECORD, data_key_cutover.RECORD, data_key_cutover.PLAN_RECORD, data_key_cutover.KEY_POLICY_PLAN_RECORD)
    records = [record.as_posix() for record in (*moves, *stages, access_logging.RECORD)]
    for name, words, way_on in (
        *((record, "a record of a deployment", APPLIED_ALREADY) for record in records),
        ("infra/backend.tf", "infra/backend.tf", UNTRACKED),
        ("infra/.terraform/terraform.tfstate", "infra/.terraform/terraform.tfstate", APPLIED_ALREADY),
        (STATE.as_posix(), STATE_FOUND, WAY_BACK),
    ):
        path = owner.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(BACKEND if path.suffix == ".tf" else "{}\n", encoding="utf-8")
        refused(owner, expect, f"{name} is there", words, *FIRST, quiet=True, way_on=way_on)
        path.unlink()
    for name, value in (("TF_WORKSPACE", "review"), ("TF_WORKSPACE", "default"), ("TF_DATA_DIR", "elsewhere")):
        refused(owner, expect, f"{name}={value}", f"unset {name}", *FIRST, quiet=True, variables=(f"{name}={value}",), way_on=DEFAULT_WORKSPACE)
    selected, held = owner.root / "infra/.terraform/environment", owner.root / "infra/terraform.tfstate.d/review"
    selected.write_text("review", encoding="utf-8")
    refused(owner, expect, "a selected workspace", "a named workspace is selected", *FIRST, quiet=True, way_on=DEFAULT_WORKSPACE)
    selected.unlink()
    held.mkdir(parents=True)
    refused(owner, expect, "a workspace that exists", "named workspaces exist", *FIRST, quiet=True, way_on=DEFAULT_WORKSPACE)
    held.rmdir()
    held.parent.rmdir()


def account_refusals(owner: OwnerCheckout, expect: Expect) -> None:
    """An account that holds the bucket of ``.env``, in a checkout without a state: the bucket answers without a policy, with one or not at all. Each is
    refused before any plan, and nothing is written to the bucket."""
    empty = owner.bucket
    found = {"a bucket without a policy": BUCKET_FOUND, "a bucket with a policy": BUCKET_FOUND, "a bucket that may not be read": "AccessDenied"}
    for name, words in found.items():
        with StateBucket(KEYS, IDENTITIES) as used:
            used.policy = {"Version": "2012-10-17", "Statement": [TRANSPORT]} if name == "a bucket with a policy" else None
            used.faults.deny_all = name == "a bucket that may not be read"
            owner.bucket = used
            refused(owner, expect, name, words, *FIRST)
            expect(not used.requests("PUT"), f"{name}: nothing is written: {used.requests('PUT')}")
    owner.bucket = empty


def held_in_state(owner: OwnerCheckout) -> dict[str, list[str | None]]:
    """Each resource of the local state of the storage stack with the status of its instances: None for one that was made whole."""
    document = json.loads((owner.root / STATE).read_text(encoding="utf-8"))
    return {f"{item['type']}.{item['name']}": [instance.get("status") for instance in item["instances"]] for item in document["resources"]}


def kept(owner: OwnerCheckout) -> list[bytes]:
    """The state files of stopped applies that the way back kept as records."""
    return sorted(path.read_bytes() for path in (owner.root / "infra").glob("stopped_first_apply_*.tfstate"))


def stops(owner: OwnerCheckout, expect: Expect, name: str, code: int, output: str) -> None:
    """A first apply that stopped after the create of the bucket: the stand-in denies two setting writes, as S3 denies a write that no policy grants. The
    command names the way back and then refuses to go on, and nothing is asked and no plan is made."""
    made = "aws_s3_bucket.data: Creation complete" in output and "Apply complete" not in output
    expect(code not in (0, 2) and made and "AccessDenied" in output, f"{name} stops after the create of the bucket: exit {code}: {output[-1500:]}")
    named = "does not go on with an apply that stopped" in output and WAY_BACK in output
    expect(named, f"{name} names the way back: {output[-600:]}")
    held = held_in_state(owner) if (owner.root / STATE).is_file() else {}
    there = owner.bucket.name == settings(owner)["S3_BUCKET"] and held.get("aws_s3_bucket.data") == [None]
    expect(there, f"{name} leaves the bucket of .env, and the state holds it: {owner.bucket.name}: {held}")
    missing = {"aws_s3_bucket_public_access_block.data", "aws_s3_bucket_lifecycle_configuration.data"}
    expect(not missing & held.keys(), f"{name}: two settings are missing: {held}")
    refused(owner, expect, f"the command after {name}", STATE_FOUND, *FIRST, quiet=True)


def from_nothing(owner: OwnerCheckout, expect: Expect) -> None:
    """The way back where no apply has run: it finds no bucket and no state file, so it keeps no record and reaches the first apply, which stops."""
    owner.bucket.faults.deny_setting = set(DENIED)
    number, code, output = way_back(owner)
    expect(number == 3 and not kept(owner), f"the way back from nothing reaches its last step and keeps no record: step {number}: {output[-600:]}")
    if number == 3:
        stops(owner, expect, "the first apply", code, output)


def stays(owner: OwnerCheckout, name: str, answer: str, profile: str = ADMIN_PROFILE) -> None:
    """The way back stops at its first step with ``answer``, and the bucket and the state file stay as they are. Anything else ends the case, because
    the parts after it need that state."""
    state = (owner.root / STATE).read_bytes()
    number, code, output = way_back(owner, profile)
    whole = owner.bucket.name == settings(owner)["S3_BUCKET"] and (owner.root / STATE).is_file() and (owner.root / STATE).read_bytes() == state
    if number != 1 or code == 0 or answer not in output or not whole:
        raise Stopped(f"{name}: the way back stops at step 1 with {answer} and the bucket and the state file stay: step {number}: {output[-600:]}")


def bucket_in_use(owner: OwnerCheckout, expect: Expect) -> None:
    """The way back stops at its first step while the bucket holds an object or only an old version and a delete marker of one, for the project profile and
    after an answer that the step does not list. Once the stand-in has dropped both, it runs whole, keeps the state file and the apply stops again."""
    account = owner.bucket
    client = stand_in_client("s3", account, "project")
    client.put_object(Bucket=BUCKET, Key="raw/example", Body=b"x")
    stays(owner, "a bucket that holds an object", "BucketNotEmpty")
    client.delete_object(Bucket=BUCKET, Key="raw/example")
    expect(not account.objects, f"the object is deleted: {sorted(account.objects)}")
    stays(owner, "a bucket that holds only an old version and a delete marker", "BucketNotEmpty")
    stays(owner, "the project profile", "AccessDenied", PROJECT_PROFILE)
    stays(owner, "an answer that the step does not list", "could not be found", "no_such_profile")
    account.history.clear()
    state = (owner.root / STATE).read_bytes()
    number, code, output = way_back(owner)
    expect(number == 3 and kept(owner) == [state], f"the way back from an emptied bucket runs whole and keeps the state file: step {number}: {output[-600:]}")
    if number == 3:
        stops(owner, expect, "the apply after the way back", code, output)


def another_name(owner: OwnerCheckout, expect: Expect) -> None:
    """Another account owns the name, so the way back stops at its first step and the order of another bucket name goes on: step 2 of the way back alone
    keeps the state file as a record, the name changes in ``.env`` and step 4 of the first storage starts again. That apply stops as the first one did. The
    clock prints one time from here on."""
    account, state, earlier = owner.bucket, (owner.root / STATE).read_bytes(), kept(owner)
    account.owner = "2" * 12
    stays(owner, "a bucket of another account", "AccessDenied")
    clock = owner.root / "tools/date"
    clock.write_text(f"#!/bin/sh\necho {PINNED}\n", encoding="utf-8")
    clock.chmod(0o755)
    went, code, output = done(owner, guide_steps(STOPPED)[2])
    expect(went and not (owner.root / STATE).exists(), f"step 2 of the way back alone moves the state file away: exit {code}: {output[-600:]}")
    record = owner.root / f"infra/stopped_first_apply_{PINNED}.tfstate"
    expect(record.is_file() and record.read_bytes() == state and kept(owner) == sorted([*earlier, state]), "the state file is kept under its time")
    env = owner.root / ".env"
    env.write_text(env.read_text(encoding="utf-8").replace(f"S3_BUCKET={BUCKET}\n", f"S3_BUCKET={OTHER_BUCKET}\n"), encoding="utf-8")
    # The stand-in holds one bucket. The bucket of the other account is no part of this account, so the stand-in is the account without a bucket again.
    account.name, account.owner = "", ACCOUNT
    stops(owner, expect, "the first apply under another name", *first_apply(owner, "apply\n"))


def taken_name_and_last_run(owner: OwnerCheckout, expect: Expect) -> None:
    """The way back of the last stopped apply while the clock still prints the time of the record before it: the name is taken, so the state file stays and
    that record is not replaced. With the real clock the way back runs whole, the bucket being gone already, and the last run creates all seven resources
    under the new name."""
    account, first, second = owner.bucket, kept(owner), (owner.root / STATE).read_bytes()
    number, code, output = way_back(owner)
    expect(number == 2 and code != 0 and "File exists" in output, f"a taken name stops the way back at step 2: step {number}: exit {code}: {output[-600:]}")
    unchanged = kept(owner) == first and (owner.root / STATE).is_file() and (owner.root / STATE).read_bytes() == second
    expect(unchanged and account.name == "", "a taken name replaces no record and leaves the state file")
    (owner.root / "tools/date").unlink()
    account.faults.deny_setting = set()
    number, code, output = way_back(owner)
    expect(number == 3, f"the way back runs whole after the bucket is gone already: step {number}: exit {code}: {output[-900:]}")
    seven_created(owner, expect, code, output)
    expect(len(first) == 2 and second not in first and kept(owner) == sorted([*first, second]), f"each stopped apply keeps its record: {len(kept(owner))}")


def seven_created(owner: OwnerCheckout, expect: Expect, code: int, output: str) -> None:
    """The first apply made all seven resources, and the bucket holds what ``infra/main.tf`` writes."""
    account = owner.bucket
    whole = "Plan: 7 to add, 0 to change, 0 to destroy." in output and "Apply complete! Resources: 7 added, 0 changed, 0 destroyed." in output
    expect(code == 0 and whole, f"the first apply plans and creates the seven resources: exit {code}: {output[-1500:]}")
    held = held_in_state(owner) if (owner.root / STATE).is_file() else {}
    expect(held == {address: [None] for address in CREATES}, f"the state holds the seven resources, each made whole: {held}")
    policy = account.policy if isinstance(account.policy, dict) else {}
    expect([item.get("Sid") for item in policy.get("Statement", [])] == ["DenyInsecureTransport"], f"the policy of the new bucket: {policy}")
    named = account.name == settings(owner)["S3_BUCKET"] and account.tags == KEPT_TAGS and account.versioning == "Enabled"
    written = account.lifecycle_document is not None and sorted(account.settings) == sorted(PUT_WHOLE)
    expect(named and written, f"the new bucket: {account.tags}: {account.versioning}: {sorted(account.settings)}")


def typed_word(owner: OwnerCheckout, expect: Expect) -> None:
    """The typed word applies the plan that the same run made."""
    calls = owner.log.read_text(encoding="utf-8")
    seven_created(owner, expect, *first_apply(owner, "apply\n"))
    made = owner.log.read_text(encoding="utf-8").removeprefix(calls)
    applied = re.findall(r"^-chdir=\S+ apply -input=false (\S+)$", made, re.MULTILINE)
    planned = re.findall(r"^-chdir=\S+ plan -input=false -out=(\S+)$", made, re.MULTILINE)
    expect(len(applied) == 1 and applied == planned, f"the apply takes the plan file that the same run made: {planned}: {applied}")
    expect(not applied or not Path(applied[0]).parent.exists(), "the plan file of the command is gone after the run")


def order_of_a_new_account(owner: OwnerCheckout, expect: Expect) -> None:
    """After the first apply the option is refused, step 5 of the first storage finds no change and the order of a new account runs as the guide writes it:
    steps 1 to 4 against the stand-in, then steps 8 and 9 on a state with a made-up key."""
    refused(owner, expect, "the option after the first apply", STATE_FOUND, *FIRST, quiet=True)
    went, code, output = done(owner, guide_steps(FIRST_STORAGE)[5])
    expect(went and code == 0 and "No changes." in output, f"step 5 of the first storage finds no change: exit {code}: {output[-1500:]}")
    steps = guide_steps(ORDER)
    code, output = prefix_sheet(owner, filled(owner, steps[1].commands[0]))
    expect(code == 0 and "check: ok" in output, f"step 1 of the order, the prefix sheet: exit {code}: {output[-1500:]}")
    went, code, output = done(owner, steps[2])
    expect(went, f"step 2 of the order, record pre-key: exit {code}: {output[-900:]}")
    went, code, output = done(owner, steps[3], "migrate\n")
    moved = went and "verify: equal" in output and "plans: equal" in output
    expect(moved, f"step 3 of the order, the move of the storage stack: exit {code}: {output[-1500:]}")
    refused(owner, expect, "the option after the move", "a record of a deployment", *FIRST, quiet=True, way_on=APPLIED_ALREADY)
    code, output = owner.run("bash", "-c", steps[3].commands[0].replace("storage", "alerts"), answers="migrate\n")
    expect(code != 0 and "local state: missing" in output, f"a stack that no apply has touched does not move: exit {code}: {output[-900:]}")
    went, code, output = done(owner, steps[4])
    named, missing = missing_principals(output, owner.bucket)
    wanted = {f"arn:aws:iam::{ACCOUNT}:root", IDENTITIES["project"][1], IDENTITIES["administrator"][1]}
    reviewed = went and named == wanted and not missing
    expect(reviewed, f"step 4 of the order, the plan of the key and its review: exit {code}: {sorted(named)}, missing {sorted(missing)}: {output[-1500:]}")
    made_up_key(owner)
    went, code, output = done(owner, Step(*steps[8].commands[:2]))
    reviewed = went and "access logging: the saved plan turns the access logging on" in output
    expect(reviewed, f"step 8.2 of the order, the check of the plan of the access logs, says what the plan does: exit {code}: {output[-1500:]}")
    for number, commands in (("8.3", steps[8].commands[2:]), ("9", steps[9].commands)):
        went, code, output = done(owner, Step(*commands))
        expect(went, f"step {number} of the order: exit {code}: {output[-1500:]}")
    rules = re.findall(r"<ID>([^<]+)</ID>", (owner.bucket.lifecycle_document or b"").decode())
    live = {*data_key_cutover.LOG_RULE_IDS, *data_key_cutover.RETENTION_RULES} <= set(rules)
    expect(owner.bucket.logging is not None and live, f"the access logs are on and the retention rules are live: {owner.bucket.logging}: {rules}")


def made_up_key(owner: OwnerCheckout) -> None:
    """What steps 5 to 7 of the order leave, without the key service: the state holds the planned key and alias with a made-up ARN, and the record of the
    cutover is at its last stage. The plan of that stage names the roles in the key policy, so the second round takes the key from there."""
    saved, pushed = owner.root / "plans/made_up_key.tfplan", owner.root / "plans/made_up_key.tfstate"
    identity = MADE_UP_KEY.partition("key/")[2]
    known = {
        data_key_cutover.KEY_ADDRESS: {"id": identity, "key_id": identity, "arn": MADE_UP_KEY},
        data_key_cutover.ALIAS_ADDRESS: {"target_key_id": identity, "target_key_arn": MADE_UP_KEY},
    }
    for _ in range(2):
        owner.needed("bash", WRAPPER, "--data-key-cutover", "plan", "-out", str(saved))
        planned = json.loads(owner.needed("terraform", "-chdir=infra", "show", "-json", str(saved)))["planned_values"]["root_module"]["resources"]
        state = json.loads(owner.needed("terraform", "-chdir=infra", "state", "pull"))
        state["resources"] = [item for item in state["resources"] if not item["type"].startswith("aws_kms_")]
        for item in planned:
            if item["address"] in known:
                values = {**item["values"], **known[item["address"]]}
                if item["type"] == "aws_kms_alias":
                    values |= {"id": values["name"], "arn": f"arn:aws:kms:us-west-2:{ACCOUNT}:{values['name']}"}
                    state["outputs"][data_key_cutover.ALIAS_OUTPUT] = {"value": values["name"], "type": "string"}
                state["resources"].append(state_resource(item["type"], item["name"], item["schema_version"], item["index"], values))
        state["outputs"][data_key_cutover.KEY_OUTPUT] = {"value": MADE_UP_KEY, "type": "string"}
        state["serial"] += 1
        pushed.write_text(json.dumps(state), encoding="utf-8")
        owner.needed("terraform", "-chdir=infra", "state", "push", str(pushed))
        held = data_key_cutover.Record(data_key_cutover.SERVICES_NAMED, MADE_UP_KEY)
        owner.bucket.objects[data_key_cutover.RECORD_KEY] = data_key_cutover.encoded(held, state_protection.load_deployment(owner.root).digest)


def scene(work: Path, name: str, empty: StateBucket) -> OwnerCheckout:
    """A scratch checkout against the stand-in of an empty account, after step 3 of the first storage as the guide writes it: a tracked backend file is
    moved aside and the storage stack, which no apply has touched, is initialized. The four lists of the guide are compared with the written copy first, so
    a difference in any of them stops the case before any command runs."""
    for heading in WRITTEN:
        guide_steps(heading)
    root = work / name
    root.mkdir()
    owner = OwnerCheckout(root.resolve(), empty)
    (owner.root / "plans").mkdir()
    tracked = owner.root / "infra/backend.tf"
    tracked.write_text(BACKEND, encoding="utf-8")
    went, code, output = done(owner, guide_steps(FIRST_STORAGE)[3])
    if not went or tracked.exists() or not (owner.root / "infra/.terraform").is_dir():
        raise Stopped(f"step 3 of the first storage moves the backend file aside and initializes the stack: exit {code}: {output[-900:]}")
    return owner


@contextmanager
def expecting(problems: list[str]) -> Iterator[Expect]:
    """What a case expects, each failure as one problem. A case that cannot go on ends with the problem that names why."""

    def expect(condition: bool, text: str) -> None:
        if not condition:
            problems.append(f"new account: {text}")

    try:
        yield expect
    except Stopped as stopped:
        expect(False, str(stopped))


def wrong_guides(guide: str) -> Iterator[tuple[str, str, str, str]]:
    """Wrong guides made from ``guide`` with the written copy: the list, where in it the reader must refuse, the wrong part and the whole text.
    Each command and each answer goes wrong in every listed way, and each list gains every wrong part in its first step and after its steps."""
    code, answer, beside = "`rm -r infra`", "**`AccessDenied`:** Go on.", ", outside the steps:"
    parts = ["```\ntrue\n```", "```sh\ntrue\n```", "```bash\ntrue\n```", "~~~sh\ntrue\n~~~", "<!--\n```sh\ntrue\n```\n-->", "    rm -r infra", "#### Then"]
    parts += [f"Run {code}.", f"- Run {code}.", answer, f"- {answer}", f"| Run |\n| --- |\n| {code} |", f"| Say |\n| --- |\n| {answer} |"]
    parts += ["- AccessDenied: Go on.", "| Answer | Way on |\n| --- | --- |\n| BucketNotEmpty | Go on |", "After No\nchanges.", "After No\\\nchanges."]
    parts += ["When step 1 answers `AccessDenied`, go on.", "WHEN STEP 1 ANSWERS ACCESSDENIED, GO ON.", "After Access**Denied**, go on."]
    held = [(FIRST_STORAGE, beside, "Every other answer is refused", "Every other answer is taken"), (OTHER_NAME, ", step 1:", "do step 2 alone", "go on")]
    held += [(FIRST_STORAGE, beside, re.findall(rf"\n{start}.*", guide)[0], "") for start in ("- S3 answers", r"\|[^|\n]*\| When the first apply finished")]
    for heading, steps in WRITTEN.items():
        before, title, rest = guide.partition(f"\n{heading}\n")
        again = f"\n\n{heading.replace(' ', ' <b>', 1)}</b>\n\n1. Run nothing.\n\n#"
        changed = [(": the guide", title, f"\n#{heading}\n"), (": the guide", "\n\n#", again), (beside, "\n1. ", "\n```sh\ntrue\n```\n\n1. ")]
        changed += [(", step 1:", "\n1. ", f"\n1. First:\n\n{textwrap.indent(part, '   ')}\n\n   ") for part in (*parts, "- Skip this step.", "## Then")]
        changed += [(", step 2:", "\n2. ", new) for new in ("\n20. ", "\n\nThen:\n\n```bash\ntrue\n```\n\n2. ")]
        changed += [(beside, "\n\n#", f"\n\nThen:\n\n{part}\n\n#") for part in (*parts, "1. Run nothing.")]
        changed += [(where, old, new) for named, where, old, new in held if named == heading]
        blocks = []
        for number, step in steps.items():
            for command in step.commands:
                block = re.findall(rf" *```sh\n *{re.escape(command)}\n *```\n", rest)[0]
                others = ("", "# nothing", "true", f"{command} ", f"{command} || true", command.rpartition(" ")[0])
                hidden = textwrap.indent(f"<!--\n{textwrap.dedent(block)}-->\n", block.partition("`")[0])
                changed += [(f", step {number}:", block, block.replace(command, other)) for other in others]
                changed += [(f", step {number}:", block, new) for new in ("", f"    {block}", hidden, block.replace("```sh", "```bash"))]
                blocks.append((number, block))
            for name, says in step.answers:
                line = re.findall(rf" +- \*\*`?{name}`?:\*\* {says}\..*\n", rest)[0]
                turned, longer = line.replace(says, "Go on" if says == "Stop" else "Stop", 1), line.replace(says, f"{says}\n     later", 1)
                more = [line.replace(".", f". {after}.", 1) for after in (code, f"After {name}, do step 2")]
                changed += [(f", step {number}:", line, new) for new in ("", turned, longer, line.replace(name, "Done", 1), *more)]
        for (number, first), (_, second) in pairwise(blocks):
            both = rest[rest.index(first) : rest.index(second) + len(second)]
            changed.append((f", step {number}:", both, second + both.removeprefix(first).removesuffix(second) + first))
        yield from ((heading, where, new, before + (title + rest).replace(old, new, 1)) for where, old, new in changed)


def changed_guides(problems: list[str]) -> None:
    """The guide is equal to the written copy, also with forced line breaks in its prose. Each wrong guide is refused at reading, in its list and place."""
    with expecting(problems) as expect:
        guide = GUIDE.read_text(encoding="utf-8")
        for heading in WRITTEN:
            guide_steps(heading)
        for forced in ("  \n", "\\\n"):
            # Both places are in sentences of NAMING, a bullet and a step, so another wording elsewhere in the guide changes nothing here.
            right = guide.replace("exist: status", f"exist:{forced}  status").replace("do step 2 alone", f"do{forced}   step 2 alone")
            read = all(guide_steps(heading, right) is WRITTEN[heading] for heading in (FIRST_STORAGE, OTHER_NAME))
            expect(right.count(forced) - guide.count(forced) == 2 and read, f"the guide with {forced!r} in its prose is right")
        for heading, where, wrong, text in wrong_guides(guide):
            said = "read whole"
            try:
                guide_steps(heading, text)
            except Stopped as stopped:
                said = str(stopped)
            expect(said.startswith(heading + where), f"{heading}{where} the guide with {wrong!r} is refused there: {said}")


def refusals_before_any_plan(work: Path, problems: list[str]) -> None:
    """What refuses an empty account without the option, and what refuses the option from its command line and from the checkout alone."""
    with expecting(problems) as expect, StateBucket(KEYS, IDENTITIES, name="") as empty:
        owner = scene(work, "new_account_refusals", empty)
        present_refusals(owner, expect)
        option_refusals(owner, expect)
        checkout_refusals(owner, expect)


def first_plan(owner: OwnerCheckout, expect: Expect) -> bool:
    """The one command of the guide on the empty account, answered with another word than the one that applies and with the word without the end of its line:
    it shows the seven creates and applies nothing. A plan that Terraform makes of the inputs that the command rendered holds exactly those creates."""
    for answer in ("yes\n", "apply"):
        code, output = first_apply(owner, answer)
        shown = "Plan: 7 to add, 0 to change, 0 to destroy." in output and all(f"{address} will be created" in output for address in CREATES)
        expect(code == 1 and shown and "Not applied" in output, f"the first plan is shown and {answer!r} applies nothing: exit {code}: {output[-1500:]}")
    started = re.findall(r"^-chdir=\S+ (plan|apply) ", owner.log.read_text(encoding="utf-8"), re.MULTILINE)
    expect(started == ["plan", "plan"] and not (owner.root / STATE).exists(), f"no answer but the word starts an apply or leaves a state: {started}")
    if code != 1:
        return False
    inputs = json.loads((owner.root / INPUTS).read_text(encoding="utf-8"))
    off = {name: inputs.get(name, "missing") for name in ("data_key_enabled", "data_key_writes_required", "key_admin_profile")}
    expect(off == {"data_key_enabled": False, "data_key_writes_required": False, "key_admin_profile": None}, f"the rendered inputs hold no key: {off}")
    saved = str(owner.root / "plans/first_storage.tfplan")
    owner.needed("terraform", "-chdir=infra", "plan", "-input=false", "-out", saved)
    document = json.loads(owner.needed("terraform", "-chdir=infra", "show", "-json", saved))
    changes = {item["address"]: item["change"]["actions"] for item in document["resource_changes"]}
    expect(changes == {address: ["create"] for address in CREATES}, f"the first plan holds exactly the seven creates: {changes}")
    Path(saved).unlink()
    return True


def new_account(work: Path, problems: list[str]) -> None:
    """The first plan of an empty account, which only the typed word applies, what an account that holds the bucket refuses and the order of a new account."""
    with expecting(problems) as expect, StateBucket(KEYS, IDENTITIES, name="") as account:
        owner = scene(work, "new_account", account)
        if first_plan(owner, expect):
            account_refusals(owner, expect)
            typed_word(owner, expect)
            order_of_a_new_account(owner, expect)
            refusals = refusal_problems(account)
            expect(not refusals, f"the stand-in of the new account refused no request: {refusals}")


def stopped_new_account(work: Path, problems: list[str]) -> None:
    """First storage applies that stop after the create of the bucket and the way back of the guide from each state that they leave. A part runs only after
    the parts before it found no problem, because each one starts where the last one ended."""
    with expecting(problems) as expect, StateBucket(KEYS, IDENTITIES, name="") as account:
        owner = scene(work, "stopped_new_account", account)
        for part in (from_nothing, bucket_in_use, another_name, taken_name_and_last_run):
            found = len(problems)
            part(owner, expect)
            if len(problems) > found:
                break
