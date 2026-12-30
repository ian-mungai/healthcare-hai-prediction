"""Offline checks of the orchestration code and configuration.

Run ``.venv/bin/python -m scripts.orchestration.offline_checks [--test-registry <folder>/registry] [--no-image | --write-task-ids]`` from the repository root.
``--no-image`` skips the checks that need the launcher and the built Airflow image. Nothing reaches the network, AWS or the catalog, and the
checks make no Docker call: the image checks are launcher requests (``image``, ``allocate``, an ``orchestration_check`` attempt). Checks:

1. The Compose file pins PostgreSQL by digest and the Airflow image by the ``hai-`` tag of ``services/orchestration/Dockerfile``, publishes only
   loopback ports and mounts no socket, AWS folder or lakehouse secret; the Dockerfile, read instruction by instruction as Docker reads it, builds its three
   stages on the recorded digests (the hardened dhi.io Go builder twice, then the official Airflow image), adds only the two binary copies,
   the hash-checked upgrade of the recorded packages and the two labels; the constraints file has its recorded SHA-256. Each check also refuses a mutated input.
2. The interface-only import check: DAG files import only Airflow, the standard library (never ``subprocess``) and the mounted ``orchestration`` modules;
   the interface only the standard library.
3. The ``transform_dag`` graph validator on plain graphs: the required graph passes and each mutation fails.
4. The Docker-call check over every orchestration source file.
5. With the built image, through the launcher: the image's labels, user and added layers (every history entry newer than the pinned base image's own is one of
   the two binary copies, a layer of the package upgrade or a label); every DAG file imports in
   the image with no error or cycle; the graph validator on real Airflow DAG objects; the task ID inventory ``config/quality/airflow_task_ids.json`` equals
   the tasks of those DAG objects (``--write-task-ids`` writes it from them); every installed distribution equals the constraints file.
   The same image run executes every DAG that launches a host job with Airflow's own test runner and the real Amazon provider operator against the
   offline rig's fake cloud (``real_image_dags.py``): one check per scenario, one that the run declares a pass and one that every DAG file of the image has a
   finished DAG run. The pass row is judged only from this execution: every recorded step ended in success or failed as expected, the image's run time lies
   inside this attempt, and the inputs it ran equal the inventory taken before the attempt and unchanged after it. A result without that binding fails the
   row. ``run_real_image_dags_e2e`` starts the image itself and records that result; it reads no saved report.
6. The logical XCom dump (``xcom_dump.py``) on a stand-in metadata database with the Airflow 3.4.1 layout (``xcom_v1`` and ``xcom_v2``, no ``xcom``).
7. Ruff over ``dags/``, ``orchestration/`` and ``scripts/orchestration/``; strict MyPy on the orchestration host scope.
   Files needing Airflow or PostgreSQL types are listed as pending in the report and in ``config/quality/mypy_runtimes.json``.
   Check them in their runtime environment with ``scripts.quality.typecheck --runtime orchestration_image`` and both strict flags.

The report is ``data/e2e/orchestration_offline/<UTC>/report.json``.
"""

from __future__ import annotations

import argparse
import ast
import copy
import hashlib
import importlib
import json
import re
import runpy
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from orchestration import launcher
from orchestration.graph import ALL_SUCCESS, DOC_MODELS, GRAPH_DAGS, TaskNode, reference_graph, validate_transform_graph
from scripts.orchestration import real_image_dags, xcom_dump_cases
from scripts.process import run_command
from scripts.quality import dockerfile_layouts, dockerfile_reader, lock_env

ROOT = Path(__file__).resolve().parents[2]
PLATFORM_FILE = ROOT / "config" / "orchestration" / "platform.json"
CODE = ("dags", "orchestration", "scripts/orchestration")
IN_IMAGE = "scripts/orchestration/in_image_checks.py"
TASK_INVENTORY = "config/quality/airflow_task_ids.json"
TASK_INVENTORY_NOTE = (
    "Every task ID that Airflow loads from the DAG files, by DAG. Generated from the pinned Airflow image by "
    ".venv/bin/python -m scripts.orchestration.offline_checks --write-task-ids and never edited by hand: the image checks fail when this file differs from the "
    "DAGs. The removed-names check reads it as the declaration of task IDs."
)
FORBIDDEN_MOUNT_MARKERS = (".aws", "lakehouse/secrets", "${HOME}")
DAG_MODULES = {
    "orchestration.interface",
    "orchestration.dag_runtime",
    "orchestration.ingestion_schedule",
    "orchestration.ingestion_timetables",
    "orchestration.training_contract",
}
NEVER_IN_DAGS = {"subprocess", "docker", "scripts"}
PACKAGE_MANAGERS = re.compile(r"\b(pip|pip3|uv|apt|apt-get|apk|npm|conda|poetry|curl|wget)\b")
# The programs the Dockerfile copies into the image: the deadline entrypoint and the helper every task starts its step program through.
IMAGE_COPIES = ("/opt/hai/deadline_run", "/opt/hai/subreaper_exec")
# The two steps of the Dockerfile's final stage that install the packages of config/orchestration/platform.json (airflow.upgrades) over the base image's own.
UPGRADE_STEPS = (
    "COPY upgrades.txt /opt/hai/upgrades.txt",
    "RUN python -m pip install --no-cache-dir --no-deps --require-hashes --only-binary=:all: -r /opt/hai/upgrades.txt && python -m pip check",
)
# How the image history shows a RUN step: the shell that the base image sets (its SHELL), then the command.
IMAGE_SHELL = "RUN /bin/bash -o pipefail -o errexit -o nounset -o nolog -c "
A1_FILES = (
    "scripts/orchestration/ledger.py",
    "scripts/orchestration/offline_checks.py",
    "scripts/orchestration/in_image_checks.py",
    "scripts/orchestration/xcom_dump.py",
    "scripts/orchestration/sentinel.py",
    "orchestration/graph.py",
)


def load_yaml(text: str) -> object:
    """Parse YAML with PyYAML's safe loader; PyYAML ships no type hints, so it is imported by name. The same parse as the repository checks, kept here so the
    launcher suite does not follow the whole check module."""
    yaml = importlib.import_module("yaml")
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise ValueError(str(error).splitlines()[0]) from error


def compose_problems(text: str, platform: dict[str, Any]) -> list[str]:
    """What the Compose file breaks."""
    data = load_yaml(text)
    if not isinstance(data, dict):
        return ["the Compose file is not a mapping"]
    problems = []
    if data.get("name") != platform["compose"]["project"]:
        problems.append(f"project name {data.get('name')} is not {platform['compose']['project']}")
    services = data.get("services") or {}
    if sorted(services) != sorted([*platform["compose"]["services"], *platform["compose"]["jobs"]]):
        problems.append(f"the services {sorted(services)} are not the recorded ones")
    for name, service in services.items():
        image = str(service.get("image", ""))
        wanted = platform["metadata_database"]["image"] if name == "postgres" else platform["airflow"]["image"]
        if image != wanted:
            problems.append(f"{name}: image {image} is not the pinned {wanted}")
        for volume in service.get("volumes") or []:
            source = str(volume).split(":")[0]
            if source.endswith(".sock") or any(marker in str(volume) for marker in FORBIDDEN_MOUNT_MARKERS):
                problems.append(f"{name}: forbidden mount {volume}")
        for port in service.get("ports") or []:
            if not str(port).startswith("127.0.0.1:"):
                problems.append(f"{name}: port {port} is not bound to loopback")
        if service.get("privileged") or service.get("network_mode") == "host" or service.get("pid") == "host":
            problems.append(f"{name}: privileged, host network or host PID")
        for key in service.get("environment") or {}:
            if str(key).startswith(("AWS_", "POLARIS")):
                problems.append(f"{name}: data credential variable {key}")
        if name != "postgres" and name != "airflow-check" and "ALL" not in (service.get("cap_drop") or []):
            problems.append(f"{name}: capabilities are not dropped")
    return problems


def constraints_problems(data: bytes, platform: dict[str, Any]) -> list[str]:
    """The pin list that the orchestration group of uv.lock generates must be the recorded one (its pins are the release's constraints file)."""
    found = hashlib.sha256(data).hexdigest()
    wanted = platform["airflow"]["constraints"]["sha256"]
    return [] if found == wanted else [f"constraints SHA-256 {found} is not the recorded {wanted}"]


def copied_to(words: list[str], flags: set[str]) -> str:
    """The destination of a COPY of one reviewed program, or an empty string: exactly ``flags``, then the program at the root where its build wrote it
    (``/<name>``), then its place in the image (``/opt/hai/<name>``)."""
    for path in IMAGE_COPIES:
        if words[:1] == ["COPY"] and set(words[1:-2]) == flags and len(words) == len(flags) + 3 and words[-2:] == [f"/{Path(path).name}", path]:
            return path
    return ""


def dockerfile_problems(text: str, platform: dict[str, Any]) -> list[str]:
    """The thin image is the pinned base plus the two programs, the two steps of the package upgrade and the two labels, each once and nothing else.
    Every stage builds on a reviewed base by digest: two stages on the hardened dhi.io Go image and the final stage on the official Airflow image. A syntax
    directive would replace Docker's parser and an escape directive is not needed, so this file may have neither, as the shared reader finds
    them; that reader refuses a heredoc."""
    airflow = platform["airflow"]
    try:
        if dockerfile_reader.parser_directives(text).keys() & {"syntax", "escape"}:
            return ["the Dockerfile has a syntax or escape parser directive"]
        instructions = [[item.keyword, *item.words] for item in dockerfile_reader.instructions(text)]
    except dockerfile_reader.DockerfileError as error:
        return [f"the Dockerfile {error.reason}"]
    froms = [index for index, words in enumerate(instructions) if words[0] == "FROM"]
    stages = {"hai": f"{airflow['builder_image']} AS hai", "deadline": f"{airflow['builder_image']} AS deadline", "final": airflow["base_image"]}
    problems = []
    if len(froms) != len(stages):
        problems.append(f"the Dockerfile has {len(froms)} FROM lines, not {len(stages)}")
    else:
        for index, (stage, wanted) in zip(froms, stages.items(), strict=True):
            found = " ".join(instructions[index][1:])
            if found != wanted:
                problems.append(f"the {stage} stage is {found}, not the pinned {wanted}")
    final = instructions[froms[-1] + 1 :] if froms else []
    reviewed_labels = {f'{name}="{value}"' for name, value in airflow["labels"].items()}
    copied, labels, upgraded = [], set(), []
    for words in final:
        line = " ".join(words)
        if line in UPGRADE_STEPS and line not in upgraded:
            upgraded.append(line)
        elif words[0] == "RUN" or PACKAGE_MANAGERS.search(line):
            problems.append(f"the final stage runs or names an installer: {line[:80]}")
        elif words[0] == "COPY":
            path = copied_to(words, {"--from=deadline", "--chmod=0755"})
            if path and path not in copied:
                copied.append(path)
            else:
                problems.append(f"the final stage has a copy that is not reviewed: {line[:80]}")
        elif words[0] == "LABEL":
            if len(words) == 1:
                problems.append("the final stage has a LABEL line that sets no label")
            for word in words[1:]:
                if word in reviewed_labels and word not in labels:
                    labels.add(word)
                else:
                    problems.append(f"the final stage has a label that is not reviewed or is set twice: {word[:80]}")
        else:
            problems.append(f"the final stage has a {words[0]} line; only COPY, LABEL and the reviewed upgrade RUN are allowed")
    for name, value in airflow["labels"].items():
        if f'{name}="{value}"' not in labels:
            problems.append(f"the final stage lacks the label {name}={value}")
    problems += [f"the final stage does not copy /{Path(path).name} from the deadline stage to {path}" for path in IMAGE_COPIES if path not in copied]
    if tuple(upgraded) != UPGRADE_STEPS:
        problems.append("the final stage does not upgrade the packages with the two reviewed steps, each once and in order")
    return problems


def imported(source: str) -> set[str]:
    """Every module a Python source imports, absolute names."""
    names = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            names |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names.add(node.module)
            names |= {f"{node.module}.{alias.name}" for alias in node.names if node.module == "orchestration"}
        elif isinstance(node, ast.ImportFrom):
            names.add("." * node.level + (node.module or ""))
    return names


def dag_import_problems(name: str, source: str) -> list[str]:
    """A DAG file may import Airflow, the standard library and the modules of ``DAG_MODULES`` only (each is mounted read-only into every Airflow service)."""
    problems = []
    for module in sorted(imported(source)):
        root = module.split(".")[0]
        forbidden = module.startswith(".") or root in NEVER_IN_DAGS or (root == "orchestration" and module not in DAG_MODULES | {"orchestration"})
        unknown = root not in sys.stdlib_module_names and root not in ("airflow", "__future__", "orchestration")
        if forbidden or unknown:
            problems.append(f"{name} imports {module}")
    return problems


def interface_problems() -> list[str]:
    """The interface imports only the standard library."""
    problems = []
    path = "orchestration/interface.py"
    for module in sorted(imported((ROOT / path).read_text())):
        root = module.split(".")[0]
        if (root not in sys.stdlib_module_names or root == "subprocess") and root != "__future__":
            problems.append(f"{path} imports {module}")
    runtime = ROOT / "orchestration/dag_runtime.py"
    if runtime.is_file():
        problems.extend(dag_import_problems("orchestration/dag_runtime.py", runtime.read_text()))
    return problems


def docker_call_problems() -> list[str]:
    """The repository's Docker-call check over the orchestration source files."""
    present = [name for name in A1_FILES if (ROOT / name).is_file()]
    result = run_command(sys.executable, ["-m", "scripts.quality.docker_calls", *present], cwd=ROOT, timeout=300)
    return [] if result.returncode == 0 else (result.stdout + result.stderr).strip().splitlines()[:10]


def graph_cases() -> dict[str, dict[str, Any]]:
    """Plain-graph cases: the reference passes; each mutation fails with its rule."""
    reference = reference_graph()

    def changed(task: str, **fields: Any) -> dict[str, TaskNode]:
        graph = copy.deepcopy(reference)
        node = graph[task]
        graph[task] = TaskNode(
            **{"upstream": node.upstream, "trigger_rule": node.trigger_rule, "is_setup": node.is_setup, "is_teardown": node.is_teardown, **fields}
        )
        return graph

    def extra(task: str, node: TaskNode) -> dict[str, TaskNode]:
        return {**reference, task: node}

    without = {key: value for key, value in reference.items() if key != "gold_validate"}
    cases: dict[str, tuple[dict[str, TaskNode], str | None]] = {
        "reference": (reference, None),
        "setup task": (changed("acquire_run", is_setup=True), "setup_or_teardown"),
        "teardown task": (changed("release_run", is_teardown=True), "setup_or_teardown"),
        "second leaf": (extra("notify", TaskNode(frozenset({"final_gate"}), "all_done")), "leaf"),
        "cycle": (changed("silver_build", upstream=frozenset({"pin_bronze", "gold_build"})), "cycle"),
        "missing task": (without, "missing_task"),
        "unknown upstream": (changed("gold_build", upstream=frozenset({"silver_validate", "ghost"})), "unknown_upstream"),
        "run_record all_success": (changed("run_record", trigger_rule=ALL_SUCCESS), "trigger_rule"),
        "catalog_release all_success": (changed("catalog_release", trigger_rule=ALL_SUCCESS), "trigger_rule"),
        "final_gate all_success": (changed("final_gate", trigger_rule=ALL_SUCCESS), "trigger_rule"),
        "release_run all_success": (changed("release_run", trigger_rule=ALL_SUCCESS), "trigger_rule"),
        "work task all_done": (changed("gold_build", trigger_rule="all_done"), "trigger_rule"),
        "final_gate missing an edge": (changed("final_gate", upstream=reference["final_gate"].upstream - {"silver_build"}), "upstream"),
        "release_run with an extra upstream": (changed("release_run", upstream=frozenset({"final_gate", "catalog_release"})), "upstream"),
        "work order broken": (changed("gold_build", upstream=frozenset({"silver_build"})), "upstream"),
    }
    results = {}
    for name, (graph, rule) in cases.items():
        rules = sorted({violation.rule for violation in validate_transform_graph(graph)})
        results[name] = {"expected": rule, "rules": rules, "ok": rules == [] if rule is None else rule in rules}
    return results


def dockerfile_cases(dockerfile: str, platform: dict[str, Any]) -> dict[str, bool]:
    """The Dockerfile check accepts the reviewed bases by digest and names the stage whose base is unpinned or not the reviewed one. An instruction is read as
    Docker reads it, so a tab, lower case or a line continuation hides no stage."""
    builder, base = platform["airflow"]["builder_image"], platform["airflow"]["base_image"]
    unreviewed = f"{builder.split('@')[0]}@sha256:{'f' * 64}"
    stages = {
        "hai": (f"FROM {builder} AS hai", f"{builder} AS hai"),
        "deadline": (f"FROM {builder} AS deadline", f"{builder} AS deadline"),
        "final": (f"FROM {base}", base),
    }
    cases = {"Dockerfile on the reviewed hardened bases accepted": dockerfile_problems(dockerfile, platform) == []}
    for stage, (line, wanted) in stages.items():
        image = wanted.split(" ")[0]
        for label, other in (("an unpinned", image.split("@")[0]), ("an unreviewed", unreviewed)):
            found = wanted.replace(image, other)
            cases[f"Dockerfile with {label} {stage} base refused"] = dockerfile_problems(dockerfile.replace(line, f"FROM {found}"), platform) == [
                f"the {stage} stage is {found}, not the pinned {wanted}"
            ]
    final = stages["final"][0]

    def before_final(added: str) -> list[str]:
        return dockerfile_problems(dockerfile.replace(final, f"{added}\n{final}"), platform)

    four = ["the Dockerfile has 4 FROM lines, not 3"]
    for how, stage_line in {
        "a space": f"FROM {unreviewed} AS extra",
        "a tab": "FROM\tevil:latest AS extra",
        "lower case and a tab": "from\tevil:latest AS extra",
        "leading spaces": "   FROM evil:latest AS extra",
        "a form feed": "FROM\fevil:latest AS extra",
        "its keyword split by a line continuation": "FR\\\nOM evil:latest AS extra",
        "a line continuation with trailing spaces": "FR\\  \nOM evil:latest AS extra",
        "a comment inside its line continuation": "FR\\\n# a comment\nOM evil:latest AS extra",
        "an empty line inside its line continuation": "FR\\\n\nOM evil:latest AS extra",
    }.items():
        cases[f"Dockerfile with an extra stage written with {how} refused"] = before_final(stage_line) == four
    respelled = dockerfile.replace(final, f"from\t\\\n  {base}")
    cases["Dockerfile with a reviewed stage written with lower case, a tab and a line continuation accepted"] = dockerfile_problems(respelled, platform) == []
    commented = before_final("# FROM evil:latest AS extra")
    cases["Dockerfile with FROM in a comment accepted"] = commented == []
    cases["Dockerfile with an escape directive refused"] = dockerfile_problems(f"# escape=`\n{dockerfile}", platform) == [
        "the Dockerfile has a syntax or escape parser directive"
    ]
    cases["Dockerfile with a syntax directive refused"] = dockerfile_problems(f"#syntax=evil/frontend:latest\n{dockerfile}", platform) == [
        "the Dockerfile has a syntax or escape parser directive"
    ]
    for how, start in {**dockerfile_layouts.REFUSED_STARTS, "an escape directive after a byte order mark": "\ufeff# escape=`\n"}.items():
        cases[f"Dockerfile with {how} refused"] = dockerfile_problems(start + dockerfile, platform) == [
            "the Dockerfile has a syntax or escape parser directive"
        ]
    cases["Dockerfile with a heredoc refused"] = before_final("RUN <<EOF\ntrue\nEOF") == ["the Dockerfile has a heredoc, which this check does not read"]
    copy = "COPY --from=deadline --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec"
    missing = "the final stage does not copy /subreaper_exec from the deadline stage to /opt/hai/subreaper_exec"

    def with_copy(replacement: str) -> list[str]:
        return dockerfile_problems(dockerfile.replace(copy, replacement), platform)

    for how, line in {
        "from the destination path to elsewhere": "COPY --from=deadline --chmod=0755 /opt/hai/subreaper_exec /tmp/subreaper_exec",
        "from another image": "COPY --from=evil:latest --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec",
        "of another file": "COPY --from=deadline --chmod=0755 /deadline_run /opt/hai/subreaper_exec",
    }.items():
        cases[f"Dockerfile with a final copy {how} refused"] = with_copy(line) == [
            f"the final stage has a copy that is not reviewed: {line[:80]}",
            missing,
        ]
    cases["Dockerfile without the subreaper_exec copy refused"] = with_copy("") == [missing]
    cases["Dockerfile with a final copy written with tabs accepted"] = with_copy(copy.replace(" ", "\t")) == []
    for layout in dockerfile_layouts.LAYOUTS:
        written = dockerfile_layouts.written(dockerfile, layout)
        cases[f"Dockerfile with its FROM and COPY lines written with {layout} accepted"] = (
            written != dockerfile and dockerfile_problems(written, platform) == []
        )
        extra = before_final(dockerfile_layouts.written("FROM evil:latest AS extra", layout))
        cases[f"Dockerfile with an extra unpinned stage written with {layout} refused"] = extra == four
    escaped = before_final(f"{dockerfile_layouts.ESCAPED_BACKSLASH}FROM evil:latest AS extra")
    cases["Dockerfile with an extra stage after a line that ends in an escaped backslash refused"] = escaped == four
    cases["Dockerfile with a final copy made twice refused"] = with_copy(f"{copy}\n{copy}") == [f"the final stage has a copy that is not reviewed: {copy[:80]}"]
    labels = 'LABEL hai.deadline_entrypoint="1" hai.deadline_implementation="go"'
    entrypoint, implementation = labels.split(" ")[1:]

    def with_labels(replacement: str) -> list[str]:
        return dockerfile_problems(dockerfile.replace(labels, replacement), platform)

    def unreviewed_label(word: str) -> str:
        return f"the final stage has a label that is not reviewed or is set twice: {word}"

    for how, lines, expected in (
        ("an extra LABEL line", f'{labels}\nLABEL other="1"', [unreviewed_label('other="1"')]),
        ("an extra assignment in the LABEL line", f'{labels} other="1"', [unreviewed_label('other="1"')]),
        ("a label set twice in one line", f"{labels} {entrypoint}", [unreviewed_label(entrypoint)]),
        ("a label set twice in two lines", f"{labels}\nLABEL {implementation}", [unreviewed_label(implementation)]),
        (
            "a reviewed label at another value",
            f'LABEL {entrypoint} hai.deadline_implementation="sh"',
            [unreviewed_label('hai.deadline_implementation="sh"'), "the final stage lacks the label hai.deadline_implementation=go"],
        ),
    ):
        cases[f"Dockerfile with {how} refused"] = with_labels(lines) == expected
    for how, empty in (("no assignment", "LABEL"), ("only spaces", "label   "), ("only a tab", "LABEL\t")):
        cases[f"Dockerfile with a LABEL line with {how} refused"] = with_labels(f"{labels}\n{empty}") == ["the final stage has a LABEL line that sets no label"]
    cases["Dockerfile with the two labels on two LABEL lines the other way round accepted"] = with_labels(f"LABEL {implementation}\nLABEL {entrypoint}") == []
    copy_step, run_step = UPGRADE_STEPS
    no_upgrade = "the final stage does not upgrade the packages with the two reviewed steps, each once and in order"
    pip = "python -m pip install"

    def installer(line: str) -> str:
        return f"the final stage runs or names an installer: {line[:80]}"

    for how, replaced, by, expected in (
        ("without the upgrade step", run_step, "", [no_upgrade]),
        ("without the copy of the upgrade file", copy_step, "", [no_upgrade]),
        ("with the upgrade step made twice", run_step, f"{run_step}\n{run_step}", [installer(run_step)]),
        ("with the upgrade step before its file", f"{copy_step}\n{run_step}", f"{run_step}\n{copy_step}", [no_upgrade]),
        ("with an upgrade step that checks no hash", " --require-hashes", "", [installer(run_step.replace(" --require-hashes", "")), no_upgrade]),
        ("with an upgrade step that names one more package", pip, f"{pip} requests", [installer(run_step.replace(pip, f"{pip} requests")), no_upgrade]),
        (
            "with another file as the upgrade file",
            copy_step,
            "COPY other.txt /opt/hai/upgrades.txt",
            ["the final stage has a copy that is not reviewed: COPY other.txt /opt/hai/upgrades.txt", no_upgrade],
        ),
    ):
        cases[f"Dockerfile {how} refused"] = replaced in dockerfile and dockerfile_problems(dockerfile.replace(replaced, by), platform) == expected
    split = dockerfile + "RU\\\nN p\\\nip install requests\n"
    cases["Dockerfile with a pip install split by line continuations refused"] = dockerfile_problems(split, platform) == [
        "the final stage runs or names an installer: RUN pip install requests"
    ]
    return cases


def image_history_cases(platform: dict[str, Any]) -> dict[str, bool]:
    """The image check takes every history entry newer than the pinned base's own as added, finds both binary copies by their destination and the labels among
    them in any order, and refuses any other added entry wherever it stands."""
    labels = "LABEL hai.deadline_entrypoint=1 hai.deadline_implementation=go"
    deadline = "COPY --chmod=0755 /deadline_run /opt/hai/deadline_run # buildkit"
    subreaper = "COPY --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec # buildkit"
    file_layer = "COPY upgrades.txt /opt/hai/upgrades.txt # buildkit"
    upgrade = (
        "RUN /bin/bash -o pipefail -o errexit -o nounset -o nolog -c python -m pip install --no-cache-dir --no-deps --require-hashes --only-binary=:all: "
        "-r /opt/hai/upgrades.txt && python -m pip check # buildkit"
    )
    upgraded = (upgrade, file_layer)
    own = ["CMD []", 'ENTRYPOINT ["/entrypoint"]', "LABEL org.example.base=1", "ENV BUILD_ID="]
    base = [*own, "RUN /bin/sh -c apt-get install -y libpq5 # buildkit", "add root layout"]
    intel = [*own[:2], "LABEL org.example.base=2", *base[3:]]
    recorded = {name: [hashlib.sha256(entry.encode()).hexdigest() for entry in entries[: len(own)]] for name, entries in (("arm64", base), ("amd64", intel))}
    platform = {**platform, "airflow": {**platform["airflow"], "base_history_sha256": recorded}}

    def problems(*added: str, below: list[str] = base, architecture: str = "arm64", with_upgrade: bool = True) -> list[str]:
        config = {"Labels": dict(platform["airflow"]["labels"]), "User": platform["airflow"]["user"]}
        inspect = {"Architecture": architecture, "Config": config}
        layers = (*added, *upgraded, *below) if with_upgrade else (*added, *below)
        return image_problems({"inspect": inspect, "history": [{"CreatedBy": entry} for entry in layers]}, platform)

    def unreviewed(entry: str) -> str:
        return f"an added layer is not a reviewed copy or label: {entry[:80]}"

    installer = "RUN /bin/sh -c pip install requests # buildkit"
    installs = f"an added layer runs an installer: {installer[:80]}"
    quiet = "RUN /bin/sh -c echo changed > /etc/profile # buildkit"
    away = "COPY --chmod=0755 /opt/hai/subreaper_exec /tmp/subreaper_exec # buildkit"
    other = "COPY --chmod=0755 /deadline_run /opt/hai/subreaper_exec # buildkit"
    no_subreaper = "the image history has no copy to /opt/hai/subreaper_exec"
    unchecked = upgrade.replace(" --require-hashes", "")
    no_layer = "the image history has no layer of the reviewed step"
    foreign = "LABEL hai.deadline_entrypoint=1 hai.deadline_implementation=go other=1"
    no_base = ["the image history does not hold the pinned base image's own history entries"]
    return {
        "image history of the hardened layout accepted": problems(labels, subreaper, deadline) == [],
        "image history with the labels below both copies accepted": problems(subreaper, deadline, labels) == [],
        "image history with the copies the other way round accepted": problems(labels, deadline, subreaper) == [],
        "image history without the deadline_run copy refused": problems(labels, subreaper) == ["the image history has no copy to /opt/hai/deadline_run"],
        "image history without the subreaper_exec copy refused": problems(labels, deadline) == [no_subreaper],
        "image history without the labels refused": problems(subreaper, deadline)
        == [f"the image history has no label layer with {name}={value}" for name, value in platform["airflow"]["labels"].items()],
        "image history with a copy from the destination path to elsewhere refused": problems(labels, away, deadline) == [unreviewed(away), no_subreaper],
        "image history with a copy of another file to the destination refused": problems(labels, other, deadline) == [unreviewed(other), no_subreaper],
        "image history with a copy made twice refused": problems(labels, subreaper, subreaper, deadline) == [unreviewed(subreaper)],
        "image history with an unreviewed label refused": problems(foreign, subreaper, deadline)[:1] == [unreviewed(foreign)],
        "image history without the upgrade layers refused": problems(labels, subreaper, deadline, with_upgrade=False)
        == [f"{no_layer} {step}" for step in UPGRADE_STEPS],
        "image history with the upgrade made twice refused": problems(labels, subreaper, deadline, upgrade)
        == [f"an added layer runs an installer: {upgrade[:80]}"],
        "image history with the upgrade before its file refused": problems(labels, subreaper, deadline, file_layer, upgrade, with_upgrade=False)
        == ["the image history has the steps of the package upgrade in another order"],
        "image history with an upgrade that checks no hash refused": problems(labels, subreaper, deadline, unchecked, file_layer, with_upgrade=False)
        == [f"an added layer runs an installer: {unchecked[:80]}", f"{no_layer} {UPGRADE_STEPS[1]}"],
        "image history with an installer between the added layers refused": problems(labels, subreaper, installer, deadline) == [installs],
        "image history with an installer on top refused": problems(installer, labels, subreaper, deadline) == [installs],
        "image history with an installer below the oldest expected copy refused": problems(labels, subreaper, deadline, installer) == [installs],
        "image history with another added layer below the oldest expected copy refused": problems(labels, subreaper, deadline, quiet) == [unreviewed(quiet)],
        "image history with an installer below an imitation of the base's entries refused": installs in problems(labels, subreaper, deadline, *own, installer),
        "image history that does not hold the pinned base's entries refused": problems(labels, subreaper, deadline, below=base[1:]) == no_base,
        "image history of the other architecture's base accepted for that architecture": problems(
            labels, subreaper, deadline, below=intel, architecture="amd64"
        )
        == [],
        "image history of another architecture's base refused": [problems(labels, subreaper, deadline, below=intel), problems(labels, architecture="amd64")]
        == [no_base, no_base],
        "image of an architecture without recorded base entries refused": problems(labels, subreaper, deadline, architecture="riscv64")
        == ["config/orchestration/platform.json records no base image history for the architecture 'riscv64'"],
    }


def mutation_cases(platform: dict[str, Any]) -> dict[str, bool]:
    """Each input check refuses its mutated input."""
    compose = (ROOT / platform["compose"]["file"]).read_text()
    digest = platform["airflow"]["base_image"].split("@sha256:")[1]
    postgres_digest = platform["metadata_database"]["image"].split("@sha256:")[1]
    dockerfile = (ROOT / platform["airflow"]["dockerfile"]).read_text()
    constraints = (ROOT / platform["airflow"]["constraints"]["path"]).read_bytes()
    dag = (ROOT / "dags" / "metadata_ingest_dag.py").read_text()
    volume = "    - ${HAI_ORCH_REPO}/dags:/opt/airflow/dags:ro\n"
    return {
        **dockerfile_cases(dockerfile, platform),
        **image_history_cases(platform),
        "compose with another PostgreSQL digest refused": bool(compose_problems(compose.replace(postgres_digest, "f" * 64), platform)),
        "compose with an unpinned PostgreSQL tag refused": bool(compose_problems(compose.replace(f"@sha256:{postgres_digest}", ""), platform)),
        "compose with another Airflow image refused": bool(
            compose_problems(compose.replace("image: hai-airflow:3.4.1-python3.13", "image: apache/airflow:latest", 1), platform)
        ),
        "compose with a socket mount refused": bool(
            compose_problems(compose.replace(volume, f"{volume}    - /var/run/engine.sock:/var/run/engine.sock\n", 1), platform)
        ),
        "compose with a port on every interface refused": bool(
            compose_problems(compose.replace('"127.0.0.1:${HAI_ORCH_API_PORT', '"${HAI_ORCH_API_PORT'), platform)
        ),
        "compose with a data credential variable refused": bool(
            compose_problems(compose.replace("PYTHONPATH: /opt/hai", "PYTHONPATH: /opt/hai\n    AWS_PROFILE: x", 1), platform)
        ),
        "compose with an AWS folder mount refused": bool(
            compose_problems(compose.replace(volume, f"{volume}    - ${{HAI_ORCH_STATE}}/.aws:/opt/aws:ro\n", 1), platform)
        ),
        "a changed constraints line refused": bool(constraints_problems(constraints.replace(b"jsonschema==4.26.0", b"jsonschema==4.25.0"), platform)),
        "Dockerfile with another base digest refused": bool(dockerfile_problems(dockerfile.replace(digest, "f" * 64), platform)),
        "Dockerfile with a pip install refused": bool(dockerfile_problems(dockerfile + "RUN pip install requests\n", platform)),
        "Dockerfile with an apt install refused": bool(dockerfile_problems(dockerfile + "RUN apt-get install -y curl\n", platform)),
        "Dockerfile without the labels refused": bool(
            dockerfile_problems(dockerfile.replace("LABEL hai.deadline_entrypoint", "# LABEL hai.deadline_entrypoint"), platform)
        ),
        "Dockerfile with a USER line refused": bool(dockerfile_problems(dockerfile + "USER root\n", platform)),
        "DAG importing scripts.process refused": bool(dag_import_problems("x.py", dag + "\nimport scripts.process\n")),
        "DAG importing orchestration.fake refused": bool(dag_import_problems("x.py", dag + "\nfrom orchestration.fake import FakeSubmissions\n")),
        "DAG importing the broker refused": bool(dag_import_problems("x.py", dag + "\nfrom scripts.orchestration import broker\n")),
        "DAG importing the launcher refused": bool(dag_import_problems("x.py", dag + "\nfrom orchestration import launcher\n")),
        "DAG importing docker refused": bool(dag_import_problems("x.py", dag + "\nimport docker\n")),
        "DAG importing subprocess refused": bool(dag_import_problems("x.py", dag + "\nimport subprocess\n")),
    }


def distribution_cases() -> dict[str, dict[str, Any]]:
    """The in-image distribution comparison on synthetic installed metadata: Airflow's own imports are stubbed (they exist only in the image), the
    constraints file and the release pins are temporary files. Every installed distribution must be in the constraints file at its version or in the exact
    release set at its own pin; nothing is exempt by name prefix."""
    stubs: dict[str, ModuleType] = {}
    for name, attribute in (
        ("airflow.dag_processing.dagbag", "DagBag"),
        ("airflow.providers.standard.operators.empty", "EmptyOperator"),
        ("airflow.sdk", "DAG"),
        ("airflow.sdk.bases.operator", "BaseOperator"),
    ):
        module = ModuleType(name)
        setattr(module, attribute, object)
        stubs[name] = module
    with mock.patch.dict(sys.modules, stubs):
        namespace = runpy.run_path(str(ROOT / IN_IMAGE), run_name="distribution_check")
    function = namespace["constraints"]
    release = {"apache-airflow": "3.4.1", "apache-airflow-core": "3.4.1", "apache-airflow-task-sdk": "1.4.1"}
    with tempfile.TemporaryDirectory(prefix="a1_dist_") as folder:
        constraints_file = Path(folder) / "constraints.txt"
        constraints_file.write_text("jsonschema==4.26.0\napache-airflow-providers-standard==1.19.0\n")
        platform_file = Path(folder) / "platform.json"
        platform_file.write_text(json.dumps({"airflow": {"release_packages": release}}))
        function.__globals__["CONSTRAINTS"] = constraints_file
        function.__globals__["RELEASE_FILE"] = platform_file

        def run(installed: dict[str, str]) -> dict[str, Any]:
            records = [SimpleNamespace(metadata={"Name": name}, version=version) for name, version in installed.items()]
            with mock.patch.object(namespace["metadata"], "distributions", return_value=records):
                found: dict[str, Any] = function({})
            return found

        good = {**release, "jsonschema": "4.26.0", "apache-airflow-providers-standard": "1.19.0"}
        control = run(good)
        extra = run({**good, "ordinary-unreviewed": "9.9.9", "apache-airflow-unreviewed": "9.9.9", "apache-airflow-providers-extra": "1.0.0"})
        moved = run({**good, "apache-airflow-core": "3.3.1", "jsonschema": "4.25.0"})
        absent = run({name: version for name, version in good.items() if name != "apache-airflow-task-sdk"})
        renamed = run({**good, "apache-airflow-task-sdk-extra": "1.4.1"})
    cases = {
        "a tree equal to its pins passes (control)": (
            not control.get("unpinned") and not control.get("differing") and not control.get("release_problems"),
            {"unpinned": control.get("unpinned"), "release_problems": control.get("release_problems")},
        ),
        "an unpinned ordinary distribution is reported": ("ordinary-unreviewed" in extra.get("unpinned", []), {"unpinned": extra.get("unpinned")}),
        "an unpinned apache-airflow-* distribution is reported": (
            "apache-airflow-unreviewed" in extra.get("unpinned", []),
            {"unpinned": extra.get("unpinned")},
        ),
        "a provider absent from the constraints file is reported": (
            "apache-airflow-providers-extra" in extra.get("unpinned", []),
            {"unpinned": extra.get("unpinned")},
        ),
        "a name that only starts like a release package is reported": (
            "apache-airflow-task-sdk-extra" in renamed.get("unpinned", []),
            {"unpinned": renamed.get("unpinned")},
        ),
        "a release package at another version than its own pin is reported": (
            any("apache-airflow-core" in problem for problem in moved.get("release_problems", [])),
            {"release_problems": moved.get("release_problems")},
        ),
        "a pinned distribution at another version than the constraints file is reported": (
            "jsonschema" in moved.get("differing", {}),
            {"differing": moved.get("differing")},
        ),
        "a release package missing from the image is reported": (
            any("apache-airflow-task-sdk" in problem for problem in absent.get("release_problems", [])),
            {"release_problems": absent.get("release_problems")},
        ),
    }
    return {name: {"ok": bool(ok), **evidence} for name, (ok, evidence) in cases.items()}


def lint() -> dict[str, dict[str, Any]]:
    """Ruff and MyPy over the orchestration code."""
    runs = {
        "ruff format": [sys.executable, "-m", "ruff", "format", "--check", *CODE],
        "ruff check": [sys.executable, "-m", "ruff", "check", *CODE],
        "mypy orchestration host scope": [
            sys.executable,
            "-m",
            "scripts.quality.typecheck",
            "--runtime",
            "orchestration",
            "--check-untyped-defs",
            "--disallow-untyped-defs",
        ],
    }
    results = {}
    for name, command in runs.items():
        result = run_command(command[0], command[1:], cwd=ROOT, timeout=900)
        results[name] = {"ok": result.returncode == 0, "output": (result.stdout + result.stderr).strip().splitlines()[-5:]}
    return results


# The official image's build tools that the in-image check reads from its environment (scripts/orchestration/in_image_checks.py).
BUILD_TOOLS = ("pip", "uv")


def image_graph_names() -> set[str]:
    """Read the image producer's literal case registry without importing Airflow."""
    module = ast.parse((ROOT / IN_IMAGE).read_text())
    functions = [node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == "graph_cases"]
    if len(functions) != 1:
        raise ValueError("graph_cases declaration is unavailable")
    registries = [
        node.value
        for node in functions[0].body
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == "cases" and isinstance(node.value, ast.Dict)
    ]
    if len(registries) != 1 or any(not isinstance(key, ast.Constant) or not isinstance(key.value, str) for key in registries[0].keys):
        raise ValueError("graph_cases inventory must have literal names")
    return {key.value for key in registries[0].keys if isinstance(key, ast.Constant) and isinstance(key.value, str)}


def real_dags_problem(section: object) -> str:
    """Why the real-image DAG section of an IN_IMAGE report is unusable, or an empty string. A crashed run is a usable section: it carries its error."""
    if not isinstance(section, dict):
        return "IN_IMAGE report is missing the real_dags mapping"
    if "error" in section:
        return "" if isinstance(section["error"], str) else "real_dags error must be text"
    scenarios, dags = section.get("scenarios"), section.get("dags")
    if not isinstance(scenarios, list) or not scenarios or not isinstance(dags, list):
        return "real_dags report needs its scenarios and the DAGs they ran"
    if not all(isinstance(dag, str) for dag in dags):
        return "IN_IMAGE real_dags DAGs must be text"
    if any(not isinstance(row, dict) or type(row.get("ok")) is not bool or not isinstance(row.get("name"), str) for row in scenarios):
        return "real_dags scenarios require a name and a Boolean verdict"
    return ""


def real_dags_results(image: dict[str, Any]) -> dict[str, Any]:
    """One check per real-image DAG scenario, and one that every DAG file in the image is run by some scenario, so a new DAG without a scenario fails."""
    section = image["real_dags"]
    if "error" in section:
        return {"real-image DAG runs ran": {"ok": False, "error": section["error"]}}
    results: dict[str, Any] = {f"real-image DAG run: {row['name']}": {**row, "ok": row["ok"] is True} for row in section["scenarios"]}
    uncovered = sorted(set(image["dags"]["dag_ids"]) - set(section["dags"]))
    run = image.get("real_dags_run") or {}
    problems = [*real_image_dags.step_problems(section["scenarios"]), *real_image_dags.binding_problems(section, run)]
    verdict: dict[str, Any] = {"ok": section.get("ok") is True and not problems, "seconds": section.get("seconds")}
    if problems:
        verdict["problems"] = problems
    else:
        verdict.update(attempt_id=run["attempt_id"], inputs=section["inputs"])  # a pass names the attempt and the inputs it is bound to
    results["real-image DAG runs report a pass"] = verdict
    results["real-image DAG runs cover every DAG file in the image"] = {"ok": not uncovered, "uncovered": uncovered, "versions": section.get("versions", {})}
    return results


def task_inventory_text(dags: dict[str, list[str]]) -> str:
    """The text of the task ID inventory for ``dags`` (each DAG ID with the IDs of its tasks): sorted, so equal DAGs give equal text."""
    return json.dumps({"note": TASK_INVENTORY_NOTE, "dags": {dag: sorted(tasks) for dag, tasks in sorted(dags.items())}}, indent=2) + "\n"


def task_inventory_result(dags: dict[str, list[str]]) -> dict[str, Any]:
    """Whether the committed inventory file is exactly the text of the DAGs that the image loaded, with what differs when it is not."""
    expected = task_inventory_text(dags)
    try:
        found = (ROOT / TASK_INVENTORY).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        return {"ok": False, "file": TASK_INVENTORY, "problem": f"cannot be read: {type(error).__name__}", "fix": "run offline_checks --write-task-ids"}
    if found == expected:
        return {"ok": True, "file": TASK_INVENTORY, "dags": len(dags), "tasks": sum(len(tasks) for tasks in dags.values())}
    try:
        listed = json.loads(found)["dags"]
        differing = sorted({name for name in {*listed, *dags} if listed.get(name) != dags.get(name)})
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        differing = ["the file is not an inventory"]
    return {
        "ok": False,
        "file": TASK_INVENTORY,
        "problem": "differs from the DAGs of the image",
        "differing_dags": differing,
        "fix": "run offline_checks --write-task-ids",
    }


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """An object of ``REPORT_JSON``: one that holds a key twice is refused, since a reader would see only one of the values."""
    if len({key for key, _ in pairs}) != len(pairs):
        raise ValueError("a key is repeated")
    return dict(pairs)


def refuse_constant(name: str) -> Any:
    """A constant of ``REPORT_JSON``: NaN, Infinity and -Infinity are no JSON numbers (RFC 8259), so a report that holds one is refused."""
    raise ValueError(f"{name} is no JSON number")


# The decoder of the IN_IMAGE report: strict JSON. It is not shared with the quality checks: importing them would widen the reviewed module set of the
# launcher suite (config/quality/launcher_inputs.json).
REPORT_JSON = json.JSONDecoder(object_pairs_hook=unique_object, parse_constant=refuse_constant)
# The deepest nesting of objects and arrays that an IN_IMAGE report may have (the report itself nests 5 levels): the writer and the report write the decoded
# report again, so a report near the decoder's own limit would fail there instead.
REPORT_DEPTH = 64


def nesting_depth(value: object) -> int:
    """How many levels of objects and arrays ``value`` nests (a scalar: 0), walked without recursion."""
    deepest, stack = 0, [(value, 1)]
    while stack:
        item, depth = stack.pop()
        children = item.values() if isinstance(item, dict) else item if isinstance(item, list) else None
        if children is not None:
            deepest = max(deepest, depth)
            stack.extend((child, depth + 1) for child in children)
    return deepest


def image_report_problem(report: dict[str, Any]) -> str:
    for name in ("dags", "graph_cases", "transform_graph", "constraints"):
        if not isinstance(report.get(name), dict):
            return f"IN_IMAGE report is missing the {name} mapping"
    load = report["dags"]
    if not isinstance(load.get("import_errors"), dict) or not isinstance(load.get("dag_ids"), list) or not all(isinstance(dag, str) for dag in load["dag_ids"]):
        return "IN_IMAGE DAG report is incomplete: import_errors must be an object and dag_ids a list of strings"
    expected = image_graph_names()
    if set(report["graph_cases"]) != expected:
        missing = ", ".join(sorted(expected - set(report["graph_cases"]))) or "none"
        return f"graph_cases inventory differs; missing {missing}"
    if any(not isinstance(row, dict) or type(row.get("ok")) is not bool for row in report["graph_cases"].values()):
        return "graph_cases report requires Boolean verdicts"
    tasks = report.get("task_ids")
    listed = tasks.get("dags") if isinstance(tasks, dict) else None
    if not isinstance(listed, dict) or not all(isinstance(ids, list) and ids and all(isinstance(task, str) for task in ids) for ids in listed.values()):
        return "IN_IMAGE task ID inventory is missing or incomplete"
    if sorted(listed) != sorted(load["dag_ids"]):
        return "IN_IMAGE task ID inventory does not list exactly the DAGs of the image's DAG load"
    transform = report["transform_graph"]
    if type(transform.get("present")) is not bool or not isinstance(transform.get("violations"), list):
        return "transform graph report is incomplete"
    if not transform["present"]:
        pipelines = report.get("pipeline_graphs")
        if not isinstance(pipelines, dict) or set(pipelines) != set(GRAPH_DAGS):
            missing = ", ".join(sorted(set(GRAPH_DAGS) - set(pipelines or {}))) if isinstance(pipelines, dict) else ", ".join(GRAPH_DAGS)
            return f"pipeline_graphs inventory differs; missing {missing or 'none'}"
        if any(not isinstance(row, dict) or type(row.get("present")) is not bool or not isinstance(row.get("violations"), list) for row in pipelines.values()):
            return "pipeline_graphs report is incomplete"
    names = report.get("display_names")
    if not isinstance(names, dict) or set(names) != set(DOC_MODELS):
        missing = ", ".join(sorted(set(DOC_MODELS) - set(names or {}))) if isinstance(names, dict) else ", ".join(DOC_MODELS)
        return f"display_names inventory differs; missing {missing or 'none'}"
    if any(not isinstance(row, dict) or type(row.get("present")) is not bool or not isinstance(row.get("violations"), list) for row in names.values()):
        return "display_names report is incomplete"
    pins = report["constraints"]
    if not isinstance(pins.get("differing"), dict) or not isinstance(pins.get("unpinned"), list) or not isinstance(pins.get("build_tools"), dict):
        return "IN_IMAGE constraints report is incomplete"
    if not isinstance(pins.get("release", {}), dict) or not isinstance(pins.get("release_problems", []), list):
        return "IN_IMAGE constraints release fields are malformed"
    problem = real_dags_problem(report.get("real_dags"))
    if problem:
        return problem
    if set(pins["build_tools"]) != set(BUILD_TOOLS):
        missing = ", ".join(sorted(set(BUILD_TOOLS) - set(pins["build_tools"]))) or "none"
        return f"IN_IMAGE build_tools inventory differs; missing {missing}; expected exactly {', '.join(BUILD_TOOLS)}"
    if any(not isinstance(tool, dict) or type(tool.get("ok")) is not bool for tool in pins["build_tools"].values()):
        return "IN_IMAGE build_tools report requires Boolean verdicts"
    return ""


def in_image(platform: dict[str, Any], test_registry: str | None) -> dict[str, Any]:
    """The checks that need the built image, as launcher requests: its description, then the finite in-image check on no network."""
    client = launcher.load_client(test_registry)
    try:
        description = client.call("image", {"service": "airflow-check", "compose": "orchestration", "history": True, "checkout": str(ROOT)}, timeout=300)
    except launcher.ClientError as error:
        return {"error": f"the Airflow image is not available: {error}"}
    allocation = client.allocate()
    began, before = datetime.now(UTC), real_image_dags.inventory(ROOT, real_image_dags.IMAGE_SOURCES)
    try:
        principal = client.principal_alloc(allocation)
        # 8.5 minutes on the Mac (Dec 26 2026), most of it DAG runs that wait; the hosted job ends after 30 minutes.
        result = client.run_attempt(principal, "orchestration_check", "offline-checks", [], {}, checkout=ROOT, seconds=1200)
    except launcher.ClientError as error:
        return {"error": f"the in-image check could not run: {error}", "image": description}
    finally:
        client.release_allocation(allocation)
    lines = [line for line in result.stdout.splitlines() if line.startswith("IN_IMAGE ")]
    if not result.ok or not lines:
        return {"error": result.error_text, "reason": result.reason, "exit_code": result.exit_code, "image": description}
    if len(lines) != 1:
        return {"error": "expected exactly one IN_IMAGE report", "image": description}
    try:
        loaded = REPORT_JSON.decode(lines[0].removeprefix("IN_IMAGE "))
        if nesting_depth(loaded) > REPORT_DEPTH:
            problem = f"IN_IMAGE report nests deeper than {REPORT_DEPTH} levels"
        else:
            problem = image_report_problem(loaded) if isinstance(loaded, dict) else "IN_IMAGE report must be an object"
    except (OSError, SyntaxError, ValueError, RecursionError, MemoryError) as error:
        return {"error": f"IN_IMAGE report refused: {type(error).__name__}", "image": description}
    if problem:
        return {"error": problem, "image": description}
    loaded["image"] = description
    loaded["real_dags_run"] = {
        "attempt_id": result.attempt_id,
        "started": began.isoformat(),
        "ended": datetime.now(UTC).isoformat(),
        "inputs": before,
        "inputs_after": real_image_dags.inventory(ROOT, real_image_dags.IMAGE_SOURCES),
    }  # made here, after the attempt: whatever the image printed under this name is replaced
    return loaded


def image_problems(description: dict[str, Any], platform: dict[str, Any]) -> list[str]:
    """The built image carries the labels and runs as the official image's user, and only reviewed history entries stand on top of the pinned base image's own:
    the copy of each program to its place, the two steps of the package upgrade and the layers that set the labels, in any order. History is newest first
    and an added entry is always newer than every entry of the base, so the added entries are those
    above the oldest place where the base's newest entries stand."""
    airflow = platform["airflow"]
    config = description["inspect"].get("Config") or {}
    problems = []
    for name, value in airflow["labels"].items():
        if (config.get("Labels") or {}).get(name) != value:
            problems.append(f"label {name} is {(config.get('Labels') or {}).get(name)!r}, not {value!r}")
    if config.get("User") != airflow["user"]:
        problems.append(f"the image user is {config.get('User')!r}, not the official image's {airflow['user']!r}")
    history = [str(layer.get("CreatedBy", "")) for layer in description.get("history") or []]
    architecture = description["inspect"].get("Architecture")
    base = airflow["base_history_sha256"].get(architecture)
    if not base:
        return [*problems, f"config/orchestration/platform.json records no base image history for the architecture {architecture!r}"]
    digests = [hashlib.sha256(entry.encode()).hexdigest() for entry in history]
    starts = [index for index in range(len(history) - len(base) + 1) if digests[index : index + len(base)] == base]
    if not starts:
        return [*problems, "the image history does not hold the pinned base image's own history entries"]
    reviewed_labels = {f"{name}={value}" for name, value in airflow["labels"].items()}
    copied: set[str] = set()
    labelled: set[str] = set()
    upgraded: list[str] = []
    for entry in history[: starts[-1]]:
        words = dockerfile_reader.split_words(entry.removesuffix("# buildkit")) or [""]
        path = copied_to([word for word in words if word != "--chmod=0755"], set())
        labels = set(words[1:]) if words[0] == "LABEL" else set()
        step = next((step for step in UPGRADE_STEPS if entry == f"{step.replace('RUN ', IMAGE_SHELL, 1)} # buildkit"), "")
        if step and step not in upgraded:
            upgraded.append(step)
        elif path and path not in copied:
            copied.add(path)
        elif labels and labels <= reviewed_labels:
            labelled |= labels
        elif PACKAGE_MANAGERS.search(entry):
            problems.append(f"an added layer runs an installer: {entry[:80]}")
        else:
            problems.append(f"an added layer is not a reviewed copy or label: {entry[:80]}")
    problems += [f"the image history has no copy to {path}" for path in IMAGE_COPIES if path not in copied]
    problems += [f"the image history has no label layer with {label}" for label in sorted(reviewed_labels - labelled)]
    missing = [step for step in UPGRADE_STEPS if step not in upgraded]
    problems += [f"the image history has no layer of the reviewed step {step}" for step in missing]
    if not missing and tuple(reversed(upgraded)) != UPGRADE_STEPS:
        problems.append("the image history has the steps of the package upgrade in another order")
    return problems


SECTIONS = ("inputs", "mutations", "graph", "distribution", "xcom_dump", "image", "lint")


def collect(platform: dict[str, Any], sections: set[str], test_registry: str | None) -> dict[str, Any]:
    """The results of the chosen sections, by check name."""
    results: dict[str, Any] = {}
    if "inputs" in sections:
        compose = compose_problems((ROOT / platform["compose"]["file"]).read_text(), platform)
        results["compose pins images, loopback ports and no forbidden mount"] = {"ok": not compose, "problems": compose}
        docker = dockerfile_problems((ROOT / platform["airflow"]["dockerfile"]).read_text(), platform)
        results["Dockerfile builds the pinned base plus the programs, the package upgrade and the labels"] = {"ok": not docker, "problems": docker}
        constraints = constraints_problems((ROOT / platform["airflow"]["constraints"]["path"]).read_bytes(), platform)
        results["constraints pin list of the orchestration lock group is the recorded one"] = {"ok": not constraints, "problems": constraints}
        dag_files = sorted((ROOT / "dags").glob("*.py"))
        imports = [problem for path in dag_files for problem in dag_import_problems(path.name, path.read_text())] + interface_problems()
        results["interface-only imports"] = {"ok": not imports, "problems": imports}
        docker_calls = docker_call_problems()
        results["no A1 file calls Docker"] = {"ok": not docker_calls, "problems": docker_calls}
    if "mutations" in sections:
        results.update({f"mutation: {name}": {"ok": ok} for name, ok in mutation_cases(platform).items()})
    if "graph" in sections:
        results.update({f"graph (plain): {name}": case for name, case in graph_cases().items()})
    if "distribution" in sections:
        results.update({f"distribution check: {name}": case for name, case in distribution_cases().items()})
    if "xcom_dump" in sections:
        results.update({f"XCom dump: {name}": {"ok": ok} for name, ok in xcom_dump_cases.xcom_dump_cases().items()})
    if "image" in sections:
        image = in_image(platform, test_registry)
        if "error" in image:
            results["in-image checks ran"] = {"ok": False, "error": image["error"]}
        else:
            found = image_problems(image["image"], platform)
            results["image labels, user and top layers"] = {"ok": not found, "problems": found}
            dags = image["dags"]
            results["every DAG file imports in the image with no error or cycle"] = {**dags, "ok": not dags["import_errors"] and bool(dags["dag_ids"])}
            results["Airflow task ID inventory equals the DAGs of the image"] = task_inventory_result(image["task_ids"]["dags"])
            results.update({f"graph (Airflow objects): {name}": case for name, case in image["graph_cases"].items()})
            transform = image["transform_graph"]
            if transform["present"]:
                results["transform_dag passes the graph validator (Airflow object)"] = {**transform, "ok": not transform["violations"]}
            else:
                for name, graph in image["pipeline_graphs"].items():
                    results[f"{name} passes the graph validator (Airflow object)"] = {**graph, "ok": graph["present"] and not graph["violations"]}
            for name, names in image["display_names"].items():
                results[f"{name} shows the display name of each model (Airflow object)"] = {**names, "ok": names["present"] and not names["violations"]}
            results.update(real_dags_results(image))
            pins = image["constraints"]
            tools_ok = set(pins["build_tools"]) == set(BUILD_TOOLS) and all(tool["ok"] is True for tool in pins["build_tools"].values())
            release_ok = not pins.get("release_problems") and set(pins.get("release", {})) == set(platform["airflow"]["release_packages"])
            results["image packages equal the constraints file and the release pins"] = {
                **pins,
                "ok": not pins["differing"] and not pins["unpinned"] and tools_ok and release_ok,
            }
    if "lint" in sections:
        results.update(lint())
    return results


def write_task_inventory(test_registry: str | None) -> int:
    """Write the task ID inventory from the DAGs that the image loads. A load that failed, or had an import error, writes nothing: 1."""
    image = in_image(json.loads(PLATFORM_FILE.read_text()), test_registry)
    if "error" in image:
        sys.stderr.write(f"task ID inventory not written: {image['error']}\n")
        return 1
    if image["dags"]["import_errors"]:
        sys.stderr.write(f"task ID inventory not written: DAG files with import errors {sorted(image['dags']['import_errors'])}\n")
        return 1
    if not image["dags"]["dag_ids"]:
        sys.stderr.write("task ID inventory not written: the image loaded no DAG\n")
        return 1
    (ROOT / TASK_INVENTORY).write_text(task_inventory_text(image["task_ids"]["dags"]), encoding="utf-8")
    sys.stdout.write(f"wrote {TASK_INVENTORY}\n")
    return 0


def main() -> int:
    """Run every check and write the report; 1 when any fails."""
    cli = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    cli.add_argument("--test-registry", help="a test registry folder named registry, for the checks that use the launcher")
    cli.add_argument("--no-image", action="store_true", help="skip the checks that need the launcher and the built image")
    cli.add_argument("--write-task-ids", action="store_true", help="write the task ID inventory from the DAGs that the image loads, and stop")
    cli.add_argument(
        "--test-launcher", action="store_true", help="start a disposable test launcher on the local Docker for the image checks and stop it after (hosted CI)"
    )
    cli.add_argument("--only", action="append", choices=SECTIONS, default=[], help="run only these sections (the failing-first logs use it)")
    args = cli.parse_args()
    if args.test_launcher and args.test_registry:
        cli.error("--test-launcher starts its own test registry: it cannot combine with --test-registry")
    if not args.test_launcher:
        return run(args, args.test_registry)
    # Imported here: the test launcher's module imports this one.
    from scripts.orchestration.run_lineage_provider_e2e import test_launcher

    launchers: list[dict[str, Any]] = []
    # The launcher proves its Docker event stream with a container of the analytics image that it creates and never starts. Hosted CI builds only the Airflow
    # image, so the test launcher takes that image for the probe.
    probe_image = launcher.ComposeModel(ROOT / "docker-compose.yaml").image("analytics")
    with test_launcher({probe_image: json.loads(PLATFORM_FILE.read_text())["airflow"]["image"]}, launchers):
        code = run(args, str(launchers[0]["registry"]))
    sys.stdout.write(f"test launcher cleanup: {launchers[0].get('cleanup')}\n")
    return code if launchers[0].get("cleanup") == "done" else 1


def run(args: argparse.Namespace, test_registry: str | None) -> int:
    """Write the task ID inventory, or run the chosen sections and write the report, with the launcher of ``test_registry`` (None: the real one)."""
    if args.write_task_ids:
        return write_task_inventory(test_registry)
    lock_env.write_pins()
    started = datetime.now(UTC)
    platform = json.loads(PLATFORM_FILE.read_text())
    sections = set(args.only or SECTIONS) - ({"image"} if args.no_image else set())
    results = collect(platform, sections, test_registry)
    passed = bool(results) and all(result["ok"] for result in results.values())
    for name, result in results.items():
        sys.stdout.write(f"{'ok' if result['ok'] else 'FAIL':<5} {name}\n")
        if not result["ok"]:
            sys.stdout.write(f"      evidence: {json.dumps({key: value for key, value in result.items() if key != 'ok'}, default=str)[:400]}\n")
    folder = ROOT / "data" / "e2e" / "orchestration_offline" / started.strftime("%Y%m%dT%H%M%SZ")
    folder.mkdir(parents=True)
    report = {
        "feature": "orchestration offline checks",
        "started_utc": started.isoformat(),
        "status": "pass" if passed else "fail",
        "commit": run_command("git", ["rev-parse", "HEAD"], cwd=ROOT).stdout.strip(),
        "command": ".venv/bin/python -m scripts.orchestration.offline_checks"
        + (" --no-image" if args.no_image else "")
        + (" --test-launcher" if args.test_launcher else "")
        + "".join(f" --only {s}" for s in args.only),
        "platform_sha256": hashlib.sha256(PLATFORM_FILE.read_bytes()).hexdigest(),
        "sections": sorted(sections),
        "results": results,
        "pending_typechecks": {
            path: entry
            for path, entry in json.loads((ROOT / "config/quality/mypy_runtimes.json").read_text())["pending"].items()
            if entry["runtime"] == "orchestration_image"
        },
        "limits": ["Static and in-image checks; no DAG run, job launch or Airflow service starts here."],
    }
    (folder / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    sys.stdout.write(f"pending: {len(report['pending_typechecks'])} Airflow-runtime typechecks (dependencies and stubs required).\n")
    sys.stdout.write(f"{report['status']}: {(folder / 'report.json').relative_to(ROOT)}\n")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
