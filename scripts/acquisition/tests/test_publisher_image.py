from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

from scripts.quality import lock_env
from tests.support import check

ROOT = Path(__file__).resolve().parents[3]
ENTRY = ("scripts.acquisition.redownload", "scripts.acquisition.stored_mirror")
DYNAMIC = [
    "collect_bls_api",
    "collect_census_acs_api",
    "collect_census_acs_detailed",
    "collect_hud_api",
    "collect_mmd_api",
    "store_hud_xlsx",
    "store_wonder_export",
    "store_cms_owners",
    "store_hcai_util",
    "store_onc_mu",
    "store_reference_download",
    "compare_mmd_api",
    "history_redirects",
    "hud_xlsx_contract",
    "wonder_export_contract",
    "onc_mu_contract",
    "hcai_util_contract",
    "cms_owners_contract",
    "census_acs_detailed_contract",
    "census_acs_api_contract",
    "hud_api_contract",
    "mmd_api_contract",
    "bls_api_contract",
    "reference_download_contract",
    "single_copy",
    "legacy_versions",
    "code_versions",
    "capture",
    "source_metadata",
]


# Import names that differ from their package names.
PACKAGE_OF = {"dotenv": "python-dotenv"}


def module_file(name: str) -> Path | None:
    base = ROOT.joinpath(*name.split("."))
    return next((candidate for candidate in (base.with_suffix(".py"), base / "__init__.py") if candidate.is_file()), None)


def third_party_imports() -> set[str]:
    """Top-level packages the task's redownload code imports, found by reading the source the way the worker snapshot does."""
    seen: set[str] = set()
    pending = [*ENTRY, *[f"scripts.acquisition.{name}" for name in DYNAMIC]]
    found: set[str] = set()
    while pending:
        name = pending.pop()
        source = module_file(name)
        if name in seen or source is None:
            continue
        seen.add(name)
        for node in ast.walk(ast.parse(source.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module, *[f"{node.module}.{alias.name}" for alias in node.names]]
            else:
                continue
            for imported in names:
                top = imported.split(".")[0]
                if top in ("orchestration", "scripts"):
                    pending.append(imported)
                elif top not in sys.stdlib_module_names:
                    found.add(top)
    return found


def locked_packages(text: str) -> set[str]:
    return {name.lower().replace("_", "-") for name in re.findall(r"^([A-Za-z0-9_.-]+)==", text, re.M)}


def analytics_image_requirements() -> str:
    """The hash-pinned requirements the analytics image installs: the analytics group of uv.lock, exported exactly as the image build writes its
    Git-ignored requirements.txt (scripts.quality.lock_env, since main's c0498c2 replaced the committed services/analytics/requirements.txt)."""
    return lock_env.export("analytics")


def declared(path: Path) -> set[str]:
    lines = [line.split("#")[0].strip() for line in path.read_text(encoding="utf-8").splitlines()]
    return {re.split(r"[<>=!~\[ ]", line)[0].lower().replace("_", "-") for line in lines if line}


def test_the_task_code_imports_only_packages_the_image_will_hold() -> None:
    analytics = ROOT / "services/analytics"
    allowed = locked_packages(analytics_image_requirements()) | declared(analytics / "requirements.publisher.in")
    missing = sorted(name for name in third_party_imports() if PACKAGE_OF.get(name, name).lower().replace("_", "-") not in allowed)
    check(missing == [], f"the image lacks {missing}")


def test_the_publisher_dependencies_are_declared_for_a_hash_locked_install() -> None:
    declared_names = declared(ROOT / "services/analytics/requirements.publisher.in")
    check({"boto3", "defusedxml"} <= declared_names, "boto3 and defusedxml are declared")
    dockerfile = (ROOT / "services/analytics/Dockerfile").read_text(encoding="utf-8")
    check(
        "--require-hashes" in dockerfile and "requirements.publisher.txt" in dockerfile and "PUBLISHER_DEPENDENCIES" in dockerfile,
        "the install is hash locked and optional",
    )


def environment_names_the_task_definition_sets() -> set[str]:
    """The names the publisher task definition puts in its containers: its fixed settings and the run variables the launch fills in."""
    text = (ROOT / "infra/jobs/publisher.tf").read_text(encoding="utf-8")
    run_variables = re.findall(r"^\s*(?:fetch|run)\s*=\s*\[(.*?)\]", text, re.M)
    return set(re.findall(r'name\s*=\s*"([A-Z][A-Z0-9_]+)"', text)) | {name for names in run_variables for name in re.findall(r'"([A-Z][A-Z0-9_]+)"', names)}


def test_every_variable_the_task_code_reads_is_set_by_the_task_definition() -> None:
    from scripts.acquisition import collection_layout, publisher_run, raw_root, stored_mirror, task_role, transport

    # The host run names its approved hosts files itself, from the tracked bundle in the code archive (capture_mode.capture_run sets and restores the two
    # variables), and has no staged mirror. The task definition therefore sets the run's own required variables and the two optional ones it reads.
    needed = {*publisher_run.REQUIRED, collection_layout.CAPTURE_ROOT_VARIABLE, task_role.BUCKET_VARIABLE, task_role.KEYS_VARIABLE}
    sets = environment_names_the_task_definition_sets()
    missing = sorted(needed - sets)
    check(missing == [], f"the task definition does not set {missing}")
    staged = {transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE, stored_mirror.MIRROR_VARIABLE, stored_mirror.INDEX_VARIABLE}
    check(not staged & sets, f"the task definition sets staged-flow variables the host run replaced: {sorted(staged & sets)}")
    check(raw_root.READ_RAW_VARIABLE not in sets, "the publisher task reads no bronze root variable")


def dockerfile_lines() -> list[str]:
    text = (ROOT / "services/analytics/Dockerfile").read_text(encoding="utf-8")
    return [line.strip() for line in text.replace("\\\n", " ").splitlines()]


def test_every_file_the_default_build_copies_exists() -> None:
    folder = ROOT / "services/analytics"
    sources = []
    for line in dockerfile_lines():
        parts = line.split()
        if parts and parts[0] == "COPY" and not any(part.startswith("--from=") for part in parts):
            sources += [part for part in parts[1:-1] if not part.startswith("--")]
    # The requirement files lock_env writes from uv.lock before every image build are Git-ignored, so only they may be absent from the checkout.
    generated = {Path(path).relative_to("services/analytics").as_posix() for path in lock_env.IMAGE_FILES["analytics"].values()}
    check("requirements.txt" in generated, "the analytics requirements are generated from uv.lock")
    missing = sorted(name for name in sources if name not in generated and not list(folder.glob(name)))
    check(missing == [], f"the default build copies files that do not exist: {missing}")


EXTENSIONS = ("aws", "avro", "httpfs", "iceberg", "ui")
EXTENSION_PLATFORMS = ("linux_amd64", "linux_arm64")


def extension_install() -> str:
    """The shell command of the one image layer that installs the DuckDB extensions."""
    installs = [line.removeprefix("RUN ") for line in dockerfile_lines() if line.startswith("RUN ") and "INSTALL " in line]
    check(len(installs) == 1, f"one layer installs the extensions: {installs}")
    return installs[0]


def test_every_installed_duckdb_extension_has_a_pin_for_each_platform_and_the_locked_engine() -> None:
    installed = tuple(sorted(re.findall(r"INSTALL (\w+);", extension_install())))
    check(installed == tuple(sorted(EXTENSIONS)), f"the layer installs the known extensions: {installed}")
    engine = next(line.split("==")[1].split()[0] for line in analytics_image_requirements().splitlines() if line.startswith("duckdb-cli=="))
    for platform in EXTENSION_PLATFORMS:
        lines = (ROOT / f"services/analytics/extensions/{platform}.sha256").read_text(encoding="utf-8").splitlines()
        rows = [re.fullmatch(r"([0-9a-f]{64})  (\S+)", line) for line in lines]
        check(all(rows), f"{platform}: each line is a SHA-256, two spaces and a path: {lines}")
        paths = sorted(row[2] for row in rows if row)
        check(
            paths == sorted(f"/opt/analytics_home/.duckdb/extensions/v{engine}/{platform}/{name}.duckdb_extension" for name in installed),
            f"{platform}: one pin for each installed extension: {paths}",
        )
        check(len({row[1] for row in rows if row}) == len(installed), f"{platform}: each extension has a digest of its own")


def test_the_publisher_lock_is_read_only_inside_the_conditional_install() -> None:
    lines = dockerfile_lines()
    mentions = [line for line in lines if "requirements.publisher.txt" in line and not line.startswith("#")]
    check(len(mentions) == 1, "the lock is named in exactly one instruction")
    check(
        mentions[0].startswith("RUN --mount=type=bind") and 'if [ "$PUBLISHER_DEPENDENCIES" = "1" ]' in mentions[0] and "--require-hashes" in mentions[0],
        "it is read from the build context only when asked for, with hashes",
    )
    check(not any(line.startswith("COPY") and "publisher" in line for line in lines), "no COPY names a publisher file")
