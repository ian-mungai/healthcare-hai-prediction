"""The Glue databases and the Athena workgroup of a set are named for its project and environment, in every place that names them.

One account and region hold each of these names once. The cases run the real renderers and the real readers of the mirror names: the writer of the Glue
registrations, the lineage, the dbt copy, the OpenMetadata ingestion and the glossary command. A set that has the short names of before keeps them.
"""

from __future__ import annotations

import functools
import json
import tempfile
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from orchestration import ecs_lineage
from scripts.infrastructure import run_openmetadata_e2e as catalog_cases
from scripts.lakehouse import dbt_catalog_artifacts, glossary_candidates, glue_mirror
from scripts.lakehouse import run_glue_mirror_e2e as mirror_cases
from tests import test_glossary_candidates as glossary_cases
from tests import test_stack_settings_render as stack_cases
from tests.support import check

VARIABLE, INPUT, SETTING = "HAI_GLUE_NAME_FORMAT", "glue_name_format", "GLUE_SHORT_NAMES"
# A project may be named hai_mirror, so its databases start as the retired ones of the mirror did.
NEW, SHORT, AS_RETIRED = "example_project_%s_dev", None, "hai_mirror_%s_dev"
FORMATS = pytest.mark.parametrize("names", [NEW, SHORT, AS_RETIRED], ids=["new", "short", "as_retired"])


def named(committed: str, names: str | None) -> str:
    return committed if names is None else names.replace("%s", committed)


def use(monkeypatch: pytest.MonkeyPatch, names: str | None) -> None:
    """Give the process the names of a set. The two readers that keep their answer read it again, as a new process does."""
    for module, reader in ((ecs_lineage, "connector"), (dbt_catalog_artifacts, "mirror_schemas")):
        monkeypatch.setattr(module, reader, functools.cache(getattr(module, reader).__wrapped__))
    if names is None:
        monkeypatch.delenv(VARIABLE, raising=False)
    else:
        monkeypatch.setenv(VARIABLE, names)


@FORMATS
def test_a_publish_registers_its_table_in_the_database_of_the_set(monkeypatch: pytest.MonkeyPatch, names: str | None) -> None:
    use(monkeypatch, names)
    glue = mirror_cases.FakeGlue([named("gold", names)])
    config = replace(glue_mirror.load_config(), enabled=True)
    table, file = mirror_cases.PILOT, mirror_cases.FIRST
    report = glue_mirror.mirror(config, "gold", "real", mirror_cases.ids([table]), mirror_cases.FakeSource({table: file}), glue)
    check(report.get("status") == "ok" and list(glue.tables) == [(named("gold", names), table)], f"the registration is in {list(glue.tables)}")


@FORMATS
def test_the_lineage_names_the_table_of_the_set(monkeypatch: pytest.MonkeyPatch, names: str | None) -> None:
    use(monkeypatch, names)
    item = ecs_lineage.dataset("silver_dictionary", "example_table")
    wanted = f"hai_lakehouse.{named('silver_dictionary', names)}.example_table"
    check(item["name"] == wanted, f"the dataset is {item['name']}")
    check(ecs_lineage.connector_fqn(item) == f"glue_mirror.{wanted}", "the connector finds the table by the name of the dataset")


@FORMATS
def test_the_dbt_copy_places_a_model_in_the_database_of_the_set(monkeypatch: pytest.MonkeyPatch, names: str | None) -> None:
    use(monkeypatch, names)
    check(dbt_catalog_artifacts.relation("gold", "example_model") == f'"hai_lakehouse"."{named("gold", names)}"."example_model"', "the relation of a model")


def ingested(source: str, names: str | None, keys: dict[str, bytes] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """The workflow configuration that the ingestion command runs for ``source``, and the dbt manifest that the workflow reads."""
    seen: list[dict[str, Any]] = []
    manifest: dict[str, Any] = {}

    def workflow(config: dict[str, Any]) -> None:
        seen.append(config)
        if source == "dbt":
            manifest.update(json.loads(Path(config["source"]["sourceConfig"]["config"]["dbtConfigSource"]["dbtManifestFilePath"]).read_text()))

    with tempfile.TemporaryDirectory() as folder:
        arguments, env = catalog_cases.ingest_environment(Path(folder))
        if names is not None:
            env[VARIABLE] = names
        code, _, error = catalog_cases.run_ingest([source, *arguments], env, workflow, s3_client=catalog_cases.FakeS3(keys or {}))
    check(code == 0 and len(seen) == 1, f"the ingestion ended with {code}: {error}")
    return seen[0], manifest


@FORMATS
def test_the_metadata_ingestion_reads_the_databases_of_the_set_and_no_other(names: str | None) -> None:
    config, _ = ingested("glue", names)
    layers = json.loads(Path("config/lakehouse/athena_mirror.json").read_text(encoding="utf-8"))["layers"]
    wanted = [f"^{named(spec['database'], names)}$" for spec in layers.values()]
    check(config["source"]["sourceConfig"]["config"]["schemaFilterPattern"] == {"includes": wanted}, "the filter names exactly the databases of the set")


@FORMATS
def test_the_metadata_ingestion_places_dbt_models_in_the_databases_of_the_set(names: str | None) -> None:
    keys = {"metadata/dbt/manifest.json": json.dumps(catalog_cases.dbt_manifest()).encode()}
    _, manifest = ingested("dbt", names, keys)
    check(manifest["nodes"]["model.hai.dim_state"]["schema"] == named("gold", names), "a gold model")
    check(manifest["sources"]["source.hai.bronze.measure"]["schema"] == named("bronze", names), "a bronze source")


@FORMATS
@pytest.mark.parametrize("built_with", ["hai_mirror_%s", "other_project_%s_dev"], ids=["retired", "another_set"])
def test_the_metadata_ingestion_refuses_a_dbt_copy_of_other_databases(names: str | None, built_with: str) -> None:
    relation = f'"hai_lakehouse"."{built_with.replace("%s", "gold")}"."dim_state"'
    document = catalog_cases.dbt_manifest()
    document["nodes"]["model.hai.dim_state"]["relation_name"] = relation
    with tempfile.TemporaryDirectory() as folder:
        arguments, env = catalog_cases.ingest_environment(Path(folder))
        env |= {} if names is None else {VARIABLE: names}
        store = catalog_cases.FakeS3({"metadata/dbt/manifest.json": json.dumps(document).encode()})
        code, _, error = catalog_cases.run_ingest(["dbt", *arguments], env, lambda _: None, s3_client=store)
    check(code != 0 and "model.hai.dim_state" in error, f"the ingestion ended with {code}: {error}")


@FORMATS
def test_the_metadata_ingestion_accepts_a_dbt_copy_of_the_databases_of_the_set(names: str | None) -> None:
    document = catalog_cases.dbt_manifest()
    place = {"database": "hai_lakehouse", "schema": named("gold", names), "relation_name": f'"hai_lakehouse"."{named("gold", names)}"."dim_state"'}
    document["nodes"]["model.hai.dim_state"] |= place
    _, manifest = ingested("dbt", names, {"metadata/dbt/manifest.json": json.dumps(document).encode()})
    check(manifest["nodes"]["model.hai.dim_state"]["schema"] == named("gold", names), "a gold model")


@FORMATS
def test_the_glossary_command_queries_the_set_of_the_rendered_inputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, names: str | None) -> None:
    inputs = tmp_path / "infra/iam/deployment.auto.tfvars.json"
    inputs.parent.mkdir(parents=True)
    inputs.write_text(json.dumps({} if names is None else {INPUT: names}), encoding="utf-8")
    monkeypatch.setattr(glossary_candidates, "RENDERED", inputs)
    monkeypatch.delenv(VARIABLE, raising=False)
    athena = glossary_cases.StandInAthena({}, state="FAILED")
    code = glossary_candidates.main(["--output", str(tmp_path / "candidates.json")], client_factory=lambda _: athena)
    asked = athena.queries[0]
    check(code == 1 and asked["WorkGroup"] == named("hai_mirror", names), f"the workgroup is {asked['WorkGroup']}")
    check(asked["QueryExecutionContext"]["Database"] == named("bronze_dictionary", names), f"the database is {asked['QueryExecutionContext']}")
    check(f"'{named('bronze_dictionary', names)}'" in asked["QueryString"], "the query names the database of the set")


@pytest.mark.parametrize("names", ["", "example_project_dev", "%s_%s"])
def test_a_format_that_does_not_hold_the_name_once_is_refused(monkeypatch: pytest.MonkeyPatch, names: str) -> None:
    use(monkeypatch, names)
    with pytest.raises(ValueError, match=VARIABLE):
        glue_mirror.load_config()


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    repository = tmp_path / "repository"
    repository.mkdir()
    return repository


@pytest.mark.parametrize(("value", "names"), [(None, NEW), ("", NEW), ("false", NEW), ("true", None)])
def test_the_services_and_the_jobs_of_a_set_take_its_names_from_env(
    workspace: Path, monkeypatch: pytest.MonkeyPatch, value: str | None, names: str | None
) -> None:
    settings = {} if value is None else {SETTING: value}
    outputs = stack_cases.stack_outputs() | {("platform", "alerts_topic_arn"): f"arn:aws:sns:us-west-2:{stack_cases.ACCOUNT}:example_project_alerts_dev"}
    jobs = stack_cases.render_jobs(workspace, monkeypatch, project="example_project", outputs=outputs, settings=settings)
    services = stack_cases.render_services(workspace, monkeypatch, project="example_project", settings=settings)
    check(jobs.get(INPUT) == names and services.get(INPUT) == names, f"the inputs hold {jobs.get(INPUT)} and {services.get(INPUT)}")
