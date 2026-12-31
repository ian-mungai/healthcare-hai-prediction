"""Run the Glue mirror and dbt ingestion of the metadata job on the host, against the persistent OpenMetadata catalog.

Runs inside the ingestion image as ``python -m scripts.infrastructure.openmetadata_host_ingest --config-dir D --work-dir W glue dbt``. The dbt source needs
``FEATURES_RUN``, the ID of the features run, and ingests the dbt copy of each layer run of the chain that run recorded (``openmetadata_chain``), never a latest
copy. The ``raw_files`` source, last, writes the raw files of the bronze run that the silver run of that chain was bound to (the input run in its launch claim)
onto the bronze tables (``openmetadata_raw_files``); a silver run started on ``latest`` names none, which is said and not an error. The job is a bridge
task that holds only this one container, so the catalog is not on loopback: ``OM_API`` names the catalog API on the host's private address, and the bot token
arrives in ``OM_INGESTION_TOKEN`` as a task secret. The token is never written to a file. Each source goes through ``openmetadata_ingest.main``, so its refusal
of a profiling or sampling configuration, its variable check and its dbt download stay the ones of the catalog task. A source that fails hides no other: every
later source still runs, the last one writes its report, and the task ends with the code of the first failure. A dbt layer run without a ``manifest.json`` is
skipped by that source (exit 3 there) and the task then ends with 3 when nothing else failed, so the task fails and its alert fires.
The ``mlmodel_edges`` source draws the edges from the feature tables to the registered models. The ``dictionary_edges`` source replays the lineage events of
the data dictionaries that the chain's bronze, silver and gold runs rebuilt, now that the Glue source has catalogued them, and reads each edge back
(``openmetadata_dictionary_edges``). The ``lineage_check`` source, last, reads the catalog back (``openmetadata_lineage_check``): it fails the task by rule
name when a layer lists no table, lacks a table that the chain published or has no sampled table with its edge, when the Glue mirror of a chain run did not
succeed, when no pipeline exists or when a registered model lacks its feature set edge, and it writes its report where the project user can read it.
Exit codes: 0 done, 1 a source failed, 2 refused, 3 done but a dbt layer was skipped for want of its manifest.json.
Output names variables and exception classes and never prints a value.
"""

from __future__ import annotations

import argparse
import ipaddress
import os
import re
import sys
from collections.abc import Callable, Mapping
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from scripts import resource_peaks
from scripts.infrastructure import openmetadata_chain as chain
from scripts.infrastructure import openmetadata_ingest as ingest
from scripts.infrastructure import startup_check

MLMODEL_EDGES = "mlmodel_edges"  # the source that draws the edges from the feature tables to the registered models that the mlflow source ingested
LINEAGE_CHECK = "lineage_check"  # the last source: reads the catalog back, fails the task by rule name
DICTIONARY_EDGES = "dictionary_edges"  # replays the events of the rebuilt data dictionaries after the Glue source and fails the task for a missing edge
RAW_FILES = "raw_files"  # the source that writes each bronze table's raw files onto the table (openmetadata_raw_files), after the Glue and dbt sources
# The catalog is reached over the bridge at the host's address: an http URL whose host is a private IPv4 address, port 8585 and the path /api, and nothing else.
API_ADDRESS = re.compile(r"http://([0-9]{1,3}(?:\.[0-9]{1,3}){3}):8585/api")
PRIVATE_NETWORKS = tuple(ipaddress.IPv4Network(network) for network in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))

if TYPE_CHECKING:
    from scripts.infrastructure.openmetadata_lineage_check import TimedHttp


def catalog_address_is_valid(api: str) -> bool:
    """True only for http://<RFC 1918 IPv4 address>:8585/api. An octet over 255 or with a leading zero, a public, loopback or link-local address, another port
    and any other path are refused, so the token can only go to the host's own catalog."""
    match = API_ADDRESS.fullmatch(api)
    if match is None:
        return False
    try:
        host = ipaddress.IPv4Address(match.group(1))
    except ValueError:
        return False
    return any(host in network for network in PRIVATE_NETWORKS)


def main(
    argv: list[str],
    env: Mapping[str, str] | None = None,
    workflow: Callable[[dict[str, Any]], None] | None = None,
    s3_client: Any = None,
    http: TimedHttp | None = None,
) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sources", nargs="+", choices=(*ingest.SOURCES, RAW_FILES, MLMODEL_EDGES, DICTIONARY_EDGES, LINEAGE_CHECK))
    parser.add_argument("--config-dir", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    options = parser.parse_args(argv)
    environment = dict(os.environ if env is None else env)
    api = environment.get("OM_API", "")
    token = environment.get("OM_INGESTION_TOKEN", "")
    if not catalog_address_is_valid(api):
        sys.stderr.write("openmetadata_host_ingest: OM_API must be http://<private IPv4 address>:8585/api, with a 10., 172.16 to 172.31 or 192.168. address\n")
        return 2
    if not token:
        sys.stderr.write("openmetadata_host_ingest: OM_INGESTION_TOKEN is not set\n")
        return 2
    try:
        startup_check.check_phase("metadata", "ingest")
    except startup_check.StartupCheckError as refusal:
        sys.stderr.write(f"openmetadata_host_ingest: {refusal}\n")
        return 1
    run = ingest.run_workflow if workflow is None else workflow
    layers: dict[str, str] = {}
    client: Any = None
    bronze: str | None = None
    # the code digest the silver launch claim bound: the dictionary acceptance and the lineage check read silver's manifest by it
    silver_digest: str | None = None
    if "dbt" in options.sources or {RAW_FILES, DICTIONARY_EDGES, LINEAGE_CHECK} & set(options.sources):
        # The dbt source ingests the copies of the three layer runs of the chain that FEATURES_RUN records, the raw files source writes the files of the
        # bronze run that the chain's silver run was bound to and the lineage check reads back what that chain published. There is no latest and no fixed key.
        features_run = environment.get("FEATURES_RUN", "")
        if not chain.RUN_ID.fullmatch(features_run):
            sys.stderr.write("openmetadata_host_ingest: FEATURES_RUN must be the ID of the features run whose chain is ingested; there is no latest\n")
            return 2
        client = s3_client
        if client is None:
            import boto3
            from botocore.config import Config

            client = boto3.client(
                "s3", region_name=environment.get("AWS_REGION"), config=Config(connect_timeout=10, read_timeout=20, retries={"max_attempts": 2})
            )
        try:
            layers = chain.layer_runs(client, environment.get("DATA_BUCKET_NAME", ""), features_run)
            if {RAW_FILES, DICTIONARY_EDGES} & set(options.sources):
                bronze, silver_digest = chain.silver_claim(client, environment.get("DATA_BUCKET_NAME", ""), layers["silver"])
        except chain.ChainError as error:
            sys.stderr.write(f"openmetadata_host_ingest: {error}\n")
            return 1

    def aimed(config: dict[str, Any]) -> None:
        server = config["workflowConfig"]["openMetadataServerConfig"]
        server["hostPort"] = api
        server["securityConfig"]["jwtToken"] = token
        run(config)

    def ingest_source(source: str) -> int:
        """Run one source and return its code."""
        from scripts.infrastructure import openmetadata_raw_files as raw_files  # imports this module, so it is loaded here

        request = raw_files.http_request if http is None else http
        if source == RAW_FILES:
            if bronze is None:
                sys.stderr.write(
                    "openmetadata_host_ingest: the silver run was started without a bronze run, so no bronze run is recorded and no raw files are written\n"
                )
                return 0
            return raw_files.write_runs(api, token, client, environment.get("DATA_BUCKET_NAME", ""), [bronze], request)
        if source == MLMODEL_EDGES:
            from scripts.infrastructure import openmetadata_mlmodel_edges as mlmodel_edges  # imports this module, so it is loaded here

            return mlmodel_edges.run(api, token, environment, request)
        if source == DICTIONARY_EDGES:
            from scripts.infrastructure import openmetadata_dictionary_edges as dictionary_edges

            return dictionary_edges.run(api, token, environment, request, client, layers, bronze, silver_digest)
        if source == LINEAGE_CHECK:
            from scripts.infrastructure import openmetadata_lineage_check as lineage_check

            return lineage_check.run(api, token, environment, request, client, layers, silver_digest)
        # The empty device stands in for the token file: the token comes from the variable and is set in ``aimed`` after the placeholders are filled.
        return ingest.main(
            [
                source,
                "--config-dir",
                str(options.config_dir),
                "--token-file",
                os.devnull,
                "--work-dir",
                str(options.work_dir),
                *(item for layer, run_id in layers.items() if source == "dbt" for item in ("--dbt-run", f"{layer}={run_id}")),
            ],
            env=environment,
            workflow=aimed,
            s3_client=s3_client,
            stored_layer_runs=True,
        )

    skipped_layers = False
    failure = 0
    for source in options.sources:
        try:
            code = ingest_source(source)
        except Exception as error:
            sys.stderr.write(f"openmetadata_host_ingest: {source} ended with {type(error).__name__}\n")
            code = 1
        if source == "dbt" and code == ingest.MISSING_MANIFEST_EXIT:
            skipped_layers = True
        elif code:
            sys.stderr.write(f"openmetadata_host_ingest: {source} failed with exit code {code}; the later sources still run and the task then fails\n")
            failure = failure or code
    if failure:
        return failure
    return ingest.MISSING_MANIFEST_EXIT if skipped_layers else 0


if __name__ == "__main__":
    resource_peaks.recorded(partial(main, sys.argv[1:]))
