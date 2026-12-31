"""Recheck approved transport scope before storing numeric or audit-only bytes."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

from scripts.acquisition.api_fallbacks import api_specification, check_bls, check_il_page, il_page_url
from scripts.acquisition.source_registry import canonical_hash, read_json, require
from scripts.acquisition.transport import CaptureError, canonical_url

DENIED_ROUTE_STATUSES = frozenset({"access_failed", "HTTP_403_file_route_unverified"})
# The modes whose original comes from the bootstrap seed only. The run never requests their URL, so their host is not a host of the run (owner, Nov 19 2026
# for the AHRQ files and Nov 20 2026 for the CMS hospital archives, which the content delivery network refuses to a script). Storage reads their receipts
# as it reads a file unit's: the exact approved file route of the unit.
SEED_ONLY_MODES = frozenset({"ahrq_compendium", "hospital_archive", "release_file"})


def route_denied(route: dict) -> bool:
    """Whether the registry marks a route as a discovery index or a failed route, which cannot supply a data upload."""
    return route.get("route_type") == "file_index" or route.get("status") in DENIED_ROUTE_STATUSES


def queue_approved_registry(unit: dict, registry: dict) -> dict:
    """The registry the storage check reads for a queue unit. A route the registry names keeps its own identity and restrictions, in any source and under any
    spelling. A denied route of another source denies the address. A route with a failed status (``DENIED_ROUTE_STATUSES``) denies it in any source and no
    allowed route overrides that. In the unit's own source a discovery index (``file_index``) refuses the address only when every route that names it is
    denied, so an allowed route approves it. Only an address no route names takes the frozen queue's approval: most stored captures came from routes the
    current registry no longer names and their old registries are not catalogued, the owner reviewed the queue, its digest binds the run and the hosts file
    limits its hosts."""
    wanted = canonical_url(unit["url"])

    def naming(own: bool) -> list[dict]:
        return [
            route
            for source in registry["sources"]
            if (source["source_id"] == unit["source_id"]) == own
            for route in source.get("file_routes", [])
            if canonical_url(route.get("url") or "") == wanted
        ]

    own = naming(True)
    failed = any(route.get("status") in DENIED_ROUTE_STATUSES for route in own)
    if any(route_denied(route) for route in naming(False)) or failed or (own and all(route_denied(route) for route in own)):
        raise CaptureError("The registry denies this route, so the frozen queue cannot approve it.")
    view = copy.deepcopy(registry)
    sources = [item for item in view["sources"] if item["source_id"] == unit["source_id"]]
    require(len(sources) == 1, "The queue unit's source is not in the registry")
    source = sources[0]
    if not any(canonical_url(route.get("url") or "") == wanted for route in source.get("file_routes", [])):
        alias = {"route_id": f"frozen_queue_{hashlib.sha256(unit['url'].encode()).hexdigest()[:16]}", "url": unit["url"]}
        source["file_routes"] = [*source.get("file_routes", []), alias]
    return view


def route_id_of(unit: dict, registry: dict) -> str:
    """The ID of the unit's route in its source: the first route that names the address and is not denied, else the first that names it."""
    wanted = canonical_url(unit["url"])
    source = next(item for item in registry["sources"] if item["source_id"] == unit["source_id"])
    named = [route for route in source["file_routes"] if canonical_url(route.get("url") or "") == wanted]
    return str(next((route for route in named if not route_denied(route)), named[0])["route_id"])


def verify_route(receipt: dict, source: dict, lineage: dict, root: Path, evidence_only: bool) -> None:
    """Reject receipt lineage or API coverage that differs from the source's approved route."""
    mode = lineage.get("mode")
    if mode == "census_acs_api":
        from scripts.acquisition.census_acs_api_contract import verify_capture as verify_census_capture

        verify_census_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "hud_api":
        from scripts.acquisition.hud_api_contract import verify_capture as verify_hud_capture

        verify_hud_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "hud_xlsx":
        from scripts.acquisition.hud_xlsx_contract import verify_capture as verify_hud_xlsx_capture

        verify_hud_xlsx_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "wonder_export":
        from scripts.acquisition.wonder_export_contract import verify_capture as verify_wonder_capture

        verify_wonder_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "reference_download":
        from scripts.acquisition.reference_download_contract import verify_capture as verify_reference_capture

        verify_reference_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode in {"census_acs_detailed", "acs_derived"}:
        from scripts.acquisition.census_acs_detailed_contract import verify_capture as verify_census_detailed_capture

        verify_census_detailed_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "census_acs_tables":
        from scripts.acquisition.census_acs_tables_contract import verify_capture as verify_census_tables_capture

        verify_census_tables_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "onc_mu_hospital":
        from scripts.acquisition.onc_mu_contract import verify_capture as verify_onc_mu_capture

        verify_onc_mu_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "hcai_util_workbook":
        from scripts.acquisition.hcai_util_contract import verify_capture as verify_hcai_capture

        verify_hcai_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "cms_owners_org":
        from scripts.acquisition.cms_owners_contract import verify_capture as verify_cms_owners_capture

        verify_cms_owners_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "nber_hospital_compare":
        from scripts.acquisition.nber_hc_contract import verify_capture as verify_nber_capture

        verify_nber_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "bls_api_v2":
        from scripts.acquisition.bls_api_contract import verify_capture as verify_bls_capture

        verify_bls_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode == "mmd_api":
        from scripts.acquisition.mmd_api_contract import verify_capture

        verify_capture(receipt, source, lineage, root, evidence_only)
        return
    if mode in {"file", *SEED_ONLY_MODES}:
        routes = [route for route in source["file_routes"] if route["route_id"] == lineage.get("route_id")]
        if len(routes) != 1 or canonical_url(routes[0]["url"]) != canonical_url(receipt["acquisition"]["requested_url"]):
            raise CaptureError("Storage requires the receipt's exact approved file route.")
        if route_denied(routes[0]):
            raise CaptureError("Discovery indexes and failed routes cannot be promoted to data uploads.")
        return
    request = receipt["acquisition"]["request_parameters"]
    plan = {"mode": mode, "fallback_reason": lineage.get("fallback_reason")}
    if mode == "bls_api":
        plan.update(
            series_ids=request.get("seriesid"),
            start_year=int(request["startyear"]),
            end_year=int(request["endyear"]),
            expected_periods=lineage.get("expected_periods"),
        )
    url, body = api_specification(source, plan)
    if canonical_url(url) != canonical_url(receipt["acquisition"]["requested_url"]) or (body or {}) != request:
        raise CaptureError("API receipt parameters differ from the approved request.")
    if evidence_only:
        return
    pagination = receipt["acquisition"]["pagination"]
    artifacts = receipt["artifacts"]
    if pagination.get("termination_verified") is not True or pagination.get("page_count") != len(artifacts):
        raise CaptureError("API page count and complete termination must be verified before raw storage.")
    requests = lineage["requests"]
    if len(requests) != len(artifacts) or any(item["role"] != "api_page" for item in artifacts):
        raise CaptureError("API page lineage differs from artifacts.")
    baseline, following = None, None
    seen: set[str] = set()
    for page, artifact in enumerate(artifacts, 1):
        payload = read_json(root / artifact["storage_path"])
        if mode == "bls_api":
            if len(artifacts) != 1 or check_bls(payload, plan) is not None or canonical_url(requests[page - 1]["requested_url"]) != canonical_url(url):
                raise CaptureError("BLS response does not cover the explicit approved request.")
        else:
            if canonical_url(requests[page - 1]["requested_url"]) != canonical_url(il_page_url(page)) or (page > 1 and following is None):
                raise CaptureError("Illinois page sequence differs from its request lineage.")
            baseline, following = check_il_page(payload, page, baseline, seen)
    if following is not None:
        raise CaptureError("Illinois directory ends before the final page.")


def reuse_identity(receipt: dict) -> str:
    """Return a stable hash of the receipt's requested scope, release and checksum pin."""
    lineage = json.loads(receipt["lineage"]["extraction_or_query"])
    return canonical_hash(
        {
            "requested_url": receipt["acquisition"]["requested_url"],
            "request_parameters": receipt["acquisition"]["request_parameters"],
            "mode": lineage["mode"],
            "scope": lineage["scope"],
            "release": receipt["release"],
            "measurement_periods": receipt["measurement_periods"],
            "expected_sha256": lineage.get("expected_sha256"),
        }
    )
