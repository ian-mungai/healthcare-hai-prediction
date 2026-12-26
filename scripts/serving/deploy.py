"""The serving deploy action: write the active deployment of one HAI type from the production alias and an optional candidate.

It reads the registry and never moves an alias. The promotion chain moves it through the promote job. A canary deploy names a candidate version, a share, a
lifetime in hours and the research run the candidate comes from, and records its write time and its expiry: the API serves the canary only until the expiry.
The first deployment of one research canary (research run, HAI type and candidate version) stores its write time and expiry in a binding that is written once.
Every later deployment of that canary, under any deployment id, takes the stored times and never a new lifetime, and is refused once the expiry has passed.
A retry never extends the lifetime, and a retry names its research canary: the saved deployment must belong to that canary's binding and hold its times. A
deployment written before the binding existed belongs to the research canary of its deterministic chain id, and no other lifetime of the candidate is
guessed: when a lifetime exists that no research canary can be shown to own, the deploy is refused. A stable deploy
names none and has no expiry: it writes a deployment with the production version only and ends a promotion's rollout. The deployment id is the run id, and each
deployment carries a sequence number one above the record it read. A retry with the same parameters is a no-op while that deployment is active and equals the
recorded one. It finishes the deployment if it stopped before the active write, and it is refused once another deployment of the same or a higher sequence is
active. A retry with other parameters is refused. A retry whose recorded stable version is not the one that production names now is refused too. Every one of
these refusals happens before the retry writes anything.
The production alias is read again after the token of the active deployment and right before the active write, which replaces only the deployment of that token.
A write that is lost to another run is repeated once: the run reads the active record again and, when that record has the run's own sequence, reads the alias
again and writes its unchanged record on the new token. Both runs then read the same record, and the winner may have read the alias before a promotion moved it.
S3 can also refuse a write while another one is in progress that no read shows yet. The record is unchanged then, and the run tries again in the same way. It
makes at most three tries and does not wait between them: the token, not the time, makes a write safe, and each try starts with new reads. A winner with
another sequence, a second lost write or a third refusal refuses the run. When production names another version or none then, or cannot be read, the run fails
and the active deployment stays as it is. The history record of the failed run and the binding of its research canary can remain: the service reads neither,
and a retry of the run's id is refused while production names another version. After the active write no read of the alias refuses the run. The deploy only
reads the active deployment back and succeeds only when it is the one written.
A call of the store that fails for another reason than its condition (``training_contract.NoAnswer``) refuses the run too, and so does a stored deployment
that cannot be read. A stored record has three states: no record, a deployment of the type and the id that its key names, and a record that is there and is no
such deployment. Only the first one lets a deployment start at sequence 1. The third is never replaced: the owner puts an earlier version of the record back.
The refusal speaks of this try alone, because an earlier try of the run may have written what the store holds: this try made no active write, its active write
may have landed (one that failed, or a refused one when the record cannot be read again), or it wrote the active deployment and did not read it back.
"""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol, cast

from orchestration.training_contract import NoAnswer, chain_run_id, json_object
from scripts.serving.canary import HAI_TYPES, MAX_TTL_HOURS, MAX_TTL_SECONDS, RUN_ID, Deployment, DeploymentInvalid
from scripts.serving.manifests import ManifestConflict, ManifestStore, Stored
from scripts.training import registry as model_registry

CONTRACT = Path(__file__).resolve().parents[2] / "data_contracts/training/model_contract.json"


class DeployRefused(ValueError):
    """The deployment is refused, or the active deployment read back is not the one written."""


class ReadOnlyRegistry(Protocol):
    def search_model_versions(self, filter_string: str = "") -> Any: ...

    def get_model_version_by_alias(self, name: str, alias: str) -> Any: ...


@dataclass(frozen=True)
class Outcome:
    status: Literal["written", "unchanged"]
    deployment: Deployment


@contextlib.contextmanager
def _store_calls(known: str) -> Iterator[None]:
    """Refuse the run when a call of the store fails or a deployment is not valid, a stored one that cannot be read included, and say what is ``known``
    of the active write of this try then."""
    try:
        yield
    except (NoAnswer, DeploymentInvalid) as error:
        raise DeployRefused(f"{error}: {known}") from None


@_store_calls("this try made no active write")
def run(
    *,
    registry: ReadOnlyRegistry,
    manifests: ManifestStore,
    hai_type: str,
    candidate_version: str | None,
    percent: int,
    mode: str,
    deployment_id: str,
    canary_ttl_hours: int | None = None,
    now: int | None = None,
    research_run: str | None = None,
) -> Outcome:
    if mode not in ("canary", "stable"):
        raise DeployRefused("the mode must be canary or stable")
    if hai_type not in HAI_TYPES or not RUN_ID.fullmatch(deployment_id):
        raise DeployRefused("the HAI type or the deployment id is malformed")
    contract = json.loads(CONTRACT.read_text())
    name = contract["registered_models"][hai_type]
    production = _production(registry, name)
    written_at, expires_at = None, None
    if mode == "stable":
        if candidate_version is not None or percent != 0:
            raise DeployRefused("a stable deploy names no candidate and no percent")
        if canary_ttl_hours is not None or research_run is not None:
            raise DeployRefused("a stable deploy has no expiry and no research run")
    else:
        if research_run is None or not RUN_ID.fullmatch(research_run):
            raise DeployRefused("a canary names the research run its candidate comes from")
        if type(canary_ttl_hours) is not int or not 1 <= canary_ttl_hours <= MAX_TTL_HOURS:
            raise DeployRefused(f"a canary has a lifetime of a whole number of hours from 1 to {MAX_TTL_HOURS}")
        if type(now) is not int or now < 1:
            raise DeployRefused("a canary is written at a time given as whole seconds since the epoch")
        written_at, expires_at = now, now + canary_ttl_hours * 3600
        if candidate_version is None or not re.fullmatch(r"[1-9][0-9]{0,18}", candidate_version):
            raise DeployRefused("a canary names a candidate version")
        if candidate_version == production:
            raise DeployRefused("the candidate is the production version")
        found = [version for version in _versions(registry, name) if str(version.version) == candidate_version]
        if not found:
            raise DeployRefused(f"the registered model has no version {candidate_version}")
        if found[0].name != name:
            raise DeployRefused("the registry's answer for the candidate version holds another name than the one asked for")
        if not found[0].tags.get(contract["completion_tag"]):
            raise DeployRefused(f"version {candidate_version} has no completed bundle")
    deployment = Deployment(hai_type, deployment_id, production, candidate_version, percent, written_at=written_at, expires_at=expires_at)
    current, active = _active(manifests, hai_type)
    recorded = manifests.read_history(hai_type, deployment_id)
    try:
        if recorded is not None:
            prior = _stored(recorded, "the history record of this deployment id cannot be read as a deployment of its type and id", hai_type, deployment_id)
            if research_run is not None:
                _belongs(manifests, hai_type, research_run, candidate_version, prior)
            if prior.stable_version != production:
                raise DeployRefused(f"{deployment_id} {_moved(prior, production)}. This try wrote nothing")
            return _retry(registry, name, manifests, hai_type, current, active, prior, candidate_version, percent)
        if research_run is not None:
            written_at, expires_at = _first_lifetime(manifests, deployment, research_run, now, active)
        deployment = Deployment(
            hai_type, deployment_id, production, candidate_version, percent, 1 if active is None else active.sequence + 1, written_at, expires_at
        )
        manifests.put_history(hai_type, deployment_id, deployment.dump())
        _write_active(registry, name, manifests, hai_type, deployment, current)
    except ManifestConflict as error:
        raise DeployRefused(str(error)) from None
    return Outcome("written", deployment)


def _moved(deployment: Deployment, production: str) -> str:
    return f"deploys version {deployment.stable_version} and production names version {production} now. A new run deploys that version"


def _still_production(registry: ReadOnlyRegistry, name: str, deployment: Deployment) -> None:
    """Refuse, right before the active write, a deployment of a version that production does not name any more."""
    production = _production(registry, name)
    if production != deployment.stable_version:
        raise DeployRefused(f"{deployment.deployment_id} {_moved(deployment, production)}")


@_store_calls("the active write of this try may have landed")
def _write_active(registry: ReadOnlyRegistry, name: str, manifests: ManifestStore, hai_type: str, wanted: Deployment, current: Stored | None) -> None:
    """Replace the active record ``current`` with ``wanted`` while production names its version, in at most three tries, and read it back. After a refused write
    the active record is read again: ``wanted`` itself is a write that landed, of this try or of an earlier one, and it is read back then. A record of the same
    sequence is replaced once, and an unchanged record is tried again, because the other write may not be readable yet."""
    first = current
    for last_try in (False, False, True):
        _still_production(registry, name, wanted)
        with contextlib.suppress(ManifestConflict):
            manifests.replace_active(hai_type, wanted.dump(), None if current is None else current.token)
            _confirm(manifests, hai_type, wanted)
            return
        tried, (current, found) = current, _active(manifests, hai_type)
        if found == wanted:
            return
        sequence = "none" if found is None else found.sequence
        other_sequence = current != tried and sequence != wanted.sequence
        lost_twice = current != tried and tried != first
        if other_sequence or lost_twice or last_try:
            problem = "changed since it was read" if current != first else "did not change and the store refused 3 writes of it"
            raise DeployRefused(f"the active deployment {problem}: it has sequence {sequence} and {wanted.deployment_id} has sequence {wanted.sequence}")


def _first_lifetime(manifests: ManifestStore, wanted: Deployment, research_run: str, now: Any, active: Deployment | None) -> tuple[int, int]:
    """The write time and expiry of a canary deployment: the ones the first deployment of its research canary stored, which this deployment stores itself when
    it is the first. A deployment under another id is refused once the stored expiry has passed, so no run opens a new traffic window. With no binding, the
    lifetime of a deployment written before the binding existed is carried into it, and none is made up while one exists that cannot be attributed."""
    seed = (wanted.deployment_id, wanted.written_at, wanted.expires_at)
    if manifests.read_canary(wanted.hai_type, research_run, str(wanted.candidate_version)) is None:
        seed = _unbound_lifetime(manifests, wanted, research_run, active) or seed
        if seed[0] != wanted.deployment_id and now >= seed[2]:
            raise DeployRefused(f"the lifetime of this research canary ended at {seed[2]}, so no deployment opens a new traffic window")
    document = {
        "version": 1,
        "hai_type": wanted.hai_type,
        "research_run": research_run,
        "candidate_version": wanted.candidate_version,
        "deployment_id": seed[0],
        "written_at": seed[1],
        "expires_at": seed[2],
    }
    first: Any = json_object(manifests.bind_canary(wanted.hai_type, research_run, str(wanted.candidate_version), _dump(document)))
    written, expires = _check_binding(first, document)
    if first["deployment_id"] != wanted.deployment_id and now >= expires:
        raise DeployRefused(f"the lifetime of this research canary ended at {expires}, so no deployment opens a new traffic window")
    return written, expires


def _check_binding(first: Any, document: dict[str, Any]) -> tuple[int, int]:
    """The write time and expiry of a binding, refused unless it names this canary and holds a lifetime within the bound."""
    written, expires = (first.get("written_at"), first.get("expires_at")) if isinstance(first, dict) else (None, None)
    if (
        not isinstance(first, dict)
        or set(first) != set(document)
        or any(first[name] != document[name] for name in ("version", "hai_type", "research_run", "candidate_version"))
        or not isinstance(first["deployment_id"], str)
        or type(written) is not int
        or type(expires) is not int
        or not 0 < expires - written <= MAX_TTL_SECONDS
    ):
        raise DeployRefused("the binding of this research canary is malformed")
    return written, expires


def _holds_lifetime(deployment: Deployment) -> bool:
    return deployment.written_at is not None or deployment.expires_at is not None


def _unbound_lifetime(manifests: ManifestStore, wanted: Deployment, research_run: str, active: Deployment | None) -> tuple[str, int, int] | None:
    """The first deployment id, write time and expiry of a research canary that has no binding because its deployment predates it, or None when no lifetime
    of the candidate exists. The deterministic chain id of the research run names the first deployment. A lifetime held by the active deployment of the
    candidate under another id cannot be attributed to this research canary, so it refuses the deploy."""
    chain_id = chain_run_id(research_run, wanted.hai_type, "canary_deploy")
    recorded = manifests.read_history(wanted.hai_type, chain_id)
    if recorded is not None:
        problem = "the first deployment of this research canary cannot be read as a deployment of its type and id, so its lifetime cannot be established"
        first = _stored(recorded, problem, wanted.hai_type, chain_id)
        if first.candidate_version == wanted.candidate_version and _holds_lifetime(first):
            return chain_id, *_lifetime_of(first)
    if active is not None and active.candidate_version == wanted.candidate_version and _holds_lifetime(active):
        raise DeployRefused(
            f"the active deployment {active.deployment_id} holds a lifetime of candidate {wanted.candidate_version} that no research canary is shown to own"
        )
    return None


def _lifetime_of(deployment: Deployment) -> tuple[int, int]:
    written, expires = deployment.written_at, deployment.expires_at
    if type(written) is not int or type(expires) is not int or not 0 < expires - written <= MAX_TTL_SECONDS:
        raise DeployRefused(f"the lifetime of deployment {deployment.deployment_id} is malformed, so it cannot be established")
    return written, expires


def _belongs(manifests: ManifestStore, hai_type: str, research_run: str, candidate: str | None, prior: Deployment) -> None:
    """Refuse a retry unless the saved deployment belongs to the named research canary and holds the times of its lifetime: the times of its binding, or, with
    no binding, its own when it is the first deployment of the research canary by its chain id. A deployment that holds no lifetime serves no canary traffic."""
    if candidate is None or not _holds_lifetime(prior):
        return
    raw = manifests.read_canary(hai_type, research_run, candidate)
    if raw is not None:
        written, expires = _check_binding(
            json_object(raw),
            {
                "version": 1,
                "hai_type": hai_type,
                "research_run": research_run,
                "candidate_version": candidate,
                "deployment_id": "",
                "written_at": 0,
                "expires_at": 0,
            },
        )
    elif prior.deployment_id == chain_run_id(research_run, hai_type, "canary_deploy"):
        written, expires = _lifetime_of(prior)
    else:
        raise DeployRefused(f"deployment {prior.deployment_id} holds a lifetime that research canary {research_run} is not shown to own")
    if (prior.written_at, prior.expires_at) != (written, expires):
        raise DeployRefused(f"deployment {prior.deployment_id} does not hold the lifetime of research canary {research_run}, which ends at {expires}")


def _dump(document: dict[str, Any]) -> bytes:
    return (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()


@_store_calls("this try wrote the active deployment and did not read it back")
def _confirm(manifests: ManifestStore, hai_type: str, wanted: Deployment) -> None:
    """Read the active deployment back and refuse unless it is the one just written, field for field: type, id, versions, percent and sequence."""
    found = _active(manifests, hai_type)[1]
    if found != wanted:
        raise DeployRefused(
            f"the active deployment is not the one written for {wanted.deployment_id}: it reads back as {None if found is None else found.deployment_id}"
        )


def _stored(raw: bytes, problem: str, hai_type: str, deployment_id: str | None = None) -> Deployment:
    """The deployment that a stored record holds for the type, and for the deployment id when its key names one. Whatever fails in its parse is the one
    ``problem``, and so is a deployment of another type or id than its key names: the record is there and cannot be read as the record of that key, which
    is never the same as no record."""
    try:
        found = Deployment.parse(raw)
    except Exception:
        raise DeploymentInvalid(problem) from None
    if found.hai_type != hai_type or deployment_id not in (None, found.deployment_id):
        raise DeploymentInvalid(problem)
    return found


def _active(manifests: ManifestStore, hai_type: str) -> tuple[Stored | None, Deployment | None]:
    """The active record of the type and its deployment. Both are None only when no record is stored."""
    current = manifests.read_active(hai_type)
    if current is None:
        return None, None
    way_on = f"A deploy does not replace such a record: put an earlier version of active/{hai_type}.json back, then deploy again"
    return current, _stored(current.body, f"the active deployment of {hai_type} is stored and cannot be read as a deployment of that type. {way_on}", hai_type)


def _retry(
    registry: ReadOnlyRegistry,
    name: str,
    manifests: ManifestStore,
    hai_type: str,
    current: Stored | None,
    active: Deployment | None,
    prior: Deployment,
    candidate: str | None,
    percent: int,
) -> Outcome:
    """A deployment id seen before: finish it if it stopped before the active write, leave it if it is active, refuse it if another one took its place."""
    if (prior.candidate_version, prior.percent) != (candidate, percent):
        raise DeployRefused("this deployment id already holds other parameters")
    if active is not None and active.deployment_id == prior.deployment_id:
        if active != prior:
            raise DeployRefused(f"the active deployment is not the one recorded for {prior.deployment_id}: it differs in a field the retry cannot repair")
        return Outcome("unchanged", active)
    if active is not None and active.sequence >= prior.sequence:
        raise DeployRefused(f"another deployment is active in place of this one (active sequence {active.sequence}, this sequence {prior.sequence})")
    if prior.sequence != (0 if active is None else active.sequence) + 1:
        raise DeployRefused("the active deployment changed since this one was recorded, so it cannot finish")
    _write_active(registry, name, manifests, hai_type, prior, current)
    return Outcome("written", prior)


def _production(store: ReadOnlyRegistry, name: str) -> str:
    version = model_registry.champion(cast(model_registry.RegistryStore, store), name)
    if version is None:
        raise DeployRefused("the registered model has no production version")
    if version.name != name:
        raise DeployRefused("the registry's answer for the production version holds another name than the one asked for")
    return str(version.version)


def _versions(store: ReadOnlyRegistry, name: str) -> list[Any]:
    return model_registry.versions_of(cast(model_registry.RegistryStore, store), name)
