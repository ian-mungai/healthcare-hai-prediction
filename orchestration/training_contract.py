"""Validate the caller parameters and fixed actions of local training workflows."""

from __future__ import annotations

import hashlib
import json
import re
import secrets
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

DAGS = ("training_dag", "model_promotion_dag")

# The run ID form is ``<name>_<8 hex>[_<attempt>]`` and has no date. One pipeline run has one hex, which starts at its ingestion run: every run of that
# pipeline run carries it. A new attempt adds the suffix ``_2`` to ``_99`` and the suffix carries down to every run the attempt starts; research takes only its
# own attempt. The m1 to m6 and HAI_1 to HAI_6 keys stay in DAG IDs, Feast sets, Redis keys, S3 layout and MLflow tags: only a run ID spells the short names.
MODEL_NAMES = {"m1": "ols", "m2": "elastic_net", "m3": "mixed_effects", "m4": "gradient_boosting", "m5": "spatial", "m6": "fixed_effects"}
INFECTION_NAMES = {"HAI_1": "clabsi", "HAI_2": "cauti", "HAI_3": "ssi_colon", "HAI_4": "ssi_hysterectomy", "HAI_5": "mrsa", "HAI_6": "cdiff"}
MAX_ATTEMPT = 99
# The retry period is days 2 and 3 of the month (owner, Nov 16 2026, 9:06 AM PST); a retry run ID ends in its day of the month.
RETRY_FIRST_DAY = 2
RETRY_LAST_DAY = 3
CHAIN_STEPS = ("canary_deploy", "canary", "promote", "release", "stable_deploy", "notice", "notice_final")
# The first DAG runs every other DAG of one pipeline run (owner, Nov 18 2026). Its name is these two constants: its run ID name and its DAG id.
PIPELINE_RUN = "pipeline"
PIPELINE_DAG = f"{PIPELINE_RUN}_dag"
# The names of a run ID without a qualifier, with a model name, with an infection name.
PLAIN_NAMES = (PIPELINE_RUN, "ingestion", "bronze", "silver", "gold", "features", "metadata", "research", "serving", "promotion")
# The stages the first DAG runs, in order (a start can name any of them), and the layers whose run IDs a pipeline run (or a hand-started bronze run) derives:
# one hex and attempt for all of them.
PIPELINE_STAGE_DAGS = {
    "ingestion": "ingestion_dag",
    "bronze": "bronze_dag",
    "silver": "silver_transform_dag",
    "gold": "gold_transform_dag",
    "features": "features_base_dag",
}
# How long one bronze DAG run may take: an hour and a half each for the stage job and the inventory job, eight hours for the bronze job and an hour more. The
# bronze DAG ends its run at it and the first DAG waits this long for that run.
BRONZE_RUN_LIMIT = timedelta(hours=12)
PIPELINE_STAGES = tuple(PIPELINE_STAGE_DAGS)
PIPELINE_LAYERS = (*PIPELINE_STAGES, "metadata")
MODEL_QUALIFIED = ("features", "drift", "training", "research", "reload")
HEX_DIGITS = "[a-f0-9]{8}"
ATTEMPT_TAIL = "(?:_(?:[2-9]|[1-9][0-9]))?"


def _alternatives(names: Any) -> str:
    return "|".join(sorted((re.escape(name) for name in names), key=lambda name: (-len(name), name)))


_MODELS = _alternatives(MODEL_NAMES.values())
_INFECTIONS = _alternatives(INFECTION_NAMES.values())
RETRY_RUN_ID = f"ingestion_retry_{HEX_DIGITS}{ATTEMPT_TAIL}_[{RETRY_FIRST_DAY}-{RETRY_LAST_DAY}]"
# Every run ID of the form, one alternative for each name in the names table of the design.
RUN_ID = (
    f"(?:(?:{_alternatives(PLAIN_NAMES)})_{HEX_DIGITS}{ATTEMPT_TAIL}"
    f"|(?:{_alternatives(MODEL_QUALIFIED)})_(?:{_MODELS})_{HEX_DIGITS}{ATTEMPT_TAIL}"
    f"|(?:{_alternatives(CHAIN_STEPS)})_(?:{_INFECTIONS})_{HEX_DIGITS}{ATTEMPT_TAIL}"
    f"|{RETRY_RUN_ID})"
)
# The run ID of a code run is its own form (a commit time and eight digits of the commit, staged by CI) or, in development, the run ID the code is staged under.
CODE_STAMP_RUN = r"[0-9]{8}T[0-9]{6}Z-[a-f0-9]{8}"
# A run ID that stored data names, whether a record, a row, a pin or a file name: the run ID form or, for a run before the run ID redesign, the stamp form. A
# reader of stored history takes ``STORED_RUN``. A new run, a request and a writer take ``RUN_ID`` alone, so nothing new is ever created in the stamp form.
STORED_RUN = f"(?:{CODE_STAMP_RUN}|{RUN_ID})"
CODE_RUN = STORED_RUN
# The shape of a code run ID that the standalone scripts of the images and the host check (they import nothing of the repository). It is a safe path component
# that holds every code run ID and is wider than ``CODE_RUN`` in the names it takes.
CODE_RUN_SHAPE = r"[0-9]{8}T[0-9]{6}Z-[a-f0-9]{8}|[a-z]+(?:_[a-z]+)*_[a-f0-9]{8}(?:_[0-9]{1,2}){0,2}"


def run_id_pattern(*names: str, qualified: bool = False) -> str:
    """The pattern of the run IDs of ``names``: plain names, or with ``qualified`` the model-qualified or infection-qualified ones."""
    if not qualified:
        unknown = [name for name in names if name not in (*PLAIN_NAMES, "ingestion_retry")]
        if unknown or not names:
            raise ValueError(f"names without a qualifier are {', '.join(PLAIN_NAMES)} and ingestion_retry")
        return "(?:" + "|".join(RETRY_RUN_ID if name == "ingestion_retry" else f"{re.escape(name)}_{HEX_DIGITS}{ATTEMPT_TAIL}" for name in names) + ")"
    if not names or any(name not in (*MODEL_QUALIFIED, *CHAIN_STEPS) for name in names):
        raise ValueError("qualified names are the model names of a run and the chain steps")
    parts = [f"{re.escape(name)}_(?:{_INFECTIONS if name in CHAIN_STEPS else _MODELS})_{HEX_DIGITS}{ATTEMPT_TAIL}" for name in names]
    return "(?:" + "|".join(parts) + ")"


BASE_RUN = run_id_pattern("features")
SET_RUN = run_id_pattern("features", qualified=True)
DRIFT_RUN = run_id_pattern("drift", qualified=True)
RESEARCH_RUN = run_id_pattern("research")


def model_run_pattern(name: str, model: str) -> str:
    """The pattern of the run IDs of ``name`` (features, drift, training or research) for one model, for example ``features_elastic_net_<hex>``."""
    if name not in MODEL_QUALIFIED or model not in MODEL_NAMES:
        raise ValueError(f"a model run name is one of {', '.join(MODEL_QUALIFIED)} and a model one of {', '.join(MODEL_NAMES)}")
    return f"{name}_{re.escape(MODEL_NAMES[model])}_{HEX_DIGITS}{ATTEMPT_TAIL}"


ERROR_CODE = re.compile(r"[A-Za-z0-9.]{1,64}")


# The error codes with which S3 itself answers that a key is absent, and that the condition of a write does not hold.
ABSENT = ("NoSuchKey",)
CONDITION_REFUSED = ("PreconditionFailed", "ConditionalRequestConflict")
# The most pages that one listing reads, and what a page that fails the one comparison of ``list_names`` is called.
LIST_PAGES = 50
PAGE_REFUSED = "a page whose KeyCount, Contents, IsTruncated and NextContinuationToken do not agree with each other, with the prefix or with an earlier page"
ANY_NAME = re.compile(r"(?s).*")


class NoAnswer(Exception):
    """A call of a service gave no checked answer: the service refused it, the transport or the client failed, or the answer lacks a field. Nobody knows
    then whether a write landed. ``refusal`` is the error code that the service itself answered, when it is a short identifier, and None for every other
    failure, so the name of a failure is never read as an answer. ``code`` is that code or else the type of the failure or the missing field. The message
    names the operation and ``code``. It holds no text of the network."""

    def __init__(self, operation: str, cause: Exception | str) -> None:
        response = getattr(cause, "response", None)
        error = response.get("Error") if isinstance(response, dict) else None
        code = error.get("Code") if isinstance(error, dict) else None
        self.refusal = code if isinstance(code, str) and ERROR_CODE.fullmatch(code) else None
        self.code = self.refusal or (cause if isinstance(cause, str) else type(cause).__name__)
        super().__init__(f"the call {operation} ({self.code}) failed")


def answered(operation: str, call: Callable[..., Any], *needs: str, **arguments: Any) -> dict[str, Any]:
    """Call a service and return its answer. Each field in ``needs`` is checked: ``Body`` is read here and is bytes, every other one is text that is not
    empty. Whatever fails while the call or the read of the body runs raises ``NoAnswer``, and so does an answer that lacks a needed field. This is the one
    place that decides it, so no caller lists the forms of a failure."""
    try:
        answer = dict(call(**arguments) or {})
        if "Body" in needs:
            answer["Body"] = answer["Body"].read()
    except Exception as error:
        raise NoAnswer(operation, error) from None
    for name in needs:
        if not isinstance(answer.get(name), bytes if name == "Body" else str) or answer[name] == "":
            raise NoAnswer(operation, f"no {name}")
    return answer


def read_object(client: Any, bucket: str, key: str, *needs: str) -> dict[str, Any] | None:
    """The answer of the read of one object, with its body as bytes, or None when S3 itself answers that the key is absent. Every other failure raises
    ``NoAnswer``: a read that failed is never an absent key."""
    try:
        return answered("GetObject", client.get_object, "Body", *needs, Bucket=bucket, Key=key)
    except NoAnswer as error:
        if error.refusal in ABSENT:
            return None
        raise


def write_object(client: Any, bucket: str, key: str, body: bytes, **arguments: Any) -> bool:
    """Write one JSON object. False when S3 itself refuses the condition of the write. Every other failure raises ``NoAnswer``."""
    try:
        answered("PutObject", client.put_object, Bucket=bucket, Key=key, Body=body, ContentType="application/json", **arguments)
    except NoAnswer as error:
        if error.refusal in CONDITION_REFUSED:
            return False
        raise
    return True


def list_names(client: Any, bucket: str, prefix: str, form: re.Pattern[str]) -> list[re.Match[str]]:
    """The names under a prefix, in listing order, each as the match of ``form`` with what follows the prefix in its key. One comparison decides each page:
    it counts as many keys as it names, every key lies under the prefix and has a name of the form, and it either ends the listing and names no next page
    or goes on and names a next page that no earlier page named. Every other page, a call that fails and a listing of more than ``LIST_PAGES`` pages raise
    ``NoAnswer``, whose text names the call and never a key: a listing that is not whole is never a shorter or an empty one."""
    found: list[re.Match[str]] = []
    tokens: list[str] = []
    for _ in range(LIST_PAGES):
        page = answered("ListObjectsV2", client.list_objects_v2, Bucket=bucket, Prefix=prefix, **({"ContinuationToken": tokens[-1]} if tokens else {}))
        try:
            keys = [entry["Key"] for entry in page.get("Contents", [])]
            names = [form.fullmatch(key[len(prefix) :]) if key.startswith(prefix) else None for key in keys]
            token, last = page.get("NextContinuationToken"), page["IsTruncated"] is False
            more = page["IsTruncated"] is True and isinstance(token, str) and token != "" and token not in tokens
            whole = page["KeyCount"] == len(keys) and None not in names and (last if token is None else more)
        except Exception:
            whole = False
        if not whole:
            raise NoAnswer("ListObjectsV2", PAGE_REFUSED)
        found += [name for name in names if name]
        if last:
            return found
        tokens.append(str(token))
    raise NoAnswer("ListObjectsV2", f"more than {LIST_PAGES} pages")


def key_listed(client: Any, bucket: str, key: str) -> bool:
    """Whether a listing with ``key`` as its prefix names exactly that key. A role that may list the name of a record reads the record only after this
    says that it is there, so nothing rests on what S3 answers for the read of an absent key. A key that goes on after ``key`` is another object and not the
    record. A listing that is refused or not whole raises ``NoAnswer`` (``list_names``): it is never an absent key."""
    return any(name.group() == "" for name in list_names(client, bucket, key, ANY_NAME))


def json_object(body: bytes) -> dict[str, Any] | None:
    """The JSON object that a stored body holds, or None when it holds none. Whatever the parse raises is that one answer, so a body that cannot be read
    is a record that is present and not readable, and never an absent one or an error of the parser."""
    try:
        document = json.loads(body)
    except Exception:
        return None
    return document if isinstance(document, dict) else None


@dataclass(frozen=True)
class RunIdParts:
    """The parts of a run ID: its name, the model or infection name that qualifies it (or None), its hex, its attempt (1 when it has no suffix) and, for a
    retry run, its retry day (otherwise 0)."""

    name: str
    qualifier: str | None
    hex: str
    attempt: int
    day: int


_PARTS = re.compile(
    rf"(?P<name>ingestion_retry|{_alternatives((*PLAIN_NAMES, *MODEL_QUALIFIED, *CHAIN_STEPS))})"
    rf"(?:_(?P<qualifier>{_MODELS}|{_INFECTIONS}))?_(?P<hex>{HEX_DIGITS})(?:_(?P<attempt>[0-9]{{1,2}}))?(?:_(?P<day>[0-9]))?"
)


def run_id_parts(run_id: str) -> RunIdParts:
    """Read a run ID back into its parts. Anything that is not of the form raises ``ValueError``."""
    if not isinstance(run_id, str) or not re.fullmatch(RUN_ID, run_id):
        raise ValueError(f"{run_id!r} is not a run ID of the form <name>_<8 hex>[_<attempt>]")
    found = _PARTS.fullmatch(run_id)
    if found is None:
        raise ValueError(f"{run_id!r} is not a run ID of the form <name>_<8 hex>[_<attempt>]")
    name, qualifier, digits, first, second = found["name"], found["qualifier"], found["hex"], found["attempt"], found["day"]
    if name == "ingestion_retry":
        # A retry run ends in its day; an attempt, when it has one, comes before the day.
        if second is None:
            return RunIdParts(name, None, digits, 1, int(first))
        return RunIdParts(name, None, digits, int(first), int(second))
    return RunIdParts(name, qualifier, digits, 1 if first is None else int(first), 0)


def new_run_hex() -> str:
    """A fresh random hex for a run that starts a pipeline run or starts by hand in the middle of one."""
    return secrets.token_hex(4)


def scheduled_run_hex(logical_date: datetime) -> str:
    """The hex of a scheduled ingestion run: the first eight hexadecimal digits of the SHA-256 digest of its UTC logical date, so a repeat is the same run."""
    if logical_date.tzinfo is None:
        raise ValueError("the logical date has no time zone")
    return hashlib.sha256(logical_date.astimezone(UTC).isoformat().encode()).hexdigest()[:8]


def attempt_of(attempt: Any) -> int:
    """The attempt, a whole number from 1 to ``MAX_ATTEMPT``; anything else raises ``ValueError`` that names the attempt."""
    if isinstance(attempt, bool) or not isinstance(attempt, int) or not 1 <= attempt <= MAX_ATTEMPT:
        raise ValueError(f"the attempt must be a whole number from 1 to {MAX_ATTEMPT}")
    return attempt


def compose_run_id(name: str, digits: str, attempt: int = 1, qualifier: str | None = None) -> str:
    """The run ID of ``name`` with ``digits`` as hex, an attempt suffix from attempt 2 and, where the name takes one, the model or infection name."""
    if not re.fullmatch(HEX_DIGITS, digits):
        raise ValueError("the hex is eight lower-case hexadecimal digits")
    suffix = "" if attempt_of(attempt) == 1 else f"_{attempt}"
    if name in CHAIN_STEPS:
        allowed: Any = INFECTION_NAMES.values()
    elif name in MODEL_QUALIFIED and name not in ("features", "research"):
        allowed = MODEL_NAMES.values()
    elif name in ("features", "research"):
        allowed = (None, *MODEL_NAMES.values())
    elif name in PLAIN_NAMES:
        allowed = (None,)
    else:
        raise ValueError(f"{name} is not a name of the run ID form")
    if qualifier not in allowed:
        raise ValueError(f"{name} does not take the qualifier {qualifier!r}")
    middle = "" if qualifier is None else f"_{qualifier}"
    return f"{name}{middle}_{digits}{suffix}"


def _parent(run_id: str, *names: str) -> RunIdParts:
    """The parts of a parent run ID, refused unless its name is one of ``names``."""
    parts = run_id_parts(run_id)
    if parts.name not in names:
        raise ValueError(f"{run_id!r} is not a run ID of {', '.join(names)}")
    return parts


def chain_layer_run(layer: str, parent_run: str) -> str:
    """The run ID of ``layer`` (ingestion, bronze, silver, gold, features or metadata) in the pipeline run of ``parent_run``: the parent's hex and attempt.

    The parent is the pipeline run (the first DAG's run) or a bronze run, which a hand-started bronze DAG is."""
    if layer not in PIPELINE_LAYERS:
        raise ValueError(f"{layer} is not a layer of the pipeline")
    parts = _parent(parent_run, PIPELINE_RUN, "bronze")
    return compose_run_id(layer, parts.hex, parts.attempt)


def metadata_run_for_base(base_run: str) -> str:
    """The run ID of the catalog start for a base features run (a ``features`` run): the base run's hex and attempt."""
    parts = _parent(base_run, "features")
    if parts.qualifier is not None:
        raise ValueError(f"{base_run!r} is a model set's run, not a base run")
    return compose_run_id("metadata", parts.hex, parts.attempt)


def base_run_of(set_run: str) -> str:
    """The base features run that a model set's features run was built from: the set run's hex and attempt, without the model's name."""
    parts = _parent(set_run, "features")
    if parts.qualifier is None:
        raise ValueError(f"{set_run!r} is a base run, not a model set's run")
    return compose_run_id("features", parts.hex, parts.attempt)


def features_trigger_task(model: str) -> str:
    """The task of the features base DAG that starts the features DAG of ``model``: the DAG, the graph check and the training wait name it through this one."""
    return f"trigger_{model}"


def model_features_run_id(base_run: str, model: str) -> str:
    """The run ID of one model set's features run for a base run (a ``features`` run): the base run's hex and attempt, and the model's name."""
    if model not in MODEL_NAMES:
        raise ValueError(f"model must be one of {', '.join(MODEL_NAMES)}")
    parts = _parent(base_run, "features")
    if parts.qualifier is not None:
        raise ValueError(f"{base_run!r} is a model set's run, not a base run")
    return compose_run_id("features", parts.hex, parts.attempt, MODEL_NAMES[model])


MAX_DRIFT_ATTEMPT = MAX_ATTEMPT


def drift_attempt_of(attempt: Any) -> int:
    """The drift attempt, a whole number from 1 to ``MAX_DRIFT_ATTEMPT``; anything else raises ``ValueError`` that names the drift attempt."""
    if isinstance(attempt, bool) or not isinstance(attempt, int) or not 1 <= attempt <= MAX_DRIFT_ATTEMPT:
        raise ValueError(f"the drift attempt must be a whole number from 1 to {MAX_DRIFT_ATTEMPT}")
    return attempt


def model_drift_run_id(features_run: str, attempt: int | None = None) -> str:
    """The run ID of the drift check of one model set's run: the features run's hex, model and attempt, or the attempt the owner names.

    The launch of a run is terminal once it ended, so a drift check that failed needs a run of its own. A later attempt is the owner's explicit choice
    (``trigger_dag --drift-attempt``): it checks the drift again and starts no training, because only the first drift runs on a base decide.
    """
    parts = _parent(features_run, "features")
    if parts.qualifier is None:
        raise ValueError(f"{features_run!r} is a base run, not a model set's run")
    chosen = parts.attempt if attempt is None else drift_attempt_of(attempt)
    return compose_run_id("drift", parts.hex, chosen, parts.qualifier)


def retry_drift_run_id(features_run: str, attempt: int) -> str:
    """The run ID of the later drift attempt ``attempt`` of a model set's run. The attempt must be above the features run's own: attempt N takes the ID of the
    first drift check of the same set on base attempt N, so an attempt at or below the own one raises ``ValueError``."""
    run = model_drift_run_id(features_run, attempt)
    own = _parent(features_run, "features").attempt
    if attempt <= own:
        raise ValueError(
            f"drift attempt {attempt} of {features_run} would take {run}, the run ID of a first drift check; a later attempt of this run is above {own}"
        )
    return run


def model_training_run_id(drift_run: str, model: str) -> str:
    """The run ID of one model's training run for a drift run: the drift run's hex and attempt, and the model's name."""
    if model not in MODEL_NAMES:
        raise ValueError(f"model must be one of {', '.join(MODEL_NAMES)}")
    parts = _parent(drift_run, "drift")
    if parts.qualifier != MODEL_NAMES[model]:
        raise ValueError(f"{drift_run!r} is a drift run of another model than {model}")
    return compose_run_id("training", parts.hex, parts.attempt, MODEL_NAMES[model])


def trained_run_id(base_run: str, model: str) -> str:
    """The run ID of the training run of one model on a base run, as the features, drift and training DAGs chain it."""
    return model_training_run_id(model_drift_run_id(model_features_run_id(base_run, model)), model)


MAX_RESEARCH_ATTEMPT = MAX_ATTEMPT


def research_attempt_of(attempt: Any) -> int:
    """The research attempt, a whole number from 1 to ``MAX_RESEARCH_ATTEMPT``; anything else raises ``ValueError`` that names the attempt."""
    if isinstance(attempt, bool) or not isinstance(attempt, int) or not 1 <= attempt <= MAX_RESEARCH_ATTEMPT:
        raise ValueError(f"the research attempt must be a whole number from 1 to {MAX_RESEARCH_ATTEMPT}")
    return attempt


def research_run_id(base_run: str, attempt: int = 1) -> str:
    """The run ID of the research job of a base run: the base run's hex and the research run's own attempt (not the base run's), so a base is researched once.

    The launch of a run is terminal once it ended, so research that failed needs a run of its own. Attempt 1 is the run every base has; a later attempt is the
    owner's explicit choice (``--research-attempt``), and its suffix carries down to its promotion chain.
    """
    parts = _parent(base_run, "features")
    if parts.qualifier is not None:
        raise ValueError(f"{base_run!r} is a model set's run, not a base run")
    return compose_run_id("research", parts.hex, research_attempt_of(attempt))


def research_dag_run_id(training_run: str) -> str:
    """The Airflow run ID of the research DAG run that a training run triggers: ``research_<triggering model>_<hex>``, one for each trigger.

    The research job's own run ID is ``research_<hex>`` (``research_run_id``). The suffix of the training run does not carry here: research takes only its own.
    """
    parts = _parent(training_run, "training")
    return compose_run_id("research", parts.hex, 1, parts.qualifier)


# The records of one infection type that the research run and the steps after it store, under ``research/<research run>/<kind>_<type>.json`` in the data
# bucket: the research record, the replay report of its canary, the canary check's result and the receipts of the open owner notice and of the last one.
RECORD_KINDS = ("research", "replay", "canary", "notice", "notice_final")


def record_key(kind: str, research_run: str, hai_type: str) -> str:
    """The data bucket key of one record of a type after a research run, for a research run of the run ID form (the key a writer uses)."""
    if kind not in RECORD_KINDS:
        raise ValueError(f"kind must be one of {', '.join(RECORD_KINDS)}")
    if hai_type not in INFECTION_NAMES or not re.fullmatch(run_id_pattern("research"), research_run):
        raise ValueError("a record names a research run ID and a supported HAI type")
    return f"research/{research_run}/{kind}_{hai_type}.json"


def stored_record_key(kind: str, research_run: str, hai_type: str) -> str:
    """The key of a stored record to read: ``record_key`` for a research run of the run ID form, and for a research run of the stamp form of before the run ID
    redesign the key it was stored under."""
    if re.fullmatch(CODE_STAMP_RUN, research_run) is None:
        return record_key(kind, research_run, hai_type)
    if kind not in RECORD_KINDS or hai_type not in INFECTION_NAMES:
        raise ValueError("a record names a research run ID and a supported HAI type")
    return f"research/{research_run}/{kind}_{hai_type}.json"


def chain_run_id(research_run: str, hai_type: str, step: str) -> str:
    """The run ID of one step of one infection type's promotion chain after a research run: ``<step>_<infection>_<hex>``, with the research run's attempt.

    The launch library records one launch for each job and run, so each launching step of the chain has a run of its own.
    """
    if step not in CHAIN_STEPS:
        raise ValueError(f"step must be one of {', '.join(CHAIN_STEPS)}")
    if hai_type not in INFECTION_NAMES:
        raise ValueError(f"type must be one of {', '.join(INFECTION_NAMES)}")
    parts = _parent(research_run, "research")
    if parts.qualifier is not None:
        raise ValueError("run must be a research run ID")
    return compose_run_id(step, parts.hex, parts.attempt, INFECTION_NAMES[hai_type])


HAI_TYPES = tuple(f"HAI_{index}" for index in range(1, 7))
MODEL_LISTS = {
    "m1": ("m1_ols", "rq4_reduced"),
    "m2": ("m2_elastic_net",),
    "m3": ("m3_mixed",),
    "m4": ("m4_boosting",),
    "m5": ("m5_spatial",),
    "m6": ("m6_fixed_effects",),
}
MODELS = tuple(MODEL_LISTS)
# The ECS job of every training. Each model trains in a host family of its own, so that two trainings can run side by side: m3 (Mixed effects) in the job's own
# family, which reserves the room it needs, and the others in a family like it (config/orchestration/host_jobs.json).
TRAINING_JOB = "train"
# The training DAG launches each model through the launch task of its slot (``training_slots`` of the host table names the models of each): ``choose_slot``
# picks one, and the first step of the train job joins the launch it made. Before the choice, ``await_alone`` holds a run that a drift run started while a model
# of the alone slot of the same base may still launch, so that model goes first.
TRAINING_SLOTS = ("alone", "long", "queue")
AWAIT_ALONE_TASK = "await_alone"
CHOOSE_SLOT_TASK = "choose_slot"
LAUNCH_STEP = "guard"


def launch_task(slot: str) -> str:
    return f"launch_{slot}"


def slot_peers(host: Mapping[str, Any], family: str) -> tuple[str, ...]:
    """The other families of the training slot that ``family`` belongs to: their launches share the slot, so they never run beside it. Empty for a family of no
    slot or of a slot alone."""
    for models in host["training_slots"].values():
        families = [training_family(host["jobs"], model) for model in models]
        if family in families:
            return tuple(other for other in families if other != family)
    return ()


def training_family(host_jobs: Mapping[str, Any], model: str) -> str:
    """The host family that ``model`` trains in: ``train_<model>`` where the host table makes that family like the training job, else the job's own."""
    family = f"{TRAINING_JOB}_{model}"
    return family if host_jobs.get(family, {}).get("like") == TRAINING_JOB else TRAINING_JOB


def check_model_names(names: Mapping[str, str], models: tuple[str, ...]) -> None:
    """Refuse display names that do not cover exactly ``models``, or that are blank, padded or shared by two models."""
    values = list(names.values())
    if tuple(names) != models:
        raise ValueError(f"the model display names are for {', '.join(names)}, not for {', '.join(models)}")
    if any(not value or value != " ".join(value.split()) for value in values) or len(set(values)) != len(values):
        raise ValueError("the model display names must be non-blank, single-spaced and different from each other")


# The names people read beside the internal keys, in one list each (the readable keys rule). Both lists must cover exactly the keys of their contract.
# The internal keys m1 to m6 stay the identifiers of DAGs, runs, sets, keys, paths, tags and resources; MODEL_NAMES above holds the slug that run IDs carry.
MODEL_LABELS = {"m1": "OLS baseline", "m2": "Elastic Net", "m3": "Mixed effects", "m4": "Gradient boosting", "m5": "Spatial", "m6": "Fixed effects"}
HAI_LABELS = {"HAI_1": "CLABSI", "HAI_2": "CAUTI", "HAI_3": "SSI colon", "HAI_4": "SSI hysterectomy", "HAI_5": "MRSA", "HAI_6": "C. difficile"}
check_model_names(MODEL_LABELS, MODELS)
if tuple(MODEL_LABELS) != MODELS or tuple(HAI_LABELS) != HAI_TYPES:
    raise ValueError("MODEL_LABELS and HAI_LABELS must name exactly the models and HAI types of the contract")


def model_title(model: str) -> str:
    """The key and name of ``model`` for a title or a tag: ``m2 Elastic Net``."""
    if model not in MODEL_LABELS:
        raise ValueError(f"{model} is not one of {', '.join(MODELS)}")
    return f"{model} {MODEL_LABELS[model]}"


def model_label(model: str) -> str:
    """The key and name of ``model`` for a sentence or a log line: ``m2 (Elastic Net)``."""
    if model not in MODEL_LABELS:
        raise ValueError(f"{model} is not one of {', '.join(MODELS)}")
    return f"{model} ({MODEL_LABELS[model]})"


def model_text(model: object) -> str:
    """The label of ``model`` when it is a known key, otherwise the value as it came: for a message that quotes a key that a stored record may hold."""
    return model_label(model) if isinstance(model, str) and model in MODEL_LABELS else str(model)


def trigger_display_name(model: str) -> str:
    """The name the Airflow screens show for the task that starts the features DAG of ``model``: ``Trigger m2 Elastic Net``."""
    return f"Trigger {model_title(model)}"


def model_choices(models: tuple[str, ...] = MODELS) -> str:
    """The labels of ``models`` in a list for a sentence: ``m1 (OLS baseline), m2 (Elastic Net)``."""
    return ", ".join(model_label(model) for model in models)


def features_dag_display_name(model: str) -> str:
    """The name the Airflow screens show for the features DAG of ``model``: ``Features: m2 Elastic Net``."""
    return f"Features: {model_title(model)}"


def model_param_schema() -> dict[str, Any]:
    """The schema keys of the ``model`` parameter of a DAG: the models, the name that the trigger form shows beside each and a help text."""
    return {"enum": list(MODELS), "values_display": {model: model_title(model) for model in MODELS}, "description": f"The model: {model_choices()}."}


FEATURE_DAGS = {f"features_{model}_dag": model for model in MODELS}
# The DAGs the first DAG waits for after the features base (each model's set, its drift check, its training run and, for a research model, the research), and
# the catalog DAG, which it never waits for. Every DAG of the pipeline must be active (not paused) for a run to go through: this is the inventory that the
# first DAG checks and that the host trigger of the first DAG activates.
PIPELINE_DOWNSTREAM_DAGS = (*FEATURE_DAGS, "drift_monitoring_dag", "training_dag", "research_dag")
CATALOG_DAG = "metadata_ingest_dag"
PIPELINE_ACTIVE_DAGS = (PIPELINE_DAG, *PIPELINE_STAGE_DAGS.values(), *PIPELINE_DOWNSTREAM_DAGS, CATALOG_DAG)
PROMOTION_MODELS = ("m1", "m2", "m4")
# The models research waits for on a base run: the promotion models it compares and m6 (Fixed effects), whose seen hospitals its seen-only comparison scores.
# A passed training run of each starts research, and research and promotion wait until all of them passed on the base. They are also the drift training
# group: they start together, on the HAI types that every model of the base trains (type_verdicts).
RESEARCH_MODELS = (*PROMOTION_MODELS, "m6")
MEDIATION_MODELS = ("m2",)
OFFLINE_ACTIONS = ("guard", "fit", "mediation", "hac_validate", "smoke")
WRITER_ACTIONS = ("log_run", "promotion_check", "promote", "research")
TEMPLATES = ("training_job", "training_mlflow", "training_extract")
ACTION_SECONDS = {
    "extract": 1800,
    "version_extract": 900,
    "fit": 10800,
    "mediation": 3000,
    "hac_validate": 1800,
    "log_run": 900,
    "promotion_check": 900,
    "promote": 900,
    "research": 1800,
}
# Why a type trains without a drift record: it has no Production model, or the baseline phase of its Production model's own drift task found that the model
# trained on another feature schema or has no features.
NO_PRODUCTION_MODEL = "no_production_model"
TRAIN_WITHOUT_CHECK = (NO_PRODUCTION_MODEL, "feature_schema_changed", "no_features")
# Why a model's drift task says nothing about a type: the type's Production model is another model, whose own drift task judges it.
JUDGED_BY_ANOTHER_MODEL = "production_model_of_another_model"


class GateRefused(ValueError):
    """The records do not support a drift gate decision; the message names what is wrong."""


class TypeVerdict(NamedTuple):
    """Whether the models of a base train a type, why, and the judge: the model whose drift task says so (None: the type has no Production model)."""

    train: bool
    reason: str
    judge: str | None


def require_production_models(model: str, baseline: Mapping[str, Any], records: Mapping[str, Mapping[str, Any]]) -> None:
    """Refuse a baseline record that does not name the model of each type's Production version (``production``, by type), or that names one which contradicts
    what the record says of the type: the judge of the type would be unknown. A type with no Production model names none, and a refused type may name none,
    because its baseline can be refused before its manifest was read."""
    production, unmonitored = baseline.get("production"), baseline["unmonitored"]
    if not isinstance(production, dict):
        raise GateRefused("it names no Production models (production), as a marker that was written before drift decided training: use a new base run")
    if extra := sorted(set(production) - {*baseline["monitored"], *unmonitored}):
        raise GateRefused(f"the baseline record names a Production model of {', '.join(map(str, extra))} and does not judge the type")
    for hai_type in (*baseline["monitored"], *unmonitored):
        found, reason = production.get(hai_type), unmonitored.get(hai_type)
        if reason == NO_PRODUCTION_MODEL:
            fits = found is None
        elif reason == JUDGED_BY_ANOTHER_MODEL:
            fits = found in MODELS and found != model
        else:
            fits = found == model or (found is None and reason is None and records[hai_type].get("status") == "refused")
        if not fits:
            raise GateRefused(
                f"the baseline record names {model_text(found)} as the Production model of {hai_type}, which contradicts what it says of the type"
            )


def decide_drift_gate(model: str, baseline: Mapping[str, Any], records: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """Return the drift gate decision of ``model`` from the baseline phase's record (``monitored`` types, ``unmonitored`` types with their reasons and the
    model of each type's ``production`` version) and the drift record of each monitored type. The drift task writes it into its marker and the drift DAG
    recomputes it from the same records. It judges the types whose Production model is ``model`` and those with no Production model; it does not train a type
    of another model's, which that model's own gate judges (``type_verdicts``)."""
    if model not in MODELS:
        raise GateRefused(f"{model} is not one of {model_choices()}")
    monitored, unmonitored = list(baseline["monitored"]), dict(baseline["unmonitored"])
    if set(monitored) & set(unmonitored) or any(hai_type not in HAI_TYPES for hai_type in (*monitored, *unmonitored)):
        raise GateRefused("the baseline record names a type twice or an unknown type")
    decisions: dict[str, dict[str, Any]] = {}
    for hai_type, reason in sorted(unmonitored.items()):
        if reason not in (*TRAIN_WITHOUT_CHECK, JUDGED_BY_ANOTHER_MODEL):
            raise GateRefused(f"{hai_type} was not monitored for the reason {reason}, which does not allow a decision")
        decisions[hai_type] = {"train": reason != JUDGED_BY_ANOTHER_MODEL, "reason": reason}
    for hai_type in sorted(monitored):
        record = records.get(hai_type)
        if record is None or not isinstance(record.get("triggered"), bool):
            raise GateRefused(f"{hai_type} is monitored and has no drift record with a triggered flag")
        if record["triggered"]:
            decisions[hai_type] = {"train": True, "reason": "drifted"}
        else:
            decisions[hai_type] = {"train": False, "reason": str(record.get("skip_reason") or "not_drifted")}
    require_production_models(model, baseline, records)
    train = [hai_type for hai_type in HAI_TYPES if decisions.get(hai_type, {}).get("train")]
    skipped = {hai_type: item["reason"] for hai_type, item in sorted(decisions.items()) if not item["train"]}
    return {
        "schema": 2,
        "kind": "drift_gate",
        "model": model,
        "decisions": decisions,
        "train_types": train,
        "train": bool(train),
        "skip_reasons": {} if train else skipped,
    }


def type_verdicts(model: str, markers: Mapping[str, Mapping[str, Any]]) -> dict[str, TypeVerdict]:
    """The one list of types that every model of a base trains, as the drift run of ``model`` reads it: a verdict for each HAI type. ``markers`` holds, by
    model, the checked ``production`` and ``gate`` of this run's marker and of the marker of every other model that it names as a Production model. A type's
    judge is its Production model, and the verdict is the decision of the judge's own gate. A type with no Production model trains. A type that a marker does
    not judge, a judge without a marker and a judge whose own marker does not name it as the type's Production model are refused by name, so nothing that is
    absent reads as no drift."""
    verdicts: dict[str, TypeVerdict] = {}
    for hai_type in HAI_TYPES:
        judge = markers[model]["production"].get(hai_type, model)
        if judge not in markers:
            raise GateRefused(f"the drift record of {hai_type}'s Production model {model_text(judge)} was not read")
        decision = markers[judge]["gate"]["decisions"].get(hai_type)
        if decision is None:
            raise GateRefused(f"the drift run of {model_label(judge)} does not judge {hai_type}")
        if judge != model and markers[judge]["production"].get(hai_type) != judge:
            raise GateRefused(
                f"the drift run of {model_label(model)} found {model_label(judge)} as the Production model of {hai_type}, and the drift run of "
                f"{model_label(judge)} did not: the Production version changed between the two checks"
            )
        verdicts[hai_type] = TypeVerdict(decision["train"], decision["reason"], None if decision["reason"] == NO_PRODUCTION_MODEL else judge)
    return verdicts


TRAINING_STEPS = (
    "acquire_run",
    "snapshot_training",
    "guard",
    "catalog_up",
    "extract",
    "version_extract",
    "fit",
    "mediation",
    "hac_validate",
    "log_run",
    "promotion_check",
    "run_record",
)
PROMOTION_STEPS = ("acquire_run", "snapshot_training", "promote", "run_record")
PREREQUISITES = {
    "guard": (),
    "extract": ("guard",),
    "version_extract": ("extract",),
    "fit": ("extract", "version_extract"),
    "mediation": ("extract", "version_extract", "fit"),
    "hac_validate": ("extract", "fit", "mediation"),
    "log_run": ("extract", "version_extract", "fit", "mediation", "hac_validate"),
    "promotion_check": ("extract", "version_extract", "fit", "log_run"),
    "promote": (),
    "research": (),
    "smoke": (),
}

INPUT_STEPS = {**PREREQUISITES, "mediation": ("extract",), "hac_validate": ("extract", "fit")}


def train_steps(model: str) -> tuple[str, ...]:
    """The data actions of one model's training phase, in order: the mediation belongs to m2 and the promotion check to the promotion-eligible models."""
    steps = ("version_extract", "fit", *(("mediation",) if model in MEDIATION_MODELS else ()), "hac_validate", "log_run")
    return (*steps, *(("promotion_check",) if model in PROMOTION_MODELS else ()))


def prerequisites_for(action: str, model: str) -> tuple[str, ...]:
    """The steps an action needs, without the mediation for a model that has none."""
    return tuple(step for step in PREREQUISITES[action] if step in ("guard", "extract") or step in train_steps(model))


MAC_LANES = ("local",)
JOB_LANES = ("local", "aws")
# A DAG step launches its job on AWS through the direct ECS launch library, where the MLflow lane is aws. mlflow=local is refused by name, never converted.
LAUNCH_LANES = ("aws",)


def _population_and_types(raw: Mapping[str, Any]) -> None:
    """Require the population and the distinct HAI types that training and research parameters share."""
    if raw["population"] not in ("primary", "sensitivity"):
        raise ValueError("population must be primary or sensitivity")
    types = raw["hai_types"]
    if not isinstance(types, list) or not types or any(not isinstance(item, str) or item not in HAI_TYPES for item in types) or len(set(types)) != len(types):
        raise ValueError("hai_types must contain distinct supported HAI types")


def parameters_for(dag_id: str, raw: Mapping[str, Any], lanes: tuple[str, ...] = MAC_LANES) -> dict[str, Any]:
    """Validate a complete closed parameter set. The Mac route accepts the local MLflow lane only, a job accepts the lanes its caller names (``JOB_LANES``)."""
    if dag_id == "training_dag":
        expected = {"features_run", "population", "hai_types", "trigger", "mlflow", "model"}
        if set(raw) != expected:
            raise ValueError("training parameters must name the publication, population, HAI types, trigger, MLflow lane and model")
        if not isinstance(raw["model"], str) or raw["model"] not in MODELS:
            raise ValueError(f"model must be one of {model_choices()}")
        if raw["features_run"] != "latest" and not isinstance(raw["features_run"], str) or not re.fullmatch(f"latest|{SET_RUN}", str(raw["features_run"])):
            raise ValueError("features_run must be latest or the run ID of a model set's features run")
        _population_and_types(raw)
        if not isinstance(raw["trigger"], str) or not re.fullmatch(f"manual|drift:{DRIFT_RUN}", raw["trigger"]):
            raise ValueError("trigger must be manual or name a drift run")
    elif dag_id == "research_dag":
        if set(raw) - {"research_attempt"} != {"base_run", "population", "hai_types", "mlflow"}:
            raise ValueError("research parameters must name the base run, population, HAI types and MLflow lane, and may name a research attempt")
        if not isinstance(raw["base_run"], str) or not re.fullmatch(BASE_RUN, raw["base_run"]):
            raise ValueError("base_run must be the run ID of a features base run")
        if "research_attempt" in raw:
            # Attempt 1 is the default and is left out, so a base has one spelling of its first research run.
            try:
                if research_attempt_of(raw["research_attempt"]) == 1:
                    raise ValueError("attempt 1 is the default")
            except ValueError as error:
                raise ValueError(f"research_attempt is left out for attempt 1 or names a later attempt ({error})") from None
        _population_and_types(raw)
    elif dag_id == "model_promotion_dag":
        if set(raw) != {"hai_type", "model_version", "promotion_mode", "mlflow"}:
            raise ValueError("promotion parameters must name the HAI type, version, mode and MLflow lane")
        if raw["hai_type"] not in HAI_TYPES or raw["promotion_mode"] not in ("promote", "rollback"):
            raise ValueError("promotion type or mode is unsupported")
        if not isinstance(raw["model_version"], str) or not re.fullmatch(r"[1-9][0-9]{0,18}", raw["model_version"]):
            raise ValueError("model_version must be a positive version string")
    else:
        raise ValueError("training parameters belong only to the training and promotion DAGs")
    if raw["mlflow"] == "local" and lanes == LAUNCH_LANES:
        raise ValueError("mlflow=local is the Mac route's lane. A DAG step launches its job on AWS through the launch library: name mlflow=aws")
    if raw["mlflow"] == "aws" and "aws" not in lanes:
        raise ValueError("mlflow=aws is not built on the Mac route. It runs only as an AWS task. Use mlflow=local")
    if raw["mlflow"] not in lanes:
        raise ValueError(f"mlflow must be {' or '.join(lanes)}")
    return sorted_types(raw)


SCOPE_KEYS = ("population", "hai_types", "mlflow", "base_run", "features_run")


def sorted_types(parameters: Mapping[str, Any]) -> dict[str, Any]:
    """The parameters with their HAI types sorted, so one set of types gives one request identity and one request hash whatever order a caller named."""
    found = dict(parameters)
    types = found.get("hai_types")
    if isinstance(types, list) and all(isinstance(item, str) for item in types):
        found["hai_types"] = sorted(types)
    return found


def request_scope(parameters: Mapping[str, Any], base_run: str | None = None) -> dict[str, Any] | None:
    """The canonical scope of a training or research request, which a launch claim records and the research readiness check and the drift decision compare
    whole: the population, the MLflow lane, the sorted HAI types, the base run and the features run. A training request names its features run, and its base
    run is ``base_run``: for a launch claim the base run that publication recorded (``promotion_chain.publication_base``), for a wanted scope the base run
    the request is for, never one parsed from the features run ID (none for ``latest``). A research request names its base run and no features run. None for
    parameters that name no population, types and lane."""
    if not all(name in parameters for name in ("population", "hai_types", "mlflow")):
        return None
    found = sorted_types(parameters)
    features = found.get("features_run")
    base = base_run if "features_run" in found else found.get("base_run")
    return {"population": found["population"], "hai_types": found["hai_types"], "mlflow": found["mlflow"], "base_run": base, "features_run": features}


def trained_scope(research: Mapping[str, Any], model: str) -> dict[str, Any] | None:
    """The scope that the passed training launch of ``model`` must record for the research request ``research``: the request's population, types and lane, on
    the features run of the model's set on the request's base run."""
    features = model_features_run_id(str(research["base_run"]), model)
    return request_scope({name: research[name] for name in ("population", "hai_types", "mlflow")} | {"features_run": features}, str(research["base_run"]))


# The settings a drift decision of the group reserves for each training run (``reservation_scope``): the model and the request scope.
RESERVATION_KEYS = ("model", *SCOPE_KEYS)


def reservation_scope(parameters: Mapping[str, Any], base_run: str | None) -> dict[str, Any]:
    """The settings that a reservation of a training run binds, and that its launch and a manual start must equal: the model and the request scope
    (``request_scope``) on the base run ``base_run``."""
    return {"model": str(parameters["model"]), **(request_scope(parameters, base_run) or {})}


def setting_differences(found: Any, wanted: Mapping[str, Any], keys: Sequence[str] = RESERVATION_KEYS) -> list[str]:
    """The names of the settings in which a stored scope ``found`` differs from ``wanted``, for a message that names settings and never their values. Both
    sides take one form first (``sorted_types``), so the same HAI types in another order on either side are the same setting: every comparison of a stored
    scope with a wanted one goes through this. A stored setting this code does not know is named only as such."""
    if not isinstance(found, dict):
        return ["every setting (the stored scope is not a record of settings)"]
    stored, asked = sorted_types(found), sorted_types(wanted)
    names = [name for name in keys if stored.get(name) != asked.get(name)]
    return names + (["a setting this code does not know"] if set(stored) - set(keys) else [])


def group_training_run(run_id: str, parameters: Mapping[str, Any]) -> bool:
    """Whether ``run_id`` is the training run of a drift training group model on a base run, the run that research readiness reads: the run ID derived from
    the model set's features run that the parameters name. Only a drift decision of the group reserves and starts such a run."""
    features, model = parameters.get("features_run"), parameters.get("model")
    if model not in RESEARCH_MODELS or not isinstance(features, str) or features == "latest":
        return False
    try:
        return run_id == trained_run_id(base_run_of(features), str(model))
    except ValueError:
        return False


def training_chain_problem(run_id: str, parameters: Mapping[str, Any]) -> str | None:
    """Why a training request's run ID is not the training run of the features run its parameters name, or None. The drift run of a model set's features run
    derives the training run: a manual start is the training run of the set's first drift run (so the run carries the set's hex, model and attempt), a drift
    start the training run of the drift run it names, which must be a drift check of that set. A request for ``latest`` names no features run and passes here:
    under the run ID of ``trained_run_id`` research readiness refuses its launch, whose claim names no such features run, and under another run ID the
    research action does not take its run."""
    features, model, trigger = parameters["features_run"], str(parameters["model"]), str(parameters["trigger"])
    if features == "latest":
        return None
    if run_id_parts(features).qualifier != MODEL_NAMES[model]:
        return f"the features run {features} is not a run of the set of {model_text(model)}"
    drift = trigger.removeprefix("drift:") if trigger.startswith("drift:") else model_drift_run_id(features)
    own, checked = run_id_parts(features).attempt, run_id_parts(drift).attempt
    if checked < own or model_drift_run_id(features, checked) != drift:
        return f"the trigger names the drift run {drift}, which is not a drift check of the features run {features}"
    expected = model_training_run_id(drift, model)
    if run_id == expected:
        return None
    named = run_id if re.fullmatch(RUN_ID, run_id) else "named"
    return (
        f"the run {named} is not the training run of the features run {features}, which is {expected}: name the base run (trigger_dag --base-run), so the run "
        "and its features run come from one base"
    )


CHAIN_PARAMETER_KEYS = {
    "canary_check": {"research_run", "hai_type", "mlflow"},
    "owner_notice": {"research_run", "hai_type", "outcome", "mlflow"},
}
PROMOTION_OUTCOMES = ("promoted", "promoted_not_rolled_out", "promotion_unfinished", "promotion_failed", "held", "held_canary_not_ended")
NOTICE_KINDS = ("notice", "notice_final")  # the owner notice of a chain that can still change, and the last one, of a chain that has ended
# How often the task ``close`` of ``research_dag`` runs again while a promotion chain has not ended, and how far apart. Together the retries cover the longest
# life of a canary (``canary_ttl_hours`` of the job table), after which a check that never ran holds the challenger.
CLOSE_RETRIES, CLOSE_RETRY_DELAY = 6, timedelta(minutes=20)
SERVE_MODES = ("canary", "stable")
STABLE_DEPLOY_TASK = "stable_deploy"  # the task of ``model_promotion_dag`` that deploys the version the Production alias names


def research_challenger(document: Mapping[str, Any]) -> dict[str, Any] | None:
    """The challenger that a research record names, or None for a type without one: the research action stores that as a null in the field ``challenger``
    of the object ``promotion``. Every other record is refused: a ``promotion`` that is no object or lacks the field, and a challenger that is not a
    promotable model with a version. The text of the refusal follows the name of the record."""
    promotion = document.get("promotion")
    if not isinstance(promotion, dict) or "challenger" not in promotion:
        raise ValueError("names no promotion object with a challenger field")
    challenger = promotion["challenger"]
    if challenger is None:
        return None
    version = challenger.get("version") if isinstance(challenger, dict) else None
    if not isinstance(challenger, dict) or challenger.get("model") not in PROMOTION_MODELS or not isinstance(version, str) or not version:
        raise ValueError("names a challenger that is not a promotable model and version")
    return challenger


def notice_receipt(kind: str, document: Mapping[str, Any]) -> tuple[str, bool]:
    """The outcome in the stored receipt of a notice of ``kind`` and whether that notice was the last one of its chain. A malformed receipt is refused.

    A receipt of schema 1 holds no ``final``. It is the first notice of its chain, and the last one too when its outcome is promoted or held."""
    schema, outcome, final = document.get("schema"), document.get("outcome"), document.get("final")
    if outcome not in PROMOTION_OUTCOMES:
        raise ValueError("names no outcome of a chain")
    if type(schema) is not int or schema not in (1, 2):
        raise ValueError("has another schema than 1 or 2")
    if schema == 1:
        if kind != "notice" or "final" in document:
            raise ValueError("is of schema 1, which only the first notice of a chain has, and it holds no final")
        return str(outcome), outcome in ("promoted", "held")
    if final is not (kind == "notice_final"):
        raise ValueError(f"does not say whether it is the last notice as a receipt of {kind} does")
    return str(outcome), bool(final)


def serving_parameters_for(raw: Any) -> dict[str, str]:
    """Validate the closed request that asks the serve family to deploy: the infection type and the mode, and nothing else.

    The request names no version and no share. The serve preflight derives the candidate version of a canary from the type's research record, the canary share
    comes from the job table, and the stable version is the Production alias, which the serve job reads. So no caller can deploy any other version.
    """
    if not isinstance(raw, Mapping) or set(raw) != {"hai_type", "deploy_mode"}:
        raise ValueError("a serving request names the HAI type and the mode and nothing else: the version and the share are derived")
    if raw["hai_type"] not in HAI_TYPES or raw["deploy_mode"] not in SERVE_MODES:
        raise ValueError(f"the HAI type is unsupported or the mode is not one of {', '.join(SERVE_MODES)}")
    return {"hai_type": raw["hai_type"], "deploy_mode": raw["deploy_mode"]}


def chain_parameters_for(step: str, raw: Mapping[str, Any], lanes: tuple[str, ...] = LAUNCH_LANES) -> dict[str, Any]:
    """Validate the closed parameter set of a launching step of the promotion chain that research_dag runs after its research task.

    ``canary_check`` and ``owner_notice`` name the research run, the infection type and (for the notice) the outcome. ``promote`` is the promotion of one
    version, as ``model_promotion_dag`` takes it, and the chain never rolls back. Every step runs on AWS, so the MLflow lane is aws.
    """
    if step == "promote":
        checked = parameters_for("model_promotion_dag", raw, lanes)
        if checked["promotion_mode"] != "promote":
            raise ValueError("the promotion chain only promotes")
        return checked
    if step not in CHAIN_PARAMETER_KEYS:
        raise ValueError("chain parameters belong only to the canary check, the promotion and the owner notice")
    if set(raw) != CHAIN_PARAMETER_KEYS[step]:
        raise ValueError(f"{step} parameters must name {', '.join(sorted(CHAIN_PARAMETER_KEYS[step]))}")
    if not isinstance(raw["research_run"], str) or not re.fullmatch(RESEARCH_RUN, raw["research_run"]):
        raise ValueError("research_run must be a research run ID")
    if raw["hai_type"] not in HAI_TYPES:
        raise ValueError("hai_type must be a supported HAI type")
    if step == "owner_notice" and raw["outcome"] not in PROMOTION_OUTCOMES:
        raise ValueError(f"outcome must be one of {', '.join(PROMOTION_OUTCOMES)}")
    if raw["mlflow"] != "aws" or "aws" not in lanes:
        raise ValueError("every step of the promotion chain runs on AWS: name mlflow=aws")
    return dict(raw)


RELEASE_KEYS = frozenset({"hai_type", "model", "features_run"})


def release_parameters_for(raw: Mapping[str, Any]) -> dict[str, str]:
    """Validate the closed parameters of the release step of the promotion chain: the infection type, the promotable model of its challenger and the ID of the
    features run that model trained on. The release phase of the features family releases that run's held online load (``scripts.features.online_release``)
    and nothing else, so the request has no mode, no lane and no other run."""
    if not isinstance(raw, Mapping) or set(raw) != RELEASE_KEYS:
        raise ValueError(f"release parameters must name {', '.join(sorted(RELEASE_KEYS))} and nothing else")
    if raw["hai_type"] not in HAI_TYPES:
        raise ValueError("hai_type must be a supported HAI type")
    if raw["model"] not in PROMOTION_MODELS:
        raise ValueError(f"model must be one of {model_choices(PROMOTION_MODELS)}")
    if not isinstance(raw["features_run"], str) or not re.fullmatch(SET_RUN, raw["features_run"]):
        raise ValueError("features_run must be the ID of a model set's features run")
    return {name: str(raw[name]) for name in sorted(RELEASE_KEYS)}


def research_requests(model: str, training_run: str, base_run: str, population: str, hai_types: Sequence[str], mlflow: str) -> list[dict[str, Any]]:
    """The one request for ``research_dag`` that a finished training run of ``model`` makes, or none.

    Only the models research waits for (``RESEARCH_MODELS``: m1, m2, m4 and m6) start it, and only a run that names its base run can say which base to
    research. The research run derives from the base run, so the triggers of the four models name one research job run; each trigger has its own Airflow run
    (``research_dag_run_id``), so the last model's trigger is not dropped as a repeat of the first model's.
    """
    if model not in RESEARCH_MODELS or not base_run:
        return []
    research = {"base_run": base_run, "population": population, "hai_types": list(hai_types), "mlflow": mlflow}
    return [
        {
            "trigger_run_id": research_dag_run_id(training_run),
            "conf": {"run_id": research_run_id(base_run), "mode": "real", **parameters_for("research_dag", research, LAUNCH_LANES)},
        }
    ]


# The parameters of each DAG's form that have a default, with the default. A run that a person started by hand names only the values that differ from these, and
# Airflow stores what was named, so the first DAG compares a run that exists with the run it would have created through these defaults
# (``dag_runtime.conf_problem``). A case reads every DAG file and keeps this table equal to the forms.
DAG_PARAM_DEFAULTS: dict[str, dict[str, Any]] = {
    "ingestion_dag": {"mode": "real", "run_kind": "bootstrap", "capture_root": "raw/"},
    "bronze_dag": {"mode": "real"},
    "silver_transform_dag": {"mode": "real"},
    "gold_transform_dag": {"mode": "real"},
    "features_base_dag": {"mode": "real"},
    **{dag: {"mode": "real"} for dag in FEATURE_DAGS},
    "drift_monitoring_dag": {"mode": "real", "mlflow": "aws", "drift_attempt": 1},
    "training_dag": {
        "mode": "real",
        "features_run": "latest",
        "population": "primary",
        "hai_types": list(HAI_TYPES),
        "trigger": "manual",
        "mlflow": "aws",
        "base_run": "",
    },
    "research_dag": {"mode": "real", "population": "primary", "hai_types": list(HAI_TYPES), "mlflow": "aws", "research_attempt": 1},
    CATALOG_DAG: {"mode": "real"},
    PIPELINE_DAG: {"mode": "real", "start_from": PIPELINE_STAGES[0], "run_kind": "bootstrap", "capture_root": "raw/"},
}


def route_run_conf(step: str, base_run: str, model: str) -> tuple[dict[str, Any], tuple[str, ...]]:
    """The settings of the run of one step of a model's route that the DAG before it creates, and the names of the settings that the DAG chooses from data the
    first DAG does not read (the types the drift gate trains, which the research request repeats). Every other setting is fixed by the base run and the model:
    the run ID, the mode, the run it reads, the MLflow lane and, for research, the population (``primary``, as the training run's) and the attempt (1, which a
    form leaves out, so the form's default is compared). The first DAG refuses a route run started with another value of a fixed setting."""
    features = model_features_run_id(base_run, model)
    drift = model_drift_run_id(features)
    training = model_training_run_id(drift, model)
    if step == "features":
        return {"run_id": features, "mode": "real", "base_snapshot_run": base_run}, ()
    if step == "drift":
        return {"run_id": drift, "mode": "real", "mlflow": "aws", "model": model, "features_run": features}, ()
    if step == "training":
        fixed = {"run_id": training, "mode": "real", "features_run": features, "population": "primary", "trigger": f"drift:{drift}", "mlflow": "aws"}
        return {**fixed, "model": model, "base_run": base_run}, ("hai_types",)
    if step == "research":
        (request,) = research_requests(model, training, base_run, "primary", HAI_TYPES, "aws")
        return {**{name: request["conf"][name] for name in ("run_id", "mode", "base_run", "population", "mlflow")}, "research_attempt": 1}, ("hai_types",)
    raise ValueError(f"{step} is not a step of a model's route")


def action_environment(template: str, action: str, mode: str) -> str:
    """Return the fixed credential kind for an allowed template action."""
    if mode not in ("fixture", "real"):
        raise ValueError("training supports fixture and real modes only")
    if template == "training_job" and action in OFFLINE_ACTIONS:
        return "offline"
    if template == "training_job" and action == "version_extract":
        return "offline" if mode == "fixture" else "dvc_write"
    if template == "training_mlflow" and action in WRITER_ACTIONS:
        return "mlflow"
    if template == "training_extract" and action == "extract":
        return "offline" if mode == "fixture" else "lakehouse_read"
    raise ValueError("training action is not allowed by this template")
