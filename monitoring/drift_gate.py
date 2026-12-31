"""The drift gate of one model: what its own drift task says of each HAI type, after its feature set is published.

A type is judged by the drift task of its Production model, and every model of the base trains the type or none does
(``orchestration.training_contract.type_verdicts``). The gate reads what the drift task already produced for the model: which types the baseline phase could
monitor, why it could not monitor the others, the model of each type's Production version (``baseline.fetch``) and the drift record of each monitored type. It
trains a type when

- the type has no Production model (``no_production_model``),
- its Production model is this model and trained on another feature schema (``feature_schema_changed``) or without features (``no_features``), or
- its drift record says ``triggered`` (at least half of the model's features drifted, the rule of ``config/monitoring/drift.json``).

Every other type records a skip with the reason: its Production model is another model, whose own gate judges it (``production_model_of_another_model``), it did
not drift, its check was skipped (no new window, or a current window under the minimum rows), or it was refused (a feature with no current values, or a
baseline that is absent or damaged). A refused type trains for no model and holds no other type back. The decision carries the types that this gate trains
and, when there are none, the reason for each skip.

The rule itself is ``orchestration.training_contract.decide_drift_gate``: the Airflow container mounts that module and not this package, and the
drift DAG recomputes the decision from the marker's records with it before it starts a training run.
"""

from orchestration.training_contract import TRAIN_WITHOUT_CHECK, GateRefused, decide_drift_gate

decide = decide_drift_gate

__all__ = ["TRAIN_WITHOUT_CHECK", "GateRefused", "decide"]
