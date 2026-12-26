"""Compare the models of one base run and promote what passes: research, then the canary check, the promotion and the owner notice of each type's challenger.

``training_dag`` starts this DAG after each training run of m1 (OLS baseline), m2 (Elastic Net), m4 (Gradient boosting) or m6 (Fixed effects) on a base run,
with the run ID derived from the base run. Research compares the three promotion models and also scores them on the hospitals the fixed-effects model saw, so
the DAG ends skipped until all four models have passed training launches on that base, and whichever passes last starts the research. Research compares the
four on one scope, read from the launch store, never from Airflow run settings: each training launch's claim records the scope it trained (the population, the
MLflow lane, the sorted HAI types, the base run and the features run), and each model must have trained the features run of its set on the requested base.
When the claim of any of the four records another scope than the request (one model started by hand for other types or on another base's features), or none,
the readiness check fails by name (``research_scope_differs``) and neither research nor promotion starts for the base. When the four launches agree with each
other and only the request differs, the message says to correct the request. The request sorts its HAI types, so two requests that name the same types in
another order are one research job. Then one research task
launches in the promote family and the chain task runs, for each infection type with a challenger, the canary check, the promotion, the release of the model
set's held online load and the rollout. The close task follows it, also after a failure or a kill: it ends the canary of a type that was not promoted and
sends the owner notice (``orchestration/promotion_chain.py``). While a promotion has not ended, the close task runs again by itself, up to six times with 20
minutes between, and goes on with it, so nobody has to do anything for the last notice. No step needs the owner's approval. A second run for the same base
joins the launches of the first and starts nothing again. A run whose research failed does not start again: its launch is terminal, so the
form's ``research_attempt`` starts the same base's research as a run of its own.

Accepted trade-off (owner rule 36, Dec 10 2026): research and promotion wait for m6 (Fixed effects). The fixed-effects model trains with
m1 (OLS baseline), m2 (Elastic Net) and m4 (Gradient boosting) as one drift training group on the union of the types their gates pick (owner rule 38), so
a base has no passed run of it when no gate of the group picks a type or its training run fails. Research and promotion then do not start for the base and
its DAG runs end skipped.
"""

from __future__ import annotations

from airflow.sdk import DAG, Param

from orchestration.dag_runtime import build_research_tasks
from orchestration.training_contract import BASE_RUN, HAI_TYPES, PROMOTION_MODELS, RESEARCH_MODELS, RESEARCH_RUN, model_choices

with DAG(
    dag_id="research_dag",
    doc_md=f"{__doc__}\n\nModels compared: {model_choices(PROMOTION_MODELS)}. Models research waits for: {model_choices(RESEARCH_MODELS)}.",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["training", "promotion"],
    params={
        # The research run ID, derived from the base run and the attempt (orchestration.training_contract.research_run_id); a hand start names its own.
        "run_id": Param(type="string", pattern=f"^{RESEARCH_RUN}$"),
        "mode": Param("real", type="string", enum=["real"]),
        # The base run whose models research compares: no default, so a form trigger must name it.
        "base_run": Param(type="string", pattern=f"^{BASE_RUN}$"),
        "population": Param("primary", type="string", enum=["primary", "sensitivity"]),
        "hai_types": Param(list(HAI_TYPES), type="array", minItems=1, maxItems=6, uniqueItems=True, items={"enum": list(HAI_TYPES)}),
        "mlflow": Param("aws", type="string", enum=["local", "aws"]),
        # The attempt of the base's research: 1 is the run every base has. The launch of a run is terminal once it ended, so research that failed starts
        # again as attempt 2 or later, with the run ID that the attempt derives (orchestration.training_contract.research_run_id) and its own chain.
        "research_attempt": Param(1, type="integer", minimum=1, maximum=99),
    },
    default_args={"retries": 0},
) as dag:
    build_research_tasks()
