-- Each bridge row needs both keys. Open vintage bounds can be null.
-- Preserve duplicates until the grain check and compare the combined control set with the frozen controls.
-- The frozen controls are those of the 15 retired seeds. A control swapped for another fails here although the count stays the same.
with

frozen as (
    select measure_control
    from {{ ref('frozen_registry_controls') }}
    where is_carried
),

bridge_rows as (
    select * from {{ ref('feature_bridge_acs_svi_measures') }}
    union all
    select * from {{ ref('feature_bridge_cost_report_measures') }}
    union all
    select * from {{ ref('feature_bridge_county_health_measures') }}
    union all
    select * from {{ ref('feature_bridge_geography_measures') }}
    union all
    select * from {{ ref('feature_bridge_hai_outcome_measures') }}
    union all
    select * from {{ ref('feature_bridge_hhs_onc_measures') }}
    union all
    select * from {{ ref('feature_bridge_impact_measures') }}
    union all
    select * from {{ ref('feature_bridge_income_labor_measures') }}
    union all
    select * from {{ ref('feature_bridge_mmd_conditions') }}
    union all
    select * from {{ ref('feature_bridge_mup_measures') }}
    union all
    select * from {{ ref('feature_bridge_occmix_measures') }}
    union all
    select * from {{ ref('feature_bridge_ownership_measures') }}
    union all
    select * from {{ ref('feature_bridge_registry_measure_sources') }}
    union all
    select * from {{ ref('feature_bridge_shortage_measures') }}
    union all
    select * from {{ ref('feature_bridge_validation_measures') }}
),

lookup as (
    select measure_control from bridge_rows
    union
    select measure_control from {{ ref('cost_report_measures_recipe') }}
    union
    select measure_control from {{ ref('hhs_onc_measures_recipe') }}
    union
    select measure_control from {{ ref('impact_measures_recipe') }}
    union
    select measure_control from {{ ref('mmd_conditions_recipe') }}
    union
    select measure_control from {{ ref('mup_measures_recipe') }}
    union
    select measure_control from {{ ref('occmix_measures_recipe') }}
    union
    select measure_control from {{ ref('shortage_measures_recipe') }}
)

select
    'control in the bridge or a recipe is not frozen' as failure,
    measure_control as detail
from (
    select * from lookup
    except
    select * from frozen
) as lookup_without_frozen
union all
select
    'frozen control missing from the bridge and the recipes' as failure,
    measure_control as detail
from (
    select * from frozen
    except
    select * from lookup
) as frozen_without_lookup
union all
select
    'duplicate bridge grain or missing key' as failure,
    min(measure_control) as detail
from bridge_rows
group by measure_sk, registry_control_sk, vintage_start, vintage_end
having count(*) > 1 or measure_sk is null or registry_control_sk is null
