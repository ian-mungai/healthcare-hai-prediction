-- Fails for a control bridge seed row with a measure key that has no row in the published bridge_measure_control: the row of its own seed, control and
-- vintage range, on the measure of its fact, key and value column, once per edition that overlaps the range. A measure that dim_measure lacks fails too.
-- The seeds are the wanted membership, so a control that only a recipe of the features holds is no failure here. The features build runs this test on the
-- published gold it reads: gold that an older version of the code published lacks the rows of a newer control.
{%- set bridge_seeds = [
    'registry_measure_sources_bridge',
    'cost_report_measures_bridge',
    'impact_measures_bridge',
    'mup_measures_bridge',
    'occmix_measures_bridge',
    'validation_measures_bridge',
    'hai_outcome_measures_bridge',
    'hhs_onc_measures_bridge',
    'ownership_measures_bridge',
    'county_health_measures_bridge',
    'acs_svi_measures_bridge',
    'income_labor_measures_bridge',
    'geography_measures_bridge',
    'mmd_conditions_bridge',
    'shortage_measures_bridge',
] %}

with

seed_rows as (
    {%- for bridge_seed in bridge_seeds %}
    select
        fact,
        measure_key,
        value_column,
        measure_control,
        source_seed,
        coalesce(vintage_start, '') as vintage_start,
        coalesce(vintage_end, '') as vintage_end
    from {{ ref(bridge_seed) }}
    where nullif(measure_key, '') is not null
    {%- if not loop.last %}
    union all
    {%- endif %}
    {%- endfor %}
),

wanted as (
    select
        seed_rows.*,
        measures.measure_sk
    from seed_rows
    left join {{ ref('dim_measure') }} as measures
        on
            seed_rows.fact = measures.fact
            and seed_rows.measure_key = measures.measure_key
            and seed_rows.value_column = measures.value_column
            and (
                measures.edition_start is null
                or (
                    (seed_rows.vintage_start = '' or left(measures.edition_end, 4) >= seed_rows.vintage_start)
                    and (seed_rows.vintage_end = '' or left(measures.edition_start, 4) <= seed_rows.vintage_end)
                )
            )
)

select
    wanted.source_seed,
    wanted.measure_control,
    wanted.fact,
    wanted.measure_key,
    wanted.value_column,
    wanted.vintage_start,
    wanted.vintage_end
from wanted
left join {{ ref('bridge_measure_control') }} as published
    on
        wanted.measure_sk = published.measure_sk
        and wanted.measure_control = published.measure_control
        and wanted.source_seed = published.source_seed
        and wanted.vintage_start = coalesce(published.vintage_start, '')
        and wanted.vintage_end = coalesce(published.vintage_end, '')
where published.measure_sk is null
