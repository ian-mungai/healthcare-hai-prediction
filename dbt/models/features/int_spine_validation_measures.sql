-- One row per spine hospital-window and validation control and measure (HAC and VBP program years, HRRP, unplanned visits
-- and 30-day mortality windows): the published period that matches the HAI window itself, because these outcomes are
-- compared with it, never used to predict it. Kept apart from every predictor table (alignment step AL5, failure modes
-- 597 to 603, plans/alignment_20261008/failure_modes_al5.md).
-- PSI-90 and PSI-13 instead use the latest period ending strictly before the window start.
{{ config(materialized='table') }}

with

spine as (
    select
        ccn,
        window_year,
        window_start,
        spine_key,
        is_primary_population,
        is_sensitivity_population,
        is_connecticut,
        is_maryland,
        make_date(window_year, 12, 31) as window_end
    from {{ ref('int_hospital_spine') }}
),

controls as (
    -- One row per validation control and measure of the gold control bridge; a closed or retired control with no measure stays in
    -- dim_registry_control only, as in gold. A program control's measure is the published field, the gold column name without its
    -- _published or _number suffix, so it matches int_validation_program_values.field.
    select
        bridge.measure_control,
        measure.fact,
        control.review_decision,
        case
            when measure.fact in ('fct_hac_program_year', 'fct_vbp_program_year')
                then regexp_replace(measure.measure_key, '_(published|number)$', '')
            else measure.measure_key
        end as measure
    from {{ ref('feature_bridge_validation_measures') }} as bridge
    inner join {{ ref('dim_measure') }} as measure on bridge.measure_sk = measure.measure_sk
    inner join {{ ref('dim_registry_control') }} as control on bridge.registry_control_sk = control.registry_control_sk
),

program_periods as (
    -- The HAI measure period HAC publishes for each fiscal year; VBP years use the same mapping [598].
    -- Silver types the published MM/DD/YYYY dates (the text stays in the _text columns); one period per fiscal year on real data.
    select
        fiscal_year,
        min(hai_measures_start_date) as period_start,
        max(hai_measures_end_date) as period_end
    from {{ ref('fct_hac_program_year') }}
    where
        hai_measures_start_date is not null
        and hai_measures_end_date is not null
    group by fiscal_year
),

periods as (
    select
        windows.measure_control,
        windows.entity_id as ccn,
        windows.measure_id as measure,
        windows.window_start as period_start,
        windows.window_end as period_end,
        windows.value_text,
        windows.value_number,
        windows.footnote_text,
        windows.release_date,
        null::integer as fiscal_year
    from {{ ref('int_validation_measure_windows') }} as windows
    union all
    select
        program_values.measure_control,
        program_values.ccn,
        program_values.field as measure,
        program_periods.period_start,
        program_periods.period_end,
        program_values.value_text,
        program_values.value_number,
        null as footnote_text,
        program_values.release_date,
        program_values.fiscal_year
    from {{ ref('int_validation_program_values') }} as program_values
    inner join program_periods on program_values.fiscal_year = program_periods.fiscal_year
),

candidates as (
    -- The equal calendar-year window first, then the largest overlap, then the latest end [597].
    -- PSI-90 and PSI-13 instead take the latest period ending strictly before the window start.
    select
        periods.measure_control,
        periods.ccn,
        periods.measure,
        periods.period_start,
        periods.period_end,
        periods.value_text,
        periods.value_number,
        periods.footnote_text,
        periods.release_date,
        periods.fiscal_year,
        spine.spine_key,
        greatest(0, least(periods.period_end, spine.window_end) - greatest(periods.period_start, spine.window_start) + 1) as overlap_days,
        row_number() over (
            partition by spine.spine_key, periods.measure_control, periods.measure
            order by
                periods.period_start = spine.window_start and periods.period_end = spine.window_end desc,
                greatest(0, least(periods.period_end, spine.window_end) - greatest(periods.period_start, spine.window_start) + 1) desc,
                periods.period_end desc,
                periods.release_date desc,
                periods.period_start desc
        ) as match_rank
    from spine
    inner join periods
        on
            spine.ccn = periods.ccn
            and (
                (periods.measure in ('PSI_90', 'PSI_13') and spine.window_start > periods.period_end)
                or (
                    periods.measure not in ('PSI_90', 'PSI_13')
                    and spine.window_end >= periods.period_start
                    and spine.window_start <= periods.period_end
                )
            )
),

chosen as (
    select * from candidates
    where match_rank = 1
),

any_period as (
    select distinct
        measure_control,
        measure,
        ccn
    from periods
),

window_holds as (
    -- A held reviewed alias counts under the exact ID it would have entered as, before the prior-period rule; the hold record keeps
    -- the published ID. Each source table takes only its own model's aliases: the PSI IDs and OP-32.
    select
        holds.entity_id,
        holds.window_start,
        holds.window_end,
        coalesce(aliases.measure_id, holds.measure_id) as measure
    from {{ ref('fct_validation_window_hold') }} as holds
    left join {{ ref('measure_id_aliases') }} as aliases
        on
            holds.measure_id = aliases.published_measure_id
            and (
                (
                    holds.bronze_table = 'cms_cc_complications_and_deaths_hospital'
                    and aliases.source_model = 'int_cc_complications_deaths_windows'
                )
                or (
                    holds.bronze_table = 'cms_cc_unplanned_hospital_visits_hospital'
                    and aliases.source_model = 'int_cc_unplanned_visits_windows'
                )
            )
),

held as (
    -- Windows or program years staging held that overlap the HAI window [601].
    -- Held PSI-90 and PSI-13 windows instead end strictly before the HAI window starts.
    select distinct
        spine.spine_key,
        holds.measure
    from window_holds as holds
    inner join spine
        on
            holds.entity_id = spine.ccn
            and (
                (holds.measure in ('PSI_90', 'PSI_13') and holds.window_end < spine.window_start)
                or (
                    holds.measure not in ('PSI_90', 'PSI_13')
                    and holds.window_start <= spine.window_end
                    and holds.window_end >= spine.window_start
                )
            )
    union
    select distinct
        spine.spine_key,
        controls.measure
    from {{ ref('fct_validation_program_hold') }} as holds
    inner join program_periods on holds.fiscal_year = program_periods.fiscal_year
    inner join spine
        on
            holds.ccn = spine.ccn
            and program_periods.period_start <= spine.window_end
            and program_periods.period_end >= spine.window_start
    inner join controls on controls.fact in ('fct_hac_program_year', 'fct_vbp_program_year')
)

select
    spine.spine_key,
    spine.ccn,
    spine.window_year,
    spine.window_start,
    controls.measure_control,
    controls.measure,
    controls.fact,
    controls.review_decision,
    chosen.value_text,
    chosen.value_number,
    chosen.footnote_text,
    chosen.period_start,
    chosen.period_end,
    chosen.fiscal_year,
    chosen.release_date,
    chosen.overlap_days,
    spine.is_primary_population,
    spine.is_sensitivity_population,
    spine.is_connecticut,
    spine.is_maryland,
    case
        when chosen.spine_key is not null then 'aligned'
        when held.spine_key is not null then 'held_in_staging'
        when any_period.ccn is not null then 'no_matching_period'
        else 'not_in_source'
    end as alignment_status,
    spine.spine_key || ':' || controls.measure_control || ':' || controls.measure as alignment_key
from spine
cross join controls
left join chosen
    on
        spine.spine_key = chosen.spine_key
        and controls.measure_control = chosen.measure_control
        and controls.measure = chosen.measure
left join held
    on
        spine.spine_key = held.spine_key
        and controls.measure = held.measure
left join any_period
    on
        spine.ccn = any_period.ccn
        and controls.measure_control = any_period.measure_control
        and controls.measure = any_period.measure
