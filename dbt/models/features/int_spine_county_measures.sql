-- One row per spine hospital-window and county control-field from PLACES, Medicare Geographic Variation, CDC WONDER, CMS
-- Mapping Medicare Disparities and the Rural-Urban Continuum Codes, through the spine's county (POS or filled): the latest data
-- year (or RUCC vintage) of the control-field that ends before the HAI window starts; no value when the source's latest one
-- does not hold the county, has no row for the field or suppresses its value. A PLACES data year published twice takes the latest
-- release; only all-state PLACES measure-years count; WONDER 2018 to 2020 come from the single-race database. Connecticut
-- hospitals match a source on their old county or their planning region (alignment step AL4a, failure modes 604 to 611 and
-- 631 to 633, plans/alignment_20261008/failure_modes_al4.md and failure_modes_fill.md).
{{ config(materialized='table') }}

with

spine as (
    select
        ccn,
        window_year,
        window_start,
        spine_key,
        county_fips,
        planning_region_fips,
        is_primary_population,
        is_sensitivity_population,
        is_connecticut,
        is_maryland
    from {{ ref('int_hospital_spine') }}
),

spine_geos as (
    -- Each window's county and, for Connecticut, its planning region, so the county joins stay equality joins [632].
    select
        spine_key,
        window_start,
        county_fips as geo_fips
    from spine
    where county_fips is not null
    union
    select
        spine_key,
        window_start,
        planning_region_fips as geo_fips
    from spine
    where planning_region_fips is not null
),

health_controls as (
    -- One row per county health control and component (a PLACES measure, a geographic-variation field or the WONDER rate) from the
    -- gold control bridge. The review decision comes from the registry control dimension.
    select distinct
        bridge.measure_control,
        measure.fact,
        control.review_decision,
        measure.measure_key as component
    from {{ ref('feature_bridge_county_health_measures') }} as bridge
    inner join {{ ref('dim_measure') }} as measure on bridge.measure_sk = measure.measure_sk
    inner join {{ ref('dim_registry_control') }} as control on bridge.registry_control_sk = control.registry_control_sk
),

value_types as (
    select unnest(['AgeAdjPrv', 'CrdPrv']) as value_type
),

controls as (
    select
        health_controls.measure_control,
        health_controls.review_decision,
        'places' as measure_source,
        health_controls.component || ':' || value_types.value_type as field
    from health_controls
    cross join value_types
    where health_controls.fact = 'fct_places_county_value'
    union all
    select
        measure_control,
        review_decision,
        'geographic_variation' as measure_source,
        component as field
    from health_controls
    where fact = 'fct_gv_county_value'
    union all
    select
        measure_control,
        review_decision,
        'wonder' as measure_source,
        component as field
    from health_controls
    where fact = 'fct_wonder_county_deaths'
    union all
    select distinct
        measure_control,
        'retain_conditional' as review_decision,
        'mmd' as measure_source,
        'prevalence' as field
    from {{ ref('mmd_conditions_recipe') }}
    where geography_level = 'county'
    union all
    select distinct
        bridge.measure_control,
        control.review_decision,
        'rucc' as measure_source,
        'rucc_code' as field
    from {{ ref('feature_bridge_geography_measures') }} as bridge
    inner join {{ ref('dim_measure') }} as measure on bridge.measure_sk = measure.measure_sk
    inner join {{ ref('dim_registry_control') }} as control on bridge.registry_control_sk = control.registry_control_sk
    where measure.fact = 'fct_rucc_county'
),

places as (
    -- All-state measure-years only [607]; every row of the latest release of each data year (owner decision 5). Silver holds two rows of that release whose
    -- typed values differ (value_hold_reason, owner decision "PLACES same-edition disagreements"); the hold is carried below, no row key picks between them.
    select
        county_fips,
        data_year,
        edition,
        data_value::double as value_number,
        case when value_hold_reason is null then data_value_published end as value_text,
        value_hold_reason is not null as is_held,
        measureid || ':' || datavaluetypeid as field,
        dense_rank() over (
            partition by county_fips, measureid, datavaluetypeid, data_year
            order by edition desc
        ) as release_rank
    from {{ ref('fct_places_county_value') }}
    where is_all_states
),

wonder_long as (
    -- WONDER 2018 to 2020 from the single-race database, which continues to 2024; earlier years from the bridged one. A suppressed number and an
    -- absent token keep their rows, so the numbers and the tokens of a window come from one year.
    select * from (
        select
            county_fips,
            data_year,
            deaths::varchar as deaths,
            population::varchar as population,
            crude_rate::varchar as crude_rate,
            crude_rate_lower_95::varchar as crude_rate_lower_95,
            crude_rate_upper_95::varchar as crude_rate_upper_95,
            crude_rate_standard_error::varchar as crude_rate_standard_error,
            deaths_token,
            crude_rate_token
        from {{ ref('fct_wonder_county_deaths') }}
        where
            hold_reason is null
            and (
                data_year < 2018 and wonder_database like '%1999-2020%'
                or data_year >= 2018 and wonder_database like '%Single Race%'
            )
    )
    unpivot include nulls (
        value_text for field in (
            deaths, population, crude_rate, crude_rate_lower_95, crude_rate_upper_95, crude_rate_standard_error, deaths_token, crude_rate_token
        )
    )
),

periods as (
    select
        county_fips,
        field,
        value_text,
        value_number,
        'places' as measure_source,
        make_date(data_year, 12, 31) as period_end,
        is_held,
        edition
    from places
    where release_rank = 1
    union all
    select
        county_fips,
        field,
        value_published as value_text,
        value_number,
        'geographic_variation' as measure_source,
        make_date(data_year, 12, 31) as period_end,
        false as is_held,
        null::varchar as edition
    from {{ ref('fct_gv_county_value') }}
    union all
    select
        county_fips,
        field,
        value_text,
        try_cast(value_text as double) as value_number,
        'wonder' as measure_source,
        make_date(data_year, 12, 31) as period_end,
        false as is_held,
        null::varchar as edition
    from wonder_long
    union all
    select
        prevalence.county_fips,
        conditions.measure_control as field,
        prevalence.value_published as value_text,
        prevalence.value_number,
        'mmd' as measure_source,
        make_date(prevalence.data_year, 12, 31) as period_end,
        false as is_held,
        null::varchar as edition
    from {{ ref('fct_mmd_prevalence') }} as prevalence
    inner join {{ ref('mmd_conditions_recipe') }} as conditions
        on
            prevalence.condition_label = conditions.key_value
            and conditions.key_column = 'condition_label'
            and conditions.geography_level = 'county'
    where prevalence.geography_level = 'county'
    union all
    select
        county_fips,
        'rucc_code' as field,
        rucc_code as value_text,
        null::double as value_number,
        'rucc' as measure_source,
        make_date(vintage::integer, 12, 31) as period_end,
        false as is_held,
        null::varchar as edition
    from {{ ref('fct_rucc_county') }}
),

source_counties as (
    -- The counties each source publishes in each period, with or without a value.
    select distinct
        measure_source,
        county_fips,
        period_end
    from periods
),

window_starts as (
    select distinct window_start
    from spine
),

source_latest as (
    -- The latest period of each source, over all counties, that ends before each window start.
    select
        window_starts.window_start,
        source_counties.measure_source,
        max(source_counties.period_end) as period_end
    from window_starts
    inner join source_counties on window_starts.window_start > source_counties.period_end
    group by
        window_starts.window_start,
        source_counties.measure_source
),

held_sources as (
    -- The sources that still hold a window's county or region in that period. A code that left a source (a retired Connecticut or Alaska county) has no
    -- value from it, never the last one. A year that a source skips for every county is no period, so it takes nothing away.
    select distinct
        spine.spine_key,
        source_latest.measure_source
    from spine_geos as spine
    inner join source_latest on spine.window_start = source_latest.window_start
    inner join source_counties
        on
            source_latest.measure_source = source_counties.measure_source
            and source_latest.period_end = source_counties.period_end
            and spine.geo_fips = source_counties.county_fips
),

control_periods as (
    -- MMD rows name their own control; the other sources join their control through the field.
    select
        periods.county_fips,
        periods.value_text,
        periods.value_number,
        periods.period_end,
        periods.is_held,
        periods.edition,
        controls.measure_control,
        controls.measure_source,
        controls.field
    from periods
    inner join controls
        on
            periods.measure_source = controls.measure_source
            and (
                periods.measure_source = 'mmd' and periods.field = controls.measure_control
                or periods.measure_source <> 'mmd' and periods.field = controls.field
            )
),

field_latest as (
    -- The latest period of each control and field, over all counties, that ends before each window start. The fields of one source have schedules of their own:
    -- PLACES asks some questions every second year.
    select
        window_starts.window_start,
        control_periods.measure_control,
        control_periods.measure_source,
        control_periods.field,
        max(control_periods.period_end) as period_end
    from window_starts
    inner join control_periods on window_starts.window_start > control_periods.period_end
    group by
        window_starts.window_start,
        control_periods.measure_control,
        control_periods.measure_source,
        control_periods.field
),

joined as (
    -- Each window with its county and region in the latest period of the field, never in an older one. Of the PLACES rows for one period (a Connecticut
    -- hospital matches a county and a planning region) only the latest edition is kept [owner decision 5], so an older edition never outvotes a newer one.
    select
        spine.spine_key,
        control_periods.measure_control,
        control_periods.measure_source,
        control_periods.field,
        control_periods.period_end,
        control_periods.is_held,
        control_periods.value_text,
        control_periods.value_number,
        control_periods.edition,
        max(control_periods.edition) over (
            partition by spine.spine_key, control_periods.measure_control, control_periods.measure_source, control_periods.field, control_periods.period_end
        ) as latest_edition
    from spine_geos as spine
    inner join field_latest on spine.window_start = field_latest.window_start
    inner join control_periods
        on
            spine.geo_fips = control_periods.county_fips
            and field_latest.measure_control = control_periods.measure_control
            and field_latest.measure_source = control_periods.measure_source
            and field_latest.field = control_periods.field
            and field_latest.period_end = control_periods.period_end
    inner join held_sources
        on
            spine.spine_key = held_sources.spine_key
            and control_periods.measure_source = held_sources.measure_source
),

candidates as (
    -- The latest period that ends before the HAI window starts [604]; disagreeing values for one period are held.
    select
        spine_key,
        measure_control,
        measure_source,
        field,
        period_end,
        bool_or(is_held)
        -- PLACES keys (a county and a planning region) of the one latest edition that differ in typed value: 10.0 and 10.00 are equal,
        -- a number and a missing value differ; is distinct from keeps an all-missing period (a suppression marker) false, not null
        or measure_source = 'places' and (min(value_number) is distinct from max(value_number) or count(value_number) not in (0, count(*)))
        or count(distinct case when measure_source <> 'places' then coalesce(
            value_text, value_number::varchar
        ) end) > 1 as is_conflict,
        max(value_text) as value_text,
        max(value_number) as value_number,
        row_number() over (
            partition by spine_key, measure_control, field
            order by period_end desc, measure_source asc
        ) as recency
    from joined
    where edition is not distinct from latest_edition
    group by
        spine_key,
        measure_control,
        measure_source,
        field,
        period_end
),

chosen as (
    select * from candidates
    where recency = 1
),

first_period as (
    -- The first period of each window's county or region per control and field, one row, so Connecticut never doubles [632].
    select
        spine.spine_key,
        control_periods.measure_control,
        control_periods.field,
        min(control_periods.period_end) as period_end
    from spine_geos as spine
    inner join control_periods on spine.geo_fips = control_periods.county_fips
    group by
        spine.spine_key,
        control_periods.measure_control,
        control_periods.field
),

base as (
    select
        spine.spine_key,
        spine.ccn,
        spine.window_year,
        spine.window_start,
        spine.county_fips,
        controls.measure_source,
        controls.measure_control,
        controls.field,
        controls.review_decision,
        chosen.period_end,
        spine.is_primary_population,
        spine.is_sensitivity_population,
        spine.is_connecticut,
        spine.is_maryland,
        case when not chosen.is_conflict then chosen.value_text end as value_text,
        case when not chosen.is_conflict then chosen.value_number end as value_number,
        case when chosen.period_end is not null then datediff('month', chosen.period_end, spine.window_start) end as age_months,
        -- Connecticut joins through its old county or its planning region [633].
        coalesce(spine.county_fips, spine.planning_region_fips) is not null as is_primary_county_join,
        case
            when chosen.is_conflict then 'held_in_staging'
            when chosen.spine_key is not null then 'aligned'
            when spine.window_start <= first_period.period_end then 'no_period_before_start'
            else 'not_in_source'
        end as alignment_status,
        spine.spine_key || ':' || controls.measure_source || ':' || controls.measure_control || ':' || controls.field as alignment_key
    from spine
    cross join controls
    left join chosen
        on
            spine.spine_key = chosen.spine_key
            and controls.measure_control = chosen.measure_control
            and controls.field = chosen.field
    left join first_period
        on
            spine.spine_key = first_period.spine_key
            and controls.measure_control = first_period.measure_control
            and controls.field = first_period.field
),

derived_fields as (
    -- The ordinal fields of the reviewed lists (dbt/seeds/features/derived_fields.csv, written by the feature schema generator).
    select
        measure_source,
        measure_control,
        parent_field,
        field
    from {{ ref('derived_fields') }}
    where
        family = 'county_measures'
        and transform = 'ordinal'
),

derived as (
    -- The rural-urban continuum code as a number from 1 to 9; any other text gives null. The row keeps the parent's period and alignment status.
    select
        base.spine_key,
        base.ccn,
        base.window_year,
        base.window_start,
        base.county_fips,
        base.measure_source,
        base.measure_control,
        derived_fields.field,
        base.review_decision,
        base.period_end,
        base.is_primary_population,
        base.is_sensitivity_population,
        base.is_connecticut,
        base.is_maryland,
        null::varchar as value_text,
        case when try_cast(base.value_text as integer) between 1 and 9 then try_cast(base.value_text as integer) end::double as value_number,
        base.age_months,
        base.is_primary_county_join,
        base.alignment_status,
        base.alignment_key || ':' || derived_fields.field as alignment_key
    from base
    inner join derived_fields
        on
            base.measure_source = derived_fields.measure_source
            and base.measure_control = derived_fields.measure_control
            and base.field = derived_fields.parent_field
)

select * from base
union all
select * from derived
