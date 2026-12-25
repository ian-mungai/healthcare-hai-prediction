-- One row per spine hospital-window and county context control-field from ACS, SVI, SAIPE, SAHIE and BLS (the latest
-- vintage, edition or year that ends before the HAI window starts; no value when the source's latest one does not hold the
-- county or publishes no value for it), HPSA and MUA designations in force at the start (rebuilt from the designation and withdrawal dates; no score
-- when one of them was updated on or after the start or has no update date or score) and RUCA codes for the hospital ZIP; the HUD and service-area
-- linkage is in int_spine_linkage. Counties come from the filled spine; Connecticut matches on its old county or its
-- planning region (alignment step AL4b, failure modes 604 to 611 and 634 to 637, plans/alignment_20261008/failure_modes_al4.md).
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
        zip_code,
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

value_controls as (
    -- One control-field per published component of the gold control bridge; ACS and SVI stay separate sources of one control [634].
    -- The bridge also lists the identity columns of SAIPE and SAHIE rows, which are not values. The review decision comes from the
    -- registry control dimension.
    select distinct
        bridge.measure_control,
        control.review_decision,
        case measure.fact when 'fct_acs_county_value' then 'acs' else 'svi' end as measure_source,
        measure.measure_key as field
    from {{ ref('feature_bridge_acs_svi_measures') }} as bridge
    inner join {{ ref('dim_measure') }} as measure on bridge.measure_sk = measure.measure_sk
    inner join {{ ref('dim_registry_control') }} as control on bridge.registry_control_sk = control.registry_control_sk
    union all
    select distinct
        bridge.measure_control,
        control.review_decision,
        case measure.fact
            when 'fct_saipe_county_estimate' then 'saipe'
            when 'fct_sahie_county_value' then 'sahie'
            else 'bls'
        end as measure_source,
        measure.measure_key as field
    from {{ ref('feature_bridge_income_labor_measures') }} as bridge
    inner join {{ ref('dim_measure') }} as measure on bridge.measure_sk = measure.measure_sk
    inner join {{ ref('dim_registry_control') }} as control on bridge.registry_control_sk = control.registry_control_sk
    where measure.measure_key not in ('estimate_year', 'county_fips', 'agecat', 'racecat', 'sexcat', 'iprcat', 'is_all_groups')
),

saipe_long as (
    -- A missing value keeps its row, so an older year never stands in for it.
    select
        county_fips,
        estimate_year,
        missing_fields,
        field,
        value_number
    from {{ ref('fct_saipe_county_estimate') }}
    unpivot include nulls (
        value_number for field in (
            poverty_all_pct, poverty_all_pct_lb90, poverty_all_pct_ub90, poverty_all_count, median_household_income, median_household_income_lb90,
            median_household_income_ub90
        )
    )
),

sahie_latest as (
    -- All-group rows only [635]; the latest file of each estimate year (owner decision 5).
    select
        county_fips,
        estimate_year,
        nipr,
        nui,
        pctui,
        pctui_moe,
        missing_fields
    from {{ ref('fct_sahie_county_value') }}
    where is_all_groups
    qualify rank() over (partition by county_fips, estimate_year order by file_year desc) = 1
),

sahie_long as (
    select
        county_fips,
        estimate_year,
        missing_fields,
        field,
        value_number
    from sahie_latest
    unpivot include nulls (value_number for field in (nipr, nui, pctui, pctui_moe))
),

periods as (
    select
        county_fips,
        concept_id as field,
        value_published as value_text,
        value_number,
        'acs' as measure_source,
        make_date(vintage::integer, 12, 31) as period_end
    from {{ ref('fct_acs_county_value') }}
    union all
    select
        county_fips,
        field,
        value_published as value_text,
        value_number,
        'svi' as measure_source,
        make_date(edition::integer, 12, 31) as period_end
    from {{ ref('fct_svi_county_value') }}
    union all
    -- SAIPE and SAHIE publish a missing value as a dot.
    select
        county_fips,
        field,
        case when list_contains(missing_fields, field) then '.' else value_number::varchar end as value_text,
        value_number,
        'saipe' as measure_source,
        make_date(estimate_year, 12, 31) as period_end
    from saipe_long
    union all
    select
        county_fips,
        field,
        case when list_contains(missing_fields, field) then '.' else value_number::varchar end as value_text,
        value_number,
        'sahie' as measure_source,
        make_date(estimate_year, 12, 31) as period_end
    from sahie_long
    union all
    -- Annual averages only [635].
    select
        county_fips,
        measure as field,
        value_published as value_text,
        value_number,
        'bls' as measure_source,
        make_date(data_year, 12, 31) as period_end
    from {{ ref('fct_bls_county_series') }}
    where is_annual_average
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
        source_latest.measure_source,
        source_latest.period_end
    from spine_geos as spine
    inner join source_latest on spine.window_start = source_latest.window_start
    inner join source_counties
        on
            source_latest.measure_source = source_counties.measure_source
            and source_latest.period_end = source_counties.period_end
            and spine.geo_fips = source_counties.county_fips
),

control_periods as (
    select
        periods.county_fips,
        periods.value_text,
        periods.value_number,
        periods.period_end,
        value_controls.measure_control,
        value_controls.measure_source,
        value_controls.field
    from periods
    inner join value_controls
        on
            periods.measure_source = value_controls.measure_source
            and periods.field = value_controls.field
),

value_candidates as (
    -- The values of the source's latest period that ends before the HAI window starts [604] [634]. A field that this period does not hold for the county has
    -- no value: no older period stands in for it. Two values for one period are held [632], also when one of the two is missing. A Connecticut hospital has two
    -- geographies, its old county and its planning region: the first and the last name the ones that gave the value.
    select
        spine.spine_key,
        control_periods.measure_control,
        control_periods.measure_source,
        control_periods.field,
        control_periods.period_end,
        count(distinct coalesce(control_periods.value_text, control_periods.value_number::varchar, '')) > 1 as is_conflict,
        min(control_periods.county_fips) as first_geography,
        max(control_periods.county_fips) as last_geography,
        max(control_periods.value_text) as value_text,
        max(control_periods.value_number) as value_number
    from spine_geos as spine
    inner join held_sources on spine.spine_key = held_sources.spine_key
    inner join control_periods
        on
            spine.geo_fips = control_periods.county_fips
            and held_sources.measure_source = control_periods.measure_source
            and held_sources.period_end = control_periods.period_end
    group by
        spine.spine_key,
        control_periods.measure_control,
        control_periods.measure_source,
        control_periods.field,
        control_periods.period_end
),

value_first_period as (
    -- The first period of each window's county or region per control and field, one row, so Connecticut never doubles.
    select
        spine.spine_key,
        control_periods.measure_control,
        control_periods.measure_source,
        control_periods.field,
        min(control_periods.period_end) as period_end
    from spine_geos as spine
    inner join control_periods on spine.geo_fips = control_periods.county_fips
    group by
        spine.spine_key,
        control_periods.measure_control,
        control_periods.measure_source,
        control_periods.field
),

value_rows as (
    select
        spine.spine_key,
        value_controls.measure_source,
        value_controls.measure_control,
        value_controls.field,
        value_controls.review_decision,
        chosen.period_end,
        case when not chosen.is_conflict then chosen.value_text end as value_text,
        case when not chosen.is_conflict then chosen.value_number end as value_number,
        null::varchar as value_note,
        case
            when chosen.is_conflict then 'held_in_staging'
            when chosen.spine_key is not null then 'aligned'
            when spine.window_start <= value_first_period.period_end then 'no_period_before_start'
            else 'not_in_source'
        end as alignment_status
    from spine
    cross join value_controls
    left join value_candidates as chosen
        on
            spine.spine_key = chosen.spine_key
            and value_controls.measure_control = chosen.measure_control
            and value_controls.measure_source = chosen.measure_source
            and value_controls.field = chosen.field
    left join value_first_period
        on
            spine.spine_key = value_first_period.spine_key
            and value_controls.measure_control = value_first_period.measure_control
            and value_controls.measure_source = value_first_period.measure_source
            and value_controls.field = value_first_period.field
),

designations as (
    -- HPSA and MUA components with their dates; a missing designation date, a withdrawal without a date and the 1970 placeholder are held [636].
    select
        'hpsa' as measure_source,
        county_fips,
        hpsa_id as designation_id,
        designation_date,
        withdrawn_date as withdrawal_date,
        last_update_date as update_date,
        hpsa_score::double as score,
        hold_reason is null
        and not (hpsa_status = 'Withdrawn' and withdrawn_date is null)
        and designation_date is not null
        and designation_date <> date '1970-01-01' as is_dated
    from {{ ref('fct_hpsa_component') }}
    where county_fips is not null and (hold_reason is null or hold_reason <> 'exact_repeat')
    union all
    select
        'mua' as measure_source,
        county_fips,
        mua_id as designation_id,
        designation_date,
        withdrawal_date,
        update_date,
        imu_score as score,
        not (mua_status = 'Withdrawn' and withdrawal_date is null)
        and designation_date is not null as is_dated
    from {{ ref('fct_mua_component') }}
    where county_fips is not null and (hold_reason is null or hold_reason <> 'exact_repeat')
),

window_designations as (
    -- In force at the start: designated before it and not withdrawn on or before it [636].
    select
        spine.spine_key,
        designations.measure_source,
        designations.designation_id,
        designations.score,
        designations.is_dated
        and designations.designation_date < spine.window_start
        and (designations.withdrawal_date is null or designations.withdrawal_date > spine.window_start) as is_in_force,
        designations.update_date >= spine.window_start as is_updated_after_start,
        designations.update_date is null as is_undated_score,
        designations.score is null as is_missing_score,
        not designations.is_dated and coalesce(designations.designation_date, date '1970-01-01') < spine.window_start as is_held
    from spine_geos as spine
    inner join designations on spine.geo_fips = designations.county_fips
),

designation_windows as (
    -- The file holds one score per designation, as of its last update: a designation in force that was updated on or after the start may have had another
    -- score at the start, so the window has no highest score. One without an update date proves nothing about the start either. One without a
    -- score may be the highest.
    select
        spine_key,
        measure_source,
        count(distinct designation_id) filter (where is_in_force) as designations_in_force,
        coalesce(bool_or(is_updated_after_start) filter (where is_in_force), false) as has_later_score,
        coalesce(bool_or(is_undated_score) filter (where is_in_force), false) as has_undated_score,
        coalesce(bool_or(is_missing_score) filter (where is_in_force), false) as has_missing_score,
        case when not has_later_score and not has_undated_score and not has_missing_score then max(score) filter (where is_in_force) end as highest_score,
        bool_or(is_held) as has_held
    from window_designations
    group by
        spine_key,
        measure_source
),

shortage_controls as (
    -- The HPSA and MUA controls of the gold control bridge with their review decision.
    select distinct
        bridge.measure_control,
        measure.fact,
        control.review_decision
    from {{ ref('feature_bridge_shortage_measures') }} as bridge
    inner join {{ ref('dim_measure') }} as measure on bridge.measure_sk = measure.measure_sk
    inner join {{ ref('dim_registry_control') }} as control on bridge.registry_control_sk = control.registry_control_sk
),

designation_controls as (
    -- C249 counts HPSA designations in force, C250 takes their highest score; C251 carries both for MUA.
    select
        controls.measure_control,
        controls.review_decision,
        case controls.fact when 'fct_hpsa_component' then 'hpsa' else 'mua' end as measure_source,
        unnest(
            case controls.measure_control
                when 'C249' then ['designations_in_force']
                when 'C250' then ['highest_score']
                else ['designations_in_force', 'highest_score']
            end
        ) as field
    from shortage_controls as controls
),

designation_rows as (
    select
        spine.spine_key,
        designation_controls.measure_source,
        designation_controls.measure_control,
        designation_controls.field,
        designation_controls.review_decision,
        (spine.window_start - interval 1 day)::date as period_end,
        case
            when designation_windows.has_held then null
            when designation_controls.field = 'designations_in_force' then coalesce(designation_windows.designations_in_force, 0)::varchar
            else designation_windows.highest_score::varchar
        end as value_text,
        case
            when designation_windows.has_held then null
            when designation_controls.field = 'designations_in_force' then coalesce(designation_windows.designations_in_force, 0)
            else designation_windows.highest_score
        end::double as value_number,
        case
            when designation_windows.has_held then null
            when designation_controls.field = 'highest_score' and coalesce(designation_windows.designations_in_force, 0) = 0
                then 'none_in_force'
            when designation_controls.field = 'highest_score' and designation_windows.has_later_score then 'updated_on_or_after_start'
            when designation_controls.field = 'highest_score' and designation_windows.has_undated_score then 'update_date_not_published'
            when designation_controls.field = 'highest_score' and designation_windows.has_missing_score then 'score_not_published'
            when designation_controls.field = 'highest_score' then 'score_as_published_at_capture'
        end as value_note,
        case
            when designation_windows.has_held then 'held_in_staging'
            when spine.county_fips is null and spine.planning_region_fips is null then 'not_in_source'
            else 'aligned'
        end as alignment_status
    from spine
    cross join designation_controls
    left join designation_windows
        on
            spine.spine_key = designation_windows.spine_key
            and designation_controls.measure_source = designation_windows.measure_source
),

ruca_controls as (
    select distinct
        bridge.measure_control,
        control.review_decision,
        measure.measure_key as field
    from {{ ref('feature_bridge_geography_measures') }} as bridge
    inner join {{ ref('dim_measure') }} as measure on bridge.measure_sk = measure.measure_sk
    inner join {{ ref('dim_registry_control') }} as control on bridge.registry_control_sk = control.registry_control_sk
    where
        measure.fact = 'fct_ruca_code'
        and measure.measure_key in ('primary_ruca', 'secondary_ruca')
),

ruca_candidates as (
    -- The hospital ZIP's code from the latest vintage before the window [637].
    select
        spine.spine_key,
        ruca.primary_ruca,
        ruca.secondary_ruca,
        make_date(ruca.vintage::integer, 12, 31) as period_end
    from spine
    inner join {{ ref('fct_ruca_code') }} as ruca
        on
            ruca.geography_type = 'zip'
            and spine.zip_code = ruca.geography_id
            and spine.window_start > make_date(ruca.vintage::integer, 12, 31)
    qualify row_number() over (partition by spine.spine_key order by ruca.vintage desc, ruca.ruca_row_key asc) = 1
),

ruca_zips as (
    select distinct geography_id as zip_code
    from {{ ref('fct_ruca_code') }}
    where geography_type = 'zip'
),

ruca_rows as (
    select
        spine.spine_key,
        'ruca' as measure_source,
        ruca_controls.measure_control,
        ruca_controls.field,
        ruca_controls.review_decision,
        ruca_candidates.period_end,
        case ruca_controls.field when 'primary_ruca' then ruca_candidates.primary_ruca else ruca_candidates.secondary_ruca end::varchar
            as value_text,
        case ruca_controls.field when 'primary_ruca' then ruca_candidates.primary_ruca else ruca_candidates.secondary_ruca end::double
            as value_number,
        'zip_code_approximation' as value_note,
        case
            when ruca_candidates.spine_key is not null then 'aligned'
            when ruca_zips.zip_code is not null then 'no_period_before_start'
            else 'not_in_source'
        end as alignment_status
    from spine
    cross join ruca_controls
    left join ruca_candidates on spine.spine_key = ruca_candidates.spine_key
    left join ruca_zips on spine.zip_code = ruca_zips.zip_code
),

base_rows as (
    select * from value_rows
    union all
    select * from designation_rows
    union all
    select * from ruca_rows
),

computed_fields as (
    -- The computed fields of the reviewed lists (dbt/seeds/features/derived_fields.csv, written by the feature schema generator): the density of C191.
    select
        measure_source,
        measure_control,
        field
    from {{ ref('derived_fields') }}
    where
        family = 'county_context'
        and transform = 'computed'
),

density_editions as (
    -- The population and the area of the latest SVI edition that ends before the window start; a value that is missing or held in that edition is null.
    -- Two values of different geographies are no pair, so they are held.
    select
        value_candidates.spine_key,
        value_candidates.measure_source,
        value_candidates.measure_control,
        value_candidates.period_end,
        max(value_candidates.value_number) filter (where value_candidates.field = 'e_totpop') as population,
        max(value_candidates.value_number) filter (where value_candidates.field = 'area_sqmi') as area,
        bool_or(value_candidates.is_conflict)
        or count(distinct value_candidates.first_geography || value_candidates.last_geography) > 1 as is_conflict
    from value_candidates
    inner join computed_fields
        on
            value_candidates.measure_source = computed_fields.measure_source
            and value_candidates.measure_control = computed_fields.measure_control
    where
        computed_fields.field = 'density_log'
        and value_candidates.field in ('e_totpop', 'area_sqmi')
    group by
        value_candidates.spine_key,
        value_candidates.measure_source,
        value_candidates.measure_control,
        value_candidates.period_end
),

density_rows as (
    -- Density is the natural log of the SVI population over the SVI area in square miles of one edition (density_editions); null when either is missing
    -- or not above 0. The row takes the period of that edition.
    select
        spine.spine_key,
        computed_fields.measure_source,
        computed_fields.measure_control,
        computed_fields.field,
        value_controls.review_decision,
        edition.period_end,
        null::varchar as value_text,
        case when not edition.is_conflict and edition.population > 0 and edition.area > 0 then ln(edition.population / edition.area) end as value_number,
        null::varchar as value_note,
        case
            when edition.is_conflict then 'held_in_staging'
            when edition.spine_key is not null then 'aligned'
            else population.alignment_status
        end as alignment_status
    from spine
    inner join computed_fields on computed_fields.field = 'density_log'
    inner join value_controls
        on
            computed_fields.measure_source = value_controls.measure_source
            and computed_fields.measure_control = value_controls.measure_control
            and value_controls.field = 'e_totpop'
    left join density_editions as edition
        on
            spine.spine_key = edition.spine_key
            and computed_fields.measure_source = edition.measure_source
            and computed_fields.measure_control = edition.measure_control
    left join base_rows as population
        on
            spine.spine_key = population.spine_key
            and computed_fields.measure_source = population.measure_source
            and computed_fields.measure_control = population.measure_control
            and population.field = 'e_totpop'
),

all_rows as (
    select * from base_rows
    union all
    select * from density_rows
)

select
    spine.spine_key,
    spine.ccn,
    spine.window_year,
    spine.window_start,
    spine.county_fips,
    spine.planning_region_fips,
    all_rows.measure_source,
    all_rows.measure_control,
    all_rows.field,
    all_rows.review_decision,
    all_rows.period_end,
    all_rows.value_text,
    all_rows.value_number,
    all_rows.value_note,
    all_rows.alignment_status,
    spine.is_primary_population,
    spine.is_sensitivity_population,
    spine.is_connecticut,
    spine.is_maryland,
    case when all_rows.period_end is not null then datediff('month', all_rows.period_end, spine.window_start) end as age_months,
    spine.spine_key || ':' || all_rows.measure_source || ':' || all_rows.measure_control || ':' || all_rows.field as alignment_key
from all_rows
inner join spine on all_rows.spine_key = spine.spine_key
