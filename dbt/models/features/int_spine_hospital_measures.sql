-- One row per spine hospital-window and hospital finance or operations control (cost reports, IPPS impact files,
-- Medicare inpatient summaries and the occupational-mix survey), by measure_source and field: the latest period that ends before
-- the HAI window starts, its age in months and an alignment status. A period without a value gives no value and a note with
-- the reason, never the value of an older period. Several values for one period are held, never chosen (alignment step AL3a,
-- failure modes 576 to 586, plans/alignment_20261008/failure_modes_al3a.md).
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
        is_maryland
    from {{ ref('int_hospital_spine') }}
),

controls as (
    -- One row per hospital control and field from the formula recipes (cost report, IPPS impact, Medicare inpatient and occupational
    -- mix); a held or closed control with no field keeps the field none. The review decision comes from the registry control dimension.
    select
        'cost_report' as measure_source,
        recipe.measure_control,
        'value' as field,
        any_value(control.review_decision) as review_decision
    from {{ ref('cost_report_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    group by recipe.measure_control
    union all
    select
        'ipps_impact' as measure_source,
        recipe.measure_control,
        recipe.key_value as field,
        any_value(control.review_decision) as review_decision
    from {{ ref('impact_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    where recipe.role in ('value', 'numerator')
    group by
        recipe.measure_control,
        recipe.key_value
    union all
    select
        'medicare_inpatient' as measure_source,
        recipe.measure_control,
        coalesce(recipe.value_column, 'none') as field,
        min(control.review_decision) as review_decision
    from {{ ref('mup_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    where recipe.role in ('value', 'numerator') or recipe.rule = 'hold'
    group by
        recipe.measure_control,
        coalesce(recipe.value_column, 'none')
    union all
    select
        'occupational_mix' as measure_source,
        recipe.measure_control,
        coalesce(max(recipe.output_name), 'none') as field,
        any_value(control.review_decision) as review_decision
    from {{ ref('occmix_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    group by recipe.measure_control
),

cost as (
    -- The latest report by period end; reports ending the same day with different values are a conflict, a blank is not [578]. The numbers
    -- are held against each other as exact fractions, because the quotients are rounded.
    select
        'cost_report' as measure_source,
        measures.ccn,
        measures.measure_control,
        'value' as field,
        min(reports.period_begin) as period_start,
        reports.period_end,
        null::integer as rule_fiscal_year,
        null as rule_stage,
        max(measures.value_code) as value_code,
        max(measures.value_number) as value_number,
        -- A ratio without a floor has no status for a zero or missing denominator.
        coalesce(min(nullif(measures.domain_status, 'in_domain')), 'denominator_not_positive') as value_note,
        count(distinct measures.rpt_rec_num) as period_copy_count,
        count(distinct measures.value_code) > 1
        or count(distinct case when measures.value_number is not null then measures.value_fraction end) > 1 as is_conflict
    from {{ ref('int_cost_report_measures') }} as measures
    inner join {{ ref('fct_cost_report') }} as reports on measures.rpt_rec_num = reports.rpt_rec_num
    where measures.ccn is not null
    group by
        measures.ccn,
        measures.measure_control,
        reports.period_end
),

impact_ranked as (
    -- Rule fiscal year Y runs Oct 1 Y-1 to Sep 30 Y; within a year the most final stage wins [579].
    select
        ccn,
        measure_control,
        field,
        rule_fiscal_year,
        rule_stage,
        value_code,
        value_number,
        value_note,
        member_sha256,
        dense_rank() over (
            partition by ccn, measure_control, field, rule_fiscal_year
            order by {{ ipps_stage_rank('rule_stage') }}
        ) as stage_rank
    from {{ ref('int_impact_measures') }}
    where ccn is not null
),

impact as (
    -- Files of the chosen stage that disagree are a conflict [580].
    select
        'ipps_impact' as measure_source,
        ccn,
        measure_control,
        field,
        make_date(rule_fiscal_year - 1, 10, 1) as period_start,
        make_date(rule_fiscal_year, 9, 30) as period_end,
        rule_fiscal_year,
        max(rule_stage) as rule_stage,
        max(value_code) as value_code,
        max(value_number) as value_number,
        min(value_note) as value_note,
        count(distinct member_sha256) as period_copy_count,
        count(distinct coalesce(value_code, value_number::varchar)) > 1 as is_conflict
    from impact_ranked
    where stage_rank = 1
    group by
        ccn,
        measure_control,
        field,
        rule_fiscal_year
),

inpatient as (
    select
        'medicare_inpatient' as measure_source,
        ccn,
        measure_control,
        coalesce(field, 'none') as field,
        make_date(data_year, 1, 1) as period_start,
        make_date(data_year, 12, 31) as period_end,
        null::integer as rule_fiscal_year,
        null as rule_stage,
        null as value_code,
        max(value_number) as value_number,
        min(value_note) as value_note,
        count(distinct member_sha256) as period_copy_count,
        count(distinct value_number) > 1 as is_conflict
    from {{ ref('int_mup_measures') }}
    where ccn is not null
    group by
        ccn,
        measure_control,
        coalesce(field, 'none'),
        data_year
),

occmix_ranked as (
    -- Copies of one survey from the latest rule year and most final stage, a copy with a value first, then the workbook copy [581]. A survey without
    -- a value keeps its period. A control without an output column has none.
    select
        measures.ccn,
        measures.measure_control,
        controls.field,
        measures.survey_start_date,
        measures.survey_end_date,
        measures.value_number,
        measures.member_sha256,
        list_max(measures.rule_fiscal_years) as rule_fiscal_year,
        dense_rank() over (
            partition by measures.ccn, measures.measure_control, measures.survey_end_date
            order by list_max(measures.rule_fiscal_years) desc, list_min(list_transform(measures.rule_stages, stage -> {{ ipps_stage_rank('stage') }}))
        ) as copy_rank,
        row_number() over (
            partition by measures.ccn, measures.measure_control, measures.survey_end_date
            order by
                list_max(measures.rule_fiscal_years) desc,
                list_min(list_transform(measures.rule_stages, stage -> {{ ipps_stage_rank('stage') }})),
                measures.value_number is null,
                measures.sheet_name is null,
                measures.survey_row_key
        ) as copy_order
    from {{ ref('int_occmix_measures') }} as measures
    inner join controls
        on
            measures.measure_control = controls.measure_control
            and controls.measure_source = 'occupational_mix'
    where
        measures.hold_reason is null
        and controls.field <> 'none'
),

occmix as (
    select
        'occupational_mix' as measure_source,
        ccn,
        measure_control,
        field,
        survey_start_date as period_start,
        survey_end_date as period_end,
        max(rule_fiscal_year) as rule_fiscal_year,
        null as rule_stage,
        null as value_code,
        max(value_number) filter (where copy_order = 1) as value_number,
        'not_published' as value_note,
        count(distinct member_sha256) as period_copy_count,
        coalesce(max(value_number) - min(value_number) > 0.0001, false) as is_conflict
    from occmix_ranked
    where copy_rank = 1
    group by
        ccn,
        measure_control,
        field,
        survey_start_date,
        survey_end_date
),

periods as (
    select * from cost
    union all
    select * from impact
    union all
    select * from inpatient
    union all
    select * from occmix
),

candidates as (
    -- Only periods that end before the HAI window starts [576]; the latest one wins [577].
    select
        periods.*,
        spine.spine_key,
        row_number() over (
            partition by spine.spine_key, periods.measure_source, periods.measure_control, periods.field
            order by periods.period_end desc, periods.period_start desc
        ) as recency
    from spine
    inner join periods
        on
            spine.ccn = periods.ccn
            and spine.window_start > periods.period_end
),

chosen as (
    select * from candidates
    where recency = 1
),

previous as (
    -- The period before the chosen one, for the change fields (design 2.10); it also ends before the window start.
    select * from candidates
    where recency = 2
),

any_period as (
    select distinct
        measure_source,
        measure_control,
        field,
        ccn
    from periods
),

held_before as (
    -- Occupational-mix survey rows staging held that end before the start [583].
    select distinct
        held.measure_control,
        spine.spine_key,
        'occupational_mix' as measure_source
    from {{ ref('int_occmix_measures') }} as held
    inner join spine
        on
            held.ccn = spine.ccn
            and held.survey_end_date < spine.window_start
    where held.hold_reason is not null
),

base as (
    select
        spine.spine_key,
        spine.ccn,
        spine.window_year,
        spine.window_start,
        controls.measure_source,
        controls.measure_control,
        controls.field,
        controls.review_decision,
        chosen.period_start,
        chosen.period_end,
        null::date as previous_period_end,
        chosen.rule_fiscal_year,
        chosen.rule_stage,
        chosen.period_copy_count,
        spine.is_primary_population,
        spine.is_sensitivity_population,
        spine.is_connecticut,
        spine.is_maryland,
        case when not chosen.is_conflict then chosen.value_code end as value_code,
        case when not chosen.is_conflict then chosen.value_number end as value_number,
        case when not chosen.is_conflict and coalesce(chosen.value_code, chosen.value_number::varchar) is null then chosen.value_note end as value_note,
        -- Calendar months from the period end to the window start; no limit [585].
        case when chosen.period_end is not null then datediff('month', chosen.period_end, spine.window_start) end as age_months,
        case
            when chosen.spine_key is not null and not chosen.is_conflict then 'aligned'
            when chosen.is_conflict then 'held_in_staging'
            when held_before.spine_key is not null then 'held_in_staging'
            when any_period.ccn is not null then 'no_period_before_start'
            else 'not_in_source'
        end as alignment_status,
        spine.spine_key || ':' || controls.measure_source || ':' || controls.measure_control || ':' || controls.field as alignment_key
    from spine
    cross join controls
    left join chosen
        on
            spine.spine_key = chosen.spine_key
            and controls.measure_source = chosen.measure_source
            and controls.measure_control = chosen.measure_control
            and controls.field = chosen.field
    left join held_before
        on
            spine.spine_key = held_before.spine_key
            and controls.measure_source = held_before.measure_source
            and controls.measure_control = held_before.measure_control
    left join any_period
        on
            spine.ccn = any_period.ccn
            and controls.measure_source = any_period.measure_source
            and controls.measure_control = any_period.measure_control
            and controls.field = any_period.field
),

derived_fields as (
    -- The log and change fields of the reviewed lists (dbt/seeds/features/derived_fields.csv, written by the feature schema generator).
    select
        measure_source,
        measure_control,
        parent_field,
        field,
        transform
    from {{ ref('derived_fields') }}
    where family = 'hospital'
),

derived as (
    -- A log is the natural log of the value and null when the value is not above 0. A change is the value of the chosen period minus that of the period
    -- before it, null when either value is missing, when there is no second period or when the two period ends are more than 18 months apart [585].
    select
        base.spine_key,
        base.ccn,
        base.window_year,
        base.window_start,
        base.measure_source,
        base.measure_control,
        derived_fields.field,
        base.review_decision,
        base.period_start,
        base.period_end,
        previous.period_end as previous_period_end,
        base.rule_fiscal_year,
        base.rule_stage,
        base.period_copy_count,
        base.is_primary_population,
        base.is_sensitivity_population,
        base.is_connecticut,
        base.is_maryland,
        null::varchar as value_code,
        case derived_fields.transform
            when 'log' then case when base.value_number > 0 then ln(base.value_number) end
            else
                case
                    when previous.period_end is not null and not previous.is_conflict and datediff('month', previous.period_end, base.period_end) <= 18
                        then base.value_number - previous.value_number
                end
        end as value_number,
        base.value_note,
        base.age_months,
        base.alignment_status,
        base.alignment_key || ':' || derived_fields.field as alignment_key
    from base
    inner join derived_fields
        on
            base.measure_source = derived_fields.measure_source
            and base.measure_control = derived_fields.measure_control
            and base.field = derived_fields.parent_field
    left join previous
        on
            derived_fields.transform = 'change'
            and base.spine_key = previous.spine_key
            and base.measure_source = previous.measure_source
            and base.measure_control = previous.measure_control
            and base.field = previous.field
)

select * from base
union all
select * from derived
