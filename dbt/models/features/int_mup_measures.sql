-- One row per Medicare inpatient provider summary, data year and registry measure field of sources CMS-MUP-PROVIDER and
-- CMS_MEDICARE_PROVIDER, by the Medicare inpatient recipe: value, ratio (a null or zero denominator gives null) or drg_share
-- (DRG discharges over the provider total; null unless every listed DRG is published for the hospital and year, because cells
-- under 11 discharges are not). A value that is not published keeps its row and value_note names the reason, so an older year
-- never stands in for it. Held and closed controls give no rows (failure modes 357 and 360 to 363).
{{ config(materialized='table') }}

with

measures as (
    -- One row per Medicare inpatient recipe row that is not held: the field (value or numerator), the rule, the denominator field and,
    -- for drg_share, the DRG codes as a space-separated list. The review decision comes from the registry control dimension.
    select
        recipe.measure_control,
        recipe.rule,
        max(case when recipe.role in ('value', 'numerator') then recipe.value_column end) as field,
        max(case when recipe.role = 'denominator' then recipe.value_column end) as denominator_field,
        max(case when recipe.rule = 'drg_share' and recipe.role = 'numerator' then replace(recipe.key_value, '|', ' ') end) as drg_codes,
        any_value(control.review_decision) as review_decision
    from {{ ref('mup_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    where recipe.rule <> 'hold'
    group by
        recipe.measure_control,
        recipe.source_row,
        recipe.rule
),

providers as (
    select
        member_sha256,
        ccn,
        data_year,
        release_year,
        {%- for column in mup_provider_numeric_columns() %}
        {{ column }}{% if not loop.last %},{% endif %}
        {%- endfor %}
    from {{ ref('fct_medicare_inpatient_provider') }}
),

provider_values as (
    -- A file holds one row per CCN, so each value keeps its file and CCN. A blank value keeps its row.
    select
        member_sha256,
        ccn,
        field,
        field_value
    from providers
    unpivot include nulls (field_value for field in ({{ mup_provider_numeric_columns() | join(', ') }}))
),

provider_keys as (
    select
        member_sha256,
        ccn,
        data_year,
        release_year
    from providers
),

drg_totals as (
    -- The discharges of each drg_share's DRG codes, per provider and data year: null unless every code has a published count. A data year has one
    -- DRG file (assert_mup_drg_one_file_per_data_year), which can come from an earlier release than its provider file (356).
    select
        measures.measure_control,
        drg_cells.ccn,
        drg_cells.data_year,
        case
            when count(distinct drg_cells.drg_cd) filter (where drg_cells.tot_dschrgs is not null) = any_value(len(string_split(measures.drg_codes, ' ')))
                then sum(drg_cells.tot_dschrgs)
        end as drg_discharges
    from measures
    inner join {{ ref('fct_medicare_inpatient_drg') }} as drg_cells
        on list_contains(string_split(measures.drg_codes, ' '), drg_cells.drg_cd)
    where measures.rule = 'drg_share'
    group by
        measures.measure_control,
        drg_cells.ccn,
        drg_cells.data_year
),

drg_years as (
    -- A data year without any DRG file is no period of a drg_share.
    select distinct data_year
    from {{ ref('fct_medicare_inpatient_drg') }}
),

measure_values as (
    select
        provider_keys.member_sha256,
        provider_keys.ccn,
        provider_keys.data_year,
        provider_keys.release_year,
        measures.measure_control,
        measures.field,
        measures.rule,
        measures.review_decision,
        case measures.rule
            when 'value' then numerators.field_value
            when 'ratio' then numerators.field_value / nullif(denominators.field_value, 0)
            when 'drg_share' then drg_totals.drg_discharges / nullif(denominators.field_value, 0)
        end as value_number,
        case
            when measures.rule = 'drg_share' and drg_totals.drg_discharges is null then 'case_group_not_published'
            when measures.rule <> 'drg_share' and numerators.field_value is null then 'not_published'
            when measures.rule <> 'value' and coalesce(denominators.field_value, 0) = 0 then 'denominator_not_positive'
        end as value_note
    from measures
    inner join provider_values as numerators on measures.field = numerators.field
    inner join provider_keys
        on
            numerators.member_sha256 = provider_keys.member_sha256
            and numerators.ccn = provider_keys.ccn
    left join provider_values as denominators
        on
            numerators.member_sha256 = denominators.member_sha256
            and numerators.ccn = denominators.ccn
            and measures.denominator_field = denominators.field
    left join drg_totals
        on
            measures.measure_control = drg_totals.measure_control
            and provider_keys.ccn = drg_totals.ccn
            and provider_keys.data_year = drg_totals.data_year
    left join drg_years on provider_keys.data_year = drg_years.data_year
    where measures.rule <> 'drg_share' or drg_years.data_year is not null
)

select
    *,
    member_sha256 || ':' || ccn || ':' || measure_control || ':' || field as measure_key
from measure_values
