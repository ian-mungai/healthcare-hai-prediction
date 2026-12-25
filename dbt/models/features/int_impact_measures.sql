-- One row per impact-file release, hospital and registry measure field of source CMS_IPPS that the file holds, by the
-- impact recipe: value, code or ratio (field / denominator field; a zero or missing denominator gives null)
-- (failure mode 353). A blank or a missing mark (a dot) keeps its row without a value and value_note names the reason, so
-- an older file never stands in for it. Staging a measure does not make it a predictor.
{{ config(materialized='table') }}

with

measures as (
    -- One row per impact recipe row: the field (value or numerator), the rule and the denominator field of a ratio. The review decision
    -- comes from the registry control dimension.
    select
        recipe.measure_control,
        recipe.rule,
        max(case when recipe.role in ('value', 'numerator') then recipe.key_value end) as field,
        max(case when recipe.role = 'denominator' then recipe.key_value end) as denominator_field,
        any_value(control.review_decision) as review_decision
    from {{ ref('impact_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    group by
        recipe.measure_control,
        recipe.source_row,
        recipe.rule
),

hospital_values as (
    select
        member_sha256,
        sheet_name,
        family,
        rule_fiscal_year,
        rule_stage,
        ccn,
        field,
        value_text,
        value_number
    from {{ ref('fct_ipps_impact_value') }}
),

measure_values as (
    select
        numerators.member_sha256,
        numerators.sheet_name,
        numerators.family,
        numerators.rule_fiscal_year,
        numerators.rule_stage,
        numerators.ccn,
        measures.measure_control,
        measures.field,
        measures.rule,
        measures.review_decision,
        case when measures.rule = 'code' then numerators.value_text end as value_code,
        case measures.rule
            when 'value' then numerators.value_number
            when 'ratio' then numerators.value_number / nullif(denominators.value_number, 0)
        end as value_number,
        case
            when measures.rule = 'code' and numerators.value_text is null then 'not_published'
            when measures.rule <> 'code' and numerators.value_number is null then 'not_published'
            when measures.rule = 'ratio' and coalesce(denominators.value_number, 0) = 0 then 'denominator_not_positive'
        end as value_note
    from measures
    inner join hospital_values as numerators on measures.field = numerators.field
    left join hospital_values as denominators
        on
            numerators.member_sha256 = denominators.member_sha256
            and numerators.sheet_name = denominators.sheet_name
            and numerators.ccn = denominators.ccn
            and measures.denominator_field = denominators.field
)

select
    *,
    member_sha256 || ':' || sheet_name || ':' || ccn || ':' || measure_control || ':' || field as measure_key
from measure_values
