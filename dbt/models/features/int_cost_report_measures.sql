-- One row per cost report and registry measure control of the cost-report recipe: the value by the recipe's rule (value, code, ratio, per_day or
-- ratio_per_day_denominator); a zero or missing denominator gives null, never infinity (failure modes 339 and 340). The value is also null when
-- the report leaves the value or numerator blank, when the control's denominator is not above the recipe's floor or when the value lies outside
-- the recipe's domain, and domain_status says which. A blank keeps its row, so an older report never stands in for it. Staging a measure does
-- not make it a predictor.
{{ config(materialized='table') }}

with

measures as (
    -- One row per cost-report recipe row: the value or numerator column, the denominator column and the rule; the reporting-days divisor
    -- of per_day and ratio_per_day_denominator is the report's own reporting_days. The review decision comes from the registry control
    -- dimension.
    select
        recipe.measure_control,
        recipe.rule,
        max(case when recipe.role in ('value', 'numerator') then recipe.value_column end) as numerator_column,
        max(case when recipe.role = 'denominator' then recipe.value_column end) as denominator_column,
        max(case when recipe.role in ('value', 'numerator') then recipe.domain_min end) as domain_min,
        max(case when recipe.role in ('value', 'numerator') then recipe.domain_max end) as domain_max,
        max(case when recipe.role = 'denominator' then recipe.denominator_floor end) as denominator_floor,
        any_value(control.review_decision) as review_decision
    from {{ ref('cost_report_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    group by
        recipe.measure_control,
        recipe.source_row,
        recipe.rule
),

reports as (
    select
        rpt_rec_num,
        ccn,
        fiscal_year,
        reporting_days,
        type_of_control,
        provider_type,
        {%- for column in cost_report_amount_columns() %}
        {{ column }}{% if not loop.last %},{% endif %}
        {%- endfor %}
    from {{ ref('fct_cost_report') }}
),

amounts as (
    select
        rpt_rec_num,
        column_name,
        amount
    from reports
    unpivot include nulls (amount for column_name in ({{ cost_report_amount_columns() | join(', ') }}))
),

codes as (
    select
        rpt_rec_num,
        column_name,
        code
    from reports
    unpivot include nulls (code for column_name in (type_of_control, provider_type))
),

ruled_measures as (
    -- The value by the rule before any domain or floor.
    select
        reports.rpt_rec_num,
        reports.ccn,
        reports.fiscal_year,
        measures.measure_control,
        measures.rule,
        measures.review_decision,
        numerators.amount as numerator,
        denominators.amount as denominator,
        cast(null as varchar) as value_code,
        measures.domain_min,
        measures.domain_max,
        measures.denominator_floor,
        case measures.rule
            when 'value' then numerators.amount
            when 'ratio' then numerators.amount / nullif(denominators.amount, 0)
            when 'per_day' then numerators.amount / nullif(reports.reporting_days, 0)
            when 'ratio_per_day_denominator'
                then numerators.amount / nullif(denominators.amount / nullif(reports.reporting_days, 0), 0)
        end as ruled_value
    from measures
    inner join amounts as numerators on measures.numerator_column = numerators.column_name
    inner join reports on numerators.rpt_rec_num = reports.rpt_rec_num
    left join amounts as denominators
        on
            numerators.rpt_rec_num = denominators.rpt_rec_num
            and measures.denominator_column = denominators.column_name
    where measures.rule <> 'code'
),

numeric_measures as (
    -- A blank numerator, a denominator that is missing or not above the floor or a value outside the domain gives a null value and the status that
    -- names the cause.
    select
        rpt_rec_num,
        ccn,
        fiscal_year,
        measure_control,
        rule,
        review_decision,
        numerator,
        denominator,
        value_code,
        case
            when denominator_floor is not null and (denominator is null or denominator <= denominator_floor) then null
            when ruled_value < domain_min or ruled_value > domain_max then null
            else ruled_value
        end as value_number,
        case
            when numerator is null then 'not_published'
            when denominator_floor is not null and (denominator is null or denominator <= denominator_floor) then 'denominator_not_positive'
            when ruled_value < domain_min or ruled_value > domain_max then 'out_of_domain'
            else 'in_domain'
        end as domain_status
    from ruled_measures
),

code_measures as (
    select
        reports.rpt_rec_num,
        reports.ccn,
        reports.fiscal_year,
        measures.measure_control,
        measures.rule,
        measures.review_decision,
        cast(null as double) as numerator,
        cast(null as double) as denominator,
        codes.code as value_code,
        cast(null as double) as value_number,
        case when codes.code is null then 'not_published' else 'in_domain' end as domain_status
    from measures
    inner join codes on measures.numerator_column = codes.column_name
    inner join reports on codes.rpt_rec_num = reports.rpt_rec_num
    where measures.rule = 'code'
),

combined as (
    select * from numeric_measures
    union all
    select * from code_measures
)

select
    *,
    rpt_rec_num || ':' || measure_control as measure_key
from combined
