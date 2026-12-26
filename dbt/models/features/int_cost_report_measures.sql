-- One row per cost report and registry measure control of the cost-report recipe: the value by the recipe's rule (value, code, ratio, per_day, per_year,
-- ratio_per_year, ratio_per_day_denominator or ratio_per_year_per_day_denominator); a zero or missing denominator gives null, never infinity (failure modes 339
-- and 340). per_year scales an amount that adds up over time to 365 days with the days of its report, so a short report compares with a full year. The two
-- ratio_per_year rules scale the numerator in the same way before they divide it by a level, such as staff or beds. The value is null, and domain_status names
-- the first cause, when the report leaves the value or numerator blank, when an amount of the measure is impossible (exact_units gives no number for it), when
-- the control's denominator is not above the recipe's floor, when a rule by day or year meets a report without a number of days above 0, or when the value
-- lies outside the recipe's domain. Each of them keeps its row, so an older report never stands in for it. The bounds are held against the exact fraction of
-- the amounts and never against the rounded quotient. value_fraction is that fraction in lowest terms, so two reports have one rate exactly when they have one
-- fraction. value_number comes from this fraction alone: its two parts become doubles and are divided once. That is the double nearest to the exact value when
-- neither part is above 2^53, and less than 3 units in the last place from it otherwise. Staging a measure does not make it a predictor.
{{ config(materialized='table') }}

with

measures as (
    -- One row per cost-report recipe row: the value or numerator column, the denominator column and the rule; the reporting-days divisor
    -- of every rule by day or year is the report's own reporting_days. The review decision comes from the registry control dimension.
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

measured_amounts as (
    -- The amounts of each measure as reported and as whole numbers, with the days and the limits of its report and recipe.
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
        reports.reporting_days,
        {{ exact_units('numerators.amount') }} as numerator_units,
        {{ exact_units('denominators.amount') }} as denominator_units,
        measures.rule in ('per_day', 'per_year', 'ratio_per_year', 'ratio_per_day_denominator', 'ratio_per_year_per_day_denominator')
        and coalesce(reports.reporting_days, 0) <= 0 as is_without_days
    from measures
    inner join amounts as numerators on measures.numerator_column = numerators.column_name
    inner join reports on numerators.rpt_rec_num = reports.rpt_rec_num
    left join amounts as denominators
        on
            numerators.rpt_rec_num = denominators.rpt_rec_num
            and measures.denominator_column = denominators.column_name
    where measures.rule <> 'code'
),

exact_measures as (
    -- The value by the rule before any domain or floor, as one dividend and one divisor in whole numbers; a rule by day or year without a number of days has no
    -- divisor.
    select
        *,
        (numerator is not null and numerator_units is null) or (denominator is not null and denominator_units is null) as has_impossible_amount,
        case
            when rule in ('per_year', 'ratio_per_year', 'ratio_per_year_per_day_denominator') then numerator_units * 365
            when rule = 'ratio_per_day_denominator' then numerator_units * reporting_days
            else numerator_units
        end as dividend,
        case
            when is_without_days then null
            when rule = 'value' then cast(100000000 as hugeint)
            when rule in ('per_day', 'per_year') then cast(100000000 as hugeint) * reporting_days
            when rule = 'ratio_per_year' then denominator_units * reporting_days
            else denominator_units
        end as divisor
    from measured_amounts
),

signed_measures as (
    -- The divisor is made positive, so a comparison keeps its direction.
    select
        * exclude (dividend, divisor),
        dividend * sign(divisor) as dividend,
        abs(divisor) as divisor
    from exact_measures
),

judged_measures as (
    -- The first cause that removes the value, and the fraction in lowest terms. The bounds have at most two decimals, so a hundred times a bound is a whole
    -- number.
    select
        *,
        case
            when numerator is null then 'not_published'
            when has_impossible_amount then 'out_of_domain'
            when denominator_floor is not null and (denominator is null or denominator <= denominator_floor) then 'denominator_not_positive'
            when is_without_days then 'no_reporting_days'
            when
                dividend * 100 < cast(round(domain_min * 100) as hugeint) * divisor
                or dividend * 100 > cast(round(domain_max * 100) as hugeint) * divisor
                then 'out_of_domain'
            else 'in_domain'
        end as domain_status,
        case
            when divisor > 0 then cast(dividend // gcd(dividend, divisor) as varchar) || '/' || cast(divisor // gcd(dividend, divisor) as varchar)
        end as value_fraction
    from signed_measures
),

numeric_measures as (
    -- A value with a cause for removal is null. The parts of the fraction become doubles from their text, because the cast of a hugeint does not always give
    -- the nearest double. A kept value stays inside its bounds when the quotient of two rounded parts does not.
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
            when domain_status = 'in_domain' and value_fraction is not null
                then
                    least(
                        greatest(cast(split_part(value_fraction, '/', 1) as double) / cast(split_part(value_fraction, '/', 2) as double), domain_min),
                        domain_max
                    )
        end as value_number,
        value_fraction,
        domain_status
    from judged_measures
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
        cast(null as varchar) as value_fraction,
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
