-- Fails when int_cost_report_domain_checks differs, for any control and fiscal year that states a domain or a floor or has an impossible amount, from the
-- counts recomputed here from the numerator, the denominator and the recipe bounds, or from the nulls that int_cost_report_measures produced for these causes;
-- for each row whose domain_status, value_number or value_fraction is not the one worked out here; and for a recipe bound with more than two decimals, which
-- the comparisons could not hold exactly. A row with a blank numerator has the status not_published, whatever else is wrong with it, and is in no count. The
-- recomputation reads neither domain_status nor value_fraction, so columns and counts that agree with each other but not with the data fail. Whole numbers
-- decide the status: the numerator is compared with the bound times the denominator, without a quotient. The number is held for equality without a tolerance:
-- a kept value must be there, and one unit in its last place is a failure.
with

bounds as (
    select
        measure_control,
        max(case when role in ('value', 'numerator') then domain_min end) as domain_min,
        max(case when role in ('value', 'numerator') then domain_max end) as domain_max,
        max(case when role = 'denominator' then denominator_floor end) as denominator_floor
    from {{ ref('cost_report_measures_recipe') }}
    group by measure_control
),

inputs as (
    -- The amounts from the same inputs the model reads, in whole numbers.
    select
        measures.measure_key,
        measures.measure_control,
        measures.rule,
        measures.fiscal_year,
        measures.value_number,
        measures.value_fraction,
        measures.domain_status,
        measures.numerator as reported_numerator,
        measures.denominator as reported_denominator,
        bounds.domain_min,
        bounds.domain_max,
        bounds.denominator_floor,
        reports.reporting_days,
        {{ exact_units('measures.numerator') }} as numerator,
        {{ exact_units('measures.denominator') }} as denominator
    from {{ ref('int_cost_report_measures') }} as measures
    inner join bounds on measures.measure_control = bounds.measure_control
    inner join {{ ref('fct_cost_report') }} as reports on measures.rpt_rec_num = reports.rpt_rec_num
    where measures.rule <> 'code'
),

fractions as (
    -- The value by the rule before any bound, as one dividend and one divisor; no divisor for a rule by day or year without a number of days above 0.
    select
        *,
        case
            when rule = 'ratio_per_day_denominator' then numerator * reporting_days
            when rule in ('per_year', 'ratio_per_year', 'ratio_per_year_per_day_denominator') then numerator * 365
            else numerator
        end as dividend,
        case
            when rule = 'value' then 100000000::hugeint
            when rule = 'ratio' then denominator
            when reporting_days > 0
                then case
                    when rule in ('per_day', 'per_year') then 100000000::hugeint * reporting_days
                    when rule = 'ratio_per_year' then denominator * reporting_days
                    else denominator
                end
        end as divisor
    from inputs
),

placed as (
    -- The dividend less each bound times the divisor, in hundredths, because a bound has at most two decimals. A negative divisor turns the sign around.
    select
        *,
        (100 * dividend - round(100 * domain_min)::hugeint * divisor) * sign(divisor) as above_min,
        (100 * dividend - round(100 * domain_max)::hugeint * divisor) * sign(divisor) as above_max
    from fractions
),

reduced as (
    -- The dividend and the divisor in lowest terms with a positive divisor; both null without a divisor.
    select
        *,
        case when divisor <> 0 then dividend * sign(divisor) // gcd(dividend, divisor) end as reduced_dividend,
        case when divisor <> 0 then abs(divisor) // gcd(dividend, divisor) end as reduced_divisor
    from placed
),

classified as (
    -- The first cause that removes the value, in the order of the contract; null for a value that is kept or that has no divisor. The number is the quotient of
    -- the two reduced parts as doubles, each read from its text, held inside the bounds.
    select
        measure_key,
        measure_control,
        fiscal_year,
        value_number,
        value_fraction,
        domain_status,
        domain_min is not null or domain_max is not null or denominator_floor is not null as has_own_rule,
        coalesce(divisor <> 0, false) as has_quotient,
        reduced_dividend::varchar || '/' || reduced_divisor::varchar as expected_fraction,
        case
            when reduced_divisor is not null
                then least(greatest(reduced_dividend::varchar::double / reduced_divisor::varchar::double, domain_min), domain_max)
        end as quotient,
        case
            when reported_numerator is null then 'blank'
            when numerator is null or (reported_denominator is not null and denominator is null) then 'impossible amount'
            when denominator_floor is not null and (reported_denominator is null or reported_denominator <= denominator_floor) then 'bad denominator'
            when rule not in ('value', 'ratio') and coalesce(reporting_days, 0) <= 0 then 'no days'
            when above_min < 0 or above_max > 0 then 'outside the bounds'
        end as cause
    from reduced
),

expected as (
    select
        measure_control,
        fiscal_year,
        count(*) as rows_evaluated,
        count(*) filter (where cause in ('impossible amount', 'outside the bounds')) as rows_out_of_domain,
        count(*) filter (where cause = 'bad denominator') as rows_bad_denominator,
        count(*) filter (where value_number is null and cause is distinct from 'no days' and (cause is not null or has_quotient)) as rows_nulled
    from classified
    where cause is distinct from 'blank'
    group by
        measure_control,
        fiscal_year
    having
        bool_or(has_own_rule)
        or count(*) filter (where cause = 'impossible amount') > 0
),

compared as (
    select
        expected.rows_evaluated as expected_evaluated,
        expected.rows_out_of_domain as expected_out_of_domain,
        expected.rows_bad_denominator as expected_bad_denominator,
        expected.rows_nulled as expected_nulled,
        checks.rows_evaluated as found_evaluated,
        checks.rows_out_of_domain as found_out_of_domain,
        checks.rows_bad_denominator as found_bad_denominator,
        coalesce(expected.measure_control, checks.measure_control) as measure_control,
        coalesce(expected.fiscal_year, checks.fiscal_year) as fiscal_year
    from expected
    full outer join {{ ref('int_cost_report_domain_checks') }} as checks
        on
            expected.measure_control = checks.measure_control
            and expected.fiscal_year is not distinct from checks.fiscal_year
)

select
    'count row differs from the recomputed counts' as failure,
    measure_control || ' ' || coalesce(fiscal_year::varchar, 'no year')
    || ' expected ' || coalesce(expected_evaluated::varchar, 'none') || '/' || coalesce(expected_out_of_domain::varchar, 'none')
    || '/' || coalesce(expected_bad_denominator::varchar, 'none')
    || ' found ' || coalesce(found_evaluated::varchar, 'none') || '/' || coalesce(found_out_of_domain::varchar, 'none')
    || '/' || coalesce(found_bad_denominator::varchar, 'none') as detail
from compared
where
    expected_evaluated is distinct from found_evaluated
    or expected_out_of_domain is distinct from found_out_of_domain
    or expected_bad_denominator is distinct from found_bad_denominator
union all
select
    'count model differs from the nulls the measure model produced' as failure,
    measure_control || ' ' || coalesce(fiscal_year::varchar, 'no year')
    || ' nulled ' || expected_nulled::varchar || ' counted ' || (found_out_of_domain + found_bad_denominator)::varchar as detail
from compared
where expected_nulled <> found_out_of_domain + found_bad_denominator
union all
select
    'domain status disagrees with the value' as failure,
    measure_key || ' ' || domain_status as detail
from classified
where
    domain_status is distinct from (
        case cause
            when 'blank' then 'not_published'
            when 'impossible amount' then 'out_of_domain'
            when 'bad denominator' then 'denominator_not_positive'
            when 'no days' then 'no_reporting_days'
            when 'outside the bounds' then 'out_of_domain'
            else 'in_domain'
        end
    )
union all
select
    'number differs from the stored amounts' as failure,
    measure_key || ' expected ' || coalesce((case when cause is null then quotient end)::varchar, 'none')
    || ' found ' || coalesce(value_number::varchar, 'none') as detail
from classified
where value_number is distinct from (case when cause is null then quotient end)
union all
select
    'fraction differs from the stored amounts' as failure,
    measure_key || ' expected ' || coalesce(expected_fraction, 'none') || ' found ' || coalesce(value_fraction, 'none') as detail
from classified
where value_fraction is distinct from expected_fraction
union all
select
    'bound with more than two decimals' as failure,
    measure_control as detail
from bounds
where
    round(domain_min, 2) <> domain_min
    or round(domain_max, 2) <> domain_max
