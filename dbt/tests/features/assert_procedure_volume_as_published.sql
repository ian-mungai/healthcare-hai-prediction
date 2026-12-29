-- Fails for each spine hospital-window whose procedure volume (C087.01, C087.02) is not the sum of the published DRG discharges in the last data year with a
-- DRG file that ends before the HAI window start. The expected rows are worked out here from the spine, fct_medicare_inpatient_drg and literal DRG codes, so
-- a row that the model leaves out fails too. A hospital that this year does not list, or lists without one of the codes, has no value: never 0 and never the
-- sum of an earlier year. A hospital that no DRG file lists has no period.
with

codes as (
    select
        code_list.measure_control,
        code_list.drg_cd
    from (values ('C087.01', '329'), ('C087.01', '330'), ('C087.01', '331'), ('C087.02', '742'), ('C087.02', '743')) as code_list (measure_control, drg_cd)
),

listed_hospitals as (
    select distinct ccn
    from {{ ref('fct_medicare_inpatient_drg') }}
),

latest_years as (
    select
        spine.spine_key,
        max(years.data_year) as data_year
    from {{ ref('int_hospital_spine') }} as spine
    inner join listed_hospitals on spine.ccn = listed_hospitals.ccn
    inner join {{ ref('fct_medicare_inpatient_drg') }} as years on spine.window_start > make_date(years.data_year, 12, 31)
    group by spine.spine_key
),

expected as (
    select
        spine.spine_key,
        codes.measure_control,
        latest_years.data_year,
        sum(cells.tot_dschrgs) as published_discharges
    from {{ ref('int_hospital_spine') }} as spine
    cross join codes
    left join latest_years on spine.spine_key = latest_years.spine_key
    left join {{ ref('fct_medicare_inpatient_drg') }} as cells
        on
            spine.ccn = cells.ccn
            and latest_years.data_year = cells.data_year
            and codes.drg_cd = cells.drg_cd
    group by
        spine.spine_key,
        codes.measure_control,
        latest_years.data_year
)

select
    expected.spine_key || ':' || expected.measure_control as row_key,
    case
        when volumes.alignment_key is null then 'volume row missing'
        when coalesce(year(volumes.period_end), 0) <> coalesce(expected.data_year, 0) then 'not the last data year before the start'
        else 'not the sum of the published discharges'
    end as failure
from expected
left join {{ ref('int_spine_hospital_measures') }} as volumes
    on
        expected.spine_key = volumes.spine_key
        and expected.measure_control = volumes.measure_control
where
    volumes.alignment_key is null
    or year(volumes.period_end) is distinct from expected.data_year
    or volumes.value_number is distinct from expected.published_discharges
