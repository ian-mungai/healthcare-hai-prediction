-- Fails for each county derived row that is missing or has the wrong value or period (design 2.11). Density (C191 density_log) is the natural log of the SVI
-- population over the area in square miles of the latest SVI edition, over all counties, that ends before the window start; the row takes the period of that
-- edition. It is null when that edition does not hold the county or when its population or area is missing, has two values or is not above 0: no older
-- edition stands in for it. It is also null when a geography of the hospital (its old county or its planning region) holds only one of the two.
-- The ordinal of the rural-urban continuum code (C198) is the code as a number from 1 to 9 and is null for any other text. The expected values come from
-- the gold SVI and RUCC rows and the spine, not from the parent rows of the model.

with

geos as (
    select
        spine_key,
        window_start,
        county_fips as geo_fips
    from {{ ref('int_hospital_spine') }}
    where county_fips is not null
    union
    select
        spine_key,
        window_start,
        planning_region_fips as geo_fips
    from {{ ref('int_hospital_spine') }}
    where planning_region_fips is not null
),

source_editions as (
    -- The latest edition of the whole source before each window start.
    select
        window_starts.window_start,
        max(make_date(svi.edition::integer, 12, 31)) as period_end
    from (select distinct window_start from geos) as window_starts
    inner join {{ ref('fct_svi_county_value') }} as svi on window_starts.window_start > make_date(svi.edition::integer, 12, 31)
    group by window_starts.window_start
),

svi_values as (
    select
        geos.spine_key,
        svi.field,
        source_editions.period_end,
        count(distinct svi.value_number) as value_count,
        count(*) filter (where svi.value_number is null) as missing_count,
        max(svi.value_number) as value_number
    from geos
    inner join source_editions on geos.window_start = source_editions.window_start
    inner join {{ ref('fct_svi_county_value') }} as svi
        on
            geos.geo_fips = svi.county_fips
            and source_editions.period_end = make_date(svi.edition::integer, 12, 31)
    where svi.field in ('e_totpop', 'area_sqmi')
    group by
        geos.spine_key,
        svi.field,
        source_editions.period_end
),

geography_fields as (
    select
        geos.spine_key,
        geos.geo_fips,
        count(distinct svi.field) as field_count
    from geos
    inner join source_editions on geos.window_start = source_editions.window_start
    inner join {{ ref('fct_svi_county_value') }} as svi
        on
            geos.geo_fips = svi.county_fips
            and source_editions.period_end = make_date(svi.edition::integer, 12, 31)
    where svi.field in ('e_totpop', 'area_sqmi')
    group by
        geos.spine_key,
        geos.geo_fips
),

incomplete_hospitals as (
    select distinct spine_key
    from geography_fields
    where field_count < 2
),

latest_editions as (
    select
        svi_values.spine_key,
        svi_values.period_end,
        max(svi_values.value_number) filter (
            where svi_values.field = 'e_totpop' and svi_values.value_count = 1 and svi_values.missing_count = 0 and incomplete_hospitals.spine_key is null
        ) as population,
        max(svi_values.value_number) filter (
            where svi_values.field = 'area_sqmi' and svi_values.value_count = 1 and svi_values.missing_count = 0 and incomplete_hospitals.spine_key is null
        ) as area
    from svi_values
    left join incomplete_hospitals on svi_values.spine_key = incomplete_hospitals.spine_key
    group by
        svi_values.spine_key,
        svi_values.period_end
),

density as (
    select
        spine.spine_key,
        'C191' as measure_control,
        'density_log' as derived_field,
        latest_editions.period_end as expected_period_end,
        case when latest_editions.population > 0 and latest_editions.area > 0 then ln(latest_editions.population / latest_editions.area) end as expected_value
    from {{ ref('int_hospital_spine') }} as spine
    left join latest_editions on spine.spine_key = latest_editions.spine_key
),

rucc as (
    select
        spine_key,
        measure_control,
        'rucc_code_ordinal' as derived_field,
        period_end as expected_period_end,
        case when try_cast(value_text as integer) between 1 and 9 then try_cast(value_text as integer) end as expected_value
    from {{ ref('int_spine_county_measures') }}
    where
        measure_source = 'rucc'
        and measure_control = 'C198'
        and field = 'rucc_code'
),

expected as (
    select * from density
    union all
    select * from rucc
),

published as (
    select
        spine_key,
        measure_control,
        field,
        alignment_key,
        period_end,
        value_number
    from {{ ref('int_spine_county_context') }}
    where field = 'density_log'
    union all
    select
        spine_key,
        measure_control,
        field,
        alignment_key,
        period_end,
        value_number
    from {{ ref('int_spine_county_measures') }}
    where field = 'rucc_code_ordinal'
)

select
    expected.spine_key || ':' || expected.measure_control || ':' || expected.derived_field as row_key,
    case
        when published.alignment_key is null then 'derived row missing'
        when (published.period_end is null) <> (expected.expected_period_end is null) or published.period_end <> expected.expected_period_end
            then 'derived period differs from the period of the parent'
        else 'derived value differs from the arithmetic of the parent'
    end as failure
from expected
left join published
    on
        expected.spine_key = published.spine_key
        and expected.measure_control = published.measure_control
        and expected.derived_field = published.field
where
    published.alignment_key is null
    or (published.period_end is null) <> (expected.expected_period_end is null)
    or published.period_end <> expected.expected_period_end
    or (published.value_number is null) <> (expected.expected_value is null)
    or abs(published.value_number - expected.expected_value) > 0.000000001
