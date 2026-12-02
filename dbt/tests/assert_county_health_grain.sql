-- Fails for a repeated grain: a PLACES release with two identical observations for one county, measure, value type and data year (the
-- same published value, limits, footnote and population, compared before silver masks a held pair's values; two rows that differ in value are held in silver as
-- value_hold_reason = held_in_staging, owner decision "PLACES same-edition disagreements"); the geographic variation file with two values for
-- one county, year, age level and field; a WONDER export with two rows for one county and year [451] [454] [457].
select
    'places' as checked_source,
    silver.member_sha256 || ':' || silver.county_fips || ':' || silver.measureid || ':' || silver.datavaluetypeid || ':' || silver.data_year as grain
from {{ ref('int_places_county_values') }} as silver
inner join {{ ref('stg_places') }} as staged
    on silver.member_sha256 = staged._member_sha256 and silver.source_row_number = staged._row_number
group by
    silver.member_sha256, silver.county_fips, silver.measureid, silver.datavaluetypeid, silver.data_year,
    {{ strict_number('staged.data_value') }}, coalesce(trim(staged.data_value) = '*', false),
    {{ strict_number('staged.low_confidence_limit') }}, {{ strict_number('staged.high_confidence_limit') }},
    silver.footnote_symbol, silver.total_population
having count(*) > 1
union all
select
    'geographic_variation' as checked_source,
    member_sha256 || ':' || county_fips || ':' || data_year || ':' || bene_age_lvl || ':' || field as grain
from {{ ref('int_gv_county_values') }}
group by member_sha256, county_fips, data_year, bene_age_lvl, field
having count(*) > 1
union all
select
    'wonder' as checked_source,
    member_sha256 || ':' || county_fips || ':' || data_year as grain
from {{ ref('int_wonder_county_deaths') }}
group by member_sha256, county_fips, data_year
having count(*) > 1
