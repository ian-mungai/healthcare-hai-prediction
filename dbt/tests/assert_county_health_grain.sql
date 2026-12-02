-- Fails for a repeated grain: a PLACES release with two rows of one published value for one county, measure, value type and
-- data year (two rows with different values are kept: the spine holds them as held_in_staging, owner decision "PLACES
-- same-edition disagreements"); the geographic variation file with two values for one county, year, age level and field; a WONDER export with two rows for
-- one county and year [451] [454] [457].
select
    'places' as checked_source,
    member_sha256 || ':' || county_fips || ':' || measureid || ':' || datavaluetypeid || ':' || data_year as grain
from {{ ref('int_places_county_values') }}
group by member_sha256, county_fips, measureid, datavaluetypeid, data_year, data_value_published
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
