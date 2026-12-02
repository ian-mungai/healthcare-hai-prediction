-- Fails for a repeated grain: a PLACES release with two identical observations for one county, measure, value type and data year (the
-- same typed value, limits, footnote and population, or the same suppression state; two rows that differ in value are held in silver as
-- value_hold_reason = held_in_staging, owner decision "PLACES same-edition disagreements"); the geographic variation file with two values for
-- one county, year, age level and field; a WONDER export with two rows for one county and year [451] [454] [457].
select
    'places' as checked_source,
    member_sha256 || ':' || county_fips || ':' || measureid || ':' || datavaluetypeid || ':' || data_year as grain
from {{ ref('int_places_county_values') }}
group by
    member_sha256, county_fips, measureid, datavaluetypeid, data_year, data_value, low_confidence_limit, high_confidence_limit, footnote_symbol,
    total_population, value_hold_reason,
    case when value_hold_reason is not null then data_value_published when trim(data_value_published) = '*' then '*' end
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
