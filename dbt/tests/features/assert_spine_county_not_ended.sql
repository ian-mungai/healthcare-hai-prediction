-- Fails for each spine row that still holds a county code that ended before its window start and has exactly one successor: the
-- model did not replace the code, or the successor itself ended before the start, so the spine needs the next code of the chain.
select
    spine.ccn,
    spine.window_start,
    spine.county_fips,
    counties.retired_effective_date,
    counties.successor_county_fips
from {{ ref('int_hospital_spine') }} as spine
inner join {{ ref('dim_county') }} as counties
    on spine.county_fips = counties.county_fips
where
    counties.is_retired
    and counties.successor_county_fips not like '%;%'
    and counties.retired_effective_date < spine.window_start
