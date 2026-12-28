-- Fails for each spine row whose county_fips comes from a source that does not end strictly before the window start, whose
-- label or period end does not match the value, or whose source is not the latest eligible one: a snapshot's county, or a HUD
-- quarter of the spine's ZIP and state [616] [698]. The county is recomputed from the source and dim_county: a code that ended before
-- the window start with exactly one successor must give the successor and a label that ends in _successor, and every other code
-- must stay with a plain label.
with

spine as (
    select
        ccn,
        window_start,
        pos_period_end,
        state_code,
        zip_code,
        county_fips,
        county_source,
        county_source_period_end,
        case when ends_with(county_source, '_successor') then left(county_source, length(county_source) - 10) else county_source end as source_kind,
        coalesce(ends_with(county_source, '_successor'), false) as is_successor
    from {{ ref('int_hospital_spine') }}
),

source_counties as (
    select
        spine.ccn,
        spine.window_start,
        snapshots.county_fips
    from spine
    inner join {{ ref('fct_pos_snapshot') }} as snapshots
        on
            spine.ccn = snapshots.ccn
            and spine.county_source_period_end = snapshots.period_end
    where spine.source_kind in ('pos_own', 'pos_earlier')
    union all
    select
        spine.ccn,
        spine.window_start,
        quarters.county_fips
    from spine
    inner join {{ ref('bridge_zip_county') }} as quarters
        on
            spine.zip_code = quarters.zip_code
            and spine.state_code = quarters.usps_state
            and spine.county_source_period_end = quarters.quarter_end_date
    where spine.source_kind = 'hud_quarter'
),

expected as (
    select
        source_counties.ccn,
        source_counties.window_start,
        counties.county_fips is not null as is_successor,
        case when counties.county_fips is null then source_counties.county_fips else counties.successor_county_fips end as county_fips
    from source_counties
    left join {{ ref('dim_county') }} as counties
        on
            source_counties.county_fips = counties.county_fips
            and counties.is_retired
            and counties.successor_county_fips not like '%;%'
            and source_counties.window_start > counties.retired_effective_date
)

select
    spine.ccn,
    spine.window_start,
    spine.county_fips,
    spine.county_source,
    spine.county_source_period_end
from spine
where
    (spine.county_fips is null and (spine.county_source is not null or spine.county_source_period_end is not null))
    or (
        spine.county_fips is not null
        and (spine.county_source is null or spine.county_source_period_end is null or spine.county_source_period_end >= spine.window_start)
    )
    or (spine.source_kind = 'pos_own' and spine.county_source_period_end is distinct from spine.pos_period_end)
    or (
        spine.county_fips is not null
        and not exists (
            select 1
            from expected
            where
                expected.ccn = spine.ccn
                and expected.window_start = spine.window_start
                and expected.county_fips = spine.county_fips
                and expected.is_successor = spine.is_successor
        )
    )
    or (
        spine.source_kind = 'pos_earlier'
        and (
            spine.county_source_period_end < (spine.window_start - interval 24 month)::date
            or exists (
                select 1
                from {{ ref('fct_pos_snapshot') }} as snapshots
                where
                    snapshots.ccn = spine.ccn
                    and snapshots.period_end > spine.county_source_period_end
                    and snapshots.period_end < spine.window_start
            )
        )
    )
    or (
        spine.source_kind = 'hud_quarter'
        and exists (
            select 1
            from {{ ref('bridge_zip_county') }} as quarters
            where
                quarters.zip_code = spine.zip_code
                and quarters.usps_state = spine.state_code
                and quarters.county_fips not like '091%'
                and quarters.quarter_end_date > spine.county_source_period_end
                and quarters.quarter_end_date < spine.window_start
        )
    )
