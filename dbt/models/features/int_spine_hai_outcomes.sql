-- One row per spine hospital-window (calendar year) and HAI infection type: the published SIR, its bounds and counts by
-- exact measure ID, tokens kept as text with a null number, the SIR footnote and its codes, and the spine's population
-- flags. A part whose file was first published after the last 2015-baseline review is held and counted, never used; the
-- same file published again later stays reviewed. A part held in staging is counted too, and the alignment status says
-- which. Each part keeps its footnote. No value is derived (alignment step AL1, failure modes 549 to 563,
-- plans/alignment_20261008/failure_modes_al1.md and gap_review_al1.md).
{{ config(materialized='table') }}

with

spine as (
    select
        ccn,
        window_year,
        window_start,
        spine_key,
        is_primary_population,
        is_sensitivity_population,
        is_connecticut,
        is_maryland
    from {{ ref('int_hospital_spine') }}
),

types as (
    {%- for hai_type in hai_outcome_types() %}
    select '{{ hai_type }}' as hai_type
    {%- if not loop.last %}
    union all
    {%- endif %}
    {%- endfor %}
),

calendar_parts as (
    -- The spine's calendar-year windows only [549].
    select
        windows.entity_id as ccn,
        year(windows.window_start) as window_year,
        left(windows.measure_id, 5) as hai_type,
        substr(windows.measure_id, 7) as part,
        windows.measure_name,
        windows.score,
        windows.footnote,
        windows.compared_to_national,
        windows.release_date,
        coalesce(list_min(releases.publication_dates) <= {{ hai_baseline_reviewed_through() }}, false) as is_baseline_reviewed
    from {{ ref('fct_hai_hospital_window') }} as windows
    left join {{ ref('dim_release') }} as releases on windows.member_sha256 = releases.member_sha256
    where
        month(windows.window_start) = 1
        and day(windows.window_start) = 1
        and windows.window_end = make_date(year(windows.window_start), 12, 31)
),

pivoted as (
    select
        ccn,
        window_year,
        hai_type,
        {%- for part, column in hai_outcome_parts() %}
        max(score) filter (where part = '{{ part }}' and is_baseline_reviewed) as {{ column }}_text,
        max(footnote) filter (where part = '{{ part }}' and is_baseline_reviewed) as {{ column }}_footnote,
        {%- endfor %}
        max(measure_name) filter (where part = 'SIR' and is_baseline_reviewed) as measure_name,
        max(compared_to_national) filter (where part = 'SIR' and is_baseline_reviewed) as sir_compared_to_national,
        max(release_date) filter (where is_baseline_reviewed) as release_date,
        count(*) filter (where is_baseline_reviewed) as published_parts,
        count(*) filter (where not is_baseline_reviewed) as baseline_held_parts
    from calendar_parts
    group by
        ccn,
        window_year,
        hai_type
),

staging_holds as (
    -- Calendar-year parts that staging held (for example two rows on one release date that differ) [562].
    select
        entity_id as ccn,
        year(window_start) as window_year,
        left(measure_id, 5) as hai_type,
        count(distinct measure_id) as staging_held_parts
    from {{ ref('fct_hai_window_hold') }}
    where
        bronze_table = 'cms_hai_hospital'
        and month(window_start) = 1
        and day(window_start) = 1
        and window_end = make_date(year(window_start), 12, 31)
    group by
        entity_id,
        year(window_start),
        left(measure_id, 5)
),

joined as (
    select
        spine.ccn,
        spine.window_year,
        spine.window_start,
        types.hai_type,
        pivoted.measure_name,
        {%- for part, column in hai_outcome_parts() %}
        pivoted.{{ column }}_text,
        {{ strict_number('pivoted.' ~ column ~ '_text') }} as {{ column }},
        pivoted.{{ column }}_footnote,
        {%- endfor %}
        pivoted.sir_compared_to_national,
        {{ hai_footnote_codes('pivoted.sir_footnote') }} as sir_footnote_codes,
        pivoted.release_date,
        coalesce(pivoted.published_parts, 0) as published_parts,
        coalesce(pivoted.baseline_held_parts, 0) as baseline_held_parts,
        coalesce(staging_holds.staging_held_parts, 0) as staging_held_parts,
        {{ strict_number('pivoted.sir_text') }} is not null as has_sir,
        spine.spine_key,
        spine.is_primary_population,
        spine.is_sensitivity_population,
        spine.is_connecticut,
        spine.is_maryland,
        spine.spine_key || ':' || types.hai_type as outcome_key
    from spine
    cross join types
    left join pivoted
        on
            spine.ccn = pivoted.ccn
            and spine.window_year = pivoted.window_year
            and types.hai_type = pivoted.hai_type
    left join staging_holds
        on
            spine.ccn = staging_holds.ccn
            and spine.window_year = staging_holds.window_year
            and types.hai_type = staging_holds.hai_type
)

-- A published part makes a row aligned; held parts without a published one make it held; the population stays in its
-- flags [560].
select
    *,
    case
        when published_parts > 0 then 'aligned'
        when baseline_held_parts + staging_held_parts > 0 then 'held_in_staging'
        else 'not_in_source'
    end as alignment_status
from joined
