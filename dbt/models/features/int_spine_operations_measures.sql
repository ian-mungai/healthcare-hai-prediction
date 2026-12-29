-- One row per spine hospital-window and operations control (HHS capacity, ONC certified EHR, ownership and change of
-- ownership): HHS weeks that start and end in the calendar year before the window, the latest ONC performance period, the latest owner
-- release (owner flags and system size) and the change-of-ownership events before the window start, each as the registry's
-- exact field defines it, with its age in months and an alignment status (alignment step AL3b, failure modes 587 to 596,
-- plans/alignment_20261008/failure_modes_al3b.md).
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
        is_maryland,
        make_date(window_year - 1, 1, 1) as prior_year_start,
        make_date(window_year - 1, 12, 31) as prior_year_end,
        window_start - interval 1 year as change_window_start
    from {{ ref('int_hospital_spine') }}
),

hhs_controls as (
    -- One row per HHS capacity control of the recipe: its value or numerator field, then its denominator field. A closed control with
    -- no field stays in dim_registry_control only. The review decision comes from the registry control dimension.
    select
        recipe.measure_control,
        any_value(control.review_decision) as review_decision,
        list_filter(
            [
                max(case when recipe.role in ('value', 'numerator') then recipe.value_column end),
                max(case when recipe.role = 'denominator' then recipe.value_column end),
            ],
            field -> field is not null
        ) as field_list
    from {{ ref('hhs_onc_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    where recipe.fact = 'fct_hhs_capacity_week'
    group by
        recipe.measure_control,
        recipe.source_row
),

controls as (
    select
        measure_control,
        review_decision,
        'hhs_capacity' as measure_source
    from hhs_controls
    union all
    select
        recipe.measure_control,
        any_value(control.review_decision) as review_decision,
        'onc' as measure_source
    from {{ ref('hhs_onc_measures_recipe') }} as recipe
    inner join {{ ref('dim_registry_control') }} as control on recipe.measure_control = control.measure_control
    where recipe.fact = 'fct_onc_ehr_product'
    group by recipe.measure_control
    union all
    select
        bridge.measure_control,
        any_value(control.review_decision) as review_decision,
        'ownership' as measure_source
    from {{ ref('feature_bridge_ownership_measures') }} as bridge
    inner join {{ ref('dim_registry_control') }} as control on bridge.registry_control_sk = control.registry_control_sk
    group by bridge.measure_control
),

hhs_long as (
    -- Every published 7-day average or sum, one row per CCN, week, HHS hospital and field.
    unpivot (
        select
            ccn,
            collection_week,
            hospital_pk,
            columns('_7_day_(avg|sum)$')
        from {{ ref('fct_hhs_capacity_week') }}
        where ccn is not null
    )
    on columns('_7_day_(avg|sum)$')
    into name field value field_value
),

hhs_weeks as (
    -- A week with more than one HHS hospital for the CCN is skipped and counted [589].
    select
        ccn,
        collection_week,
        count(distinct hospital_pk) as hospitals
    from {{ ref('fct_hhs_capacity_week') }}
    where ccn is not null
    group by
        ccn,
        collection_week
),

hhs_fields as (
    select
        ccn,
        collection_week,
        field,
        -- Exact decimals, so sums do not depend on the order the engine adds them in [596].
        max(field_value)::decimal(38, 6) as field_value
    from hhs_long
    group by
        ccn,
        collection_week,
        field
),

hhs_values as (
    -- Each control's one or two fields per week [588].
    select
        hhs_weeks.ccn,
        hhs_weeks.collection_week,
        hhs_weeks.hospitals,
        hhs_controls.measure_control,
        first_field.field_value as first_value,
        second_field.field_value as second_value,
        len(hhs_controls.field_list) as field_count,
        hhs_controls.field_list[1] like '%\_7\_day\_sum' escape '\' as is_weekly_sum
    from hhs_weeks
    cross join hhs_controls
    left join hhs_fields as first_field
        on
            hhs_weeks.ccn = first_field.ccn
            and hhs_weeks.collection_week = first_field.collection_week
            and hhs_controls.field_list[1] = first_field.field
    left join hhs_fields as second_field
        on
            hhs_weeks.ccn = second_field.ccn
            and hhs_weeks.collection_week = second_field.collection_week
            and hhs_controls.field_list[2] = second_field.field
    where hhs_controls.field_list[1] <> ''
),

hhs_years as (
    -- The calendar year before the window [587]: ratio of sums, a sum of weekly sums or a mean of weekly averages. collection_week is the first day of a
    -- 7-day week, so a week that ends after December 31 would count days inside the window and is left out.
    select
        spine.spine_key,
        hhs_values.measure_control,
        spine.prior_year_start as period_start,
        spine.prior_year_end as period_end,
        bool_or(hhs_values.is_weekly_sum) as is_yearly_sum,
        case
            when any_value(hhs_values.field_count) = 2
                then
                    sum(hhs_values.first_value) filter (where hhs_values.hospitals = 1 and hhs_values.second_value is not null)
                    / nullif(sum(hhs_values.second_value) filter (where hhs_values.hospitals = 1 and hhs_values.first_value is not null), 0)
            when bool_or(hhs_values.is_weekly_sum) then sum(hhs_values.first_value) filter (where hhs_values.hospitals = 1)
            else avg(hhs_values.first_value) filter (where hhs_values.hospitals = 1)
        end as value_number,
        count(*) filter (
            where
            hhs_values.hospitals = 1
            and hhs_values.first_value is not null
            and (hhs_values.field_count = 1 or hhs_values.second_value is not null)
        ) as unit_count,
        count(*) filter (where hhs_values.hospitals > 1) as skipped_count
    from spine
    inner join hhs_values
        on
            spine.ccn = hhs_values.ccn
            and hhs_values.collection_week between spine.prior_year_start and spine.prior_year_end - 6
    group by
        spine.spine_key,
        hhs_values.measure_control,
        spine.prior_year_start,
        spine.prior_year_end
),

hhs_suppressed_weeks as (
    -- The suppressed counts by week. They are matched by window and control below, not carried through the join of every week with every control.
    select
        ccn,
        collection_week,
        unnest(suppressed_fields) as field
    from {{ ref('fct_hhs_capacity_week') }}
    where ccn is not null
),

hhs_suppressed as (
    -- The controls whose field has a suppressed week in the same year.
    select distinct
        spine.spine_key,
        hhs_controls.measure_control
    from spine
    inner join hhs_suppressed_weeks
        on
            spine.ccn = hhs_suppressed_weeks.ccn
            and hhs_suppressed_weeks.collection_week between spine.prior_year_start and spine.prior_year_end - 6
    inner join hhs_controls on hhs_suppressed_weeks.field = hhs_controls.field_list[1]
),

hhs as (
    -- A sum of weekly sums needs a full year: none of its weeks is suppressed for the field and at least 50 weeks are reported. Otherwise the number is
    -- missing and value_text names the reason. A field without any report in the year has neither.
    select
        hhs_years.spine_key,
        hhs_years.measure_control,
        hhs_years.period_start,
        hhs_years.period_end,
        hhs_years.unit_count,
        hhs_years.skipped_count,
        'hhs_capacity' as measure_source,
        false as is_conflict,
        case
            when hhs_years.is_yearly_sum and hhs_suppressed.spine_key is not null then 'suppressed_weeks'
            when hhs_years.is_yearly_sum and hhs_years.unit_count between 1 and 49 then 'fewer_than_50_weeks'
        end as value_text,
        case
            when not hhs_years.is_yearly_sum or (hhs_suppressed.spine_key is null and hhs_years.unit_count >= 50) then hhs_years.value_number
        end as value_number
    from hhs_years
    left join hhs_suppressed
        on
            hhs_years.spine_key = hhs_suppressed.spine_key
            and hhs_years.measure_control = hhs_suppressed.measure_control
),

onc_periods as (
    -- One performance period per facility; the latest that ends before the start is chosen below, the later start when two end on the same day [590] [591].
    -- A list and a count need the name or ID of every product of the period: with one missing they have no value, never a part or 0.
    select
        ccn,
        start_date,
        end_date,
        count(distinct meets_criteria_for_promoting_interoperability_of_ehrs) as flag_versions,
        case when bool_or(meets_criteria_for_promoting_interoperability_of_ehrs) then 'Y' else 'N' end as flag,
        case when count(developer_name) = count(*) then string_agg(distinct developer_name, '; ' order by developer_name) end as developers,
        case when count(developer_name) = count(*) then count(distinct developer_name) end as developer_count,
        case when count(chpl_id) = count(*) then count(distinct chpl_id) end as products,
        case when count(cehrt_id) = count(*) then string_agg(distinct cehrt_id, '; ' order by cehrt_id) end as cehrt_ids
    from {{ ref('fct_onc_ehr_product') }}
    where ccn is not null
    group by
        ccn,
        start_date,
        end_date
),

onc_latest as (
    select
        onc_periods.ccn,
        onc_periods.start_date,
        onc_periods.end_date,
        onc_periods.flag_versions,
        onc_periods.flag,
        onc_periods.developers,
        onc_periods.developer_count,
        onc_periods.products,
        onc_periods.cehrt_ids,
        spine.spine_key,
        row_number() over (partition by spine.spine_key order by onc_periods.end_date desc, onc_periods.start_date desc) as recency
    from spine
    inner join onc_periods
        on
            spine.ccn = onc_periods.ccn
            and spine.window_start > onc_periods.end_date
),

onc as (
    select
        onc_latest.spine_key,
        controls.measure_control,
        onc_latest.start_date as period_start,
        onc_latest.end_date as period_end,
        'onc' as measure_source,
        1 as unit_count,
        0 as skipped_count,
        case controls.measure_control
            when 'C071' then case when onc_latest.flag_versions = 1 then onc_latest.flag end
            when 'C072' then onc_latest.developers
            when 'C074' then onc_latest.cehrt_ids
        end as value_text,
        case controls.measure_control
            when 'C072' then onc_latest.developer_count
            when 'C073' then onc_latest.products
        end::double as value_number,
        controls.measure_control = 'C071' and onc_latest.flag_versions > 1 as is_conflict
    from onc_latest
    inner join controls on controls.measure_source = 'onc'
    where onc_latest.recency = 1
),

enrollment_ccns as (
    -- Owner rows reach a hospital only through an enrollment ID with a CCN [593], as the enrollment file of the same month lists it: an enrollment can
    -- move to another hospital.
    select distinct
        enrollment_id,
        ccn,
        period_end
    from {{ ref('fct_enrollment_release') }}
    where
        enrollment_id is not null
        and ccn is not null
),

owner_links as (
    -- Each owner release and the hospitals that its enrollments have in the month of the release.
    select distinct
        owners.member_sha256,
        enrollment_ccns.ccn,
        periods.period_start,
        periods.period_end
    from {{ ref('fct_hospital_owner_release') }} as owners
    inner join {{ ref('ownership_release_periods') }} as periods on owners.member_sha256 = periods.member_sha256
    inner join enrollment_ccns
        on
            owners.enrollment_id = enrollment_ccns.enrollment_id
            and periods.period_end = enrollment_ccns.period_end
),

owner_latest as (
    select
        spine.spine_key,
        spine.ccn,
        owner_links.member_sha256,
        owner_links.period_start,
        owner_links.period_end,
        row_number() over (
            partition by spine.spine_key
            order by owner_links.period_end desc, owner_links.member_sha256 asc
        ) as recency
    from spine
    inner join owner_links
        on
            spine.ccn = owner_links.ccn
            and spine.window_start > owner_links.period_end
),

owner_flags as (
    -- Qualifying ownership roles only (direct, indirect and partnership interests) [592]. A parent is an organization with a direct or indirect interest.
    select
        owner_latest.spine_key,
        owner_latest.member_sha256,
        owner_latest.period_start,
        owner_latest.period_end,
        owner_rows.enrollment_id,
        owner_rows.associate_id_owner,
        owner_rows.flags_published,
        owner_rows.role_code in ('34', '35', '38', '39') and owner_rows.private_equity_company_owner as is_private_equity,
        owner_rows.role_code in ('34', '35', '38', '39') and owner_rows.reit_owner as is_reit,
        coalesce(owner_rows.type_owner = 'O' and owner_rows.role_code in ('34', '35'), false) as is_parent
    from owner_latest
    inner join {{ ref('fct_hospital_owner_release') }} as owner_rows on owner_latest.member_sha256 = owner_rows.member_sha256
    inner join enrollment_ccns
        on
            owner_rows.enrollment_id = enrollment_ccns.enrollment_id
            and owner_latest.ccn = enrollment_ccns.ccn
            and owner_latest.period_end = enrollment_ccns.period_end
    where owner_latest.recency = 1
),

owner_controls as (
    -- Each owner row beside each control, with the flag that the control reads.
    select
        owner_flags.*,
        controls.measure_control,
        case controls.measure_control
            when 'C067' then owner_flags.is_private_equity
            when 'C068' then owner_flags.is_reit
        end as is_flagged
    from owner_flags
    inner join controls on controls.measure_control in ('C067', 'C068', 'L005')
),

owners as (
    -- Y when any qualifying owner reports the flag, otherwise not_reported, never N [592]. A release without the flag columns has no owner count, and neither
    -- has one where a flagged owner has no ID.
    select
        spine_key,
        measure_control,
        period_start,
        period_end,
        'ownership' as measure_source,
        0 as skipped_count,
        false as is_conflict,
        case
            when measure_control = 'L005' then string_agg(distinct enrollment_id, '; ' order by enrollment_id)
            when bool_or(is_flagged) then 'Y'
            else 'not_reported'
        end as value_text,
        case
            when measure_control = 'L005' then count(distinct enrollment_id)
            when bool_or(flags_published) and not coalesce(bool_or(is_flagged and associate_id_owner is null), false)
                then count(distinct associate_id_owner) filter (where is_flagged)
        end::double as value_number,
        count(*) as unit_count
    from owner_controls
    group by
        spine_key,
        measure_control,
        period_start,
        period_end
),

parent_reach as (
    -- The hospitals that each parent organization has in one owner release, through the enrollments of the same month.
    select
        owner_rows.member_sha256,
        owner_rows.associate_id_owner,
        count(distinct enrollment_ccns.ccn) as hospitals
    from {{ ref('fct_hospital_owner_release') }} as owner_rows
    inner join {{ ref('ownership_release_periods') }} as periods on owner_rows.member_sha256 = periods.member_sha256
    inner join enrollment_ccns
        on
            owner_rows.enrollment_id = enrollment_ccns.enrollment_id
            and periods.period_end = enrollment_ccns.period_end
    where
        owner_rows.type_owner = 'O'
        and owner_rows.role_code in ('34', '35')
        and owner_rows.associate_id_owner is not null
    group by
        owner_rows.member_sha256,
        owner_rows.associate_id_owner
),

owner_systems as (
    -- C060.03: the hospitals of the hospital's largest parent. A listed hospital without a parent has size 1 (owner decision, 9 Nov 2026); a parent without
    -- an ID leaves the size missing, because its hospitals cannot be counted.
    select
        owner_flags.spine_key,
        controls.measure_control,
        owner_flags.period_start,
        owner_flags.period_end,
        'ownership' as measure_source,
        0 as skipped_count,
        false as is_conflict,
        null::varchar as value_text,
        case
            when not bool_or(owner_flags.is_parent and owner_flags.associate_id_owner is null) then coalesce(max(parent_reach.hospitals), 1)
        end::double as value_number,
        count(*) as unit_count
    from owner_flags
    inner join controls on controls.measure_control = 'C060.03'
    left join parent_reach
        on
            owner_flags.is_parent
            and owner_flags.member_sha256 = parent_reach.member_sha256
            and owner_flags.associate_id_owner = parent_reach.associate_id_owner
    group by
        owner_flags.spine_key,
        controls.measure_control,
        owner_flags.period_start,
        owner_flags.period_end
),

chow_parties as (
    select
        event_key,
        effective_date,
        chow_type_code,
        ccn_buyer as ccn
    from {{ ref('fct_ownership_change') }}
    union all
    select
        event_key,
        effective_date,
        chow_type_code,
        ccn_seller as ccn
    from {{ ref('fct_ownership_change') }}
),

chow_events as (
    select distinct
        event_key,
        effective_date,
        chow_type_code,
        ccn
    from chow_parties
    where
        ccn is not null
        and effective_date is not null
),

register as (
    -- The reviewed coverage start of the change-of-ownership register (seed register_coverage: the date the CMS dataset page states, 2016-01-01). The register
    -- lists every event from that day, so a 12-month window that starts on or after it and holds no event is a true zero. The start never comes from the
    -- earliest event of the data. A window that starts before it is not covered, so its count stays missing.
    select coverage_start as register_start
    from {{ ref('register_coverage') }}
    where register = 'cms_change_of_ownership'
),

chow_count as (
    -- C069: distinct events in [start - 1 year, start), every type listed. A window whose 12 months lie inside the register has 0 when no event falls in them,
    -- a true zero and not a missing value (owner decision, 8 Nov 2026); an earlier window has no row, so its value stays missing [594].
    select
        spine.spine_key,
        controls.measure_control,
        'ownership' as measure_source,
        0 as skipped_count,
        false as is_conflict,
        spine.change_window_start::date as period_start,
        (spine.window_start - interval 1 day)::date as period_end,
        string_agg(distinct chow_events.chow_type_code, '; ' order by chow_events.chow_type_code)
        filter (where chow_events.effective_date >= spine.change_window_start) as value_text,
        count(distinct chow_events.event_key) filter (where chow_events.effective_date >= spine.change_window_start)::double as value_number,
        count(distinct chow_events.event_key) as unit_count
    from spine
    cross join register
    left join chow_events
        on
            spine.ccn = chow_events.ccn
            and spine.window_start > chow_events.effective_date
    inner join controls on controls.measure_control = 'C069'
    where spine.change_window_start::date >= register.register_start
    group by
        spine.spine_key,
        spine.window_start,
        spine.change_window_start,
        controls.measure_control
),

chow_latest as (
    -- C070: completed months since the latest event before the start [594].
    select
        spine.spine_key,
        controls.measure_control,
        'ownership' as measure_source,
        0 as skipped_count,
        false as is_conflict,
        null::date as period_start,
        max(chow_events.effective_date)::date as period_end,
        null::varchar as value_text,
        date_sub('month', max(chow_events.effective_date), spine.window_start)::double as value_number,
        count(distinct chow_events.event_key) as unit_count
    from spine
    inner join chow_events
        on
            spine.ccn = chow_events.ccn
            and spine.window_start > chow_events.effective_date
    inner join controls on controls.measure_control = 'C070'
    group by
        spine.spine_key,
        spine.window_start,
        controls.measure_control
),

chow as (
    select * from chow_count
    union all
    select * from chow_latest
),

chosen as (
    select
        spine_key,
        measure_source,
        measure_control,
        period_start,
        period_end,
        value_text,
        value_number,
        unit_count,
        skipped_count,
        is_conflict
    from hhs
    union all
    select
        spine_key,
        measure_source,
        measure_control,
        period_start,
        period_end,
        value_text,
        value_number,
        unit_count,
        skipped_count,
        is_conflict
    from onc
    union all
    select
        spine_key,
        measure_source,
        measure_control,
        period_start,
        period_end,
        value_text,
        value_number,
        unit_count,
        skipped_count,
        is_conflict
    from owners
    union all
    select
        spine_key,
        measure_source,
        measure_control,
        period_start,
        period_end,
        value_text,
        value_number,
        unit_count,
        skipped_count,
        is_conflict
    from owner_systems
    union all
    select
        spine_key,
        measure_source,
        measure_control,
        period_start,
        period_end,
        value_text,
        value_number,
        unit_count,
        skipped_count,
        is_conflict
    from chow
),

any_source as (
    select
        ccn,
        'hhs_capacity' as measure_source
    from hhs_weeks
    union
    select
        ccn,
        'onc' as measure_source
    from onc_periods
    union
    select
        ccn,
        'ownership' as measure_source
    from enrollment_ccns
    union
    select
        ccn,
        'ownership' as measure_source
    from chow_events
),

base as (
    select
        spine.spine_key,
        spine.ccn,
        spine.window_year,
        spine.window_start,
        controls.measure_source,
        controls.measure_control,
        'value' as field,
        controls.review_decision,
        chosen.period_start,
        chosen.period_end,
        chosen.unit_count,
        chosen.skipped_count,
        spine.is_primary_population,
        spine.is_sensitivity_population,
        spine.is_connecticut,
        spine.is_maryland,
        case when not chosen.is_conflict then chosen.value_text end as value_text,
        case when not chosen.is_conflict then chosen.value_number end as value_number,
        case when chosen.period_end is not null then datediff('month', chosen.period_end, spine.window_start) end as age_months,
        case
            when chosen.is_conflict then 'held_in_staging'
            when chosen.spine_key is not null and (chosen.value_text is not null or chosen.value_number is not null) then 'aligned'
            when chosen.spine_key is not null and chosen.skipped_count > 0 then 'held_in_staging'
            -- A period with rows but no value for this control (for example a field the source does not publish or a product without its ID).
            when chosen.spine_key is not null then 'not_in_source'
            when any_source.ccn is not null then 'no_period_before_start'
            else 'not_in_source'
        end as alignment_status,
        spine.spine_key || ':' || controls.measure_source || ':' || controls.measure_control as alignment_key
    from spine
    cross join controls
    left join chosen
        on
            spine.spine_key = chosen.spine_key
            and controls.measure_source = chosen.measure_source
            and controls.measure_control = chosen.measure_control
    left join any_source
        on
            spine.ccn = any_source.ccn
            and controls.measure_source = any_source.measure_source
),

derived_fields as (
    -- The computed fields of the reviewed lists (dbt/seeds/features/derived_fields.csv, written by the feature schema generator): the any-event flag of C069
    -- and the natural log and the member flag of the system size (C060.03).
    select
        measure_source,
        measure_control,
        field
    from {{ ref('derived_fields') }}
    where
        family = 'operations'
        and transform = 'computed'
),

derived as (
    -- The any-event flag is 1 when the count of C069 is above 0, else 0, and the member flag is 1 when the system size is above 1, else 0. Each field is
    -- missing when the value is missing. The row keeps the parent's period and status.
    select
        base.spine_key,
        base.ccn,
        base.window_year,
        base.window_start,
        base.measure_source,
        base.measure_control,
        derived_fields.field,
        base.review_decision,
        base.period_start,
        base.period_end,
        base.unit_count,
        base.skipped_count,
        base.is_primary_population,
        base.is_sensitivity_population,
        base.is_connecticut,
        base.is_maryland,
        null::varchar as value_text,
        case
            when base.value_number is null then null
            when derived_fields.field = 'owner_system_size_log' then ln(base.value_number)
            when derived_fields.field = 'is_system_member' then case when base.value_number > 1 then 1.0 else 0.0 end
            when derived_fields.field = 'any_event' then case when base.value_number > 0 then 1.0 else 0.0 end
        end as value_number,
        base.age_months,
        base.alignment_status,
        base.alignment_key || ':' || derived_fields.field as alignment_key
    from base
    inner join derived_fields
        on
            base.measure_source = derived_fields.measure_source
            and base.measure_control = derived_fields.measure_control
)

select * from base
union all
select * from derived
