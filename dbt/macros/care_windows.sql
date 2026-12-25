{% macro care_window_columns(table) %}
{#- The value columns the window model of a table carries, as [alias, expression] pairs [318] [321]. The window model and its holds read this one list, so a
    window whose newest rows disagree in any of these columns is held and never kept. -#}
{{ return({
    'cms_hai_hospital': [
        ['measure_name', 'measure_name'],
        ['score', 'score'],
        ['footnote', 'footnote'],
        ['compared_to_national', 'compared_to_national']
    ],
    'cms_hai_state': [
        ['measure_name', 'measure_name'],
        ['score', 'score'],
        ['footnote', 'footnote']
    ],
    'cms_hai_national': [
        ['measure_name', 'measure_name'],
        ['score', 'score'],
        ['footnote', 'footnote']
    ],
    'cms_cc_timely_and_effective_care_hospital': [
        ['measure_name', 'measure_name'],
        ['condition', 'condition'],
        ['score', 'score'],
        ['sample', 'sample'],
        ['footnote', 'footnote']
    ],
    'cms_cc_maternal_health_hospital': [
        ['measure_name', 'measure_name'],
        ['score', 'score'],
        ['sample', 'sample'],
        ['footnote', 'footnote']
    ],
    'cms_cc_hcahps_hospital': [
        ['measure_name', 'hcahps_question'],
        ['hcahps_answer_description', 'hcahps_answer_description'],
        ['hcahps_answer_percent', 'hcahps_answer_percent'],
        ['hcahps_answer_percent_footnote', 'hcahps_answer_percent_footnote'],
        ['hcahps_linear_mean_value', 'hcahps_linear_mean_value'],
        ['patient_survey_star_rating', 'patient_survey_star_rating'],
        ['patient_survey_star_rating_footnote', 'patient_survey_star_rating_footnote'],
        ['number_of_completed_surveys', 'number_of_completed_surveys'],
        ['number_of_completed_surveys_footnote', 'number_of_completed_surveys_footnote'],
        ['survey_response_rate_percent', 'survey_response_rate_percent'],
        ['survey_response_rate_percent_footnote', 'survey_response_rate_percent_footnote']
    ],
    'cms_cc_unplanned_hospital_visits_hospital': [
        ['measure_name', 'measure_name'],
        ['compared_to_national', 'compared_to_national'],
        ['denominator', 'denominator'],
        ['score', 'score'],
        ['lower_estimate', 'lower_estimate'],
        ['higher_estimate', 'higher_estimate'],
        ['number_of_patients', 'number_of_patients'],
        ['number_of_patients_returned', 'number_of_patients_returned'],
        ['footnote', 'footnote']
    ],
    'cms_cc_complications_and_deaths_hospital': [
        ['measure_name', 'measure_name'],
        ['compared_to_national', 'compared_to_national'],
        ['denominator', 'denominator'],
        ['score', 'score'],
        ['lower_estimate', 'lower_estimate'],
        ['higher_estimate', 'higher_estimate'],
        ['footnote', 'footnote']
    ],
    'cms_cc_hospital_readmissions_reduction_program_hospital': [
        ['number_of_discharges', 'number_of_discharges'],
        ['excess_readmission_ratio', 'excess_readmission_ratio'],
        ['predicted_readmission_rate', 'predicted_readmission_rate'],
        ['expected_readmission_rate', 'expected_readmission_rate'],
        ['number_of_readmissions', 'number_of_readmissions'],
        ['footnote', 'footnote']
    ]
}[table]) }}
{% endmacro %}

{% macro care_window_rows(table, entity, measure, start_column, end_column) %}
{#- The rows of one Care Compare staging view (HAI and the other measure tables) with their window key, under the table's
    own entity, measure and date columns [233] [319] [320]. -#}
select
    '{{ table }}' as bronze_table,
    nullif(trim({{ entity }}), '') as entity_id,
    nullif(trim({{ measure }}), '') as measure_id,
    try_strptime({{ start_column }}, '%m/%d/%Y')::date as window_start,
    try_strptime({{ end_column }}, '%m/%d/%Y')::date as window_end,
    {%- for alias, expression in care_window_columns(table) %}
    {{ expression }} as {{ alias }},
    {%- endfor %}
    _member_sha256 as member_sha256,
    _object_key as object_key,
    is_label_held
from {{ ref('stg_' ~ table) }}
{% endmacro %}

{% macro care_window_candidates(table, entity, measure, start_column, end_column) %}
{#- The usable rows of the latest publication date of each window key, with the number of their files and of their distinct values. The rows of a window
    that agree in every value column count one value; member_rank then names the row to keep: the one whose file was first published earliest, then the
    one of the lowest member_sha256, so a new file that repeats a value never replaces the file that published it first [230] to [234]. -#}
with

window_rows as (
    {{ care_window_rows(table, entity, measure, start_column, end_column) }}
),

files as (
    select
        member_sha256,
        latest_publication_date,
        list_min(publication_dates) as first_publication_date
    from {{ ref('stg_bronze__files') }}
    where bronze_table = '{{ table }}'
),

dated as (
    select
        window_rows.*,
        files.latest_publication_date as release_date,
        files.first_publication_date
    from window_rows
    inner join files on window_rows.member_sha256 = files.member_sha256
),

usable as (
    select *
    from dated
    where
        entity_id is not null
        and measure_id is not null
        and window_start is not null
        and window_end is not null
        and not is_label_held
        and release_date is not null
),

latest as (
    select
        *,
        max(release_date) over (partition by entity_id, measure_id, window_start, window_end) as latest_release_date,
        count(distinct member_sha256) over (partition by entity_id, measure_id, window_start, window_end) as file_count
    from usable
)

select
    *,
    count(distinct member_sha256) over (partition by entity_id, measure_id, window_start, window_end) as latest_file_count,
    count(
        distinct row(
            {%- for alias, _ in care_window_columns(table) %}
            {{ alias }}{{ ',' if not loop.last }}
            {%- endfor %}
        )
    ) over (partition by entity_id, measure_id, window_start, window_end) as latest_value_count,
    row_number() over (
        partition by entity_id, measure_id, window_start, window_end
        order by first_publication_date asc, member_sha256 asc
    ) as member_rank
from latest
where release_date = latest_release_date
{% endmacro %}

{% macro care_windows(
    table,
    entity,
    measure='measure_id',
    start_column='coalesce(start_date, measure_start_date)',
    end_column='coalesce(end_date, measure_end_date)'
) %}
{#- One row per entity, measure and window: the row from the latest dated file. Rows of that date that agree in every value column give one row, the one
    whose file was first published earliest, then the one of the lowest member_sha256; rows that differ are held instead [231] [232]. -#}
with

candidates as (
    {{ care_window_candidates(table, entity, measure, start_column, end_column) }}
)

select
    entity_id,
    measure_id,
    window_start,
    window_end,
    {%- for alias, expression in care_window_columns(table) %}
    {{ alias }},
    {%- endfor %}
    member_sha256,
    object_key,
    release_date,
    file_count as release_file_count,
    entity_id || ':' || measure_id || ':' || window_start || ':' || window_end as window_key
from candidates
where
    latest_value_count = 1
    and member_rank = 1
{% endmacro %}

{% macro care_window_holds(
    table,
    entity,
    measure='measure_id',
    start_column='coalesce(start_date, measure_start_date)',
    end_column='coalesce(end_date, measure_end_date)'
) %}
{#- The rows a window model leaves out, with the reason, row count, the sorted checksums of the files they come from and a
    null-safe hold key [232] to [235] [791] [792]. A row hold keeps its window dates null; hold_reason says why. -#}
with

window_rows as (
    {{ care_window_rows(table, entity, measure, start_column, end_column) }}
),

files as (
    select
        member_sha256,
        latest_publication_date
    from {{ ref('stg_bronze__files') }}
    where bronze_table = '{{ table }}'
),

reasons as (
    select
        window_rows.bronze_table,
        window_rows.entity_id,
        window_rows.measure_id,
        window_rows.member_sha256,
        case
            when window_rows.entity_id is null or window_rows.measure_id is null then 'no_key'
            when window_rows.window_start is null or window_rows.window_end is null then 'unparsed_date'
            when window_rows.is_label_held then 'label_held'
            when files.latest_publication_date is null then 'undated_release'
        end as hold_reason
    from window_rows
    left join files on window_rows.member_sha256 = files.member_sha256
),

row_holds as (
    select
        bronze_table,
        hold_reason,
        case when hold_reason = 'no_key' then null else entity_id end as entity_id,
        case when hold_reason = 'no_key' then null else measure_id end as measure_id,
        cast(null as date) as window_start,
        cast(null as date) as window_end,
        count(*) as row_count,
        list_sort(list_distinct(array_agg(member_sha256))) as member_sha256s
    from reasons
    where hold_reason is not null
    group by all
),

candidates as (
    {{ care_window_candidates(table, entity, measure, start_column, end_column) }}
),

window_holds as (
    select
        bronze_table,
        case when max(latest_file_count) > 1 then 'same_date_conflict' else 'repeated_in_file' end as hold_reason,
        entity_id,
        measure_id,
        window_start,
        window_end,
        count(*) as row_count,
        list_sort(list_distinct(array_agg(member_sha256))) as member_sha256s
    from candidates
    where latest_value_count > 1
    group by
        bronze_table,
        entity_id,
        measure_id,
        window_start,
        window_end
),

holds as (
    select * from row_holds
    union all by name
    select * from window_holds
)

select
    bronze_table,
    hold_reason,
    entity_id,
    measure_id,
    window_start,
    window_end,
    row_count,
    md5(concat_ws(
        '|',
        bronze_table,
        hold_reason,
        coalesce(entity_id, '<null>'),
        coalesce(measure_id, '<null>'),
        coalesce(cast(window_start as varchar), '<null>'),
        coalesce(cast(window_end as varchar), '<null>')
    )) as hold_key,
    member_sha256s
from holds
{% endmacro %}
