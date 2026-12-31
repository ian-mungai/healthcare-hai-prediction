{% macro cmi_snapshot_files() %}
{#- Data files of the CMI snapshots, with each distinct label of their copies and whether staging selects them [293] [299] [300]. -#}
select distinct
    labels.bronze_table,
    labels.member_sha256,
    labels.family,
    labels.rule_fiscal_year,
    labels.data_fiscal_year,
    labels.rule_stage,
    selection.is_selected
from {{ ref('stg_bronze__file_labels') }} as labels
inner join {{ ref('stg_bronze__release_observations') }} as copies on labels.observation_id = copies.observation_id
inner join {{ ref('stg_bronze__file_selection') }} as selection
    on
        labels.bronze_table = selection.bronze_table
        and labels.member_sha256 = selection.member_sha256
where
    labels.role = 'data'
    and starts_with(copies.snapshot_id, 'main-cmi-ipps')
{% endmacro %}

{% macro cmi_labels() %}
{#- The distinct labels under which the case-mix models read their files. combined_stages holds the stages of a label that names more than one and is null
    for every other label: a reviewed sheet stage applies only to a label whose combined_stages hold it. -#}
select distinct
    bronze_table,
    member_sha256,
    rule_fiscal_year,
    data_fiscal_year,
    rule_stage,
    case when contains(rule_stage, '+') then string_split(rule_stage, '+') end as combined_stages
from ({{ cmi_snapshot_files() }}) as snapshot_files
where
    is_selected
    and family in {{ quoted_list('cmi_families') }}
{% endmacro %}

{% macro quoted_list(name) %}
{#- A list variable as a quoted SQL list. -#}
({% for item in var(name) %}'{{ item }}'{% if not loop.last %}, {% endif %}{% endfor %})
{% endmacro %}
