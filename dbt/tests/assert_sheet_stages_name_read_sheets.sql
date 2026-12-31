-- Fails for each reviewed sheet stage whose sheet the case-mix models do not read, whose workbook they read under no label of
-- more than one stage, or whose stage one of those labels lacks, so a row that is wrong or has no effect is never kept silently.
with

sheet_stages as (
    select
        bronze_table,
        member_sha256,
        sheet_name,
        rule_stage
    from {{ ref('ipps_sheet_stages') }}
),

read_sheets as (
    select distinct
        bronze_table,
        member_sha256,
        sheet_name
    from {{ ref('int_cmi_file_rows') }}
),

labels as (
    {{ cmi_labels() }}
)

select distinct
    sheet_stages.bronze_table,
    sheet_stages.member_sha256,
    sheet_stages.sheet_name,
    sheet_stages.rule_stage
from sheet_stages
left join read_sheets
    on
        sheet_stages.bronze_table = read_sheets.bronze_table
        and sheet_stages.member_sha256 = read_sheets.member_sha256
        and sheet_stages.sheet_name = read_sheets.sheet_name
left join labels
    on
        sheet_stages.bronze_table = labels.bronze_table
        and sheet_stages.member_sha256 = labels.member_sha256
        and labels.combined_stages is not null
where
    read_sheets.sheet_name is null
    or labels.combined_stages is null
    or not list_contains(labels.combined_stages, sheet_stages.rule_stage)
