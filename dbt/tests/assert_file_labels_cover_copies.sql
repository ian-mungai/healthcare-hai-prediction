-- Fails for an IPPS or occupational-mix copy without a label, with the names of the files and the command that makes the rows, or for a label row
-- whose file no copy holds while the set holds a reviewed capture: the generated map must match storage [182]. A row without an object key is of a
-- file that the publisher added after the reviewed captures, so a set may lack its file.
with

unlabelled as (
    select distinct bronze_table || ' ' || file_name as table_and_name
    from {{ ref('stg_bronze__file_labels') }}
    where label_source is null
),

missing as (
    select
        count(*) as files,
        array_to_string(list_slice(list(unlabelled.table_and_name order by unlabelled.table_and_name), 1, 5), '; ') as first_names
    from unlabelled
),

copies as (
    select
        bronze_table,
        object_key,
        member_sha256,
        member_path
    from {{ ref('stg_bronze__release_observations') }}
),

orphans as (
    select
        labels.bronze_table,
        labels.object_key,
        labels.bronze_table || ':' || labels.object_key as copy_key
    from {{ ref('ipps_occmix_copy_labels') }} as labels
    left join copies
        on
            labels.bronze_table = copies.bronze_table
            and labels.member_sha256 = copies.member_sha256
            and labels.member_path = copies.member_path
    where copies.object_key is null and labels.object_key is not null and {{ holds_reviewed_capture() }}
)

select orphans.*
from missing
left join orphans on true
where
    case
        when missing.files = 0 then orphans.bronze_table is not null
        else error(
            'files without a label: ' || missing.files || ', first: ' || missing.first_names
            || '. Make their rows: .venv/bin/python -m scripts.lakehouse.ipps_file_labels'
        )
    end
