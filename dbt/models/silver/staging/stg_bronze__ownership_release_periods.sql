-- One row per loaded owner, enrollment and change-of-ownership file: the release label and the catalog period its capture receipt states.
with

final as (
    select
        member_sha256,
        bronze_table,
        release_id,
        release_label,
        cast(period_start as date) as period_start,
        cast(period_end as date) as period_end
    from {{ pinned_bronze_source('file_periods') }}
    where bronze_table in ('cms_hospital_owners', 'cms_hospital_enrollments', 'cms_change_of_ownership')
)

select * from final
