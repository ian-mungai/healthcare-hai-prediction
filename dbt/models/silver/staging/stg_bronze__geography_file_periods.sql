-- One row per loaded county-context file: its vintage and, where one is recorded, its period, as the bronze load derived them from the capture receipt, the
-- publisher file name or the reviewed list. Every period table that is not an ownership or a Provider of Services table is here, so no row is left out.
with

final as (
    select
        member_sha256,
        bronze_table,
        release_id,
        file_name,
        vintage,
        cast(period_start as date) as period_start,
        cast(period_end as date) as period_end,
        period_basis
    from {{ pinned_bronze_source('file_periods') }}
    where
        bronze_table not in (
            'cms_provider_of_services', 'cms_hospital_owners', 'cms_hospital_enrollments', 'cms_change_of_ownership'
        )
)

select * from final
