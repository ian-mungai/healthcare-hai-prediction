-- One row per loaded Provider of Services file: the catalog coverage its capture receipt states.
with

final as (
    select
        member_sha256,
        release_id,
        file_name,
        cast(period_start as date) as period_start,
        cast(period_end as date) as period_end
    from {{ pinned_bronze_source('file_periods') }}
    where bronze_table = 'cms_provider_of_services'
)

select * from final
