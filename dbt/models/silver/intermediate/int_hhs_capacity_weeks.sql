-- One row per HHS hospital (hospital_pk) and collection week, with every weekly number typed. A count of 1 to 3 is published
-- as -999999 (-999,999 in the SODA3 export.csv, which groups thousands; project standard rule 25): it is null and its column is listed in
-- suppressed_fields. The CCN follows the B5a rule; a hospital without
-- one keeps its hospital_pk and gets a CCN only from the reviewed matches seed (ccn_source, failure modes 681 to 683).
-- Any other negative value, which a count or occupancy cannot be, is null and its column is
-- listed in negative_fields. is_corrected and the coverage counts are kept; nothing is filtered (failure modes 375 to 379).
-- nulled_values_published keeps the published text of every value hhs_number makes null other than the suppression, as a JSON
-- object from field name to text ('{}' when none), so no rejected value is lost (failure mode 793).
-- The geocoded point is left out; the ZIP and county code give the place.
{{ config(materialized='table') }}

with

staged as (
    -- Each weekly number typed once (grouped_number), so the checks below reuse it. The columns are named, not selected with *, so the bronze
    -- consumer analysis still finds the column list this model reads.
    select
        _member_sha256,
        _row_number,
        hospital_pk,
        collection_week,
        state,
        ccn,
        hospital_name,
        address,
        city,
        zip,
        hospital_subtype,
        fips_code,
        is_metro_micro,
        is_corrected,
        hhs_ids,
        {%- for column in hhs_numeric_columns() %}
        {{ column }},
        {%- endfor %}
        {%- for column in hhs_numeric_columns() %}
        {{ grouped_number(column) }} as {{ column }}_number{% if not loop.last %},{% endif %}
        {%- endfor %}
    from {{ ref('stg_hhs_capacity_csv') }}
),

weeks as (
    select
        _member_sha256 as member_sha256,
        _row_number as source_row_number,
        nullif(trim(hospital_pk), '') as hospital_pk,
        {{ slash_date('collection_week') }} as collection_week,
        upper(nullif(trim(state), '')) as state,
        {{ published_ccn('ccn') }} as ccn,
        upper(nullif(trim(ccn), '')) as ccn_published,
        nullif(trim(hospital_name), '') as hospital_name,
        nullif(trim(address), '') as address,
        nullif(trim(city), '') as city,
        nullif(trim(zip), '') as zip,
        nullif(trim(hospital_subtype), '') as hospital_subtype,
        nullif(trim(fips_code), '') as fips_code,
        {{ true_false('is_metro_micro') }} as is_metro_micro,
        {{ true_false('is_corrected') }} as is_corrected,
        nullif(trim(hhs_ids), '') as hhs_ids,
        {%- for column in hhs_numeric_columns() %}
        {{ hhs_number(column ~ '_number') }} as {{ column }},
        {%- endfor %}
        list_sort(list_distinct([
            {%- for column in hhs_numeric_columns() %}
            case when {{ hhs_suppressed(column) }} then '{{ column }}' end{% if not loop.last %},{% endif %}
            {%- endfor %}
        ])) as suppressed_fields,
        list_sort(list_distinct([
            {%- for column in hhs_numeric_columns() %}
            case when not {{ hhs_suppressed(column) }} and {{ column }}_number < 0 then '{{ column }}' end{% if not loop.last %},{% endif %}
            {%- endfor %}
        ])) as negative_fields,
        to_json(map_from_entries(list_filter([
            {%- for column in hhs_numeric_columns() %}
            {
                'field': '{{ column }}',
                'published': case
                    when nullif(trim({{ column }}), '') is not null and not {{ hhs_suppressed(column) }} and ({{ hhs_number(column ~ '_number') }}) is null
                        then {{ column }}
                end
            }{% if not loop.last %},{% endif %}
            {%- endfor %}
        ], entry -> entry.published is not null)))::varchar as nulled_values_published
    from staged
),

joined as (
    select
        weeks.* exclude (ccn),
        coalesce(weeks.ccn, matches.ccn) as ccn,
        case
            when weeks.ccn is not null then 'published'
            when matches.ccn is not null then 'reviewed_match'
        end as ccn_source,
        weeks.hospital_pk || ':' || weeks.collection_week::varchar as week_key
    from weeks
    left join {{ ref('hhs_reviewed_ccn_matches') }} as matches
        on
            weeks.ccn is null
            and weeks.hospital_pk = matches.hospital_pk
)

select
    * exclude (nulled_values_published),
    nulled_values_published
from joined
