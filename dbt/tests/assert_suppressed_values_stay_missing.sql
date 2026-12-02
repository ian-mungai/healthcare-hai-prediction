-- Fails for each value a publisher suppressed or withheld that silver gives a number: an HHS count published as -999999 (it must be null and
-- listed in suppressed_fields), a Geographic Variation value of '*' or 'NA', and an HSA count of '*'. Silver fills only what an authoritative
-- source or a reviewed rule gives and never imputes an estimate; a suppressed value is never filled.
{%- for column in hhs_numeric_columns() %}
select
    'hhs_capacity' as checked_source,
    staged.hospital_pk || ':{{ column }}' as suppressed_value
from {{ ref('stg_hhs_capacity_csv') }} as staged
inner join {{ ref('int_hhs_capacity_weeks') }} as silver
    on staged._member_sha256 = silver.member_sha256 and staged._row_number = silver.source_row_number
where trim(staged.{{ column }}) = '-999999' and (silver.{{ column }} is not null or not list_contains(silver.suppressed_fields, '{{ column }}'))
union all
{%- endfor %}
select
    'geographic_variation' as checked_source,
    gv_value_key as suppressed_value
from {{ ref('int_gv_county_values') }}
where missing_token is not null and value_number is not null
union all
select
    'hsa_zip_cases' as checked_source,
    hsa_row_key as suppressed_value
from {{ ref('int_hsa_zip_cases') }}
where
    is_cases_suppressed and total_cases is not null
    or is_days_suppressed and total_days_of_care is not null
    or is_charges_suppressed and total_charges is not null
