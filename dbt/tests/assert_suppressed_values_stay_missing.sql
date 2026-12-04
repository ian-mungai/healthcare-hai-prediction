-- Fails for each value a publisher suppressed, withheld or left blank that silver gives a number, or whose silver row is missing. Each check starts from the
-- staged publisher cell, never from a silver marker, so a fill that also clears its marker is still found. Silver fills only what an authoritative source or a
-- reviewed rule gives and never imputes an estimate. Sources: PLACES blanks and footnoted blanks (rows with a locationid and rows whose county silver
-- takes from the name crosswalk), WONDER marks, Medicare inpatient provider blanks, HSA '*' cells and whole rows, Geographic Variation '*' and 'NA',
-- and HHS -999999 or -999,999 (which must also be listed in suppressed_fields).
-- The county codes by state and county name that silver uses for rows without a locationid (a pair with two codes is dropped).
with crosswalk as (
    select
        trim(stateabbr) as state_abbr,
        trim(locationname) as location_name
    from {{ ref('stg_places') }}
    where regexp_full_match(trim(locationid), '[0-9]{5}')
    group by trim(stateabbr), trim(locationname)
    having count(distinct trim(locationid)) = 1
)
{%- for column in ['data_value', 'low_confidence_limit', 'high_confidence_limit'] %}
select
    'places' as checked_source,
    staged._member_sha256 || ':' || staged._row_number || ':{{ column }}' as suppressed_value
from {{ ref('stg_places') }} as staged
left join crosswalk
    on nullif(trim(staged.locationid), '') is null and trim(staged.stateabbr) = crosswalk.state_abbr and trim(staged.locationname) = crosswalk.location_name
left join {{ ref('int_places_county_values') }} as silver
    on staged._member_sha256 = silver.member_sha256 and staged._row_number = silver.source_row_number
where
    (regexp_full_match(trim(staged.locationid), '[0-9]{5}') or crosswalk.state_abbr is not null)
    and ({{ grouped_number('staged.' ~ column) }}) is null
    and (silver.member_sha256 is null or silver.{{ column }} is not null)
union all
{%- endfor %}
{%- for column, silver_column in [
    ('deaths', 'deaths'), ('population', 'population'), ('crude_rate', 'crude_rate'),
    ('crude_rate_lower_95_confidence_interval', 'crude_rate_lower_95'), ('crude_rate_upper_95_confidence_interval', 'crude_rate_upper_95'),
    ('crude_rate_standard_error', 'crude_rate_standard_error')
] %}
select
    'wonder' as checked_source,
    staged._member_sha256 || ':' || staged._row_number || ':{{ column }}' as suppressed_value
from {{ ref('stg_wonder_county_mortality') }} as staged
left join {{ ref('int_wonder_county_deaths') }} as silver
    on staged._member_sha256 = silver.member_sha256 and staged._row_number = silver.source_row_number
where
    ({{ strict_number('staged.' ~ column) }}) is null
    and (
        silver.member_sha256 is null
        or silver.{{ silver_column }} is not null
        {%- if column in ['deaths', 'crude_rate'] %}
        or trim(staged.{{ column }}) in {{ wonder_tokens() }} and silver.{{ column }}_token is distinct from trim(staged.{{ column }})
        {%- endif %}
    )
union all
{%- endfor %}
{%- for column in mup_provider_numeric_columns() %}
select
    'medicare_inpatient_provider' as checked_source,
    staged._member_sha256 || ':' || nullif(trim(staged.rndrng_prvdr_ccn), '') || ':{{ column }}' as suppressed_value
from {{ ref('stg_cms_medicare_inpatient_by_provider') }} as staged
left join {{ ref('int_mup_providers') }} as silver
    on staged._member_sha256 = silver.member_sha256 and nullif(trim(staged.rndrng_prvdr_ccn), '') = silver.ccn
where ({{ strict_number('staged.' ~ column) }}) is null and (silver.member_sha256 is null or silver.{{ column }} is not null)
union all
{%- endfor %}
{%- for column, flag in [('total_cases', 'is_cases_suppressed'), ('total_days_of_care', 'is_days_suppressed'), ('total_charges', 'is_charges_suppressed')] %}
select
    'hsa_zip_cases' as checked_source,
    staged._member_sha256 || ':' || staged._row_number || ':{{ column }}' as suppressed_value
from {{ ref('stg_cms_hsa_csv') }} as staged
left join {{ ref('int_hsa_zip_cases') }} as silver
    on staged._member_sha256 = silver.member_sha256 and staged._row_number = silver.source_row_number
where
    ({{ strict_number('staged.' ~ column) }}) is null
    and (silver.member_sha256 is null or silver.{{ column }} is not null or trim(staged.{{ column }}) = '*' and silver.{{ flag }} is distinct from true)
union all
{%- endfor %}
select
    'hsa_zip_cases' as checked_source,
    staged._member_sha256 || ':' || staged._row_number || ':zip_cd_of_residence' as suppressed_value
from {{ ref('stg_cms_hsa_csv') }} as staged
left join {{ ref('int_hsa_zip_cases') }} as silver
    on staged._member_sha256 = silver.member_sha256 and staged._row_number = silver.source_row_number
where trim(staged.zip_cd_of_residence) = '*' and (silver.member_sha256 is null or silver.zip_code is not null or silver.is_zip_suppressed is distinct from true)
union all
select
    'geographic_variation' as checked_source,
    staged.member_sha256 || ':' || staged.source_row_number || ':' || staged.field as suppressed_value
from (
    select
        _member_sha256 as member_sha256,
        _row_number as source_row_number,
        nullif(trim(bene_age_lvl), '') as bene_age_lvl,
        field,
        value_published
    from (
        select
            _member_sha256,
            _row_number,
            bene_age_lvl,
            columns(
                c -> not starts_with(c, '_')
                and c not in (
                    'is_label_held', 'label_hold_issue',
                    {%- for column in gv_identifier_columns() if column != 'year' %}
                    '{{ column }}'{% if not loop.last %},{% endif %}
                    {%- endfor %}
                )
            )
        from {{ ref('stg_cms_geographic_variation_csv') }}
        where trim(bene_geo_lvl) = 'County'
    )
    unpivot (value_published for field in (columns(* exclude (_member_sha256, _row_number, bene_age_lvl, year))))
) as staged
left join {{ ref('int_gv_county_values') }} as silver
    on
        silver.gv_value_key = staged.member_sha256 || ':' || staged.source_row_number || ':' || staged.field || ':' || staged.bene_age_lvl
where
    trim(staged.value_published) in ('*', 'NA')
    and (silver.gv_value_key is null or silver.value_number is not null or silver.missing_token is distinct from trim(staged.value_published))
{%- for column in hhs_numeric_columns() %}
union all
select
    'hhs_capacity' as checked_source,
    staged._member_sha256 || ':' || staged._row_number || ':{{ column }}' as suppressed_value
from {{ ref('stg_hhs_capacity_csv') }} as staged
left join {{ ref('int_hhs_capacity_weeks') }} as silver
    on staged._member_sha256 = silver.member_sha256 and staged._row_number = silver.source_row_number
where
    {{ hhs_suppressed('staged.' ~ column) }}
    and (silver.member_sha256 is null or silver.{{ column }} is not null or not coalesce(list_contains(silver.suppressed_fields, '{{ column }}'), false))
{%- endfor %}
