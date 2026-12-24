{% macro clean_field(field) -%}
{#- A field trimmed, with surrounding double quotes removed and doubled quotes unescaped, then trimmed again: spaces
    inside quotes are not data [184] [200]. -#}
trim(replace(regexp_replace(trim(coalesce({{ field }}, '')), '^"(.*)"$', '\1'), '""', '"'))
{%- endmacro %}

{% macro plain_text(cleaned) -%}
{#- A cleaned field's text without $ and thousands separators, as a text twin displays numbers [189]. -#}
replace(replace({{ cleaned }}, '$', ''), ',', '')
{%- endmacro %}

{% macro plain_number(field) -%}
{{ plain_text(clean_field(field)) }}
{%- endmacro %}

{% macro plain_to_number(plain) -%}
{#- The plain text as a number; a percentage is divided by 100 [191]. -#}
case
    when ends_with({{ plain }}, '%') then try_cast(rtrim({{ plain }}, '%') as double) / 100
    else try_cast({{ plain }} as double)
end
{%- endmacro %}

{% macro plain_decimals(plain) -%}
{#- Decimals the text displays; two more for a percentage [191]. -#}
length(regexp_extract(rtrim({{ plain }}, '%'), '\.(\d+)$', 1))
    + case when ends_with({{ plain }}, '%') then 2 else 0 end
{%- endmacro %}

{% macro cleaned_text_date(cleaned) -%}
try_strptime({{ cleaned }}, '%m/%d/%Y')::date
{%- endmacro %}

{% macro cleaned_workbook_date(cleaned) -%}
{#- An Excel serial number counts days after Dec 30 1899 (the 1900 date system); otherwise an ISO date or timestamp. -#}
case
    when try_cast({{ cleaned }} as double) between 1 and 2958465
        then date '1899-12-30' + cast(floor(try_cast({{ cleaned }} as double)) as integer)
    else try_cast({{ cleaned }} as timestamp)::date
end
{%- endmacro %}

{% macro fields_match(text_fields, workbook_fields) -%}
{#- True when every position matches; a missing trailing field reads as empty. A text number with d decimals matches a workbook number within half a unit in the
    d-th decimal, plus 1e-13 of the workbook value for floating-point error [189] [192]; a text date (m/d/yyyy) matches the same date in the workbook, as an ISO
    value or an Excel serial number [202]; other fields must be equal once cleaned. DuckDB does not share a repeated expression inside a lambda, so each
    stage keeps what the next one reads: a field is cleaned once and a number, a decimal count and a date are worked out once per position. -#}
list_bool_and(list_transform(
    list_transform(
        list_transform(
            range(1, greatest(len({{ text_fields }}), len({{ workbook_fields }})) + 1),
            lambda i: {'text': {{ clean_field(text_fields ~ '[i]') }}, 'workbook': {{ clean_field(workbook_fields ~ '[i]') }}}
        ),
        lambda cleaned: {
            'text': cleaned.text,
            'workbook': cleaned.workbook,
            'text_number': {{ plain_to_number(plain_text('cleaned.text')) }},
            'workbook_number': {{ plain_to_number(plain_text('cleaned.workbook')) }},
            'text_decimals': {{ plain_decimals(plain_text('cleaned.text')) }},
            'text_date': {{ cleaned_text_date('cleaned.text') }},
            'workbook_date': {{ cleaned_workbook_date('cleaned.workbook') }}
        }
    ),
    lambda field: case
        when field.text_number is not null and field.workbook_number is not null
            then abs(field.text_number - field.workbook_number)
                <= 0.5 * pow(10, -(field.text_decimals)) + 1e-9 + abs(field.workbook_number) * 1e-13
        when field.text_date is not null and field.workbook_date is not null
            then field.text_date = field.workbook_date
        else field.text = field.workbook
    end
))
{%- endmacro %}

{% macro row_has_number(fields) -%}
{#- True when any field is a number: such a row is a data row [185]. A field is cleaned once. -#}
coalesce(list_bool_or(list_transform(
    list_transform({{ fields }}, lambda f: {{ plain_number('f') }}),
    lambda plain: {{ plain_to_number('plain') }} is not null
)), false)
{%- endmacro %}

{% macro twin_parsed_rows(text_shas, workbook_shas) -%}
{#- The CTEs text_lines, sheet_rows, text_layouts, text_fields, text_data and sheet_data for the text and workbook
    checksums the two queries return. The twin comparison and the sheet selection share them, so both read files the
    same way [275]. -#}
text_lines as (
    select
        _member_sha256,
        _row_number,
        line_text
    from {{ ref('stg_cms_ipps_text_lines') }}
    where _member_sha256 in ({{ text_shas }})
    union all
    select
        _member_sha256,
        _row_number,
        line_text
    from {{ ref('stg_cms_occupational_mix_text_lines') }}
    where _member_sha256 in ({{ text_shas }})
    union all
    select
        _member_sha256,
        _row_number,
        line_text
    from {{ ref('stg_cms_occupational_mix_text_lines_utf16') }}
    where _member_sha256 in ({{ text_shas }})
),

sheet_rows as (
    select
        _member_sha256,
        sheet_name,
        sheet_row,
        cells
    from {{ ref('stg_cms_ipps_sheet_rows') }}
    where _member_sha256 in ({{ workbook_shas }})
    union all
    select
        _member_sha256,
        sheet_name,
        sheet_row,
        cells
    from {{ ref('stg_cms_occupational_mix_sheet_rows') }}
    where _member_sha256 in ({{ workbook_shas }})
),

text_layouts as (
    select
        _member_sha256,
        -- Comma-separated only when the header (first non-empty line) has a comma: fixed-width files carry commas in
        -- their numbers [193].
        -- Tab-separated only when most non-blank lines hold a tab: a tab header over space-separated data is
        -- fixed-width [201].
        case
            when count(*) filter (where contains(line_text, chr(9))) * 2 > count(*) filter (where trim(line_text) <> '') then 'tab'
            when contains(arg_min(line_text, _row_number) filter (where trim(line_text) <> ''), ',') then 'comma'
            else 'fixed_width'
        end as text_layout
    from text_lines
    group by _member_sha256
),

text_fields as (
    select
        text_lines._member_sha256,
        text_lines._row_number,
        case
            when text_layouts.text_layout = 'tab' then string_split(text_lines.line_text, chr(9))
            -- Commas outside double quotes separate fields.
            else regexp_extract_all(text_lines.line_text, '("(?:[^"]|"")*"|[^,]*)(?:,|$)', 1)
        end as row_fields
    from text_lines
    inner join text_layouts on text_lines._member_sha256 = text_layouts._member_sha256
    where text_layouts.text_layout <> 'fixed_width'
),

text_data as (
    select
        _member_sha256,
        row_fields,
        row_number() over (partition by _member_sha256 order by _row_number) as data_row
    from text_fields
    where {{ row_has_number('row_fields') }}
),

sheet_data as (
    select
        _member_sha256,
        sheet_name,
        cells,
        row_number() over (partition by _member_sha256, sheet_name order by sheet_row) as data_row
    from sheet_rows
    where {{ row_has_number('cells') }}
)
{%- endmacro %}
