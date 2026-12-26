-- An amount as a whole number of hundred-millionths, so that products and comparisons of amounts are exact. A double is read through its shortest text, which
-- is the published decimal when that has at most 15 significant digits. Null for a missing amount and for an impossible one: an absolute value above the limit
-- below, more than 8 decimals or more than 15 significant digits. This is the only place that states the limit.
{% macro exact_units(amount) -%}
    {%- set decimal_amount = "try_cast((" ~ amount ~ ")::varchar as decimal(38, 8))" -%}
    {%- set units = "(" ~ decimal_amount ~ " * 100000000)::hugeint" -%}
    case
        when abs({{ amount }}) <= 1000000000000 and {{ decimal_amount }}::varchar::double = {{ amount }}
            then case when length(rtrim(abs({{ units }})::varchar, '0')) <= 15 then {{ units }} end
    end
{%- endmacro %}
