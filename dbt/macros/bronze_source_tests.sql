{% test bronze_not_null(model, column_name) %}
{#- dbt's not_null for a bronze source column, at the snapshot the run pinned. A source takes only the tests of this file (tests/test_pin_tables.py). -#}
{{ dbt.test_not_null(bronze_source_read(model), column_name) }}
{% endtest %}

{% test bronze_accepted_values(model, column_name, values, quote=true) %}
{#- dbt's accepted_values for a bronze source column, at the snapshot the run pinned. -#}
{{ dbt.test_accepted_values(bronze_source_read(model), column_name, values, quote) }}
{% endtest %}
