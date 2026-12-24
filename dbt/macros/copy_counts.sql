{% macro uncounted_copy_predicate() %}loaded and (row_count is null or checksum_count is null or counted_snapshot is null){% endmacro %}

{% macro require_copy_counts(copies) %}
{#- Stops the build, naming the cause, unless the bronze copies table holds the counts silver reads: both count columns and the snapshot they were counted at,
    and the counts of every loaded copy of a table in copy_tables. Every build also refuses the copies of each table whose load generation is not the one
    the file metadata it reads names for that table (the copies' generation column and the metadata's load_generation: an ID of each load attempt, which
    stamps it on the copies it writes before it publishes its metadata with it, after its verification, on the rows of the tables it wrote): an attempt
    stopped or failed between its copies and its metadata leaves copies of a load generation that their table's metadata does not name, a repair of
    unchanged content included, also after a later load of other tables passes, so each table's data, copies and metadata are read as one load attempt or
    not at all. Copies that name no load generation, of a table whose metadata names none or more than one, or of a table the metadata lacks are refused.
    Only the copies of the tables silver reads (copy_tables) are compared: a table that left the bronze scope keeps its stored copies as history.
    Its refusal names the mismatch and the number of copies, never a stored value. ``copies`` is the relation the model reads (stored_copies_source), so the guard and the
    model read one pinned snapshot. The bronze load counts with the same predicate (bronze.UNCOUNTED_COPY; the staging end-to-end run compares the two). A
    table that is not counted reads as no rows, so it is refused here, not read as null. A real build (pinned reads) also refuses counts taken at another
    snapshot of their copy table than the one the run pinned for that table: an interrupted bronze rewrite leaves the counts of the previous snapshot. Nothing
    is read when the project is only parsed or compiled for linting (target lint has no catalog). -#}
{%- if not execute or target.name == 'lint' -%}
    {{ return('') }}
{%- endif -%}
{%- set found = [] -%}
{%- for column in run_query('select column_name from (describe select * from ' ~ copies ~ ')').rows -%}
    {%- do found.append(column[0]) -%}
{%- endfor -%}
{%- set missing = [] -%}
{%- for name in ['row_count', 'checksum_count', 'counted_snapshot', 'generation'] -%}
    {%- if name not in found -%}
        {%- do missing.append(name) -%}
    {%- endif -%}
{%- endfor -%}
{%- if missing | length > 0 -%}
    {{ exceptions.raise_compiler_error('bronze.stored_copies has no ' ~ missing | join(' and ') ~ ' column, which staging reads: run the bronze load, which adds and fills them') }}
{%- endif -%}
{%- set metadata = file_metadata_source() -%}
{%- set stamped = [] -%}
{%- for column in run_query('select column_name from (describe select * from ' ~ metadata ~ ')').rows -%}
    {%- do stamped.append(column[0]) -%}
{%- endfor -%}
{%- if 'load_generation' not in stamped -%}
    {{ exceptions.raise_compiler_error('bronze.file_metadata has no load_generation column, which staging reads: run the bronze load, which adds and fills it') }}
{%- endif -%}
{%- set quoted = [] -%}
{%- for table in var('copy_tables') -%}
    {%- do quoted.append("'" ~ table ~ "'") -%}
{%- endfor -%}
{%- set uncounted = run_query(
    'select table_name, count(*) from ' ~ copies ~ ' where ' ~ uncounted_copy_predicate() ~ ' and table_name in (' ~ quoted | join(', ') ~ ') group by table_name order by table_name'
) -%}
{%- if uncounted.rows | length > 0 -%}
    {%- set named = [] -%}
    {%- for row in uncounted.rows -%}
        {%- do named.append(row[0] ~ ' (' ~ row[1] ~ ' loaded copies)') -%}
    {%- endfor -%}
    {{ exceptions.raise_compiler_error('bronze.stored_copies holds loaded copies without their row and checksum counts, which staging reads: ' ~ named | join(', ') ~ '; run the bronze load, which counts them') }}
{%- endif -%}
{%- set foreign = run_query(
    "select count(*) from " ~ copies ~ " as copies where copies.table_name in (" ~ quoted | join(', ') ~ ") and (" ~ foreign_copy_predicate(metadata) ~ ")"
) -%}
{%- if foreign.rows[0][0] > 0 -%}
    {{ exceptions.raise_compiler_error('bronze.stored_copies holds ' ~ foreign.rows[0][0] ~ ' copies written by another bronze load generation than the one bronze.file_metadata names for their table; the bronze load attempt that wrote or counted them stopped or failed, or did not verify their table, before it published its metadata: run the bronze load of their tables, then pin again') }}
{%- endif -%}
{%- if var('pinned_bronze_reads', false) or hai_provenance_required() -%}
    {%- set pins = fromjson(env_var('HAI_BUILD_PINS_JSON', '{}')) -%}
    {%- set compared = [] -%}
    {%- for table in var('copy_tables') -%}
        {%- if table not in pins -%}
            {{ exceptions.raise_compiler_error('The build must pin bronze.' ~ table ~ ' before reading its counts.') }}
        {%- endif -%}
        {%- do compared.append("(table_name = '" ~ table ~ "' and counted_snapshot is distinct from '" ~ (pins[table] | int) ~ "')") -%}
    {%- endfor -%}
    {%- set moved = run_query(
        'select table_name, count(*) from ' ~ copies ~ ' where loaded and (' ~ compared | join(' or ') ~ ') group by table_name order by table_name'
    ) -%}
    {%- if moved.rows | length > 0 -%}
        {%- set named = [] -%}
        {%- for row in moved.rows -%}
            {%- do named.append(row[0] ~ ' (' ~ row[1] ~ ' loaded copies)') -%}
        {%- endfor -%}
        {{ exceptions.raise_compiler_error('bronze.stored_copies holds counts taken at another snapshot than the one the run pinned for their table: ' ~ named | join(', ') ~ '; an interrupted bronze load left them: run the bronze load, then pin again') }}
    {%- endif -%}
{%- endif -%}
{{ return('') }}
{%- endmacro %}
