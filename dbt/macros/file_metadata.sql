{% macro pinned_bronze_source(table) %}
{#- The one read of a bronze relation by silver. A real build reads it at the snapshot its run pinned and stops when the run pinned none: the build is real when the
    selector of the layer build passed pinned_bronze_reads (scripts/lakehouse/pipeline_build.py, every profile of a real silver build) or the build is one that
    must carry provenance values (hai_provenance_required: the default lakehouse profile, or a launch that sets them). The pin is the snapshot of the table
    lakehouse.bronze.<table> (scripts/lakehouse/pins.py), so a real build also stops when the source resolves to another database, schema or identifier (once dbt executes: at parse a source is a
    placeholder).
    Any other build reads the table as it is. A pin is looked up by the source's name, so every build stops when another source of any group of the
    project resolves to the same relation (a bronze relation has one source, and so one pin). -#}
    {%- set pins = fromjson(env_var('HAI_BUILD_PINS_JSON', '{}')) -%}
    {%- set snapshot = pins[table] if table in pins else none -%}
    {%- set pinned = var('pinned_bronze_reads', false) or hai_provenance_required() -%}
    {%- if pinned and snapshot is none -%}
        {{ exceptions.raise_compiler_error('The build must pin bronze.' ~ table ~ ' before reading it.') }}
    {%- endif -%}
    {%- set relation = source('bronze', table) -%}
    {%- set sharing = [] -%}
    {%- for key in (graph.sources if execute and graph is defined and graph.sources is defined else []) -%}
        {%- set node = graph.sources[key] -%}
        {%- if [node.database, node.schema, node.identifier] | map('lower') | list == [relation.database, relation.schema, relation.identifier] | map('lower') | list -%}
            {%- do sharing.append(node.source_name ~ '.' ~ node.name) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if sharing | length > 1 -%}
        {{ exceptions.raise_compiler_error('Two sources (' ~ sharing | sort | join(', ') ~ ') resolve to the relation ' ~ relation ~ ': a pin is taken for one bronze source name, so a bronze relation must have one source in the project.') }}
    {%- endif -%}
    {%- if execute and pinned and (relation.database != 'lakehouse' or relation.schema != 'bronze' or relation.identifier != table) -%}
        {{ exceptions.raise_compiler_error('The bronze source ' ~ table ~ ' resolves to ' ~ relation.database ~ '.' ~ relation.schema ~ '.' ~ relation.identifier ~ ', not the relation lakehouse.bronze.' ~ table ~ ' that the run pinned.') }}
    {%- endif -%}
    {{ relation }}
    {%- if pinned %} at (version => {{ snapshot | int }}){% endif -%}
{% endmacro %}

{% macro bronze_source_read(relation) -%}
{#- The read of a data test of a bronze source column (bronze_source_tests.sql) for the relation it tests: the one a model makes, at the snapshot the run
    pinned, so a test of a real build never reads a table that moved after the pin. A relation is a bronze source when it is the relation of a source of the
    bronze group in the project graph, wherever that source is declared, so a source moved to another database, schema or identifier is refused as the
    model's read is. The pin is that of the one source on the relation, looked up by its name: a source of any other group on the same relation is refused
    by pinned_bronze_source, never resolved to the bronze one. Any other relation is refused, and so is the where option of a test, which dbt gives as
    a subquery text without the relation. At parse the graph is empty and the relation is returned as it is. -#}
    {%- if relation is string -%}
        {{ exceptions.raise_compiler_error('A data test of a bronze source takes no where option: dbt puts it into a subquery that reads the table without its pin.') }}
    {%- endif -%}
    {%- set bronze = [] -%}
    {%- for key in (graph.sources if execute and graph is defined and graph.sources is defined else []) -%}
        {%- set node = graph.sources[key] -%}
        {%- if node.source_name == 'bronze' and [node.database, node.schema, node.identifier] | map('lower') | list == [relation.database, relation.schema, relation.identifier] | map('lower') | list -%}
            {%- do bronze.append(node.name) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if execute and not bronze -%}
        {{ exceptions.raise_compiler_error('The relation ' ~ relation ~ ' is no bronze source: only a source of the bronze group takes a bronze data test, at the pin of its run.') }}
    {%- endif -%}
    {{ return(pinned_bronze_source(bronze[0]) if bronze else relation) }}
{%- endmacro %}

{% macro file_metadata_source() %}{{ pinned_bronze_source('file_metadata') }}{% endmacro %}

{% macro stored_copies_source() %}{{ pinned_bronze_source('stored_copies') }}{% endmacro %}

{% macro read_tables_list() %}
{#- The tables silver reads (the copy_tables variable), as a quoted SQL list: the generation guards compare only these tables. A table that left the bronze
    scope keeps its stored copies as history and has no metadata, and a mapped table silver does not read is not compared. -#}
{%- set quoted = [] -%}
{%- for table in var('copy_tables') -%}
    {%- do quoted.append("'" ~ table ~ "'") -%}
{%- endfor -%}
{{ quoted | join(', ') }}
{%- endmacro %}

{% macro foreign_copy_predicate(metadata) %}
{#- True for a row of the copies relation aliased copies whose load generation is not the one the metadata relation ``metadata`` names for its table: the
    copies name none, or the table's metadata rows name none, more than one, or another one, or the metadata has no row of the table. -#}
copies.generation is null or copies.generation is distinct from (
    select case when count(distinct named.load_generation) = 1 and count(*) = count(named.load_generation) then min(named.load_generation) end
    from {{ metadata }} as named
    where named.table_name = copies.table_name
)
{%- endmacro %}

{% macro assert_original_label_keys() %}
select case
    when count(*) = 0 then true
    else error('one file at one path maps to conflicting IPPS label classifications')
end as labels_are_unambiguous
from (
    select bronze_table, member_sha256, member_path
    from (select distinct * exclude (object_key, snapshot_id) from {{ ref('ipps_occmix_copy_labels') }}) as labels
    group by bronze_table, member_sha256, member_path
    having count(*) > 1
) as conflicts
{% endmacro %}

{% macro holds_reviewed_capture() %}
{#- True when the set holds a capture that the label seed was made from. Every reviewed file must then be stored. A set of other captures may lack one. -#}
exists (
    select 1
    from {{ ref('stg_bronze__release_observations') }} as stored
    inner join {{ ref('ipps_occmix_copy_labels') }} as reviewed
        on stored.bronze_table = reviewed.bronze_table and stored.object_key = reviewed.object_key
)
{%- endmacro %}

{% macro assert_file_metadata_generation() %}
{#- One complete metadata generation whose rows of each table name one load generation, and the stored copies the run pinned of each table name that
    table's load generation: a bronze load attempt stamps its own ID on the copies it writes before it publishes the metadata with it, after its
    verification, on the rows of the tables it wrote, so an attempt stopped or failed between them leaves copies of a load generation that their table's
    metadata does not name, a repair of unchanged content included, also after a later load of other tables passes. Only the tables silver reads
    (copy_tables) are compared. -#}
select case
    when not coalesce(count(*) > 0
        and count(distinct generation) = 1
        and count(*) = count(generation)
        and count(*) = count(kind)
        and count(*) filter (where retired is null or failed_attempt is null) = 0
        and count(*) filter (where kind not in ('object', 'observation')) = 0
        and (
            count(*) filter (where kind = 'object') > 0
            or count(*) filter (where kind = 'observation' and not retired and not failed_attempt) = 0
        )
        and count(*) filter (where kind = 'observation') > 0
        and count(*) = count(generation_row_count)
        and count(*) = count(generation_object_count)
        and count(*) = min(generation_row_count)
        and count(*) = max(generation_row_count)
        and count(*) filter (where kind = 'object') = min(generation_object_count)
        and count(*) filter (where kind = 'object') = max(generation_object_count), false)
        then error('bronze.file_metadata is an incomplete generation or is missing a metadata kind')
    when (
            select count(*) from (
                select table_name from {{ file_metadata_source() }}
                where table_name in ({{ read_tables_list() }})
                group by table_name
                having count(distinct load_generation) <> 1 or count(*) <> count(load_generation)
            ) as unnamed
        ) > 0
        or (
            select count(*) from {{ stored_copies_source() }} as copies
            where copies.table_name in ({{ read_tables_list() }}) and ({{ foreign_copy_predicate(file_metadata_source()) }})
        ) > 0
        then error('bronze.stored_copies holds copies written by another bronze load generation than the one bronze.file_metadata names for their table: the bronze load attempt that wrote or counted them stopped or failed, or did not verify their table, before it published its metadata')
    else true
end as is_complete
from {{ file_metadata_source() }}
{% endmacro %}
