{{ config(materialized='table', pre_hook='{{ assert_file_metadata_generation() }}') }}

select
    * exclude (load_generation),
    kind || ':' || observation_id as metadata_key
from {{ file_metadata_source() }}
