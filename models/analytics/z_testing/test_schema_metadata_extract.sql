-- model_name: model_metadata
-- This model extracts metadata from the manifest.json and transforms it into a flat table

{{ config(
    materialized='table'
) }}


with manifest as (
    select
        parse_json(content) as data
    from table(
        external_loc.filestage(
            location='/Users/angel.aksentiev/0_bs_repos/onsite-dbt/target/manifest.json',
            pattern='manifest.json',
            file_format=(type => 'JSON'),
            copy_options => '{"strip_null_values":true, "remove_quotes":true}'
        )
    )
)

-- Extract relevant data from the manifest
, extracted as (
select m.key as model_id
     , m.value.name as model_name
     , m.value.resource_type as resource_type
     , m.value.database as data_base
     , m.value.schema as schema_name
     , m.value.tags as tags
     , m.value.description as description
     , m.value.depends_on.nodes as dependencies
from manifest,
lateral flatten(input => data.nodes) m
)

select * from extracted