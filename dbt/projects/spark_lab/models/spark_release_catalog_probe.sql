{{ config(materialized='table', file_format='parquet') }}

select
    current_catalog() as catalog_name,
    current_database() as schema_name,
    '{{ var("studio_release").configuration_revision }}' as configuration_revision,
    'spark-release-lab' as synthetic_marker
