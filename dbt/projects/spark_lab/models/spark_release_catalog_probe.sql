{{ config(materialized='table', file_format='iceberg') }}

select
    current_catalog() as catalog_name,
    '{{ this.schema }}' as schema_name,
    '{{ var("studio_release").configuration_revision }}' as configuration_revision,
    'spark-release-lab' as synthetic_marker
