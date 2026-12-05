{% set release = var('studio_release', {}) %}
{% set expected = release.get('write_tables', {}).get('ads.spark_release_catalog_probe', {}) %}

select count(*) as rows_read
from {{ ref('spark_release_catalog_probe') }}
having count(*) != 1
    or count(case when catalog_name = '{{ expected.get("catalog", "") }}'
                   and schema_name = '{{ expected.get("schema", "") }}'
                   and configuration_revision = '{{ release.get("configuration_revision", "") }}'
                   and synthetic_marker = 'spark-release-lab' then 1 end) != 1
