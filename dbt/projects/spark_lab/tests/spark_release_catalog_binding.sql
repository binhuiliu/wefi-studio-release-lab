{% set release = var('studio_release', {}) %}
{% set expected = release.get('write_tables', {}).get('ads.spark_release_catalog_probe', {}) %}

select *
from {{ ref('spark_release_catalog_probe') }}
where catalog_name != '{{ expected.get("catalog", "") }}'
   or schema_name != '{{ expected.get("schema", "") }}'
   or configuration_revision != '{{ release.get("configuration_revision", "") }}'
   or synthetic_marker != 'spark-release-lab'
