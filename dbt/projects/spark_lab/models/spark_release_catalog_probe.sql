{% if this.schema == 'release_lab_spark_sit' %}
    {# Pause one synthetic SIT statement so the release controller can stop an in-flight query. #}
    {% set stop_fixture %}
        select reflect('java.lang.Thread', 'sleep', cast(120000 as bigint)) as studio_sit_spark_stop_fixture
        from range(0, 1, 1, 1)
    {% endset %}
    {{ config(pre_hook=stop_fixture) }}
{% endif %}

{{ config(materialized='table', file_format='iceberg') }}

select
    current_catalog() as catalog_name,
    '{{ this.schema }}' as schema_name,
    '{{ var("studio_release").configuration_revision }}' as configuration_revision,
    'spark-release-lab' as synthetic_marker
