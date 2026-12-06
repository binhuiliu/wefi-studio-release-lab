{{ config(materialized='incremental', incremental_strategy='append') }}

SELECT CAST(1 AS BIGINT) AS committed_attempt
