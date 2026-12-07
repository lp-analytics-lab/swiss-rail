{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='operator_key', full_refresh=false) }}
{{ sbb_dimension_history('dim_operator_observations', 'operator_id', ['operator_code', 'operator_name']) }}
