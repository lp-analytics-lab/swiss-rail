{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='route_key', full_refresh=false) }}
{{ sbb_dimension_history('dim_route_observations', 'route_business_id', ['agency_id', 'route_id', 'route_short_name', 'route_long_name', 'route_desc', 'route_type']) }}
