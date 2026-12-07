{{ config(materialized='table') }}
select operating_date,station_key,operator_key,route_key,direction_id, {{ sbb_analytics_components() }} from {{ ref('mart_service_reliability') }} group by all
