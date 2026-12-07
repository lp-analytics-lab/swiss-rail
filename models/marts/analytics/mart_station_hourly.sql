{{ config(materialized='table') }}
select operating_date,station_key,operator_key,route_key,direction_id, hour(scheduled_stop_time) scheduled_hour, {{ sbb_analytics_components() }} from {{ ref('mart_service_reliability') }} group by all
