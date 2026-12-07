{{ config(materialized='view') }}

select
    * exclude (start_date),
    try_strptime(start_date, '%Y%m%d')::date as start_date,
    case
        when trip_id is not null or original_trip_id is not null
             or coalesce(json_type(selector_json, '$.trip'), 'NULL') <> 'NULL' then 'trip'
        when json_type(selector_json) <> 'OBJECT' or nullif(trim(agency_id), '') is null
             or route_type is not null or start_date is not null or start_time is not null
             or length(list_filter(json_keys(selector_json), key ->
                 key not in ('agencyId', 'routeId', 'directionId', 'stopId', 'routeType', 'trip'))) > 0
             or (route_id is not null and trim(route_id) = '')
             or (stop_id is not null and trim(stop_id) = '')
             or (direction_id is not null and direction_id not in (0, 1))
             then 'other'
        when route_id is not null and direction_id is not null and stop_id is not null then 'route_direction_stop'
        when route_id is not null and direction_id is not null and stop_id is null then 'route_direction'
        when agency_id is not null and stop_id is not null and route_id is null and direction_id is null then 'agency_stop'
        else 'other'
    end as alert_scope
from {{ source('service_alerts', 'raw_sa_informed_entities') }}
