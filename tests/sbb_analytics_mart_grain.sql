select 'station_daily' as mart
from {{ ref('mart_station_daily') }}
group by operating_date, station_key, operator_key, route_key, direction_id
having count(*) > 1
union all
select 'station_hourly'
from {{ ref('mart_station_hourly') }}
group by operating_date, station_key, operator_key, route_key, direction_id, scheduled_hour
having count(*) > 1
union all
select 'route_daily'
from {{ ref('mart_route_daily') }}
group by operating_date, operator_key, route_key, direction_id
having count(*) > 1
union all
select 'data_quality_daily'
from {{ ref('mart_data_quality_daily') }}
group by operating_date
having count(*) > 1
union all
select 'service_alert_performance'
from {{ ref('mart_service_alert_performance') }}
group by alert_version_id
having count(*) > 1 or alert_version_id is null
