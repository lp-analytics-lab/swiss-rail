{{ config(materialized='view') }}
select distinct * from (
select didok as station_business_id, v.valid_from as observed_on, station_id, station_name, station_sloid, latitude, longitude
from {{ ref('int_gtfs_station') }}
join {{ ref('int_gtfs_snapshot_validity') }} v using (source_resource_id)
where nullif(trim(didok),'') is not null
)
