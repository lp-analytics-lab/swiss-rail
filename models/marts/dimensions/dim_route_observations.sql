{{ config(materialized='view') }}
select distinct * from (
select to_json(list_value(r.agency_id,r.route_id))::varchar as route_business_id, v.valid_from as observed_on,
r.agency_id,r.route_id,r.route_short_name,r.route_long_name,r.route_desc,r.route_type
from {{ ref('stg_gtfs_routes') }} r
join {{ ref('int_gtfs_snapshot_validity') }} v using (source_resource_id)
where nullif(trim(r.agency_id),'') is not null and nullif(trim(r.route_id),'') is not null
and (exists (select 1 from {{ ref('gtfs_route_types') }} t where t.route_type=r.route_type and t.is_railway)
or exists (select 1 from {{ ref('int_gtfs_journey') }} j where j.source_resource_id=r.source_resource_id and j.agency_id=r.agency_id and j.route_id=r.route_id and j.route_match_status='unique'))
)
