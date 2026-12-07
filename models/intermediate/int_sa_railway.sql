{{ config(materialized='table') }}
-- Transport evidence across retained editions; not a date-specific match.
with routes as (
 select r.source_resource_id,r.route_id,r.agency_id,
 case when t.route_type is null then 'unknown'
 when t.is_railway or t.is_railway_related then 'railway' else 'nonrail' end as mode
 from {{ ref('stg_gtfs_routes') }} r left join {{ ref('gtfs_route_types') }} t using(route_type)
), agencies as (
 select agency_id, list(distinct mode order by mode) as modes from routes group by agency_id
), route_evidence as (
 select agency_id,route_id,list(distinct mode order by mode) as modes from routes group by agency_id,route_id
), trips as (
 select g.trip_id,g.original_trip_id,r.agency_id,r.mode
 from {{ ref('stg_gtfs_trips') }} g join routes r using(source_resource_id,route_id)
), trip_keys as (
 select distinct agency_id,trip_id,original_trip_id from {{ ref('stg_sa_informed_entities') }} where alert_scope='trip'
), trip_hits as (
 select k.*,t.mode from trip_keys k join trips t on k.agency_id=t.agency_id and k.trip_id=t.trip_id
 union
 select k.*,t.mode from trip_keys k join trips t on k.agency_id=t.agency_id and k.original_trip_id=t.original_trip_id
), trip_evidence as (
 select agency_id,trip_id,original_trip_id,list(distinct mode order by mode) as modes from trip_hits group by all
), evidence as (
 select s.*,a.modes as agency_modes,
 case when s.alert_scope='trip' then t.modes when s.route_id is not null then r.modes else a.modes end as candidate_modes
 from {{ ref('stg_sa_informed_entities') }} s
 left join agencies a using(agency_id)
 left join route_evidence r on s.agency_id=r.agency_id and s.route_id=r.route_id
 left join trip_evidence t on s.agency_id=t.agency_id and s.trip_id is not distinct from t.trip_id and s.original_trip_id is not distinct from t.original_trip_id
), classified as (
 select *,case when candidate_modes=['railway'] then 'railway_candidate'
 when candidate_modes=['nonrail'] and agency_modes=['nonrail'] then 'nonrail_candidate'
 when list_contains(candidate_modes,'railway') then 'mixed'
 else 'unresolved' end as railway_status from evidence
)
select * from classified
