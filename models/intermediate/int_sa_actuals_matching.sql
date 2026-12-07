{{ config(materialized='table') }}
-- Candidate associations at observed stop grain, not causal attribution.
with observations as (
 select distinct operating_date,journey_id,agency_id,route_id,direction_id,trip_id,
 stop_id,sloid,station_sloid,station_id,gtfs_stop_id,scheduled_arrival,scheduled_departure
 from {{ ref('int_journey_stop_performance') }}
), selectors as (
 select * from {{ ref('int_sa_railway') }}
 where railway_status <> 'nonrail_candidate'
), trip_selectors as (
 -- Swiss GTFS-SA tripId is a dated SJYID. The observed Swiss payload also
 -- carries an explicit SJYID in originalTripId beside a generated tripId.
 select *,
        case when starts_with(trip_id, 'ch:1:sjyid:') then trip_id end as primary_sjyid,
        case when starts_with(original_trip_id, 'ch:1:sjyid:') then original_trip_id end as secondary_sjyid
 from selectors
 where alert_scope = 'trip'
   and json_type(selector_json, '$.trip') = 'OBJECT'
   and length(list_filter(json_keys(selector_json), key ->
       key not in ('agencyId', 'routeId', 'directionId', 'routeType', 'stopId', 'trip'))) = 0
   and length(list_filter(json_keys(selector_json, '$.trip'), key ->
       key not in ('tripId', 'originalTripId', 'startDate', 'startTime'))) = 0
), dated_trip_selectors as (
 select s.alert_version_id,s.selector_index,s.alert_scope,s.stop_id,
        j.operating_date,j.journey_id,j.trip_id
 from trip_selectors s join {{ ref('int_gtfs_journey') }} j
   on s.start_date = j.operating_date
  and s.agency_id = j.agency_id
  and coalesce(s.primary_sjyid, s.secondary_sjyid) = j.original_trip_id
 where j.active_candidate_count = 1
   and j.original_trip_id = j.journey_id
   and (s.primary_sjyid is null or s.secondary_sjyid is null or s.primary_sjyid = s.secondary_sjyid)
   and (s.route_id is null or s.route_id = j.route_id)
   and (s.direction_id is null or s.direction_id = j.direction_id)
   and (s.route_type is null or s.route_type = j.route_type)
), candidates as (
 select s.alert_version_id,s.selector_index,s.alert_scope,o.*
 from dated_trip_selectors s join observations o using (operating_date,journey_id,trip_id)
 where s.stop_id is null or s.stop_id in (o.sloid, o.station_sloid, o.stop_id)
 union all
 select s.alert_version_id,s.selector_index,s.alert_scope,o.*
 from selectors s join observations o on s.agency_id=o.agency_id and s.route_id=o.route_id and s.direction_id=o.direction_id
 where s.alert_scope in ('route_direction','route_direction_stop')
 and (s.alert_scope='route_direction' or s.stop_id in (o.stop_id,o.sloid,o.station_sloid,o.station_id,o.gtfs_stop_id))
 union all
 select s.alert_version_id,s.selector_index,s.alert_scope,o.*
 from selectors s join observations o on s.agency_id=o.agency_id and s.stop_id=o.station_sloid
 where s.alert_scope='agency_stop'
 union all
 select s.alert_version_id,s.selector_index,s.alert_scope,o.*
 from selectors s join observations o on s.agency_id=o.agency_id and s.stop_id=o.stop_id
 where s.alert_scope='agency_stop'
 union all
 select s.alert_version_id,s.selector_index,s.alert_scope,o.*
 from selectors s join observations o on s.agency_id=o.agency_id and s.stop_id=o.sloid
 where s.alert_scope='agency_stop'
 union all
 select s.alert_version_id,s.selector_index,s.alert_scope,o.*
 from selectors s join observations o on s.agency_id=o.agency_id and s.stop_id=o.gtfs_stop_id
 where s.alert_scope='agency_stop'
 union all
 select s.alert_version_id,s.selector_index,s.alert_scope,o.*
 from selectors s join observations o on s.agency_id=o.agency_id and s.stop_id=o.station_id
 where s.alert_scope='agency_stop'
)
select distinct c.* from candidates c join {{ ref('stg_sa_active_periods') }} p using(alert_version_id)
where p.is_valid_active_period
 and coalesce(c.scheduled_arrival,c.scheduled_departure) is not null
 and (c.scheduled_arrival is null or c.scheduled_departure is null
      or c.scheduled_arrival <= c.scheduled_departure)
 and (p.start_timestamp is null or timezone('Europe/Zurich',coalesce(c.scheduled_departure,c.scheduled_arrival)) >= p.start_timestamp)
 and (p.end_timestamp is null or timezone('Europe/Zurich',coalesce(c.scheduled_arrival,c.scheduled_departure)) < p.end_timestamp)
