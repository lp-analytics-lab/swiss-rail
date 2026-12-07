-- Independent check of the corrected bridge (D1). The expected set is built a different way from the model:
--   1. retained matches (alert_version_id x observation) of int_sa_actuals_matching, joined to the observation on its identity columns;
--   2. the version in force per (alert_id, observation) is found with arg_max over ALL versions first seen at or before the observation's
--      scheduled time (arg_min = earliest version when the observation precedes every sighting);
--   3. a match is kept only when it belongs to that version. A matching older version never links, and nothing outside the retained matches is invented.
with matches as (select distinct alert_version_id, operating_date, journey_id, agency_id, route_id, direction_id, trip_id, stop_id, sloid, station_sloid, station_id, gtfs_stop_id, scheduled_arrival, scheduled_departure from {{ ref('int_sa_actuals_matching') }}),
pairs as (
 select m.alert_version_id, f.observation_key, timezone('Europe/Zurich', coalesce(f.scheduled_arrival, f.scheduled_departure)) as t
 from matches m join {{ ref('fct_journey_stop_performance') }} f on m.operating_date is not distinct from f.operating_date
    and m.journey_id is not distinct from f.journey_id
    and m.agency_id is not distinct from f.agency_id
    and m.route_id is not distinct from f.route_id
    and m.direction_id is not distinct from f.direction_id
    and m.trip_id is not distinct from f.trip_id
    and m.stop_id is not distinct from f.stop_id
    and m.sloid is not distinct from f.sloid
    and m.station_sloid is not distinct from f.station_sloid
    and m.station_id is not distinct from f.station_id
    and m.gtfs_stop_id is not distinct from f.gtfs_stop_id
    and m.scheduled_arrival is not distinct from f.scheduled_arrival
    and m.scheduled_departure is not distinct from f.scheduled_departure
), seen as (
 select a.alert_id, a.alert_version_id, min(s.snapshot_timestamp) as first_seen_at
 from {{ ref('stg_sa_alerts') }} a join {{ ref('stg_sa_snapshot_alerts') }} s using (alert_version_id)
 group by a.alert_id, a.alert_version_id
), expected as (
 select p.alert_version_id, p.observation_key
 from pairs p join seen s using (alert_version_id)
 where s.alert_version_id = coalesce(
   (select arg_max(s2.alert_version_id, s2.first_seen_at) from seen s2 where s2.alert_id = s.alert_id and s2.first_seen_at <= p.t),
   (select arg_min(s3.alert_version_id, s3.first_seen_at) from seen s3 where s3.alert_id = s.alert_id))
), actual as (select alert_version_id, observation_key from {{ ref('bridge_service_alert_observation') }})
(select * from expected except all select * from actual) union all (select * from actual except all select * from expected)
