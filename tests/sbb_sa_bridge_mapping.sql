-- Every distinct matching signature must resolve to at least one fact observation (join integrity). Since D1 the bridge keeps only the
-- version in force, so bridge membership of each match is asserted by sbb_sa_bridge_preservation, not here.
with matches as (select distinct alert_version_id, operating_date, journey_id, agency_id, route_id, direction_id, trip_id, stop_id, sloid, station_sloid, station_id, gtfs_stop_id, scheduled_arrival, scheduled_departure from {{ ref('int_sa_actuals_matching') }})
select m.* from matches m where not exists (
 select 1 from {{ ref('fct_journey_stop_performance') }} f
 where m.operating_date is not distinct from f.operating_date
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
)
