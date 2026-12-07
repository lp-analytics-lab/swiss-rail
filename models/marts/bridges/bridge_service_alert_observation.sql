{{ config(materialized='table') }}
-- Business grain (Phase 11.11 D1): at most one row per (alert_id, observation_key), the alert version in force at the observation.
-- 1. The version in force is chosen from collection evidence only (sightings), never from active periods or selectors:
--    the latest version of the alert_id first seen at or before the observation's scheduled time and before the next version's first sighting.
--    A version is in force only until the next version of the same alert_id is first seen (comment corrected 6 Dec 2026, audit P11-02: first-to-last sighting spans of two versions of one alert_id can overlap, 5 version pairs in the frozen data, none on a matched identity; the first-sighting ordering rule governs and is unchanged).
-- 2. Only then is that version's own scope evaluated: the pair must also be a retained match of int_sa_actuals_matching (active period and selectors).
--    An older version that matches while the version in force does not never links.
-- 3. version_evidence states how well the choice is supported (collection started 2026-12-01; snapshots are hourly, so +/- 1 h applies):
--    contemporaneous        observation time inside the span the version was seen in the feed
--    between_sightings      after the version was last seen but before the next version appeared (unconfirmed)
--    after_last_sighting    after the last version was last seen; the alert had left the feed (unconfirmed)
--    before_first_sighting  before any version was seen; the earliest version is linked retrospectively (collection began later than the trains)
with sightings as (
 select a.alert_id, a.alert_version_id, min(s.snapshot_timestamp) as first_seen_at, max(s.snapshot_timestamp) as last_seen_at
 from {{ ref('stg_sa_alerts') }} a left join {{ ref('stg_sa_snapshot_alerts') }} s using (alert_version_id)
 group by a.alert_id, a.alert_version_id
), versions as (
 select *,
        lead(first_seen_at) over (partition by alert_id order by first_seen_at, alert_version_id) as next_first_seen_at,
        row_number() over (partition by alert_id order by first_seen_at, alert_version_id) as version_rank
 from sightings
), matches as (
 select distinct alert_version_id, operating_date, journey_id, agency_id, route_id, direction_id, trip_id, stop_id, sloid, station_sloid, station_id, gtfs_stop_id, scheduled_arrival, scheduled_departure from {{ ref('int_sa_actuals_matching') }}
), joined as (
 select m.alert_version_id, f.observation_key,
        timezone('Europe/Zurich', coalesce(f.scheduled_arrival, f.scheduled_departure)) as observed_at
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
)
select distinct j.alert_version_id, j.observation_key,
       case when v.first_seen_at is null or (v.version_rank = 1 and j.observed_at < v.first_seen_at) then 'before_first_sighting'
            when j.observed_at <= v.last_seen_at then 'contemporaneous'
            when v.next_first_seen_at is not null then 'between_sightings'
            else 'after_last_sighting' end as version_evidence
from joined j join versions v using (alert_version_id)
where (v.first_seen_at is null or v.version_rank = 1 or j.observed_at >= v.first_seen_at)
  and (v.next_first_seen_at is null or j.observed_at < v.next_first_seen_at)
