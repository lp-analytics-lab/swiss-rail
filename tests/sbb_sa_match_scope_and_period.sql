select m.alert_version_id, m.selector_index
from {{ ref('int_sa_actuals_matching') }} m
join {{ ref('stg_sa_informed_entities') }} s using (alert_version_id, selector_index)
left join {{ ref('int_gtfs_journey') }} j
  on m.operating_date = j.operating_date and m.journey_id = j.journey_id
where s.alert_scope not in ('agency_stop', 'route_direction', 'route_direction_stop', 'trip')
   or m.agency_id is distinct from s.agency_id
   or (s.route_id is not null and m.route_id is distinct from s.route_id)
   or (s.direction_id is not null and m.direction_id is distinct from s.direction_id)
   or (s.stop_id is not null and not coalesce(
       s.stop_id in (m.stop_id, m.sloid, m.station_sloid, m.station_id, m.gtfs_stop_id), false))
   or (s.alert_scope = 'trip' and (
       m.operating_date is distinct from s.start_date
       or j.active_candidate_count is distinct from 1
       or m.trip_id is distinct from j.trip_id
       or m.journey_id is distinct from j.original_trip_id
       or (case when starts_with(s.trip_id, 'ch:1:sjyid:') then s.trip_id
                when starts_with(s.original_trip_id, 'ch:1:sjyid:') then s.original_trip_id end)
          is distinct from j.original_trip_id
       or (starts_with(s.original_trip_id, 'ch:1:sjyid:') and s.original_trip_id <> j.original_trip_id)
       or (s.route_type is not null and s.route_type is distinct from j.route_type)
   ))
   or not exists (
       select 1 from {{ ref('stg_sa_active_periods') }} p
       where p.alert_version_id = m.alert_version_id
         and p.is_valid_active_period
         and coalesce(m.scheduled_arrival, m.scheduled_departure) is not null
         and (m.scheduled_arrival is null or m.scheduled_departure is null
              or m.scheduled_arrival <= m.scheduled_departure)
         and (p.start_timestamp is null or timezone('Europe/Zurich',
              coalesce(m.scheduled_departure, m.scheduled_arrival)) >= p.start_timestamp)
         and (p.end_timestamp is null or timezone('Europe/Zurich',
              coalesce(m.scheduled_arrival, m.scheduled_departure)) < p.end_timestamp)
   )
