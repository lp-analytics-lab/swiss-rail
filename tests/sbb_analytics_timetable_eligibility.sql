with expected_stops as (
    select source_resource_id, trip_id, stop_sequence,
           count(*) over (partition by source_resource_id, trip_id, stop_sequence) as copies,
           min(stop_sequence) over (partition by source_resource_id, trip_id) as first_sequence,
           max(stop_sequence) over (partition by source_resource_id, trip_id) as last_sequence
    from {{ ref('int_gtfs_stop') }}
    where stop_sequence is not null
), evidence as (
    select j.daily_journey_key,
           count(*) as observation_count,
           count(distinct e.stop_sequence) as matched_expected_count,
           count(*) filter (where e.stop_sequence is null) as outside_timetable_count,
           count(*) filter (
               where e.stop_sequence > e.first_sequence and e.stop_sequence < e.last_sequence
                     and o.station_delay_change_seconds is not null
           ) as valid_interior_changes,
           count(*) filter (
               where e.stop_sequence > e.first_sequence and o.segment_delay_change_seconds is not null
           ) as valid_segments,
           sum(o.station_delay_change_seconds) filter (
               where e.stop_sequence > e.first_sequence and e.stop_sequence < e.last_sequence
           ) as interior_change,
           sum(o.segment_delay_change_seconds) filter (
               where e.stop_sequence > e.first_sequence
           ) as segment_change
    from {{ ref('mart_journey_performance') }} j
    join {{ ref('mart_service_reliability') }} o using (daily_journey_key)
    left join {{ ref('int_gtfs_snapshot_validity') }} v
        on j.operating_date >= v.valid_from and (j.operating_date < v.valid_to or v.valid_to is null)
    left join expected_stops e on e.source_resource_id = v.source_resource_id and e.trip_id = j.trip_id
                              and e.stop_sequence = o.gtfs_stop_sequence and e.copies = 1
    group by j.daily_journey_key
)
select j.daily_journey_key
from {{ ref('mart_journey_performance') }} j
join evidence e using (daily_journey_key)
where j.is_timetable_exact_complete is distinct from coalesce(
          e.outside_timetable_count = 0
          and e.observation_count = j.expected_stop_count
          and e.matched_expected_count = j.expected_stop_count, false
      )
   or (j.is_delay_timeline_eligible and (
       not j.is_timetable_exact_complete
       or not j.sequence_reliable
       or not j.has_valid_timetable_endpoint_measurements
       or e.valid_interior_changes <> j.expected_stop_count - 2
       or e.valid_segments <> j.expected_stop_count - 1
       or coalesce(e.interior_change, 0) + e.segment_change is distinct from
           j.confirmed_terminal_arrival_delay_seconds - j.confirmed_initial_departure_delay_seconds
   ))
