{{ config(materialized='table') }}

with journeys as (
    select daily_journey_key, operating_date, journey_id,
           case when count(distinct operator_id) = 1 and count(operator_id) = count(*)
               then min(operator_id) end as operator_id,
           case when count(distinct route_key) = 1 and count(route_key) = count(*)
               then min(route_key) end as route_key,
           case when count(distinct direction_id) = 1 and count(direction_id) = count(*)
               then min(direction_id) end as direction_id,
           case when count(distinct snapshot_date) = 1 and count(snapshot_date) = count(*)
               then min(snapshot_date) end as snapshot_date,
           case when count(distinct trip_id) = 1 and count(trip_id) = count(*)
               then min(trip_id) end as trip_id,
           case when count(distinct block_id) = 1 and count(block_id) = count(*)
               then min(block_id) end as block_id,
           case when count(distinct original_trip_id) = 1 and count(original_trip_id) = count(*)
               then min(original_trip_id) end as original_trip_id,
           case when count(distinct trip_short_name) = 1 and count(trip_short_name) = count(*)
               then min(trip_short_name) end as trip_short_name,
           count(distinct gtfs_stop_sequence) as matched_stop_count,
           min(gtfs_stop_sequence) as first_gtfs_sequence,
           max(gtfs_stop_sequence) as last_gtfs_sequence,
           bool_and(is_stop_sequence_reliable) and count(distinct stop_sequence) = count(*)
               as sequence_reliable,
           min(scheduled_departure) as first_scheduled_departure,
           max(scheduled_arrival) as last_scheduled_arrival,
           max(arrival_delay_seconds) as max_arrival_delay_seconds,
           max(departure_delay_seconds) as max_departure_delay_seconds,
           {{ sbb_analytics_components() }},
           list(gtfs_stop_sequence order by stop_sequence) as observed_sequence,
           case
               when bool_or(service_category = 'Conflict')
                    or count(distinct service_category)
                        filter (where service_category not in ('Other', 'Unknown')) > 1
                   then 'Conflict'
               when count(distinct service_category)
                    filter (where service_category not in ('Other', 'Unknown')) = 1
                   then min(service_category) filter (where service_category not in ('Other', 'Unknown'))
               when bool_or(service_category = 'Other') then 'Other'
               else 'Unknown'
           end as service_category
    from {{ ref('mart_service_reliability') }}
    where daily_journey_key is not null
    group by daily_journey_key, operating_date, journey_id
), expected as (
    select source_resource_id, trip_id,
           count(*) as expected_stop_count,
           count(distinct stop_sequence) as expected_distinct_count,
           min(stop_sequence) as first_seq,
           max(stop_sequence) as last_seq,
           list(stop_sequence order by stop_sequence) as expected_sequence
    from {{ ref('int_gtfs_stop') }}
    group by source_resource_id, trip_id
), endpoints as (
    select daily_journey_key, gtfs_stop_sequence,
           count(*) as endpoint_count,
           min(arrival_delay_seconds) as arrival_delay_seconds,
           min(departure_delay_seconds) as departure_delay_seconds,
           min(station_delay_change_seconds) as station_delay_change_seconds,
           min(stop_id) as stop_id
    from {{ ref('mart_service_reliability') }}
    where daily_journey_key is not null and gtfs_stop_sequence is not null
    group by daily_journey_key, gtfs_stop_sequence
), journey_checks as (
    select j.* exclude (observed_sequence), e.expected_stop_count,
           coalesce(j.sequence_reliable and e.expected_stop_count = e.expected_distinct_count
                    and j.observation_count = e.expected_stop_count
                    and j.matched_stop_count = e.expected_stop_count
                    and j.first_gtfs_sequence = e.first_seq and j.last_gtfs_sequence = e.last_seq,
                    false) as timetable_count_bounds_match,
           case when s.endpoint_count = 1 then s.departure_delay_seconds end
               as confirmed_initial_departure_delay_seconds,
           case when t.endpoint_count = 1 then t.arrival_delay_seconds end
               as confirmed_terminal_arrival_delay_seconds,
           case when s.endpoint_count = 1 then s.stop_id end as scheduled_origin_candidate,
           case when t.endpoint_count = 1 then t.stop_id end as scheduled_destination_candidate,
           case when greatest(max_arrival_delay_seconds, max_departure_delay_seconds) is not null
               then greatest(max_arrival_delay_seconds, max_departure_delay_seconds)
                    > {{ var('significant_journey_delay_threshold_seconds') }}
           end as has_significant_delay,
           e.expected_stop_count is not null as has_expected_timetable,
           coalesce(e.expected_stop_count = e.expected_distinct_count
                    and list_sort(j.observed_sequence) = e.expected_sequence, false)
               as is_timetable_exact_complete,
           coalesce(j.sequence_reliable and j.observed_sequence = e.expected_sequence, false)
               as follows_timetable_order,
           cast(s.station_delay_change_seconds is not null as integer)
               + cast(t.station_delay_change_seconds is not null as integer) as endpoint_station_valid_count,
           coalesce(s.station_delay_change_seconds, 0)
               + coalesce(t.station_delay_change_seconds, 0) as endpoint_station_change_seconds
    from journeys j
    left join {{ ref('int_gtfs_snapshot_validity') }} v
        on j.operating_date >= v.valid_from
        and (j.operating_date < v.valid_to or v.valid_to is null)
    left join expected e on e.source_resource_id = v.source_resource_id and e.trip_id = j.trip_id
    left join endpoints s on j.daily_journey_key = s.daily_journey_key
                         and e.first_seq = s.gtfs_stop_sequence
    left join endpoints t on j.daily_journey_key = t.daily_journey_key
                         and e.last_seq = t.gtfs_stop_sequence
), eligibility as (
    select *,
           confirmed_initial_departure_delay_seconds is not null
               and confirmed_terminal_arrival_delay_seconds is not null
               as has_valid_timetable_endpoint_measurements
    from journey_checks
)
select * exclude (follows_timetable_order, endpoint_station_valid_count, endpoint_station_change_seconds),
       -- The chain runs from origin departure to terminal arrival, excluding endpoint dwell.
       case when is_timetable_exact_complete and follows_timetable_order
                 and expected_stop_count >= 2 and has_valid_timetable_endpoint_measurements
                 and segment_valid_count = expected_stop_count - 1
                 and station_valid_count - endpoint_station_valid_count = expected_stop_count - 2
           then coalesce(
               coalesce(station_accumulated_seconds - station_recovered_seconds, 0)
               - endpoint_station_change_seconds
               + segment_accumulated_seconds - segment_recovered_seconds
               = confirmed_terminal_arrival_delay_seconds - confirmed_initial_departure_delay_seconds,
               false
           )
           else false
       end as is_delay_timeline_eligible
from eligibility
