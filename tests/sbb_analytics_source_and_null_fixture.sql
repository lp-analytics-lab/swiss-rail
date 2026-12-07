-- depends_on: {{ ref('mart_service_reliability') }}
with inputs(population, source_status, delay_seconds, change_seconds) as (
    values
        ('mixed', 'REAL', -1, -4),
        ('mixed', 'ESTIMATED', 179, 0),
        ('mixed', 'FORECAST', 180, 7),
        ('mixed', 'ESTIMATED', 299, null),
        ('mixed', 'REAL', 300, null),
        ('mixed', 'FORECAST', 899, null),
        ('mixed', 'ESTIMATED', 900, null),
        ('unmeasured', null, null, null)
), measurements as (
    select population,
           source_status as arrival_delay_source, source_status as departure_delay_source,
           delay_seconds as arrival_delay_seconds, delay_seconds as departure_delay_seconds,
           case when delay_seconds is not null then greatest(delay_seconds, 0) end
               as arrival_lateness_seconds,
           case when delay_seconds is not null then greatest(delay_seconds, 0) end
               as departure_lateness_seconds,
           change_seconds as station_delay_change_seconds,
           null::bigint as segment_delay_change_seconds,
           population = 'mixed' as has_scheduled_arrival,
           population = 'mixed' as has_scheduled_departure,
           population = 'mixed' as has_scheduled_station_events,
           false as has_observed_segment_opportunity,
           null::bigint as reported_dwell_seconds,
           null::bigint as reported_travel_seconds,
           false as is_cancelled, 0 as matched_alert_count
    from inputs
), components as (
    select population, {{ sbb_analytics_components() }}
    from measurements
    group by population
)
select population
from components
where segment_valid_count is distinct from 0
   or segment_accumulated_seconds is not null
   or segment_recovered_seconds is not null
   or (population = 'mixed' and (
       all_arrival_valid_count is distinct from 7
       or all_departure_valid_count is distinct from 7
       or real_arrival_valid_count is distinct from 2
       or real_departure_valid_count is distinct from 2
       or all_arrival_punctual_count is distinct from 2
       or all_arrival_late_count is distinct from 5
       or all_arrival_minor_count is distinct from 2
       or all_arrival_moderate_count is distinct from 2
       or all_arrival_severe_count is distinct from 1
       or all_departure_early_count is distinct from 1
       or station_valid_count is distinct from 3
       or station_accumulated_seconds is distinct from 7
       or station_recovered_seconds is distinct from 4
   ))
   or (population = 'unmeasured' and (
       all_arrival_valid_count is distinct from 0
       or all_departure_valid_count is distinct from 0
       or all_arrival_late_sum_seconds is not null
       or all_arrival_lateness_sum_seconds is not null
       or all_departure_worst_seconds is not null
       or station_valid_count is distinct from 0
       or station_accumulated_seconds is not null
       or station_recovered_seconds is not null
   ))
