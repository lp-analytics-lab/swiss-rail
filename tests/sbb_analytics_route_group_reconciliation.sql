with expected as (
    select operating_date, operator_key, route_key, direction_id,
           count(*) as observation_count,
           count(arrival_delay_seconds) as all_arrival_valid_count,
           count(departure_delay_seconds) as all_departure_valid_count,
           count(*) filter (where arrival_delay_seconds < 180) as all_arrival_punctual_count,
           count(*) filter (where departure_delay_seconds < 180) as all_departure_punctual_count,
           sum(case when arrival_delay_seconds >= 180 then arrival_delay_seconds end)
               as all_arrival_late_sum_seconds,
           sum(case when departure_delay_seconds >= 180 then departure_delay_seconds end)
               as all_departure_late_sum_seconds
    from {{ ref('fct_journey_stop_performance') }}
    group by 1, 2, 3, 4
), actual as (
    select operating_date, operator_key, route_key, direction_id, observation_count,
           all_arrival_valid_count, all_departure_valid_count,
           all_arrival_punctual_count, all_departure_punctual_count,
           all_arrival_late_sum_seconds, all_departure_late_sum_seconds
    from {{ ref('mart_route_daily') }}
), missing as (
    select * from expected except all select * from actual
), extra as (
    select * from actual except all select * from expected
)
select * from missing
union all
select * from extra
