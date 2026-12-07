with expected as (
select count(arrival_delay_seconds) n, count(*) filter(where arrival_delay_seconds<180) punctual,
count(*) filter(where arrival_delay_seconds>=180) late,
sum(case when arrival_delay_seconds>=180 then arrival_delay_seconds end) late_sum,
sum(case when arrival_delay_seconds<0 then 0 else arrival_delay_seconds end) lateness,
count(*) filter(where departure_delay_seconds<0) early_departures
from {{ ref('fct_journey_stop_performance') }}
), actual as (
select sum(all_arrival_valid_count) n,sum(all_arrival_punctual_count) punctual,sum(all_arrival_late_count) late,sum(all_arrival_late_sum_seconds) late_sum,sum(all_arrival_lateness_sum_seconds) lateness,sum(all_departure_early_count) early_departures
from {{ ref('mart_route_daily') }}
)
select * from expected except select * from actual
