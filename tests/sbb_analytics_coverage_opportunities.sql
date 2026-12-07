with detail as (
    select * from {{ ref('mart_service_reliability') }}
), by_journey as (
    select daily_journey_key
    from detail
    where daily_journey_key is not null
    group by daily_journey_key
    having count_if(has_observed_segment_opportunity) <> count(*) - 1
), invalid_measurement as (
    select observation_key
    from detail
    where (arrival_delay_seconds is not null and not has_scheduled_arrival)
       or (departure_delay_seconds is not null and not has_scheduled_departure)
       or ((reported_dwell_seconds is not null or station_delay_change_seconds is not null)
           and not has_scheduled_station_events)
       or ((reported_travel_seconds is not null or segment_delay_change_seconds is not null)
           and not has_observed_segment_opportunity)
       or (daily_journey_key is null and has_observed_segment_opportunity)
), totals as (
    {% for model in ['mart_data_quality_daily', 'mart_station_daily',
        'mart_station_hourly', 'mart_route_daily'] %}
    select '{{ model }}' as relation,
           sum(scheduled_arrival_opportunity_count) as arrivals,
           sum(scheduled_departure_opportunity_count) as departures,
           sum(scheduled_station_change_opportunity_count) as station_pairs,
           sum(observed_segment_opportunity_count) as observed_pairs,
           sum(station_dwell_valid_count) as dwells,
           sum(segment_travel_valid_count) as travels
    from {{ ref(model) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
), expected as (
    select count(scheduled_arrival) as arrivals,
           count(scheduled_departure) as departures,
           count(*) filter (where scheduled_arrival is not null and scheduled_departure is not null) as station_pairs,
           count(daily_journey_key) - count(distinct daily_journey_key) as observed_pairs,
           count(reported_dwell_seconds) as dwells,
           count(reported_travel_seconds) as travels
    from detail
), alert_scope as (
    select distinct alert_version_id, observation_key
    from {{ ref('bridge_service_alert_observation') }}
), alert_expected as (
    select b.alert_version_id, count(d.scheduled_arrival) as arrivals,
           count(d.scheduled_departure) as departures,
           count_if(d.has_scheduled_station_events) as station_pairs,
           count_if(d.has_observed_segment_opportunity) as observed_pairs
    from alert_scope b join detail d using (observation_key)
    group by b.alert_version_id
)
select 'journey allocation' as failure, daily_journey_key as identifier from by_journey
union all
select 'measurement with no opportunity', observation_key from invalid_measurement
union all
select 'aggregate reconciliation', t.relation
from totals t cross join expected e
where (coalesce(t.arrivals, 0), coalesce(t.departures, 0), coalesce(t.station_pairs, 0),
       coalesce(t.observed_pairs, 0), coalesce(t.dwells, 0), coalesce(t.travels, 0))
   is distinct from (e.arrivals, e.departures, e.station_pairs, e.observed_pairs, e.dwells, e.travels)
union all
select 'alert reconciliation', m.alert_version_id
from {{ ref('mart_service_alert_performance') }} m
left join alert_expected e using (alert_version_id)
where (m.scheduled_arrival_opportunity_count, m.scheduled_departure_opportunity_count,
       m.scheduled_station_change_opportunity_count, m.observed_segment_opportunity_count)
   is distinct from (e.arrivals, e.departures, e.station_pairs, e.observed_pairs)
