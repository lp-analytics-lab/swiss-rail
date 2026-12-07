with detail as materialized (
    select observation_key, service_category, service_classification_source,
           upper(trim(line_name)) as actuals_label, upper(trim(route_short_name)) as gtfs_label,
           has_scheduled_arrival, has_scheduled_departure, has_scheduled_station_events,
           has_previous_observed_stop, scheduled_arrival, scheduled_departure, previous_stop_sequence
    from {{ ref('mart_service_reliability') }}
), detail_violations as (
    select observation_key
    from detail
    where service_category is null
       or service_category not in ('IC', 'IR', 'RE', 'S-Bahn', 'Regional', 'Conflict', 'Other', 'Unknown')
       or (service_category = 'Conflict') is distinct from (service_classification_source = 'Conflict')
       or (service_category in ('Other', 'Unknown')) is distinct from (service_classification_source = 'None')
       or (service_category = 'Unknown') is distinct from (
           nullif(actuals_label, '') is null and nullif(gtfs_label, '') is null
       )
       or (actuals_label = 'RE7' and gtfs_label = 'S7'
           and service_category <> 'Conflict')
       or (has_scheduled_arrival is distinct from (scheduled_arrival is not null))
       or (has_scheduled_departure is distinct from (scheduled_departure is not null))
       or (has_scheduled_station_events is distinct from
           (scheduled_arrival is not null and scheduled_departure is not null))
       or (has_previous_observed_stop is distinct from (previous_stop_sequence is not null))
), expected_daily as (
    select operating_date, count(*) as identified_journey_count,
           count(*) filter (where has_expected_timetable) as timetable_matched_journey_count,
           count(*) filter (where is_timetable_exact_complete) as exact_complete_journey_count,
           count(*) filter (where has_valid_timetable_endpoint_measurements) as endpoint_measured_journey_count,
           count(*) filter (where is_delay_timeline_eligible) as timeline_eligible_journey_count
    from {{ ref('mart_journey_performance') }}
    group by operating_date
), daily_violations as (
    select q.operating_date
    from {{ ref('mart_data_quality_daily') }} q
    full outer join expected_daily e on q.operating_date is not distinct from e.operating_date
    where q.identified_journey_count is distinct from coalesce(e.identified_journey_count, 0)
       or q.timetable_matched_journey_count is distinct from coalesce(e.timetable_matched_journey_count, 0)
       or q.exact_complete_journey_count is distinct from coalesce(e.exact_complete_journey_count, 0)
       or q.endpoint_measured_journey_count is distinct from coalesce(e.endpoint_measured_journey_count, 0)
       or q.timeline_eligible_journey_count is distinct from coalesce(e.timeline_eligible_journey_count, 0)
       or q.all_arrival_valid_count > q.scheduled_arrival_opportunity_count
       or q.all_departure_valid_count > q.scheduled_departure_opportunity_count
       or q.station_valid_count > q.scheduled_station_change_opportunity_count
       or q.ordered_segment_opportunity_count > q.observed_segment_opportunity_count
       or q.ordered_segment_valid_count > q.ordered_segment_opportunity_count
       or q.classified_observation_count > q.labelled_observation_count
       or q.classified_journey_count > q.labelled_journey_count
       or q.timeline_eligible_journey_count > q.timeline_candidate_journey_count
)
select 'detail coverage or classification' as failure, observation_key as record_key from detail_violations
union all
select 'daily coverage', cast(operating_date as varchar) from daily_violations
