{{ config(materialized='table') }}

with observations as (
    select operating_date,
           {{ sbb_analytics_components() }},
           count(station_key) as station_matched_count,
           count(route_key) as route_matched_count,
           count(operator_key) as operator_matched_count,
           count(*) filter (where daily_journey_key is null) as missing_journey_identity_count,
           count(*) filter (where is_stop_sequence_reliable) as reliable_sequence_count,
           count(*) filter (where has_temporal_anomaly) as temporal_anomaly_count,
           count(*) filter (where block_id is not null) as block_present_count,
           count(*) filter (where arrival_delay_source = 'ESTIMATED') as estimated_arrival_count,
           count(*) filter (where departure_delay_source = 'ESTIMATED') as estimated_departure_count,
           count(*) filter (where arrival_delay_source = 'FORECAST') as forecast_arrival_count,
           count(*) filter (where departure_delay_source = 'FORECAST') as forecast_departure_count,
           count(*) filter (where arrival_status = 'UNRECOGNISED') as unrecognised_arrival_status_count,
           count(*) filter (where departure_status = 'UNRECOGNISED') as unrecognised_departure_status_count,
           count(*) filter (where has_previous_observed_stop) as ordered_segment_opportunity_count,
           count(segment_delay_change_seconds) filter (where has_previous_observed_stop)
               as ordered_segment_valid_count,
           count(*) filter (where service_category <> 'Unknown') as labelled_observation_count,
           count(*) filter (where service_category in ('IC', 'IR', 'RE', 'S-Bahn', 'Regional'))
               as classified_observation_count,
           count(*) filter (where service_classification_source = 'Both')
               as agreeing_classified_observation_count,
           count(*) filter (where service_category = 'Conflict') as conflicting_classification_observation_count,
           count(*) filter (where service_category = 'Unknown') as unknown_classification_observation_count
    from {{ ref('mart_service_reliability') }}
    group by operating_date
), journeys as (
    select operating_date,
           count(*) as identified_journey_count,
           count(*) filter (where has_expected_timetable) as timetable_matched_journey_count,
           count(*) filter (where is_timetable_exact_complete) as exact_complete_journey_count,
           count(*) filter (where has_valid_timetable_endpoint_measurements) as endpoint_measured_journey_count,
           count(*) filter (
               where is_timetable_exact_complete and sequence_reliable
                     and expected_stop_count >= 2 and has_valid_timetable_endpoint_measurements
           ) as timeline_candidate_journey_count,
           count(*) filter (where is_delay_timeline_eligible) as timeline_eligible_journey_count,
           count(*) filter (where service_category in ('IC', 'IR', 'RE', 'S-Bahn', 'Regional'))
               as classified_journey_count,
           count(*) filter (where service_category <> 'Unknown') as labelled_journey_count,
           count(*) filter (where service_category = 'Conflict') as conflicting_classification_journey_count,
           count(*) filter (where service_category = 'Unknown') as unknown_classification_journey_count
    from {{ ref('mart_journey_performance') }}
    group by operating_date
)
select o.*,
       coalesce(j.identified_journey_count, 0) as identified_journey_count,
       coalesce(j.timetable_matched_journey_count, 0) as timetable_matched_journey_count,
       coalesce(j.exact_complete_journey_count, 0) as exact_complete_journey_count,
       coalesce(j.endpoint_measured_journey_count, 0) as endpoint_measured_journey_count,
       coalesce(j.timeline_candidate_journey_count, 0) as timeline_candidate_journey_count,
       coalesce(j.timeline_eligible_journey_count, 0) as timeline_eligible_journey_count,
       coalesce(j.classified_journey_count, 0) as classified_journey_count,
       coalesce(j.labelled_journey_count, 0) as labelled_journey_count,
       coalesce(j.conflicting_classification_journey_count, 0) as conflicting_classification_journey_count,
       coalesce(j.unknown_classification_journey_count, 0) as unknown_classification_journey_count
from observations o
left join journeys j on o.operating_date is not distinct from j.operating_date
