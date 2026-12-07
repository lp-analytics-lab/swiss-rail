-- Network reference over disjoint operating dates. Apply date filters before summing.
-- For other filters, use their supported grain to obtain the same components.
-- All rates are fractions. The coverage flags apply to the filtered aggregates.
-- Reliability, measurement validity, grain and representativeness still require checks.
with analytical_days as (
    select *
    from {{ ref('mart_data_quality_daily') }}
), completed_dates as (
    select operating_date,
           operating_date - (row_number() over (order by operating_date))::integer as date_block
    from analytical_days
    where operating_date < timezone('Europe/Zurich', current_timestamp)::date
), date_windows as (
    select date_block,
           timezone('Europe/Zurich', min(operating_date)::timestamp) as window_start,
           timezone('Europe/Zurich', (max(operating_date) + 1)::timestamp) as window_end
    from completed_dates
    group by date_block
), snapshots as (
    select snapshot_timestamp
    from {{ source('service_alerts', 'raw_sa_snapshots') }}
), retained_snapshot_span as (
    select min(snapshot_timestamp) as first_retained_alert_snapshot_at,
           max(snapshot_timestamp) as latest_retained_alert_snapshot_at
    from snapshots
), window_snapshots as (
    select w.date_block, s.snapshot_timestamp,
           lag(s.snapshot_timestamp) over (
               partition by w.date_block order by s.snapshot_timestamp
           ) as previous_snapshot
    from date_windows w
    join snapshots s on s.snapshot_timestamp >= w.window_start
                    and s.snapshot_timestamp < w.window_end
), snapshot_gaps as (
    select max(snapshot_timestamp) as latest_window_alert_snapshot_at,
           max(epoch(snapshot_timestamp - previous_snapshot)) as longest_alert_collection_gap_seconds
    from window_snapshots
), represented_slots as (
    select distinct date_trunc('hour', timezone('UTC', snapshot_timestamp)) as hour_utc
    from window_snapshots
), slot_counts as (
    select count(*) as alert_expected_hourly_slots,
           count(r.hour_utc) as alert_represented_hourly_slots,
           count(*) filter (
               where h.hour_utc >= date_trunc('hour', timezone('UTC', span.first_retained_alert_snapshot_at))
           ) as alert_hours_since_first_retained,
           count(r.hour_utc) filter (
               where h.hour_utc >= date_trunc('hour', timezone('UTC', span.first_retained_alert_snapshot_at))
           ) as alert_represented_hours_since_first_retained
    from date_windows w
    cross join lateral range(
        timezone('UTC', w.window_start), timezone('UTC', w.window_end), interval '1 hour'
    ) h(hour_utc)
    cross join retained_snapshot_span span
    left join represented_slots r using (hour_utc)
), collection as (
    select *,
           alert_expected_hourly_slots - alert_represented_hourly_slots as alert_empty_hourly_slots,
           alert_represented_hourly_slots / nullif(alert_expected_hourly_slots, 0)
               as alert_analytical_window_snapshot_coverage,
           case when first_retained_alert_snapshot_at is not null
               then alert_hours_since_first_retained - alert_represented_hours_since_first_retained
           end as alert_empty_hours_since_first_retained,
           alert_represented_hours_since_first_retained / nullif(alert_hours_since_first_retained, 0)
               as alert_observed_collection_continuity
    from slot_counts cross join retained_snapshot_span cross join snapshot_gaps
), totals as (
    select sum(observation_count) as observations,
           sum(identified_journey_count) as train_journeys,
           sum(cancelled_observation_count) as cancelled_observations,
           sum(alert_observation_count) as alert_associated_observations,
           sum(all_arrival_valid_count) as valid_arrivals,
           sum(all_arrival_punctual_count) as punctual_arrivals,
           sum(all_arrival_late_count) as late_arrivals,
           sum(all_arrival_late_sum_seconds) as late_arrival_seconds,
           sum(all_arrival_lateness_sum_seconds) as arrival_lateness_seconds,
           max(all_arrival_worst_seconds) as worst_arrival_delay_seconds,
           sum(all_arrival_minor_count) as minor_arrivals,
           sum(all_arrival_moderate_count) as moderate_arrivals,
           sum(all_arrival_severe_count) as severe_arrivals,
           sum(all_departure_valid_count) as valid_departures,
           sum(all_departure_punctual_count) as punctual_departures,
           sum(all_departure_late_count) as late_departures,
           sum(all_departure_early_count) as early_departures,
           sum(station_valid_count) as valid_station_changes,
           sum(station_dwell_valid_count) as valid_station_dwells,
           sum(station_accumulated_seconds) as station_accumulated_seconds,
           sum(station_recovered_seconds) as station_recovered_seconds,
           sum(segment_valid_count) as valid_segment_changes,
           sum(segment_travel_valid_count) as valid_segment_travels,
           sum(segment_accumulated_seconds) as segment_accumulated_seconds,
           sum(segment_recovered_seconds) as segment_recovered_seconds,
           sum(scheduled_arrival_opportunity_count) as scheduled_arrival_opportunities,
           sum(scheduled_departure_opportunity_count) as scheduled_departure_opportunities,
           sum(scheduled_station_change_opportunity_count) as scheduled_station_change_opportunities,
           sum(observed_segment_opportunity_count) as observed_segment_opportunities,
           sum(ordered_segment_valid_count) as valid_ordered_segment_changes,
           sum(ordered_segment_opportunity_count) as ordered_segment_opportunities,
           sum(station_matched_count) as station_matched_observations,
           sum(route_matched_count) as route_matched_observations,
           sum(operator_matched_count) as operator_matched_observations,
           sum(missing_journey_identity_count) as missing_journey_identity_observations,
           sum(reliable_sequence_count) as reliable_sequence_observations,
           sum(timetable_matched_journey_count) as timetable_matched_journeys,
           sum(exact_complete_journey_count) as exact_complete_journeys,
           sum(endpoint_measured_journey_count) as endpoint_measured_journeys,
           sum(timeline_candidate_journey_count) as timeline_candidate_journeys,
           sum(timeline_eligible_journey_count) as timeline_eligible_journeys,
           sum(labelled_observation_count) as labelled_observations,
           sum(classified_observation_count) as classified_observations,
           sum(agreeing_classified_observation_count) as agreeing_classified_observations,
           sum(conflicting_classification_observation_count) as classification_conflicts,
           sum(unknown_classification_observation_count) as classification_unknowns,
           sum(labelled_journey_count) as labelled_journeys,
           sum(classified_journey_count) as classified_journeys,
           sum(conflicting_classification_journey_count) as journey_classification_conflicts,
           sum(unknown_classification_journey_count) as journey_classification_unknowns,
           sum(real_arrival_valid_count) as real_arrivals,
           sum(estimated_arrival_count) as estimated_arrivals,
           sum(forecast_arrival_count) as forecast_arrivals,
           sum(real_departure_valid_count) as real_departures,
           sum(estimated_departure_count) as estimated_departures,
           sum(forecast_departure_count) as forecast_departures,
           sum(unrecognised_arrival_status_count) as unrecognised_arrival_statuses,
           sum(unrecognised_departure_status_count) as unrecognised_departure_statuses,
           sum(temporal_anomaly_count) as temporal_anomaly_observations
    from analytical_days
), rates as (
    select *,
           punctual_arrivals / nullif(valid_arrivals, 0) as arrival_punctuality,
           punctual_departures / nullif(valid_departures, 0) as departure_punctuality,
           late_arrivals / nullif(valid_arrivals, 0) as arrival_non_punctuality,
           late_departures / nullif(valid_departures, 0) as departure_non_punctuality,
           late_arrival_seconds / nullif(late_arrivals, 0) / 60.0 as average_delay_minutes,
           arrival_lateness_seconds / nullif(valid_arrivals, 0) / 60.0 as average_lateness_minutes,
           severe_arrivals / nullif(valid_arrivals, 0) as severe_delay_rate,
           minor_arrivals / nullif(late_arrivals, 0) as late_arrival_minor_share,
           moderate_arrivals / nullif(late_arrivals, 0) as late_arrival_moderate_share,
           severe_arrivals / nullif(late_arrivals, 0) as late_arrival_severe_share,
           early_departures / nullif(valid_departures, 0) as early_departure_rate,
           station_accumulated_seconds - station_recovered_seconds as station_net_change_seconds,
           segment_accumulated_seconds - segment_recovered_seconds as segment_net_change_seconds,
           valid_arrivals / nullif(observations, 0) as arrival_observation_coverage,
           valid_arrivals / nullif(scheduled_arrival_opportunities, 0) as arrival_measurement_coverage,
           valid_arrivals / nullif(scheduled_arrival_opportunities, 0) as scheduled_arrival_measurement_coverage,
           valid_departures / nullif(observations, 0) as departure_observation_coverage,
           valid_departures / nullif(scheduled_departure_opportunities, 0) as departure_measurement_coverage,
           valid_departures / nullif(scheduled_departure_opportunities, 0) as scheduled_departure_measurement_coverage,
           valid_station_changes / nullif(observations, 0) as station_change_observation_coverage,
           valid_station_changes / nullif(scheduled_station_change_opportunities, 0) as station_change_coverage,
           valid_station_changes / nullif(scheduled_station_change_opportunities, 0) as scheduled_station_change_coverage,
           valid_station_dwells / nullif(scheduled_station_change_opportunities, 0) as station_dwell_coverage,
           valid_station_dwells / nullif(observations, 0) as station_dwell_observation_coverage,
           valid_segment_changes / nullif(observations, 0) as segment_change_observation_coverage,
           valid_segment_travels / nullif(observations, 0) as segment_travel_observation_coverage,
           valid_segment_changes / nullif(observed_segment_opportunities, 0) as segment_change_coverage,
           valid_segment_travels / nullif(observed_segment_opportunities, 0) as segment_travel_coverage,
           valid_ordered_segment_changes / nullif(ordered_segment_opportunities, 0) as ordered_segment_change_coverage,
           station_matched_observations / nullif(observations, 0) as station_matching_coverage,
           route_matched_observations / nullif(observations, 0) as route_matching_coverage,
           operator_matched_observations / nullif(observations, 0) as operator_matching_coverage,
           timetable_matched_journeys / nullif(train_journeys, 0) as timetable_matching_coverage,
           exact_complete_journeys / nullif(train_journeys, 0) as exact_completeness_coverage,
           exact_complete_journeys / nullif(timetable_matched_journeys, 0) as matched_exact_completeness_coverage,
           endpoint_measured_journeys / nullif(train_journeys, 0) as endpoint_measurement_coverage,
           endpoint_measured_journeys / nullif(timetable_matched_journeys, 0) as matched_endpoint_measurement_coverage,
           timeline_eligible_journeys / nullif(train_journeys, 0) as timeline_coverage,
           timeline_eligible_journeys / nullif(timeline_candidate_journeys, 0) as candidate_timeline_coverage,
           classified_observations / nullif(observations, 0) as classification_coverage,
           classified_observations / nullif(labelled_observations, 0) as labelled_classification_coverage,
           agreeing_classified_observations / nullif(observations, 0) as classification_agreement_coverage,
           classified_journeys / nullif(train_journeys, 0) as journey_classification_coverage,
           classified_journeys / nullif(labelled_journeys, 0) as labelled_journey_classification_coverage,
           real_arrivals / nullif(valid_arrivals, 0) as real_arrival_share,
           estimated_arrivals / nullif(valid_arrivals, 0) as estimated_arrival_share,
           forecast_arrivals / nullif(valid_arrivals, 0) as forecast_arrival_share,
           real_departures / nullif(valid_departures, 0) as real_departure_share,
           estimated_departures / nullif(valid_departures, 0) as estimated_departure_share,
           forecast_departures / nullif(valid_departures, 0) as forecast_departure_share
    from totals
),
-- These checks gate only the associated aggregates. Counts and data quality
-- indicators remain available, including on filtered populations with no opportunities.
eligibility as (
    select *,
           {{ var('minimum_publication_coverage') }} as minimum_publication_coverage,
           arrival_measurement_coverage >= minimum_publication_coverage as arrival_meets_coverage_minimum,
           departure_measurement_coverage >= minimum_publication_coverage as departure_meets_coverage_minimum,
           station_change_coverage >= minimum_publication_coverage as station_change_meets_coverage_minimum,
           station_dwell_coverage >= minimum_publication_coverage as station_dwell_meets_coverage_minimum,
           segment_change_coverage >= minimum_publication_coverage as segment_change_meets_coverage_minimum,
           segment_travel_coverage >= minimum_publication_coverage as segment_travel_meets_coverage_minimum,
           timeline_coverage >= minimum_publication_coverage as timeline_meets_coverage_minimum
    from rates
)
select * replace (
    {% for coverage, metrics in {
       'arrival': ['arrival_punctuality', 'arrival_non_punctuality', 'average_delay_minutes',
                   'average_lateness_minutes', 'worst_arrival_delay_seconds', 'severe_delay_rate',
                   'late_arrival_minor_share', 'late_arrival_moderate_share', 'late_arrival_severe_share'],
       'departure': ['departure_punctuality', 'departure_non_punctuality', 'early_departure_rate'],
       'station_change': ['station_accumulated_seconds', 'station_recovered_seconds', 'station_net_change_seconds'],
       'segment_change': ['segment_accumulated_seconds', 'segment_recovered_seconds', 'segment_net_change_seconds']
    }.items() %}
      {% for metric in metrics %}
        case when {{ coverage }}_meets_coverage_minimum then {{ metric }} end as {{ metric }}
        {%- if not (loop.last and coverage == 'segment_change') %},{% endif %}
      {% endfor %}
    {% endfor %}
)
from eligibility cross join collection
