{{ config(materialized='table') }}

/*
    Model: int_journey_stop_performance

    Purpose:
        Enrich railway stop observations with GTFS journey,
        route, station and stop sequence information.

        Calculate validated arrival and departure delays,
        station delay changes and inter-stop delay changes.

    Grain:
        One row per original railway stop observation.

    Design principles:
        - Actual Data is the primary observation source.
        - Preserve all railway observations.
        - Never arbitrarily resolve ambiguous matches.
        - Prefer reliable GTFS sequencing over inferred sequencing.
        - Preserve original timestamps and raw delay measurements.
        - Separate individual measurement validity from
          chronological consistency between events.
        - Preserve measurement provenance.
        - Exclude invalid analytical measurements using NULL.
        - Keep business significance thresholds downstream.
*/


-- ============================================================
-- 1. SOURCE MODELS
-- ============================================================

WITH actuals AS (

    SELECT *
    FROM {{ ref('int_actuals_rail') }}

),

journeys AS (

    SELECT *
    FROM {{ ref('int_gtfs_journey') }}

),

stations AS (

    SELECT *
    FROM {{ ref('int_gtfs_station') }}

),

gtfs_stops AS (

    SELECT *
    FROM {{ ref('int_gtfs_stop') }}

),


-- ============================================================
-- 2. PHYSICAL STATION CANDIDATES
-- ============================================================
-- Resolve physical stations independently of GTFS trip matching.
-- Only unique station candidates receive geographical enrichment.

station_candidates AS (

    SELECT
        source_resource_id,
        didok,

        COUNT(*) AS station_candidate_count,

        CASE WHEN COUNT(*) = 1
            THEN MIN(station_id)
        END AS station_id,

        CASE WHEN COUNT(*) = 1
            THEN MIN(station_name)
        END AS station_name,

        CASE WHEN COUNT(*) = 1
            THEN MIN(station_sloid)
        END AS station_sloid,

        CASE WHEN COUNT(*) = 1
            THEN MIN(latitude)
        END AS latitude,

        CASE WHEN COUNT(*) = 1
            THEN MIN(longitude)
        END AS longitude

    FROM stations

    GROUP BY
        source_resource_id,
        didok

),


-- ============================================================
-- 3. GTFS STOP MATCHING CANDIDATES
-- ============================================================
-- Preaggregate candidates to avoid multiplying observations.
-- SLOID matching takes precedence over DiDok matching.
-- Ambiguous SLOID matches must not trigger DiDok fallback.

sloid_candidates AS (

    SELECT
        source_resource_id,
        trip_id,
        original_stop_id,

        COUNT(*) AS candidate_count,

        CASE WHEN COUNT(*) = 1
            THEN MIN(stop_sequence)
        END AS gtfs_stop_sequence,

        CASE WHEN COUNT(*) = 1
            THEN MIN(stop_id)
        END AS gtfs_stop_id

    FROM gtfs_stops

    WHERE original_stop_id IS NOT NULL
        AND TRIM(original_stop_id) <> ''

    GROUP BY
        source_resource_id,
        trip_id,
        original_stop_id

),

didok_candidates AS (

    SELECT
        source_resource_id,
        trip_id,
        didok,

        COUNT(*) AS candidate_count,

        CASE WHEN COUNT(*) = 1
            THEN MIN(stop_sequence)
        END AS gtfs_stop_sequence,

        CASE WHEN COUNT(*) = 1
            THEN MIN(stop_id)
        END AS gtfs_stop_id

    FROM gtfs_stops

    WHERE didok IS NOT NULL
        AND TRIM(didok) <> ''

    GROUP BY
        source_resource_id,
        trip_id,
        didok

),


-- ============================================================
-- 4. JOURNEY, ROUTE AND STATION ENRICHMENT
-- ============================================================
-- Equality-only joins support efficient DuckDB hash joins.
-- LEFT JOIN preserves unmatched railway observations.

enriched_observations AS (

    SELECT
        a.*,

        j.snapshot_date,

        j.trip_id,
        j.original_trip_id,
        j.service_id,
        j.trip_headsign,
        j.trip_short_name,
        j.direction_id,
        j.block_id,

        j.route_id,
        j.agency_id,
        j.route_short_name,
        j.route_long_name,
        j.route_desc,
        j.route_type,

        COALESCE(
            j.original_candidate_count, 0
        ) AS original_candidate_count,

        COALESCE(
            j.active_candidate_count, 0
        ) AS active_candidate_count,

        COALESCE(
            j.route_candidate_count, 0
        ) AS route_candidate_count,

        COALESCE(
            j.match_before_calendar, 'unmatched'
        ) AS match_before_calendar,

        COALESCE(
            j.match_status, 'unmatched'
        ) AS match_status,

        COALESCE(
            j.route_match_status, 'unmatched'
        ) AS route_match_status,

        st.station_id,
        st.station_name,
        st.station_sloid,
        st.latitude,
        st.longitude,

        COALESCE(
            st.station_candidate_count, 0
        ) AS station_candidate_count,

        CASE
            WHEN st.station_candidate_count = 1
                THEN 'unique'

            WHEN st.station_candidate_count > 1
                THEN 'ambiguous'

            ELSE 'unmatched'
        END AS station_match_status,

        CASE
            WHEN j.match_status = 'unique'
                THEN 'original_trip_id'

            WHEN st.station_candidate_count = 1
                THEN 'fallback'

            ELSE 'unmatched'
        END AS matched_by,

        COALESCE(
            s.candidate_count, 0
        ) AS sloid_candidate_count,

        COALESCE(
            d.candidate_count, 0
        ) AS didok_candidate_count,

        s.gtfs_stop_sequence AS sloid_stop_sequence,
        d.gtfs_stop_sequence AS didok_stop_sequence,

        s.gtfs_stop_id AS sloid_gtfs_stop_id,
        d.gtfs_stop_id AS didok_gtfs_stop_id

    FROM actuals a

    LEFT JOIN journeys j
        ON a.operating_date = j.operating_date
        AND a.journey_id = j.journey_id

    LEFT JOIN station_candidates st
        ON j.source_resource_id = st.source_resource_id
        AND a.stop_id = st.didok

    LEFT JOIN sloid_candidates s
        ON j.source_resource_id = s.source_resource_id
        AND j.trip_id = s.trip_id
        AND a.sloid = s.original_stop_id

    LEFT JOIN didok_candidates d
        ON j.source_resource_id = d.source_resource_id
        AND j.trip_id = d.trip_id
        AND a.stop_id = d.didok

),


-- ============================================================
-- 5. HIERARCHICAL GTFS STOP RESOLUTION
-- ============================================================

resolved_stops AS (

    SELECT
        * EXCLUDE (
            sloid_stop_sequence,
            didok_stop_sequence,
            sloid_gtfs_stop_id,
            didok_gtfs_stop_id
        ),

        CASE
            WHEN match_status <> 'unique'
                THEN NULL

            WHEN sloid_candidate_count = 1
                THEN sloid_stop_sequence

            WHEN sloid_candidate_count > 1
                THEN NULL

            WHEN didok_candidate_count = 1
                THEN didok_stop_sequence

            ELSE NULL
        END AS gtfs_stop_sequence,

        CASE
            WHEN match_status <> 'unique'
                THEN NULL

            WHEN sloid_candidate_count = 1
                THEN sloid_gtfs_stop_id

            WHEN sloid_candidate_count > 1
                THEN NULL

            WHEN didok_candidate_count = 1
                THEN didok_gtfs_stop_id

            ELSE NULL
        END AS gtfs_stop_id,

        CASE
            WHEN match_status <> 'unique'
                THEN 'journey_unresolved'

            WHEN sloid_candidate_count = 1
                THEN 'unique'

            WHEN sloid_candidate_count > 1
                THEN 'ambiguous'

            WHEN didok_candidate_count = 1
                THEN 'unique'

            WHEN didok_candidate_count > 1
                THEN 'ambiguous'

            ELSE 'unmatched'
        END AS stop_match_status,

        CASE
            WHEN match_status <> 'unique'
                THEN 'unmatched'

            WHEN sloid_candidate_count = 1
                THEN 'sloid'

            WHEN sloid_candidate_count > 1
                THEN 'unmatched'

            WHEN didok_candidate_count = 1
                THEN 'didok'

            ELSE 'unmatched'
        END AS stop_matched_by,

        CASE
            WHEN match_status <> 'unique'
                THEN 0

            WHEN sloid_candidate_count > 0
                THEN sloid_candidate_count

            ELSE didok_candidate_count
        END AS stop_candidate_count

    FROM enriched_observations

),


-- ============================================================
-- 6. GTFS SEQUENCE CHRONOLOGY VALIDATION
-- ============================================================
-- Detect scheduled timestamp inversions in GTFS stop order.
-- Equal scheduled timestamps do not constitute an inversion.

gtfs_chronology AS (

    SELECT
        *,

        MAX(scheduled_stop_time) OVER (

            PARTITION BY
                operating_date,
                journey_id

            ORDER BY
                gtfs_stop_sequence NULLS LAST

            GROUPS BETWEEN UNBOUNDED PRECEDING
                AND 1 PRECEDING

        ) AS previous_max_scheduled_time

    FROM resolved_stops

),

journey_sequence_validation AS (

    SELECT
        operating_date,
        journey_id,

        COUNT(*) AS journey_observation_count,

        COUNT(gtfs_stop_sequence)
            AS matched_gtfs_sequence_count,

        COUNT(DISTINCT gtfs_stop_sequence)
            AS distinct_gtfs_sequence_count,

        COUNT(*) FILTER (

            WHERE gtfs_stop_sequence IS NOT NULL
                AND scheduled_stop_time < previous_max_scheduled_time

        ) AS gtfs_chronology_conflict_count,

        BOOL_AND(is_journey_sequence_valid)
            AS is_inferred_sequence_valid

    FROM gtfs_chronology

    GROUP BY
        operating_date,
        journey_id

),

journey_sequence_classification AS (

    SELECT
        *,

        CASE
            WHEN operating_date IS NULL
                OR journey_id IS NULL
                OR TRIM(journey_id) = ''
                THEN 'unavailable'

            WHEN matched_gtfs_sequence_count
                    = journey_observation_count

                AND distinct_gtfs_sequence_count
                    = journey_observation_count

                AND gtfs_chronology_conflict_count = 0

                THEN 'gtfs'

            WHEN is_inferred_sequence_valid
                THEN 'inferred'

            ELSE 'unavailable'
        END AS stop_sequence_source

    FROM journey_sequence_validation

),


-- ============================================================
-- 7. FINAL JOURNEY STOP SEQUENCE
-- ============================================================
-- Use one consistent sequencing methodology per daily journey.
-- Never mix GTFS and inferred sequence values within a journey.

sequenced_observations AS (

    SELECT
        a.* EXCLUDE (previous_max_scheduled_time),

        v.journey_observation_count,
        v.matched_gtfs_sequence_count,
        v.distinct_gtfs_sequence_count,
        v.gtfs_chronology_conflict_count,

        COALESCE(
            v.stop_sequence_source, 'unavailable'
        ) AS stop_sequence_source,

        CASE
            WHEN v.stop_sequence_source = 'gtfs'
                THEN a.gtfs_stop_sequence

            WHEN v.stop_sequence_source = 'inferred'
                THEN a.observed_stop_sequence

            ELSE NULL
        END AS stop_sequence,

        COALESCE(
            v.stop_sequence_source IN ('gtfs', 'inferred'),
            FALSE
        ) AS is_stop_sequence_reliable

    FROM gtfs_chronology a

    LEFT JOIN journey_sequence_classification v
        ON a.operating_date = v.operating_date
        AND a.journey_id = v.journey_id

),


-- ============================================================
-- 8. RAW INDIVIDUAL DELAY MEASUREMENTS
-- ============================================================
-- Positive values indicate lateness.
-- Negative values indicate early arrival or departure.
-- Raw delays are retained independently of analytical validity.

raw_delays AS (

    SELECT
        *,

        DATE_DIFF(
            'second',
            scheduled_arrival,
            arrival_time
        ) AS arrival_delay_raw_seconds,

        DATE_DIFF(
            'second',
            scheduled_departure,
            departure_time
        ) AS departure_delay_raw_seconds

    FROM sequenced_observations

),


-- ============================================================
-- 9. INDIVIDUAL MEASUREMENT QUALITY
-- ============================================================
-- Project-specific analytical threshold:
--     -82,800 <= delay_seconds <= 82,800
--
-- Extreme early and late measurements are excluded from
-- standard analytical metrics but retained for traceability.

delay_quality AS (

    SELECT
        *,

        CASE
            WHEN is_cancelled
                THEN 'cancelled'

            WHEN is_pass_through
                THEN 'pass_through'

            WHEN arrival_delay_raw_seconds IS NULL
                THEN 'missing_timestamp'

            WHEN arrival_status IS NULL
                OR arrival_status NOT IN (
                    'REAL', 'ESTIMATED', 'FORECAST'
                )
                THEN 'unsupported_source'

            WHEN arrival_delay_raw_seconds < -82800
                THEN 'extreme_negative_delay'

            WHEN arrival_delay_raw_seconds > 82800
                THEN 'extreme_positive_delay'

            ELSE 'valid'
        END AS arrival_delay_quality_status,

        CASE
            WHEN is_cancelled
                THEN 'cancelled'

            WHEN is_pass_through
                THEN 'pass_through'

            WHEN departure_delay_raw_seconds IS NULL
                THEN 'missing_timestamp'

            WHEN departure_status IS NULL
                OR departure_status NOT IN (
                    'REAL', 'ESTIMATED', 'FORECAST'
                )
                THEN 'unsupported_source'

            WHEN departure_delay_raw_seconds < -82800
                THEN 'extreme_negative_delay'

            WHEN departure_delay_raw_seconds > 82800
                THEN 'extreme_positive_delay'

            ELSE 'valid'
        END AS departure_delay_quality_status

    FROM raw_delays

),


-- ============================================================
-- 10. VALIDATED INDIVIDUAL DELAYS AND PROVENANCE
-- ============================================================
-- Source priority is an analytical convention:
--     REAL      = 1
--     ESTIMATED = 2
--     FORECAST  = 3
--
-- No timestamp substitution or imputation is performed.

validated_delays AS (

    SELECT
        *,

        CASE
            WHEN arrival_delay_quality_status = 'valid'
                THEN arrival_delay_raw_seconds
        END AS arrival_delay_seconds,

        CASE
            WHEN departure_delay_quality_status = 'valid'
                THEN departure_delay_raw_seconds
        END AS departure_delay_seconds,

        CASE
            WHEN arrival_delay_quality_status = 'valid'
                THEN arrival_status
        END AS arrival_delay_source,

        CASE
            WHEN departure_delay_quality_status = 'valid'
                THEN departure_status
        END AS departure_delay_source,

        CASE
            WHEN arrival_delay_quality_status = 'valid'
                THEN CASE arrival_status
                    WHEN 'REAL' THEN 1
                    WHEN 'ESTIMATED' THEN 2
                    WHEN 'FORECAST' THEN 3
                END
        END AS arrival_delay_source_priority,

        CASE
            WHEN departure_delay_quality_status = 'valid'
                THEN CASE departure_status
                    WHEN 'REAL' THEN 1
                    WHEN 'ESTIMATED' THEN 2
                    WHEN 'FORECAST' THEN 3
                END
        END AS departure_delay_source_priority,

        arrival_delay_quality_status = 'valid'
            AS is_arrival_delay_valid,

        departure_delay_quality_status = 'valid'
            AS is_departure_delay_valid,

        arrival_delay_quality_status IN (
            'extreme_negative_delay',
            'extreme_positive_delay'
        ) AS is_arrival_delay_extreme,

        departure_delay_quality_status IN (
            'extreme_negative_delay',
            'extreme_positive_delay'
        ) AS is_departure_delay_extreme

    FROM delay_quality

),


-- ============================================================
-- 11. RAW STATION DWELL AND DELAY CHANGE
-- ============================================================

raw_station_metrics AS (

    SELECT
        *,

        DATE_DIFF(
            'second',
            scheduled_arrival,
            scheduled_departure
        ) AS scheduled_dwell_raw_seconds,

        DATE_DIFF(
            'second',
            arrival_time,
            departure_time
        ) AS reported_dwell_raw_seconds,

        departure_delay_raw_seconds
            - arrival_delay_raw_seconds
            AS station_delay_change_raw_seconds

    FROM validated_delays

),


-- ============================================================
-- 12. STATION CHRONOLOGY AND QUALITY VALIDATION
-- ============================================================
-- Negative dwell is chronologically inconsistent.
-- Exclude derived station metrics without automatically
-- invalidating their individual arrival/departure delays.

station_quality AS (

    SELECT
        *,

        COALESCE(
            scheduled_dwell_raw_seconds < 0,
            FALSE
        ) AS is_negative_scheduled_dwell,

        COALESCE(
            reported_dwell_raw_seconds < 0,
            FALSE
        ) AS is_negative_reported_dwell,

        CASE
            WHEN NOT is_arrival_delay_valid
                OR NOT is_departure_delay_valid
                THEN 'invalid_event_measurement'

            WHEN scheduled_dwell_raw_seconds < 0
                AND reported_dwell_raw_seconds < 0
                THEN 'negative_scheduled_and_reported_dwell'

            WHEN scheduled_dwell_raw_seconds < 0
                THEN 'negative_scheduled_dwell'

            WHEN reported_dwell_raw_seconds < 0
                THEN 'negative_reported_dwell'

            ELSE 'valid'
        END AS station_delay_change_quality_status

    FROM raw_station_metrics

),


-- ============================================================
-- 13. VALIDATED STATION METRICS
-- ============================================================

validated_station_metrics AS (

    SELECT
        *,

        CASE
            WHEN scheduled_dwell_raw_seconds >= 0
                AND NOT is_cancelled
                AND NOT is_pass_through
                THEN scheduled_dwell_raw_seconds
        END AS scheduled_dwell_seconds,

        CASE
            WHEN station_delay_change_quality_status = 'valid'
                THEN reported_dwell_raw_seconds
        END AS reported_dwell_seconds,

        CASE
            WHEN station_delay_change_quality_status = 'valid'
                THEN departure_delay_seconds
                    - arrival_delay_seconds
        END AS station_delay_change_seconds,

        CASE
            WHEN station_delay_change_quality_status = 'valid'

                THEN GREATEST(
                    arrival_delay_source_priority,
                    departure_delay_source_priority
                )

        END AS station_delay_change_source_priority,

        CASE
            WHEN station_delay_change_quality_status = 'valid'

                THEN arrival_delay_source
                    <> departure_delay_source

        END AS is_station_delay_change_mixed_source,

        station_delay_change_quality_status = 'valid'
            AS is_station_delay_change_valid

    FROM station_quality

),


-- ============================================================
-- 14. PREVIOUS OBSERVED STOP CONTEXT
-- ============================================================
-- Preserve all observations before applying LAG.
-- Never skip cancelled, pass-through or invalid observations.
-- Previous stop context is only used for reliable sequences.

previous_stop_context AS (

    SELECT
        *,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(stop_id) OVER journey_window
        END AS previous_stop_id,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(stop_name) OVER journey_window
        END AS previous_stop_name,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(stop_sequence) OVER journey_window
        END AS previous_stop_sequence,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(scheduled_departure) OVER journey_window
        END AS previous_scheduled_departure,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(departure_time) OVER journey_window
        END AS previous_departure_time,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(
                departure_delay_raw_seconds
            ) OVER journey_window
        END AS previous_departure_delay_raw_seconds,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(
                departure_delay_seconds
            ) OVER journey_window
        END AS previous_departure_delay_seconds,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(
                departure_delay_source
            ) OVER journey_window
        END AS previous_departure_delay_source,

        CASE WHEN is_stop_sequence_reliable
            THEN LAG(
                departure_delay_source_priority
            ) OVER journey_window
        END AS previous_departure_delay_source_priority

    FROM validated_station_metrics

    WINDOW journey_window AS (

        PARTITION BY
            operating_date,
            journey_id

        ORDER BY
            stop_sequence NULLS LAST

    )

),


-- ============================================================
-- 15. RAW INTER-STOP METRICS
-- ============================================================
-- Segments connect consecutive observed stops.
-- They are not necessarily consecutive scheduled GTFS stops.

raw_segment_metrics AS (

    SELECT
        *,

        DATE_DIFF(
            'second',
            previous_scheduled_departure,
            scheduled_arrival
        ) AS scheduled_travel_raw_seconds,

        DATE_DIFF(
            'second',
            previous_departure_time,
            arrival_time
        ) AS reported_travel_raw_seconds,

        arrival_delay_raw_seconds
            - previous_departure_delay_raw_seconds
            AS segment_delay_change_raw_seconds

    FROM previous_stop_context

),


-- ============================================================
-- 16. INTER-STOP CHRONOLOGY AND QUALITY VALIDATION
-- ============================================================

segment_quality AS (

    SELECT
        *,

        COALESCE(
            scheduled_travel_raw_seconds < 0,
            FALSE
        ) AS is_negative_scheduled_travel,

        COALESCE(
            reported_travel_raw_seconds < 0,
            FALSE
        ) AS is_negative_reported_travel,

        CASE
            WHEN NOT is_stop_sequence_reliable
                THEN 'unreliable_sequence'

            WHEN previous_stop_sequence IS NULL
                THEN 'no_previous_observation'

            WHEN arrival_delay_seconds IS NULL
                OR previous_departure_delay_seconds IS NULL
                THEN 'invalid_event_measurement'

            WHEN scheduled_travel_raw_seconds < 0
                AND reported_travel_raw_seconds < 0
                THEN 'negative_scheduled_and_reported_travel'

            WHEN scheduled_travel_raw_seconds < 0
                THEN 'negative_scheduled_travel'

            WHEN reported_travel_raw_seconds < 0
                THEN 'negative_reported_travel'

            ELSE 'valid'
        END AS segment_delay_change_quality_status

    FROM raw_segment_metrics

),


-- ============================================================
-- 17. VALIDATED INTER-STOP METRICS
-- ============================================================

validated_segment_metrics AS (

    SELECT
        *,

        CASE
            WHEN segment_delay_change_quality_status = 'valid'
                THEN scheduled_travel_raw_seconds
        END AS scheduled_travel_seconds,

        CASE
            WHEN segment_delay_change_quality_status = 'valid'
                THEN reported_travel_raw_seconds
        END AS reported_travel_seconds,

        CASE
            WHEN segment_delay_change_quality_status = 'valid'

                THEN arrival_delay_seconds
                    - previous_departure_delay_seconds

        END AS segment_delay_change_seconds,

        CASE
            WHEN segment_delay_change_quality_status = 'valid'

                THEN GREATEST(
                    arrival_delay_source_priority,
                    previous_departure_delay_source_priority
                )

        END AS segment_delay_change_source_priority,

        CASE
            WHEN segment_delay_change_quality_status = 'valid'

                THEN arrival_delay_source
                    <> previous_departure_delay_source

        END AS is_segment_delay_change_mixed_source,

        segment_delay_change_quality_status = 'valid'
            AS is_segment_delay_change_valid

    FROM segment_quality

),


-- ============================================================
-- 18. FINAL ANALYTICAL CLASSIFICATION
-- ============================================================

final AS (

    SELECT
        *,

        CASE station_delay_change_source_priority
            WHEN 1 THEN 'REAL'
            WHEN 2 THEN 'ESTIMATED'
            WHEN 3 THEN 'FORECAST'
        END AS station_delay_change_source,

        CASE segment_delay_change_source_priority
            WHEN 1 THEN 'REAL'
            WHEN 2 THEN 'ESTIMATED'
            WHEN 3 THEN 'FORECAST'
        END AS segment_delay_change_source,

        CASE
            WHEN station_delay_change_seconds > 0
                THEN 'accumulation'

            WHEN station_delay_change_seconds < 0
                THEN 'recovery'

            WHEN station_delay_change_seconds = 0
                THEN 'unchanged'

            ELSE NULL
        END AS station_delay_change_type,

        CASE
            WHEN segment_delay_change_seconds > 0
                THEN 'accumulation'

            WHEN segment_delay_change_seconds < 0
                THEN 'recovery'

            WHEN segment_delay_change_seconds = 0
                THEN 'unchanged'

            ELSE NULL
        END AS segment_delay_change_type,

        (
            is_negative_scheduled_dwell
            OR is_negative_reported_dwell
        ) AS has_station_chronology_anomaly,

        (
            is_negative_scheduled_travel
            OR is_negative_reported_travel
        ) AS has_segment_chronology_anomaly,

        (
            is_arrival_delay_extreme
            OR is_departure_delay_extreme
            OR is_negative_scheduled_dwell
            OR is_negative_reported_dwell
            OR is_negative_scheduled_travel
            OR is_negative_reported_travel
        ) AS has_temporal_anomaly

    FROM validated_segment_metrics

)

SELECT *
FROM final