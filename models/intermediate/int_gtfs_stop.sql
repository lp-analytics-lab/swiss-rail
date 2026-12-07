{{ config(materialized='table') }}

/*
    Model: int_gtfs_stop

    Purpose:
        Associate relevant scheduled GTFS stop occurrences
        with their official stop sequences and identifiers
        for subsequent Actual Data matching.

    Grain:
        One row per source_resource_id, trip_id and stop_sequence.

    Scope:
        GTFS trips uniquely resolved against Actual Data
        railway journeys within the retained analysis window.

    Business rules:
        - Retain only uniquely resolved GTFS trips.
        - Deduplicate relevant trip-snapshot combinations.
        - Preserve all scheduled stops of retained trips.
        - Join stops within the same GTFS snapshot.
        - Preserve repeated visits to the same stop.
        - Retain SLOID for primary stop matching.
        - Retain DiDok for fallback stop matching.
        - Keep physical station coordinates separate.

    Materialization:
        Table, to avoid repeatedly scanning the complete
        annual GTFS timetable during stop matching.

    Matching keys:
        Relevant trips: source_resource_id + trip_id.
        Stop identifiers: source_resource_id + stop_id.
*/

WITH relevant_trips AS (

    SELECT DISTINCT
        source_resource_id,
        trip_id

    FROM {{ ref('int_gtfs_journey') }}

    WHERE match_status = 'unique'
        AND source_resource_id IS NOT NULL
        AND trip_id IS NOT NULL
        AND trim(trip_id) <> ''

),

stop_times AS (

    SELECT
        s.snapshot_date,
        s.source_resource_id,
        s.trip_id,
        s.stop_id,
        s.stop_sequence

    FROM {{ ref('stg_gtfs_stop_times') }} AS s

    INNER JOIN relevant_trips AS t
        ON s.source_resource_id = t.source_resource_id
        AND s.trip_id = t.trip_id

),

stops AS (

    SELECT
        source_resource_id,
        stop_id,
        original_stop_id,
        didok

    FROM {{ ref('stg_gtfs_stops') }}

),

final AS (

    SELECT
        t.snapshot_date,
        t.source_resource_id,
        t.trip_id,
        t.stop_id,
        t.stop_sequence,
        s.original_stop_id,
        s.didok

    FROM stop_times AS t

    LEFT JOIN stops AS s
        ON t.source_resource_id = s.source_resource_id
        AND t.stop_id = s.stop_id

)

SELECT *
FROM final