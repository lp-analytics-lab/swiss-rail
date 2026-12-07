{{ config(materialized='table') }}

/*
    Model: int_gtfs_journey

    Purpose:
        Resolve Actual Data railway journeys against historical
        GTFS timetable snapshots and enrich them with trip
        and route attributes.

    Grain:
        One row per operating_date and journey_id.

    Matching hierarchy:
        1. Identify the applicable GTFS snapshot.
        2. Match journey_id to original_trip_id.
        3. Evaluate the regular service calendar.
        4. Apply calendar date exceptions.
        5. Resolve active trip and route candidates.

    Business rules:
        - Actual Data remains the primary source.
        - Calendar exceptions override regular weekly patterns.
        - Only unique active trip candidates receive trip
          attributes.
        - Route references are resolved independently.
        - Ambiguous candidates are never selected arbitrarily.
        - All Actual Data journeys are preserved.

    Assumption:
        Actual Data operating_date corresponds to the GTFS
        service date.
*/

WITH actual_journeys AS (

    SELECT
        operating_date,
        journey_id,
        COUNT(*) AS observation_count

    FROM {{ ref('int_actuals_rail') }}

    GROUP BY
        operating_date,
        journey_id

),

actual_journeys_with_snapshot AS (

    SELECT
        a.*,
        g.snapshot_date,
        g.source_resource_id

    FROM actual_journeys AS a

    LEFT JOIN {{ ref('int_gtfs_snapshot_validity') }} AS g
        ON a.operating_date >= g.valid_from
        AND (
            a.operating_date < g.valid_to
            OR g.valid_to IS NULL
        )

),

trip_candidates AS (

    SELECT
        a.operating_date,
        a.journey_id,
        a.snapshot_date,
        a.source_resource_id,

        t.trip_id,
        t.original_trip_id,
        t.route_id,
        t.service_id,
        t.trip_headsign,
        t.trip_short_name,
        t.direction_id,
        t.block_id

    FROM actual_journeys_with_snapshot AS a

    INNER JOIN {{ ref('stg_gtfs_trips') }} AS t
        ON a.journey_id = t.original_trip_id
        AND a.source_resource_id = t.source_resource_id

    WHERE t.original_trip_id IS NOT NULL
        AND trim(t.original_trip_id) <> ''
        AND t.trip_id IS NOT NULL
        AND trim(t.trip_id) <> ''

),

calendar_evaluation AS (

    SELECT
        t.*,

        CASE

            -- Explicit additions override the weekly calendar.
            WHEN e.exception_type = 1
                THEN TRUE

            -- Explicit removals override the weekly calendar.
            WHEN e.exception_type = 2
                THEN FALSE

            -- Evaluate the regular operating pattern.
            WHEN t.operating_date
                BETWEEN c.start_date AND c.end_date

                THEN COALESCE(
                    CASE dayofweek(t.operating_date)
                        WHEN 0 THEN c.sunday
                        WHEN 1 THEN c.monday
                        WHEN 2 THEN c.tuesday
                        WHEN 3 THEN c.wednesday
                        WHEN 4 THEN c.thursday
                        WHEN 5 THEN c.friday
                        WHEN 6 THEN c.saturday
                    END,
                    FALSE
                )

            ELSE FALSE

        END AS is_service_active

    FROM trip_candidates AS t

    LEFT JOIN {{ ref('stg_gtfs_calendar') }} AS c
        ON t.service_id = c.service_id
        AND t.source_resource_id = c.source_resource_id

    LEFT JOIN {{ ref('stg_gtfs_calendar_dates') }} AS e
        ON t.service_id = e.service_id
        AND t.source_resource_id = e.source_resource_id
        AND t.operating_date = e.service_date

),

candidate_counts AS (

    SELECT
        operating_date,
        journey_id,
        source_resource_id,

        COUNT(DISTINCT trip_id)
            AS original_candidate_count,

        COUNT(DISTINCT trip_id) FILTER (
            WHERE is_service_active
        ) AS active_candidate_count,

        COUNT(DISTINCT route_id) FILTER (
            WHERE is_service_active
                AND route_id IS NOT NULL
                AND trim(route_id) <> ''
        ) AS route_candidate_count,

        COUNT(*) FILTER (
            WHERE is_service_active
                AND (
                    route_id IS NULL
                    OR trim(route_id) = ''
                )
        ) AS missing_route_references

    FROM calendar_evaluation

    GROUP BY
        operating_date,
        journey_id,
        source_resource_id

),

resolved_trips AS (

    -- Retrieve trip attributes only when exactly one
    -- active GTFS trip candidate exists.

    SELECT
        t.operating_date,
        t.journey_id,
        t.source_resource_id,

        t.trip_id,
        t.original_trip_id,
        t.service_id,
        t.trip_headsign,
        t.trip_short_name,
        t.direction_id,
        t.block_id

    FROM calendar_evaluation AS t

    INNER JOIN candidate_counts AS c
        ON t.operating_date = c.operating_date
        AND t.journey_id = c.journey_id
        AND t.source_resource_id = c.source_resource_id

    WHERE t.is_service_active
        AND c.active_candidate_count = 1

),

resolved_routes AS (

    -- Resolve the route independently of trip ambiguity.
    -- DISTINCT collapses candidates sharing the same route.

    SELECT DISTINCT
        t.operating_date,
        t.journey_id,
        t.source_resource_id,
        t.route_id

    FROM calendar_evaluation AS t

    INNER JOIN candidate_counts AS c
        ON t.operating_date = c.operating_date
        AND t.journey_id = c.journey_id
        AND t.source_resource_id = c.source_resource_id

    WHERE t.is_service_active
        AND c.route_candidate_count = 1
        AND c.missing_route_references = 0

),

route_enrichment AS (

    SELECT
        r.operating_date,
        r.journey_id,
        r.source_resource_id,

        r.route_id,
        g.route_id AS matched_route_id,
        g.agency_id,
        g.route_short_name,
        g.route_long_name,
        g.route_desc,
        g.route_type

    FROM resolved_routes AS r

    LEFT JOIN {{ ref('stg_gtfs_routes') }} AS g
        ON r.route_id = g.route_id
        AND r.source_resource_id = g.source_resource_id

),

final AS (

    SELECT

        -- Actual Data journey identifiers.
        a.operating_date,
        a.journey_id,
        a.observation_count,

        -- Applicable historical GTFS snapshot.
        a.snapshot_date,
        a.source_resource_id,

        -- Resolved GTFS trip attributes.
        t.trip_id,
        t.original_trip_id,
        t.service_id,
        t.trip_headsign,
        t.trip_short_name,
        t.direction_id,
        t.block_id,

        -- Independently resolved route attributes.
        r.route_id,
        r.agency_id,
        r.route_short_name,
        r.route_long_name,
        r.route_desc,
        r.route_type,

        -- Candidate counts for matching transparency.
        COALESCE(
            c.original_candidate_count, 0
        ) AS original_candidate_count,

        COALESCE(
            c.active_candidate_count, 0
        ) AS active_candidate_count,

        COALESCE(
            c.route_candidate_count, 0
        ) AS route_candidate_count,

        -- Journey matching status before calendar evaluation.
        CASE
            WHEN c.original_candidate_count = 1
                THEN 'unique'
            WHEN c.original_candidate_count > 1
                THEN 'ambiguous'
            ELSE 'unmatched'
        END AS match_before_calendar,

        -- Final journey matching status.
        CASE
            WHEN c.active_candidate_count = 1
                THEN 'unique'
            WHEN c.active_candidate_count > 1
                THEN 'ambiguous'
            WHEN c.original_candidate_count > 0
                THEN 'no_active_service'
            ELSE 'unmatched'
        END AS match_status,

        -- Independent route matching status.
        CASE
            WHEN c.route_candidate_count > 1
                THEN 'ambiguous'
            WHEN c.missing_route_references > 0
                THEN 'incomplete'
            WHEN r.matched_route_id IS NOT NULL
                THEN 'unique'
            WHEN r.route_id IS NOT NULL
                THEN 'missing_route_reference'
            WHEN c.original_candidate_count > 0
                AND c.active_candidate_count = 0
                THEN 'no_active_service'
            ELSE 'unmatched'
        END AS route_match_status

    FROM actual_journeys_with_snapshot AS a

    LEFT JOIN candidate_counts AS c
        ON a.operating_date = c.operating_date
        AND a.journey_id = c.journey_id
        AND a.source_resource_id = c.source_resource_id

    LEFT JOIN resolved_trips AS t
        ON a.operating_date = t.operating_date
        AND a.journey_id = t.journey_id
        AND a.source_resource_id = t.source_resource_id

    LEFT JOIN route_enrichment AS r
        ON a.operating_date = r.operating_date
        AND a.journey_id = r.journey_id
        AND a.source_resource_id = r.source_resource_id

)

SELECT *
FROM final