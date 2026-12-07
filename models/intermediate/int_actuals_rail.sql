{{ config(materialized='table') }}

/*
    Model: int_actuals_rail

    Purpose:
        Retain railway observations from Actual Data
        and derive an inferred stop sequence.

    Grain:
        One row per Actual Data railway stop observation.

    Business rules:
        - Retain railway observations only.
        - Infer stop ordering from scheduled timestamps.
        - Identify ambiguous or missing scheduled times.
        - Flag journeys with unreliable inferred ordering.
        - Preserve all railway observations.

    Materialization:
        Table, to avoid repeatedly scanning Actual Data
        and recalculating expensive window functions.
*/

WITH source AS (

    SELECT *
    FROM {{ ref('stg_actuals') }}

),

rail_observations AS (

    SELECT *
    FROM source
    WHERE lower(trim(product_id)) = 'zug'

),

prepared AS (

    SELECT
        *,

        COALESCE(
            scheduled_arrival,
            scheduled_departure
        ) AS scheduled_stop_time

    FROM rail_observations

),

sequenced AS (

    SELECT
        *,

        CASE
            WHEN journey_id IS NOT NULL
                AND trim(journey_id) <> ''
                AND operating_date IS NOT NULL
                AND scheduled_stop_time IS NOT NULL

            THEN ROW_NUMBER() OVER (
                PARTITION BY operating_date, journey_id
                ORDER BY
                    scheduled_stop_time NULLS LAST,
                    scheduled_departure NULLS LAST,
                    stop_id NULLS LAST
            )
        END AS observed_stop_sequence,

        COUNT(*) OVER (
            PARTITION BY
                operating_date,
                journey_id,
                scheduled_stop_time
        ) AS scheduled_time_occurrences

    FROM prepared

),

validated AS (

    SELECT
        *,

        CASE
            WHEN journey_id IS NULL
                OR trim(journey_id) = ''
                THEN 'missing_journey_id'

            WHEN operating_date IS NULL
                THEN 'missing_operating_date'

            WHEN scheduled_stop_time IS NULL
                THEN 'missing_scheduled_time'

            WHEN scheduled_time_occurrences > 1
                THEN 'ambiguous'

            ELSE 'valid'

        END AS stop_sequence_status

    FROM sequenced

),

final AS (

    SELECT
        *,

        CASE
            WHEN journey_id IS NULL
                OR trim(journey_id) = ''
                OR operating_date IS NULL
                THEN FALSE

            ELSE BOOL_AND(
                stop_sequence_status = 'valid'
            ) OVER (
                PARTITION BY operating_date, journey_id
            )

        END AS is_journey_sequence_valid

    FROM validated

)

SELECT *
FROM final