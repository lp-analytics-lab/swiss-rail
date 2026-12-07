{{ config(materialized='view') }}

/*
    Model: int_gtfs_station

    Purpose:
        Provide physical station attributes and geographical
        coordinates for railway performance analysis.

    Grain:
        One row per source_resource_id and didok.

    Business rules:
        - Retain physical stations (location_type = 1).
        - Use DiDok as the station business identifier.
        - Preserve historical GTFS snapshot information.
        - Exclude individual platforms from station enrichment.

    Matching key:
        Actual Data stop_id = GTFS didok.

    Note:
        Snapshot-specific DiDok uniqueness has been validated
        during initial data exploration.
*/

WITH source AS (

    SELECT *
    FROM {{ ref('stg_gtfs_stops') }}

),

physical_stations AS (

    SELECT *
    FROM source

    WHERE location_type = 1
        AND didok IS NOT NULL
        AND trim(didok) <> ''

),

final AS (

    SELECT
        didok,
        stop_id AS station_id,
        stop_name AS station_name,
        original_stop_id AS station_sloid,
        stop_lat AS latitude,
        stop_lon AS longitude,

        -- Historical snapshot and ingestion metadata.
        snapshot_date,
        source_resource_id,
        ingested_at

    FROM physical_stations

)

SELECT *
FROM final