
-- Model: stg_gtfs_stops
-- Source: Swiss Open Transport Data - GTFS
--
-- Purpose:
-- Standardise stop attributes, geographic coordinates
-- and location type codes.
--
-- Preserve all source columns, records and snapshot metadata.
-- Retain station and platform identifiers as strings.

{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('gtfs', 'raw_gtfs_stops') }}

),

renamed as (

    select
        -- Stop identifier and name
        stop_id,
        stop_name,

        -- Geographic coordinates
        cast(
            nullif(trim(stop_lat), '') as double
        ) as stop_lat,

        cast(
            nullif(trim(stop_lon), '') as double
        ) as stop_lon,

        -- Location classification
        cast(
            nullif(trim(location_type), '') as integer
        ) as location_type,

        -- Station hierarchy and platform
        parent_station,
        platform_code,

        -- Original Swiss stop identifiers
        original_stop_id,
        didok,

        -- Ingestion metadata
        snapshot_date,
        source_resource_id,
        ingested_at

    from source

)

select * from renamed
