
-- Model: stg_gtfs_trips
-- Source: Swiss Open Transport Data - GTFS
--
-- Purpose:
-- Standardise scheduled journey attributes and convert
-- direction codes to their intended data type.
--
-- Preserve all source columns, records and snapshot metadata.
-- Retain journey identifiers and train numbers as strings.

{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('gtfs', 'raw_gtfs_trips') }}

),

renamed as (

    select
        -- Journey and service identifiers
        route_id,
        service_id,
        trip_id,

        -- Journey attributes
        trip_headsign,
        trip_short_name,

        -- Direction classification
        cast(
            nullif(trim(direction_id), '') as integer
        ) as direction_id,

        -- Additional journey identifiers
        block_id,
        original_trip_id,

        -- Additional source attributes
        hints,

        -- Ingestion metadata
        snapshot_date,
        source_resource_id,
        ingested_at

    from source

)

select * from renamed
