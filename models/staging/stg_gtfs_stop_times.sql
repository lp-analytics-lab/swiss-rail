
-- Model: stg_gtfs_stop_times
-- Source: Swiss Open Transport Data - GTFS
--
-- Purpose:
-- Standardise the planned stop sequence of scheduled journeys.
-- Convert stop sequence values to INTEGER while preserving
-- trip and stop identifiers as strings.
--
-- Preserve all retained source columns, records and
-- snapshot metadata.
-- Journey matching and delay propagation logic are
-- handled downstream.

{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('gtfs', 'raw_gtfs_stop_times') }}

),

renamed as (

    select
        -- Scheduled journey identifier
        trip_id,

        -- Stop identifier
        stop_id,

        -- Planned stop sequence
        cast(
            nullif(trim(stop_sequence), '') as integer
        ) as stop_sequence,

        -- Ingestion metadata
        snapshot_date,
        source_resource_id,
        ingested_at

    from source

)

select * from renamed
