
-- Model: stg_gtfs_routes
-- Source: Swiss Open Transport Data - GTFS
--
-- Purpose:
-- Standardise route attributes and convert transport type
-- codes to their intended data type.
--
-- Preserve all source columns, records and snapshot metadata.

{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('gtfs', 'raw_gtfs_routes') }}

),

renamed as (

    select
        -- Route identifiers
        route_id,
        agency_id,

        -- Route attributes
        route_short_name,
        route_long_name,
        route_desc,

        -- Transport classification
        cast(
            nullif(trim(route_type), '') as integer
        ) as route_type,

        -- Ingestion metadata
        snapshot_date,
        source_resource_id,
        ingested_at

    from source

)

select * from renamed
