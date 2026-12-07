
-- Model: stg_gtfs_calendar_dates
-- Source: Swiss Open Transport Data - GTFS
--
-- Purpose:
-- Standardise service calendar exceptions.
-- Convert exception dates to DATE and exception
-- type codes to INTEGER.
--
-- Preserve all source columns, records and snapshot metadata.
-- Service additions and removals are resolved downstream.

{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('gtfs', 'raw_gtfs_calendar_dates') }}

),

renamed as (

    select
        -- Service identifier
        service_id,

        -- Service exception date
        cast(
            strptime(nullif(trim("date"), ''), '%Y%m%d')
            as date
        ) as service_date,

        -- Exception classification
        -- 1 = Service added
        -- 2 = Service removed
        cast(
            nullif(trim(exception_type), '') as integer
        ) as exception_type,

        -- Ingestion metadata
        snapshot_date,
        source_resource_id,
        ingested_at

    from source

)

select * from renamed
