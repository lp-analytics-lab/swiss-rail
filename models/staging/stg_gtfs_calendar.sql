
-- Model: stg_gtfs_calendar
-- Source: Swiss Open Transport Data - GTFS
--
-- Purpose:
-- Standardise regular weekly service schedules.
-- Convert weekday operation flags to booleans and
-- service validity dates to DATE.
--
-- Preserve all source columns, records and snapshot metadata.
-- Calendar exceptions are handled in a separate staging model.

{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('gtfs', 'raw_gtfs_calendar') }}

),

renamed as (

    select
        -- Service identifier
        service_id,

        -- Weekly operating schedule
        cast(nullif(trim(monday), '') as boolean) as monday,
        cast(nullif(trim(tuesday), '') as boolean) as tuesday,
        cast(nullif(trim(wednesday), '') as boolean) as wednesday,
        cast(nullif(trim(thursday), '') as boolean) as thursday,
        cast(nullif(trim(friday), '') as boolean) as friday,
        cast(nullif(trim(saturday), '') as boolean) as saturday,
        cast(nullif(trim(sunday), '') as boolean) as sunday,

        -- Service validity period
        cast(
            strptime(nullif(trim(start_date), ''), '%Y%m%d')
            as date
        ) as start_date,

        cast(
            strptime(nullif(trim(end_date), ''), '%Y%m%d')
            as date
        ) as end_date,

        -- Ingestion metadata
        snapshot_date,
        source_resource_id,
        ingested_at

    from source

)

select * from renamed
