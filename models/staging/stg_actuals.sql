
with source as (

    select *
    from {{ source('actuals', 'raw_actuals') }}

),

renamed as (

    select
        -- Operating date
        try_strptime(
            nullif(trim(BETRIEBSTAG), ''),
            '%d.%m.%Y'
        )::date as operating_date,

        -- Journey and operator information
        nullif(trim(FAHRT_BEZEICHNER), '') as journey_id,
        nullif(trim(BETREIBER_ID), '') as operator_id,
        nullif(trim(BETREIBER_ABK), '') as operator_code,
        nullif(trim(BETREIBER_NAME), '') as operator_name,

        -- Product and line information
        nullif(trim(PRODUKT_ID), '') as product_id,
        nullif(trim(LINIEN_ID), '') as line_id,
        nullif(trim(LINIEN_TEXT), '') as line_name,
        nullif(trim(UMLAUF_ID), '') as vehicle_run_id,
        nullif(trim(VERKEHRSMITTEL_TEXT), '') as transport_mode,

        -- Journey flags
        coalesce(
            try_cast(nullif(trim(ZUSATZFAHRT_TF), '') as boolean),
            false
        ) as is_additional_journey,

        coalesce(
            try_cast(nullif(trim(FAELLT_AUS_TF), '') as boolean),
            false
        ) as is_cancelled,

        -- Stop information
        nullif(trim(BPUIC), '') as stop_id,
        nullif(trim(HALTESTELLEN_NAME), '') as stop_name,
        nullif(trim(SLOID), '') as sloid,

        -- Scheduled arrival and departure
        try_strptime(
            nullif(trim(ANKUNFTSZEIT), ''),
            '%d.%m.%Y %H:%M'
        ) as scheduled_arrival,

        try_strptime(
            nullif(trim(ABFAHRTSZEIT), ''),
            '%d.%m.%Y %H:%M'
        ) as scheduled_departure,

        -- Actual or forecast arrival and departure
        try_strptime(
            nullif(trim(AN_PROGNOSE), ''),
            '%d.%m.%Y %H:%M:%S'
        ) as arrival_time,

        try_strptime(
            nullif(trim(AB_PROGNOSE), ''),
            '%d.%m.%Y %H:%M:%S'
        ) as departure_time,

        -- Original source statuses
        nullif(trim(AN_PROGNOSE_STATUS), '') as arrival_status_source,
        nullif(trim(AB_PROGNOSE_STATUS), '') as departure_status_source,

        -- Train passing through without stopping
        coalesce(
            try_cast(nullif(trim(DURCHFAHRT_TF), '') as boolean),
            false
        ) as is_pass_through

    from source

),

standardized as (

    select
        *,

        -- Translate arrival status into English
        case coalesce(upper(arrival_status_source), '')
            when '' then 'FORECAST'
            when 'REAL' then 'REAL'
            when 'PROGNOSE' then 'FORECAST'
            when 'FORECAST' then 'FORECAST'
            when 'GESCHAETZT' then 'ESTIMATED'
            when 'ESTIMATED' then 'ESTIMATED'
            when 'UNBEKANNT' then 'UNKNOWN'
            when 'UNKNOWN' then 'UNKNOWN'
            else 'UNRECOGNISED'
        end as arrival_status,

        -- Translate departure status into English
        case coalesce(upper(departure_status_source), '')
            when '' then 'FORECAST'
            when 'REAL' then 'REAL'
            when 'PROGNOSE' then 'FORECAST'
            when 'FORECAST' then 'FORECAST'
            when 'GESCHAETZT' then 'ESTIMATED'
            when 'ESTIMATED' then 'ESTIMATED'
            when 'UNBEKANNT' then 'UNKNOWN'
            when 'UNKNOWN' then 'UNKNOWN'
            else 'UNRECOGNISED'
        end as departure_status

    from renamed

)

select *
from standardized
