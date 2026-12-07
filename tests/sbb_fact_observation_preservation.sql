with fact_source as (
    select * exclude (observation_key, observation_fingerprint, observation_occurrence, date_key, station_key, operator_key, route_key)
    from {{ ref('fct_journey_stop_performance') }}
), source_rows as (
    select * from {{ ref('int_journey_stop_performance') }}
), missing as (
    select * from source_rows except all select * from fact_source
), extra as (
    select * from fact_source except all select * from source_rows
)
select * from missing union all select * from extra
