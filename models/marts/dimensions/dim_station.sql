{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='station_key', full_refresh=false) }}
{{ sbb_dimension_history('dim_station_observations', 'station_business_id', ['station_id', 'station_name', 'station_sloid', 'latitude', 'longitude']) }}
