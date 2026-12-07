{{ config(materialized='view') }}

select *,
       (start_timestamp is not null or end_timestamp is not null)
       and (start_timestamp is null or end_timestamp is null or start_timestamp < end_timestamp)
           as is_valid_active_period
from {{ source('service_alerts', 'raw_sa_active_periods') }}
