{{ config(materialized='view') }}

select *
from {{ source('service_alerts', 'raw_sa_snapshot_alerts') }}
