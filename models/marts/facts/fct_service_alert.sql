{{ config(materialized='table') }}
select sha256(to_json(struct_pack(alert_version_id := p.alert_version_id, period_index := p.period_index))::varchar) alert_period_key,
 p.*, case when p.is_valid_active_period and start_timestamp is not null and end_timestamp is not null
 then date_diff('second',start_timestamp,end_timestamp) end duration_seconds,
 end_timestamp is null as is_open_ended
from {{ ref('stg_sa_active_periods') }} p join {{ ref('dim_service_alert') }} d using(alert_version_id)
