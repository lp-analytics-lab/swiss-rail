with expected as (select p.* from {{ ref('stg_sa_active_periods') }} p join {{ ref('dim_service_alert') }} d using(alert_version_id)), actual as (select * exclude(alert_period_key,duration_seconds,is_open_ended) from {{ ref('fct_service_alert') }})
(select * from expected except all select * from actual) union all (select * from actual except all select * from expected)
