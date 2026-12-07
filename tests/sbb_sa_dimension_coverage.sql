with expected as (select alert_version_id from {{ ref('stg_sa_alerts') }}), actual as (select alert_version_id from {{ ref('dim_service_alert') }})
(select * from expected except all select * from actual) union all (select * from actual except all select * from expected)
