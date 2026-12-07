select alert_version_id,observation_key,count(*) n from {{ ref('bridge_service_alert_observation') }} group by all having count(*)>1
