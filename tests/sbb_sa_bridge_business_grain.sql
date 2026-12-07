-- D1 business grain: an observation links to an alert_id at most once, whatever the number of retained versions of that alert.
-- Validation must test the grain downstream consumers rely on (one alert per observation), not only the physical key
-- (alert_version_id, observation_key), which the earlier implementation satisfied while linking superseded versions as well.
select b.observation_key, d.alert_id, count(*) as links, list(b.alert_version_id) as versions
from {{ ref('bridge_service_alert_observation') }} b
join {{ ref('stg_sa_alerts') }} d using (alert_version_id)
group by b.observation_key, d.alert_id
having count(*) > 1
