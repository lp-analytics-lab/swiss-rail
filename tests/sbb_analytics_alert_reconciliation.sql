with bridge_counts as (
    select alert_version_id, count(*) as matched_observation_count
    from {{ ref('bridge_service_alert_observation') }}
    group by 1
), expected as (
    select coalesce(d.alert_version_id, b.alert_version_id) as alert_version_id,
           d.alert_version_id is not null as in_dimension,
           coalesce(b.matched_observation_count, 0) as matched_observation_count
    from {{ ref('dim_service_alert') }} d full outer join bridge_counts b using (alert_version_id)
), actual as (
    select alert_version_id, matched_observation_count, associated_journey_count
    from {{ ref('mart_service_alert_performance') }}
)
select coalesce(e.alert_version_id, a.alert_version_id) as alert_version_id
from expected e full outer join actual a using (alert_version_id)
where e.in_dimension is distinct from true
   or e.matched_observation_count is distinct from a.matched_observation_count
   or (e.matched_observation_count = 0 and a.associated_journey_count is not null)
