-- D2: the railway scope is evidence-based and complete. Fails when a version is missing, the scope contradicts the stored selector counts,
-- a version linked to train observations is outside the rail scope, or a rule id is not one of the documented rules.
select d.alert_version_id, d.railway_scope, d.railway_scope_rule
from {{ ref('dim_service_alert') }} d
left join {{ ref('int_sa_railway_scope') }} s using (alert_version_id)
left join (select distinct alert_version_id from {{ ref('bridge_service_alert_observation') }}) b using (alert_version_id)
where s.alert_version_id is null
   or d.railway_scope not in ('rail', 'non_rail', 'unresolved')
   or d.railway_scope_rule not in ('R1_rail_selector', 'R2_nonrail_selector', 'R3_train_link', 'R3_rail_served_stops', 'R4_unresolved')
   or (b.alert_version_id is not null and d.railway_scope <> 'rail')
   or (d.railway_scope = 'rail' and s.railway_selectors = 0 and s.mixed_selectors = 0 and not s.is_linked_to_train_observations and s.rail_served_stop_selectors = 0)
   or (d.railway_scope = 'non_rail' and (s.railway_selectors > 0 or s.nonrail_selectors = 0))
