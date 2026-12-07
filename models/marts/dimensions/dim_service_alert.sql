{{ config(materialized='table') }}
with matched_trip_selectors as (
 select distinct alert_version_id, selector_index
 from {{ ref('int_sa_actuals_matching') }}
 where alert_scope = 'trip'
), relevance as (
 select s.alert_version_id, count(*) as selector_count,
 count_if(alert_scope='trip' and m.alert_version_id is null) as withheld_trip_selector_count,
 count_if(alert_scope='other') as unsupported_selector_count,
 case when bool_and(railway_status='railway_candidate') then 'railway_candidate'
 when bool_and(railway_status='nonrail_candidate') then 'nonrail_candidate'
 when bool_and(railway_status='unresolved') then 'unresolved'
 else 'mixed' end as railway_status
 from {{ ref('int_sa_railway') }} s
 left join matched_trip_selectors m using(alert_version_id, selector_index)
 group by s.alert_version_id
), sightings as (
 select alert_version_id, min(snapshot_timestamp) first_seen_at,
 max(snapshot_timestamp) last_seen_at, count(distinct snapshot_timestamp) snapshot_count
 from {{ ref('stg_sa_snapshot_alerts') }} group by alert_version_id
)
select a.*, s.first_seen_at, s.last_seen_at, coalesce(s.snapshot_count,0) snapshot_count,
 coalesce(r.selector_count,0) as selector_count,
 coalesce(r.withheld_trip_selector_count,0) as withheld_trip_selector_count,
 coalesce(r.unsupported_selector_count,0) as unsupported_selector_count,
 coalesce(r.railway_status,'unresolved') as railway_status,
 -- D2: presentation scope from int_sa_railway_scope (railway_status above is kept unchanged for audit)
 coalesce(rs.railway_scope,'unresolved') as railway_scope,
 coalesce(rs.rule_id,'R4_unresolved') as railway_scope_rule
from {{ ref('stg_sa_alerts') }} a left join relevance r using(alert_version_id)
left join sightings s using(alert_version_id)
left join {{ ref('int_sa_railway_scope') }} rs using(alert_version_id)
