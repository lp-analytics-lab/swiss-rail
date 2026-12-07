{{ config(materialized='table') }}
-- Phase 11.11 D2: auditable railway presentation scope per alert version. Evidence, not titles or keywords.
-- Selector statuses come from int_sa_railway (GTFS agency/route/trip modes across retained editions). An unresolved selector is NEUTRAL:
-- it supports neither side. Rules, in order (rule_id is stored):
--   R1_rail_selector      at least one railway selector and no non-rail selector                       -> rail
--   R2_nonrail_selector   at least one non-rail selector and no railway and no mixed-mode selector     -> non_rail
--   R3_train_link         conflicting or mixed-only evidence, but the version is linked to train observations (a train stops where it applies) -> rail
--   R3_rail_served_stops  same, and every informed stop is served by a railway trip in the retained GTFS stop times -> rail
--   R4_unresolved         no usable evidence (typically trip/route identifiers of the 2027 timetable, absent from the retained GTFS editions) -> unresolved
-- non_rail and unresolved versions stay in the backend; the presentation scope and the matching KPI use railway_scope = 'rail' only.
with selector_counts as (
 select alert_version_id,
        count(*) as selector_count,
        count_if(railway_status = 'railway_candidate') as railway_selectors,
        count_if(railway_status = 'nonrail_candidate') as nonrail_selectors,
        count_if(railway_status = 'mixed') as mixed_selectors,
        count_if(railway_status = 'unresolved') as unresolved_selectors,
        count_if(stop_id is not null) as stop_selectors
 from {{ ref('int_sa_railway') }} group by alert_version_id
), station_prefix as (
 -- ch:1:sloid:NNNN of any stop id: station level, platform suffixes removed
 select distinct split_part(st.stop_id, ':', 1) || ':' || split_part(st.stop_id, ':', 2) || ':' || split_part(st.stop_id, ':', 3) || ':' || split_part(st.stop_id, ':', 4) as station
 from {{ ref('stg_gtfs_stop_times') }} st
 join {{ ref('stg_gtfs_trips') }} t on t.trip_id = st.trip_id and t.source_resource_id = st.source_resource_id
 join {{ ref('stg_gtfs_routes') }} r on r.route_id = t.route_id and r.source_resource_id = t.source_resource_id
 join {{ ref('gtfs_route_types') }} rt on rt.route_type = r.route_type
 where rt.is_railway or rt.is_railway_related
), stop_evidence as (
 select e.alert_version_id,
        count_if(e.stop_id is not null and p.station is not null) as rail_served_stop_selectors
 from {{ ref('stg_sa_informed_entities') }} e
 left join station_prefix p on p.station = split_part(e.stop_id, ':', 1) || ':' || split_part(e.stop_id, ':', 2) || ':' || split_part(e.stop_id, ':', 3) || ':' || split_part(e.stop_id, ':', 4)
 group by e.alert_version_id
), linked as (
 select distinct alert_version_id from {{ ref('bridge_service_alert_observation') }}
)
select c.alert_version_id, c.selector_count, c.railway_selectors, c.nonrail_selectors, c.mixed_selectors, c.unresolved_selectors, c.stop_selectors,
       coalesce(s.rail_served_stop_selectors, 0) as rail_served_stop_selectors,
       l.alert_version_id is not null as is_linked_to_train_observations,
       case when c.railway_selectors > 0 and c.nonrail_selectors = 0 then 'R1_rail_selector'
            when c.nonrail_selectors > 0 and c.railway_selectors = 0 and c.mixed_selectors = 0 then 'R2_nonrail_selector'
            when l.alert_version_id is not null then 'R3_train_link'
            when c.stop_selectors > 0 and coalesce(s.rail_served_stop_selectors, 0) = c.stop_selectors then 'R3_rail_served_stops'
            else 'R4_unresolved' end as rule_id,
       case when c.railway_selectors > 0 and c.nonrail_selectors = 0 then 'rail'
            when c.nonrail_selectors > 0 and c.railway_selectors = 0 and c.mixed_selectors = 0 then 'non_rail'
            when l.alert_version_id is not null then 'rail'
            when c.stop_selectors > 0 and coalesce(s.rail_served_stop_selectors, 0) = c.stop_selectors then 'rail'
            else 'unresolved' end as railway_scope
from selector_counts c left join stop_evidence s using (alert_version_id) left join linked l using (alert_version_id)
