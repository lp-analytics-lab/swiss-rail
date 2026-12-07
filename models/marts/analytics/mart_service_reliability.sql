{{ config(materialized='view') }}

with alerts as (
    select observation_key, count(*) as alert_count
    from {{ ref('bridge_service_alert_observation') }}
    group by observation_key
), segment_anchors as (
    -- Each identified journey contributes n - 1 opportunities. Attribute them
    -- to receiving observations before slicing by station, hour or alert.
    -- For unordered rows the tie-break allocates a count without inferring a pair.
    select observation_key,
           row_number() over (
               partition by operating_date, journey_id
               order by (previous_stop_sequence is not null), stop_sequence nulls last,
                        scheduled_stop_time nulls last, observation_key
           ) > 1 as has_observed_segment_opportunity
    from {{ ref('fct_journey_stop_performance') }}
    where operating_date is not null and nullif(trim(journey_id), '') is not null
), label_prefixes as (
    select f.*,
           nullif(trim(line_name), '') as actuals_label,
           nullif(trim(route_short_name), '') as gtfs_label,
           nullif(regexp_extract(
               nullif(upper(trim(line_name)), 'S'), '^(IC|IR|RE|S|RR|RL|RB|R|TER) *[0-9]*$', 1
           ), '') as actuals_prefix,
           nullif(regexp_extract(
               nullif(upper(trim(route_short_name)), 'S'), '^(IC|IR|RE|S|RR|RL|RB|R|TER) *[0-9]*$', 1
           ), '') as gtfs_prefix
    from {{ ref('fct_journey_stop_performance') }} f
), label_categories as (
    select *,
           case
               when actuals_prefix = 'S' then 'S-Bahn'
               when actuals_prefix in ('R', 'RR', 'RL', 'RB', 'TER') then 'Regional'
               else actuals_prefix
           end as actuals_category,
           case
               when gtfs_prefix = 'S' then 'S-Bahn'
               when gtfs_prefix in ('R', 'RR', 'RL', 'RB', 'TER') then 'Regional'
               else gtfs_prefix
           end as gtfs_category
    from label_prefixes
)
select f.* exclude (actuals_label, gtfs_label, actuals_prefix, gtfs_prefix,
                    actuals_category, gtfs_category),
       case when operating_date is not null and nullif(trim(journey_id), '') is not null
           then sha256(to_json(struct_pack(day := operating_date, id := journey_id)))
       end as daily_journey_key,
       case when arrival_delay_seconds is not null then greatest(arrival_delay_seconds, 0)
       end as arrival_lateness_seconds,
       case when departure_delay_seconds is not null then greatest(departure_delay_seconds, 0)
       end as departure_lateness_seconds,
       coalesce(a.alert_count, 0) as matched_alert_count,
       case
           when actuals_category is not null and gtfs_category is not null
                and actuals_category <> gtfs_category then 'Conflict'
           when coalesce(actuals_category, gtfs_category) is not null
               then coalesce(actuals_category, gtfs_category)
           when actuals_label is not null or gtfs_label is not null then 'Other'
           else 'Unknown'
       end as service_category,
       case
           when actuals_category is not null and gtfs_category is not null
               then case when actuals_category = gtfs_category then 'Both' else 'Conflict' end
           when actuals_category is not null then 'Actuals'
           when gtfs_category is not null then 'GTFS'
           else 'None'
       end as service_classification_source,
       scheduled_arrival is not null as has_scheduled_arrival,
       scheduled_departure is not null as has_scheduled_departure,
       scheduled_arrival is not null and scheduled_departure is not null
           as has_scheduled_station_events,
       previous_stop_sequence is not null as has_previous_observed_stop,
       coalesce(s.has_observed_segment_opportunity, false) as has_observed_segment_opportunity
from label_categories f
left join alerts a using (observation_key)
left join segment_anchors s using (observation_key)
