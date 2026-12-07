{{ config(materialized='table') }}
with observations as (
    select p.*, sha256(to_json(p)::varchar) as observation_fingerprint
    from {{ ref('int_journey_stop_performance') }} p
), numbered as (
    select *, row_number() over (partition by observation_fingerprint order by observation_fingerprint) as observation_occurrence
    from observations
)
select
    sha256(n.observation_fingerprint || ':' || n.observation_occurrence::varchar) as observation_key,
    n.*,
    d.date_key,
    s.station_key,
    o.operator_key,
    r.route_key
from numbered n
left join {{ ref('dim_date') }} d on d.date_day=n.operating_date
left join {{ ref('dim_station') }} s on s.station_business_id=n.stop_id
    and n.operating_date>=s.valid_from and (n.operating_date<s.valid_to or s.valid_to is null)
left join {{ ref('dim_operator') }} o on o.operator_id=n.operator_id
    and n.operating_date>=o.valid_from and (n.operating_date<o.valid_to or o.valid_to is null)
left join {{ ref('dim_route') }} r on r.agency_id=n.agency_id and r.route_id=n.route_id
    and n.operating_date>=r.valid_from and (n.operating_date<r.valid_to or r.valid_to is null)
