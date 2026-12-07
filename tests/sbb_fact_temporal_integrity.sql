select f.observation_key
from {{ ref('fct_journey_stop_performance') }} f
left join {{ ref('dim_station') }} s on f.station_key = s.station_key
left join {{ ref('dim_operator') }} o on f.operator_key = o.operator_key
left join {{ ref('dim_route') }} r on f.route_key = r.route_key
where (f.station_key is not null and not coalesce(
          f.stop_id = s.station_business_id and f.operating_date >= s.valid_from
          and (f.operating_date < s.valid_to or s.valid_to is null), false))
   or (f.operator_key is not null and not coalesce(
          f.operator_id = o.operator_id and f.operating_date >= o.valid_from
          and (f.operating_date < o.valid_to or o.valid_to is null), false))
   or (f.route_key is not null and not coalesce(
          f.agency_id = r.agency_id and f.route_id = r.route_id and f.operating_date >= r.valid_from
          and (f.operating_date < r.valid_to or r.valid_to is null), false))
