{{ config(severity='warn') }}
select route_business_id, observed_on from {{ ref('dim_route_observations') }} group by 1,2 having count(*)>1
