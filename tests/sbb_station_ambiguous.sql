{{ config(severity='warn') }}
select station_business_id, observed_on from {{ ref('dim_station_observations') }} group by 1,2 having count(*)>1
