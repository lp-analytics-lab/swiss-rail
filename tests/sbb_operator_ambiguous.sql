{{ config(severity='warn') }}
select operator_id, observed_on from {{ ref('dim_operator_observations') }} group by 1,2 having count(*)>1
