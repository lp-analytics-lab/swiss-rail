{{ config(materialized='view') }}
select distinct * from (
select operator_id, operating_date as observed_on, operator_code, operator_name
from {{ ref('int_actuals_rail') }} where operator_id is not null
)
