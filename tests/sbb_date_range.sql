select count(*) as n from {{ ref('dim_date') }} having count(*) <> 5844 or min(date_day) <> date '2020-01-01' or max(date_day) <> date '2035-12-31'
