with source_counts as (
    select strptime(BETRIEBSTAG, '%d.%m.%Y')::date as operating_date, count(*) as observations
    from {{ source('actuals', 'raw_actuals') }}
    where lower(trim(PRODUKT_ID)) = 'zug'
    group by 1
), fact_counts as (
    select operating_date, count(*) as observations
    from {{ ref('fct_journey_stop_performance') }}
    group by 1
)
select operating_date, s.observations as source_observations, f.observations as fact_observations
from source_counts s full join fact_counts f using (operating_date)
where s.observations is distinct from f.observations
