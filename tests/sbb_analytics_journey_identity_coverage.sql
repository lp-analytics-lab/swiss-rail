with eligible as (
    select operating_date, journey_id, count(*) as observation_count
    from {{ ref('fct_journey_stop_performance') }}
    where operating_date is not null and nullif(trim(journey_id), '') is not null
    group by 1, 2
), journeys as (
    select operating_date, journey_id, observation_count
    from {{ ref('mart_journey_performance') }}
), missing as (
    select * from eligible except all select * from journeys
), extra as (
    select * from journeys except all select * from eligible
), expected_missing as (
    select operating_date, count(*) filter (
        where operating_date is null or nullif(trim(journey_id), '') is null
    ) as observation_count
    from {{ ref('fct_journey_stop_performance') }}
    group by 1
), actual_missing as (
    select operating_date, missing_journey_identity_count as observation_count
    from {{ ref('mart_data_quality_daily') }}
), coverage_errors as (
    select coalesce(e.operating_date, a.operating_date) as operating_date
    from expected_missing e full outer join actual_missing a
        on e.operating_date is not distinct from a.operating_date
    where e.observation_count is distinct from a.observation_count
)
select 'missing journey' as failure, operating_date, journey_id from missing
union all
select 'extra journey', operating_date, journey_id from extra
union all
select 'missing identity count mismatch', operating_date, null from coverage_errors
