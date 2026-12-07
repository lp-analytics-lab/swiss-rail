-- Literal expectations are independent of the configured values.
with cases(delay_seconds, expected_band, expected_significant) as (
    values (null, null, null), (179, 'punctual', false), (180, 'minor', false),
           (299, 'minor', false), (300, 'moderate', false), (301, 'moderate', true),
           (899, 'moderate', true), (900, 'severe', true)
), delay_checks as (
    select delay_seconds, expected_band, expected_significant,
           case
               when delay_seconds is null then null
               when delay_seconds < {{ var('punctuality_threshold_seconds') }} then 'punctual'
               when delay_seconds < {{ var('moderate_delay_threshold_seconds') }} then 'minor'
               when delay_seconds < {{ var('severe_delay_threshold_seconds') }} then 'moderate'
               else 'severe'
           end as actual_band,
           delay_seconds > {{ var('significant_journey_delay_threshold_seconds') }} as actual_significant
    from cases
), coverage_cases(available_count, population_count, expected) as (
    values (599, 1000, false), (600, 1000, true), (601, 1000, true), (0, 0, null)
)
select 'delay boundary' as failure, delay_seconds as input_value
from delay_checks
where actual_band is distinct from expected_band
   or actual_significant is distinct from expected_significant
union all
select 'coverage boundary', available_count
from coverage_cases
where (available_count / nullif(population_count, 0) >= {{ var('minimum_publication_coverage') }})
      is distinct from expected
