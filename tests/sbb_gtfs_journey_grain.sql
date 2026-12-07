-- Timetable journey resolution is one row per operating date and SJYID.
select operating_date, journey_id, count(*) as journey_rows
from {{ ref('int_gtfs_journey') }}
group by operating_date, journey_id
having count(*) <> 1 or operating_date is null or journey_id is null
