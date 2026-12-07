{{ config(materialized='view') }}

-- Older manifests predate explicit annual bounds. Preserve their original validity
-- until the next successful GTFS load replaces the raw tables.
with snapshots as (
    select snapshot_date, source_resource_id, archive_name, analysis_start_date,
           analysis_end_date, ingested_at,
           json_extract_string(to_json(s), '$.dataset_id') as dataset_id,
           json_extract_string(to_json(s), '$.annual_start')::date as annual_start,
           json_extract_string(to_json(s), '$.annual_end')::date as annual_end
    from {{ source('gtfs', 'raw_gtfs_snapshots') }} s
), effective as (
    select *, greatest(snapshot_date, annual_start) as valid_from
    from snapshots
), bounded as (
    select *, least(
        lead(valid_from) over (partition by dataset_id order by valid_from),
        annual_end + 1
    ) as valid_to
    from effective
)
select snapshot_date, source_resource_id, archive_name, analysis_start_date,
       analysis_end_date, ingested_at, valid_from, valid_to,
       valid_from = max(valid_from) over () as is_current
from bounded
