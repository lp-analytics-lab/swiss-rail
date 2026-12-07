{% macro sbb_dimension_history(source_model, key, attributes) %}
with candidates as (
    select distinct {{ key }}, observed_on, {{ attributes | join(', ') }}
    from {{ ref(source_model) }}
    where {{ key }} is not null and observed_on is not null
), unambiguous as (
    select * from candidates
    qualify count(*) over (partition by {{ key }}, observed_on) = 1
), incoming as (
    select u.* from unambiguous u
    {% if is_incremental() %}
    left join {{ this }} h on u.{{ key }} = h.{{ key }} and h.is_current
    where h.{{ key }} is null or u.observed_on > h.last_seen_on
    {% endif %}
), events as (
    select *, observed_on as seen_on from incoming
    {% if is_incremental() %}
    union all
    select {{ key }}, valid_from as observed_on, {{ attributes | join(', ') }}, last_seen_on as seen_on
    from {{ this }} where is_current
    {% endif %}
), hashed as (
    select *, sha256(to_json(list_value({% for a in attributes %}cast({{ a }} as varchar){% if not loop.last %}, {% endif %}{% endfor %}))) as attribute_hash
    from events
), changes as (
    select *, case when lag(attribute_hash) over (partition by {{ key }} order by observed_on) = attribute_hash then 0 else 1 end as changed
    from hashed
), runs as (
    select *, sum(changed) over (partition by {{ key }} order by observed_on rows unbounded preceding) as version_run
    from changes
), versions as (
    select {{ key }}, {{ attributes | join(', ') }}, attribute_hash, min(observed_on) as valid_from, max(seen_on) as last_seen_on
    from runs group by {{ key }}, {{ attributes | join(', ') }}, attribute_hash, version_run
), bounded as (
    select *, lead(valid_from) over (partition by {{ key }} order by valid_from) as valid_to
    from versions
)
select sha256(to_json(list_value(cast({{ key }} as varchar), cast(valid_from as varchar)))) as {{ key | replace('_business_id','') | replace('_id','') }}_key,
       *, valid_to is null as is_current
from bounded
{% endmacro %}
