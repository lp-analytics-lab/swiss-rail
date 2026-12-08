# Methodology

Definitions are implemented in [`dbt_project.yml`](../dbt_project.yml) (thresholds), [`sbb_analytics_components.sql`](../macros/sbb_analytics_components.sql) and the [metric catalogue](../models/marts/analytics/_analytics.yml). [Reference SQL](../analyses/sbb_reference_metrics.sql) recomputes the headline figures independently.

## Source semantics

- Actual Data publishes scheduled timestamps to the minute and reported timestamps to the second. Reported precision does not establish measurement accuracy.
- Following the [provider's field description](https://opentransportdata.swiss/en/cookbook/historic-and-statistics-cookbook/actual-data/), an empty status means FORECAST, and German and English status values are equivalent.
- UNKNOWN means no forecast or actual time is available. It is kept as a quality status and excluded from performance. Unrecognised non-blank statuses are counted and excluded.
- The measurement source (real, estimated, forecast) is retained for every value. Headline figures include all three; the marts also carry real-only components.
- Delays compare Europe/Zurich wall-clock timestamps that carry their calendar date, so services after midnight keep the correct elapsed time. Source timestamps carry no UTC offset, so a pair spanning a daylight saving change can differ from elapsed time by up to one hour. Such pairs are rare and are not corrected.

## Metrics

| Metric | Definition |
| --- | --- |
| Punctual | Delay strictly under 180 seconds |
| Delay bands | 180 to under 300 seconds, 300 to under 900, 900 and above |
| Lateness | Delay clipped at zero; early running does not offset late running |
| Station delay change | Departure delay minus arrival delay at one stop |
| Segment delay change | Arrival delay minus the previous observed stop's departure delay |
| Significant journey delay | Largest valid delay on the journey strictly above 300 seconds |

Rates are always computed from summed numerators and denominators after filtering. Distinct journeys are never added across groups that can share them, such as stations or hours.

## Coverage and publication

Each aggregate needs at least **60% coverage** of its own filtered population:

| Metric | Opportunities counted |
| --- | --- |
| Arrival and departure | Their own scheduled events |
| Station change and dwell | Observations with both scheduled events |
| Segment change and travel | Observed consecutive-stop pairs, including those whose order is unavailable |
| Journey timeline | Identified journeys |

Below the floor, only the affected figure and its insight are withheld. Coverage information, other eligible figures and individually valid journey timelines remain available, and the pipeline continues.

## Service alerts

- A link requires a valid explicit active period and a supported station, route or dated journey selector. Swiss journey selectors are matched on the Swiss journey identifier (SJYID) to the single calendar-active journey in the selected timetable.
- Conflicting identifiers and unsupported selector combinations stay unassociated, and unmatched alert versions are retained.
- Links are retrospective overlaps. They do not establish that a disruption caused a delay.
- Per-version values must not be summed: one observation can belong to several alert versions.

## Comparison with official figures

[Official SBB punctuality](https://reporting.sbb.ch/en/punctuality) uses its own reporting population and cancellation rules. This project measures eligible stop observations and reports cancellations separately.

## Limitations

- A seven-day rolling window: no long-term trends or seasonality. The validation windows overlap, so longer-term coverage stability is unverified.
- Alert collection is periodic, so an alert that appears and disappears between snapshots is not seen. An unmatched train is not proof of an undisrupted one.
- Cancellation and service-change records can be incomplete.
