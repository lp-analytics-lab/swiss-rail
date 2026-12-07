<a id="readme-top"></a>

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/swiss-rail-banner-dark.svg">
    <img src="docs/assets/swiss-rail-banner-light.png" alt="Swiss Rail Analytics banner with a red train, a station clock and a four-minute delay sign" width="860">
  </picture>
  <p>
    <a href="#architecture">Architecture</a> ·
    <a href="#data-model">Data model</a> ·
    <a href="#business-metrics">Metrics</a> ·
    <a href="#getting-started">Setup</a>
  </p>
</div>

## About the Project

Swiss Rail Analytics is an independent open-data project about how trains run across Switzerland. Compare punctuality by station, operator, route or hour, follow where a journey gains or recovers delay, and see when observations overlap with reported disruptions at supported stations, routes and journeys.

## Built With

[![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?style=flat-square&logo=duckdb&logoColor=black)](https://duckdb.org/)
[![dbt Core](https://img.shields.io/badge/dbt_Core-C3462D?style=flat-square)](https://www.getdbt.com/)
[![SQL](https://img.shields.io/badge/SQL-41627C?style=flat-square&logo=data%3Aimage%2Fsvg%2Bxml%3Bbase64%2CPHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAxNiAxNiIgZmlsbD0ibm9uZSIgc3Ryb2tlPSIjZmZmIiBzdHJva2Utd2lkdGg9IjEuNCI%2BPGVsbGlwc2UgY3g9IjgiIGN5PSI0IiByeD0iNSIgcnk9IjIuMiIvPjxwYXRoIGQ9Ik0zIDR2OGMwIDMgMTAgMyAxMCAwVjRNMyA4YzAgMyAxMCAzIDEwIDAiLz48L3N2Zz4%3D)](analyses/sbb_reference_metrics.sql)
[![GitHub](https://img.shields.io/badge/GitHub-24292F?style=flat-square&logo=github&logoColor=white)](https://github.com/)

## Architecture

<a href="docs/assets/pipeline.svg"><img src="docs/assets/pipeline.svg" alt="Three sources feed a local Python, DuckDB and dbt pipeline with seven analytical outputs" width="860"></a>

[Open full-size diagram](docs/assets/pipeline.svg)

## Data Model

<a href="docs/assets/dimensional-model.svg"><img src="docs/assets/dimensional-model.svg" alt="Key relationships between observations, historical context and Service Alerts" width="860"></a>

[Open full-size diagram](docs/assets/dimensional-model.svg)

The pipeline keeps historical versions of stations, operators and routes so each observation stays linked to the information valid on its operating date. See the [dbt model definitions](models/marts/) or [generate the full lineage](#usage).

<p align="right"><a href="#readme-top">Back to top ↑</a></p>

## Data Sources

The [Open Data Platform Mobility Switzerland](https://opentransportdata.swiss/) publishes Swiss transport data through Business office SKI.

| Source | Used for |
| --- | --- |
| [Actual Data v2](https://data.opentransportdata.swiss/en/dataset/ist-daten-v2) | Reported railway stop observations |
| [GTFS timetable](https://data.opentransportdata.swiss/en/dataset/timetable-2026-gtfs2020) | Scheduled trips, stops and operating dates |
| [GTFS Service Alerts](https://data.opentransportdata.swiss/en/dataset/gtfs-sa) | Snapshots of reported disruptions |
| [GTFS route types](https://gtfs.org/documentation/schedule/reference/#routestxt) · [Extended route types](https://developers.google.com/transit/gtfs/reference/extended-route-types) | Reference codes for railway scope and alert classification |

## Business Metrics

The models cover arrival and departure punctuality, delay and lateness, delay changes at stations and between stops, eligible journey timelines, and performance associated with Service Alerts. Alert overlaps describe associations.

Actual Data publishes scheduled timestamps to the minute and reported timestamps to the second. Reported precision does not establish measurement accuracy. Measurement source remains available for quality checks. Following the [provider's field description](https://opentransportdata.swiss/en/cookbook/historic-and-statistics-cookbook/actual-data/), an empty status means FORECAST, and German and English status values are equivalent. UNKNOWN means no forecast or actual time is available, so it is kept as a quality status and excluded from performance. Unrecognised nonblank source statuses are counted and excluded from performance calculations.

Delays compare Europe/Zurich local wall-clock timestamps that carry their calendar date, so services after midnight keep the correct elapsed time. Source timestamps carry no UTC offset, so an event pair spanning a daylight saving change can differ from elapsed time by up to one hour. Such pairs are rare and are not corrected.

This project measures eligible stop observations. [Official SBB punctuality](https://reporting.sbb.ch/en/punctuality) uses its own reporting population and cancellation rules. See the [metric catalogue](models/marts/analytics/_analytics.yml) and [reference SQL](analyses/sbb_reference_metrics.sql).

## Getting Started

### Prerequisites

- Git
- Python 3.11 or later

### Installation

1. Get API tokens from the [Open Transport Data API Manager](https://api-manager.opentransportdata.swiss). Subscribe to both:

   - [CKAN API](https://api-manager.opentransportdata.swiss/portal/catalogue-products/tedp_ckan_api-1)
   - [GTFS Service Alerts API (GTFS-SA)](https://api-manager.opentransportdata.swiss/portal/catalogue-products/tedp_gtfs_sa-1)

2. Clone the repository.

   ```bash
   git clone https://github.com/lp-analytics-lab/swiss-rail.git
   cd swiss-rail
   ```

3. Install the dependencies. Use a virtual environment if desired.

   ```bash
   pip install -r requirements.txt
   ```

4. Copy the environment template.

   ```bash
   cp .env.example .env
   ```

5. Replace the token placeholders in `.env`. Hashes are optional references. Keep this file private.

   ```dotenv
   CKAN_API_TOKEN=YOUR_API_KEY
   CKAN_API_HASH=YOUR_KEY_HASH

   GTFSSA_API_TOKEN=YOUR_API_KEY
   GTFSSA_API_HASH=YOUR_KEY_HASH
   ```

6. Copy the dbt profile template.

   ```bash
   cp profiles.yml.example profiles.yml
   ```

7. Create the database directory and initialise the local database. Run these commands from the repository root.

   ```bash
   mkdir -p databases
   dbt debug --profiles-dir .
   ```

### Usage

Close other DuckDB connections before loading or building. The core pipeline needs only the two transport API tokens.

1. Load observations and the timetable. The loader discovers the annual feeds that cover the operating window. For offline replay, retain the verified resource cache and archives, restore Actual Data for the same window, and use `--load-only --end-date YYYY-MM-DD`.

   ```bash
   python ingestion/ingest_actuals.py
   ```

   ```bash
   python ingestion/ingest_gtfs.py
   ```

   Both loaders default to the previous seven completed Europe/Zurich dates. Use isolated data and database paths for replay and the same `--days` for both loaders when overriding the default. Replays use the cached source versions.

2. Collect and load Service Alerts. Coverage uses retained snapshots and the actual monitoring start may precede their history. For a custom data directory, export the same `SBB_DATA_PATH` for both alert commands. The alert scripts read `SBB_DATA_PATH` and `SBB_DATABASE_PATH` only from the shell environment, while the Actual Data and timetable loaders also read them from `.env`. Export any path override in the shell so that all four scripts use the same paths. The collector can also read its token from the local `.env`. The [provider reserves the JSON feed for testing](https://opentransportdata.swiss/en/cookbook/event-cookbook/gtfs-sa/), so scheduled collection uses `--binary`, which stores the official Protocol Buffers feed unchanged. The loader converts it to the same structure and rejects unknown fields instead of dropping them.

   ```bash
   python ingestion/collect_service_alerts.py
   ```

   ```bash
   python ingestion/ingest_service_alerts.py
   ```

3. Build and test the models.

   ```bash
   dbt build --profiles-dir .
   ```

4. Browse the model documentation and lineage.

   ```bash
   dbt docs generate --profiles-dir .
   dbt docs serve --profiles-dir .
   ```

<p align="right"><a href="#readme-top">Back to top ↑</a></p>

### Offline regression fixtures

Run the fixtures from the repository root after installing the Python dependencies. They use synthetic inputs and disposable databases.

```bash
python -B tests/ingestion_fixtures.py
python -B tests/dimension_history_fixtures.py
python -B tests/gtfs_transition_fixture.py
```

## Data Quality

This is a personal portfolio project built on open data. It is not an official SBB product.

An isolated end-to-end run passed **102 dbt data tests**. Validation covered ingestion, historical consistency, retention, reproducibility, and failure recovery.

The project retains unmatched observations. Each aggregate metric requires at least **60% coverage** in its filtered population, plus reliable, representative data. Arrival and departure use their own scheduled events. Station change and dwell use observations with both scheduled events. Segment change and travel use observed pair opportunities, including those with unavailable ordering. Timeline coverage uses identified journeys. Overall observation coverage remains visible as a separate quality indicator. Below that threshold, suppress the affected metric and its descriptive or AI insights. Coverage information, independently eligible metrics, and individually validated journey timelines remain visible. Pipeline runs and dashboard publication continue. The validation windows overlap, so longer-term coverage stability remains unverified.

## Licence and Attribution

Swiss source data are credited to **opentransportdata.swiss / Business office SKI** and governed by the platform’s [Open Data Terms of Use](https://opentransportdata.swiss/en/terms-of-use/). The [route-type seed](seeds/gtfs_route_types.csv) adapts labels from [Google’s Extended GTFS Route Types](https://developers.google.com/transit/gtfs/reference/extended-route-types) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) and adds project-specific flags. The repository’s software licence is pending an owner decision.
