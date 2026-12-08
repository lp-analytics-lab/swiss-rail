<a id="readme-top"></a>

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/swiss-rail-banner-dark.svg">
    <img src="docs/assets/swiss-rail-banner-light.png" alt="Swiss Rail Analytics banner with a red train, a clock and a four-minute delay sign" width="860">
  </picture>
  <p>
    <a href="#architecture">Architecture</a> ·
    <a href="#data-model">Data model</a> ·
    <a href="#business-metrics">Metrics</a> ·
    <a href="#getting-started">Setup</a>
  </p>
</div>

## About the Project

Swiss Rail Analytics is an independent open-data project about how trains run across Switzerland. It takes Swiss transport data from ingestion to a daily-refreshed dashboard: compare punctuality by station, operator, route or hour, follow where a journey gains or recovers delay, and see when observations overlap with reported disruptions at supported stations, routes and journeys.

<p align="center">
  <a href="https://swiss-rail.lpanalytics.ca"><strong>View Live Dashboard »</strong></a>
</p>

## Built With

[![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![SQL](https://img.shields.io/badge/SQL-41627C?style=flat-square&logo=data%3Aimage%2Fsvg%2Bxml%3Bbase64%2CPHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAxNiAxNiIgZmlsbD0ibm9uZSIgc3Ryb2tlPSIjZmZmIiBzdHJva2Utd2lkdGg9IjEuNCI%2BPGVsbGlwc2UgY3g9IjgiIGN5PSI0IiByeD0iNSIgcnk9IjIuMiIvPjxwYXRoIGQ9Ik0zIDR2OGMwIDMgMTAgMyAxMCAwVjRNMyA4YzAgMyAxMCAzIDEwIDAiLz48L3N2Zz4%3D)](analyses/sbb_reference_metrics.sql)
[![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?style=flat-square&logo=duckdb&logoColor=black)](https://duckdb.org/)
[![dbt Core](https://img.shields.io/badge/dbt_Core-C3462D?style=flat-square)](https://www.getdbt.com/)
[![GitHub](https://img.shields.io/badge/GitHub-24292F?style=flat-square&logo=github&logoColor=white)](https://github.com/)
[![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-2088FF?style=flat-square&logo=githubactions&logoColor=white)](https://github.com/features/actions)
[![Cloudflare](https://img.shields.io/badge/Cloudflare-F38020?style=flat-square&logo=cloudflare&logoColor=white)](https://www.cloudflare.com/)
[![React](https://img.shields.io/badge/React-20232A?style=flat-square&logo=react&logoColor=61DAFB)](https://react.dev/)

## Architecture

<a href="docs/assets/pipeline.svg"><img src="docs/assets/pipeline.svg" alt="Open transport data flows through Python ingestion into DuckDB and dbt layers with data quality checks, and feeds a separate private dashboard" width="860"></a>

[Open full-size diagram](docs/assets/pipeline.svg)

## Data Model

<a href="docs/assets/dimensional-model.svg"><img src="docs/assets/dimensional-model.svg" alt="Date, station, operator and route dimensions around a journey-stop fact, a bridge to versioned service alerts, and seven analytical marts" width="860"></a>

[Open full-size diagram](docs/assets/dimensional-model.svg)

The pipeline keeps historical versions of stations, operators and routes so each observation stays linked to the information valid on its operating date. See the [dbt model definitions](models/marts/) or [generate the full lineage](#usage).

<p align="right"><a href="#readme-top">Back to top ↑</a></p>

## Data Sources

The [Open Data Platform Mobility Switzerland](https://opentransportdata.swiss/) publishes Swiss transport data through Business office SKI.

| Source | Used for |
| --- | --- |
| [Actual Data v2](https://data.opentransportdata.swiss/en/dataset/ist-daten-v2) | Reported railway stop observations |
| [GTFS timetable](https://data.opentransportdata.swiss/en/dataset/timetable-2026-gtfs2020) | Scheduled trips, stops and operating dates |
| [GTFS Service Alerts](https://data.opentransportdata.swiss/en/dataset/gtfs-sa) | Official binary snapshots of reported disruptions |
| [GTFS route types](https://gtfs.org/documentation/schedule/reference/#routestxt) · [Extended route types](https://developers.google.com/transit/gtfs/reference/extended-route-types) | Reference codes for railway scope and alert classification |

## Business Metrics

The models cover arrival and departure punctuality, delay and lateness, delay changes at stations and between stops, eligible journey timelines, and performance associated with Service Alerts. Alert overlaps describe associations, not causes.

This project measures eligible stop observations, so its figures differ from [official SBB punctuality](https://reporting.sbb.ch/en/punctuality). See the [methodology](docs/methodology.md), [metric catalogue](models/marts/analytics/_analytics.yml) and [reference SQL](analyses/sbb_reference_metrics.sql).

## Getting Started

These steps reproduce the public engineering pipeline. They do not run the dashboard, whose code is private; use the [live dashboard](https://swiss-rail.lpanalytics.ca) instead.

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

3. Create a virtual environment and install the dependencies.

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

4. Copy the environment template.

   ```bash
   cp .env.example .env
   ```

5. Replace the token placeholders in `.env`. Keep this file private.

   ```dotenv
   CKAN_API_TOKEN=YOUR_API_KEY

   GTFSSA_API_TOKEN=YOUR_API_KEY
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

Close other DuckDB connections before loading or building.

1. Load observations and the timetable. Both loaders default to the previous seven completed Europe/Zurich dates; add `--days 2` to both for a quicker first run.

   ```bash
   python ingestion/ingest_actuals.py
   python ingestion/ingest_gtfs.py
   ```

2. Collect and load Service Alerts.

   ```bash
   python ingestion/collect_service_alerts.py --binary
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

The [reproduction guide](docs/reproduction.md) covers expected results, offline tests and replay, custom paths and platform notes.

<p align="right"><a href="#readme-top">Back to top ↑</a></p>

## Data Quality

The project retains unmatched observations and is covered by **102 dbt data tests** and offline fixtures. Each aggregate metric needs at least **60% coverage** of its own filtered population; below that, only that figure is withheld. See [coverage and publication](docs/methodology.md#coverage-and-publication).

## Licence and Attribution

- Transport data: **Source: [opentransportdata.swiss](https://opentransportdata.swiss/)** (Open Data Platform Mobility Switzerland / Business office SKI), under its [terms of use](https://opentransportdata.swiss/en/terms-of-use/).
- Dashboard map: [swisstopo](https://www.swisstopo.admin.ch/en/terms-of-use-free-geodata-and-geoservices) swissBOUNDARIES3D (© swisstopo), [Federal Office of Transport](https://opendata.swiss/terms-of-use/#terms_by) railway network and [Natural Earth](https://www.naturalearthdata.com/about/terms-of-use/).
- The [route-type seed](seeds/gtfs_route_types.csv) adapts labels from [Google’s Extended GTFS Route Types](https://developers.google.com/transit/gtfs/reference/extended-route-types) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) and adds project-specific flags.
- The original code and documentation in this repository are released under the [MIT License](LICENSE). It does **not** cover third-party data, the route-type labels, any third-party name or trademark, or the private dashboard repository.

Analysis and development: Lorelie Pratte.

Independent portfolio project, not affiliated with or endorsed by SBB or any transport operator. Figures are not official.

<p align="right"><a href="#readme-top">Back to top ↑</a></p>
