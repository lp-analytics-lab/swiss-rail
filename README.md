<a id="readme-top"></a>

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/swiss-rail-banner-dark.svg">
    <img src="docs/assets/swiss-rail-banner-light.png" alt="Swiss Rail Analytics banner with a red train, a station clock and a four-minute delay sign" width="860">
  </picture>

  <h3><a href="https://swiss-rail.lpanalytics.ca">Open the live dashboard → swiss-rail.lpanalytics.ca</a></h3>

  <p>
    <a href="#dashboard">Dashboard</a> ·
    <a href="#architecture">Architecture</a> ·
    <a href="#data-model">Data model</a> ·
    <a href="#metrics">Metrics</a> ·
    <a href="#engineering-decisions">Design decisions</a> ·
    <a href="#run-it-yourself">Run it yourself</a>
  </p>
</div>

[![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?style=flat-square&logo=duckdb&logoColor=black)](https://duckdb.org/)
[![dbt Core](https://img.shields.io/badge/dbt_Core-C3462D?style=flat-square)](https://www.getdbt.com/)
[![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-2088FF?style=flat-square&logo=githubactions&logoColor=white)](https://github.com/features/actions)
[![Cloudflare](https://img.shields.io/badge/Cloudflare-F38020?style=flat-square&logo=cloudflare&logoColor=white)](https://www.cloudflare.com/)
[![React](https://img.shields.io/badge/React-20232A?style=flat-square&logo=react&logoColor=61DAFB)](https://react.dev/)

## Overview

Swiss Rail Analytics turns Swiss public transport open data into a daily-refreshed view of how trains ran over the last seven days. It answers practical questions:

- Which stations, cantons, operators and lines were least punctual, and at what hours?
- Where does a journey gain delay, and where does it recover it?
- Which train observations overlap with a reported disruption?
- How complete is the data behind each figure?

One week is roughly 1.26 million railway stop observations. Analysis and development by Lorelie Pratte.

> Swiss Rail is an independent data engineering and analytics portfolio project. It is not affiliated with, sponsored by, or endorsed by SBB or any public transport operator. Its figures are its own analysis, not official railway performance reporting.

**About this repository.** It holds the data engineering: ingestion, the DuckDB warehouse, dbt models, business rules and tests. The dashboard and production orchestration live in a separate private repository. Everything described under [Run it yourself](#run-it-yourself) works from this repository alone.

## Dashboard

**Network overview:** headline reliability, station map, daily trend, delay added and recovered, hour-of-day fingerprint and canton ranking.

![Network overview with punctuality figures, a map of stations coloured by delay, daily trend, delay change, hourly heatmap and canton ranking](docs/assets/screenshots/network.jpg)

<details>
<summary><b>Journey explorer</b>: follow delay stop by stop along one train</summary>

![Journey explorer showing trains from Bern to Zurich and the delay progression of one journey with associated alerts](docs/assets/screenshots/journey-explorer.jpg)
</details>

<details>
<summary><b>Station explorer</b>: one station's punctuality, delay change and hourly pattern</summary>

![Station explorer for Bern with summary figures, daily punctuality, delay change, hourly heatmap and alerts](docs/assets/screenshots/station-explorer.jpg)
</details>

<details>
<summary><b>Service alerts</b>: reported disruptions and the trains matched to them</summary>

![Service alerts view with one alert expanded and the list of associated train journeys](docs/assets/screenshots/service-alerts.jpg)
</details>

Screenshots show the operating week of 1 to 7 December 2026.

## Skills demonstrated

| Area | In this project |
| --- | --- |
| Ingestion | Python loaders for CKAN file resources and a binary GTFS-Realtime API, with validation and replay |
| Warehouse and modelling | SQL on DuckDB; dbt staging, intermediate, dimension, fact, bridge and mart layers |
| Data quality | dbt tests, offline fixtures, reconciliation before publication, coverage-aware metrics |
| Pipelines and CI/CD | GitHub Actions with test gates, preview checks, rollback and a Cloudflare cron scheduler |
| Cloud | Private object storage for state, static hosting, free-tier cost control |
| BI | Interactive React dashboard over additive, pre-aggregated exports |
| LLM integration | Constrained OpenAI prompting, output validation and a fail-closed spending ledger (currently switched off) |

## Architecture

<a href="docs/assets/pipeline.svg"><img src="docs/assets/pipeline.svg" alt="A Cloudflare Worker starts GitHub Actions, which collects alerts, builds the warehouse with Python, DuckDB and dbt, keeps state in R2 and publishes a static dashboard to Cloudflare Pages" width="860"></a>

## Data sources

All transport data comes from the [Open Data Platform Mobility Switzerland](https://opentransportdata.swiss/).

| Source | Used for | Ingestion |
| --- | --- | --- |
| [Actual Data v2](https://data.opentransportdata.swiss/en/dataset/ist-daten-v2) | Reported railway stop observations | Daily files for seven completed Europe/Zurich dates; unchanged files are reused |
| [GTFS timetable](https://data.opentransportdata.swiss/en/dataset/timetable-2026-gtfs2020) | Scheduled trips, stops and operating dates | The editions that apply to the window, across annual timetable changes |
| [GTFS Service Alerts](https://data.opentransportdata.swiss/en/dataset/gtfs-sa) | Reported disruptions | Official binary snapshots, ten times a day in production, stored unchanged |

A [route-type seed](seeds/gtfs_route_types.csv) defines railway scope.

## Data model

<a href="docs/assets/dimensional-model.svg"><img src="docs/assets/dimensional-model.svg" alt="Date, station, operator and route dimensions around a journey-stop fact, with a bridge to versioned service alerts" width="860"></a>

- **Grain:** one row per reported railway stop observation. Unmatched rows are kept, not dropped.
- **History:** stations, operators and routes are versioned, so each observation links to what was valid on its operating date.
- **Alerts:** a bridge links observations to alert *versions*, because one train can overlap several disruptions.
- **Marts:** additive numerators and denominators, so rates are computed after filtering and never averaged.

## Metrics

| Metric | Definition |
| --- | --- |
| Punctuality | Share of valid arrivals (or departures) less than 3 minutes behind schedule |
| Delay bands | 3 to under 5 minutes, 5 to under 15, and 15 or more |
| Delay added and recovered | Change in delay at a station, or between consecutive observed stops, summed separately by sign |
| Coverage | Valid measurements divided by the opportunities in the same filtered population |

An aggregate is published only when its own coverage is at least **60%**. Below that, only that figure is withheld. Measurements include real, estimated and forecast values, and the source of each is retained. These figures differ from [official SBB punctuality](https://reporting.sbb.ch/en/punctuality), which uses its own population and cancellation rules.

[Full methodology](docs/methodology.md) · [Metric catalogue](models/marts/analytics/_analytics.yml) · [Reference SQL](analyses/sbb_reference_metrics.sql)

## Data quality

- **39 models and 102 dbt data tests** covering grain, historical consistency, alert matching and mart reconciliation.
- **Offline fixtures** for ingestion, dimension history and the annual timetable change.
- **Before publication**, production reconciles the dashboard exports with the marts and runs browser checks on a preview deployment.
- **Visible limits:** the dashboard has its own Data Quality view for freshness, completeness, provenance and match rates.

## Production deployment

A Cloudflare Worker starts private GitHub Actions workflows. The daily run restores the previous state and verifies its checksums, ingests, runs `dbt build`, exports, verifies, builds the site, scans it for secrets, checks a preview and only then publishes. A failed run leaves the last good version live, and the previous generation is kept for rollback.

## Rail Insights and AI

Each view has a short written insight. **The text on the live site today is deterministic:** every number and sentence is calculated from the data by code, and no language model is called.

An optional layer can have an OpenAI model phrase the findings. It is **implemented but switched off**:

- The model never calculates. It picks one verified finding and arranges pre-built clauses and neutral connectors.
- Output that adds a word, figure or causal claim outside that contract is rejected, and the deterministic sentence is used.
- Each request is reserved against a monthly ledger with a hard cutoff before it is sent.
- Generation runs offline in the pipeline. The browser has no path to a model.

In benchmarking, model wording did not add analytical value over the deterministic sentences, so it stays optional.

## Engineering decisions

| Challenge | Decision |
| --- | --- |
| An alert's active period says when a disruption applies, not which version of the text was published then | Version validity comes from observed sightings |
| The provider reserves the JSON alert feed for testing, and the binary feed carries a Swiss trip identifier used in matching | A small standard-library decoder that reproduces the JSON structure and fails on unknown fields instead of dropping them |
| Joins can silently multiply or lose observations | Uniqueness is tested at the grain consumers use, with tests that do not restate the model's joins |
| A catch-all `else` can hide gaps in classification | Classes are defined by explicit evidence |
| Scheduled GitHub Actions runs never fired for this project | A Cloudflare Worker cron dispatches the workflows and retries missed runs |
| A server and database would add cost and upkeep | Static, partitioned JSON aggregated in the browser |

## Run it yourself

You need Git, Python 3.11 or later and two free API tokens from the [API Manager](https://api-manager.opentransportdata.swiss): [CKAN API](https://api-manager.opentransportdata.swiss/portal/catalogue-products/tedp_ckan_api-1) and [GTFS Service Alerts](https://api-manager.opentransportdata.swiss/portal/catalogue-products/tedp_gtfs_sa-1).

```bash
git clone https://github.com/lp-analytics-lab/swiss-rail.git
cd swiss-rail
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env                  # then put your two tokens in .env
cp profiles.yml.example profiles.yml
mkdir -p databases
dbt debug --profiles-dir .            # creates the empty database the loaders expect

python ingestion/ingest_actuals.py --days 2
python ingestion/ingest_gtfs.py --days 2
python ingestion/collect_service_alerts.py --binary
python ingestion/ingest_service_alerts.py

dbt build --profiles-dir .            # expected: PASS=142 ERROR=0
```

A two-day run downloads and builds in a few minutes and uses about 1 GB of disk, plus the virtual environment. Omit `--days` for the full seven days. Expected outputs, offline replay, path overrides and tests are in the [reproduction guide](docs/reproduction.md).

## Limitations

- A seven-day rolling window: no long-term trends or seasonality.
- Source timestamps have no UTC offset, so a pair spanning a daylight saving change can be off by up to one hour.
- Reported precision does not establish measurement accuracy.
- Alert links describe overlap, **not cause**. An unmatched train is not proof of an undisrupted one.
- Collection is periodic, so an alert that appears and disappears between snapshots is not seen.
- Cancellation and service-change records can be incomplete.
- A portfolio project without service-level commitments or external monitoring.

## Data attribution and licence

- Transport data: **Source: [opentransportdata.swiss](https://opentransportdata.swiss/)** (Open Data Platform Mobility Switzerland), under its [terms of use](https://opentransportdata.swiss/en/terms-of-use/). The analyses here are processed results published by the author, not by the data provider.
- Dashboard map: [swisstopo](https://www.swisstopo.admin.ch/en/terms-of-use-free-geodata-and-geoservices) swissBOUNDARIES3D (© swisstopo), [Federal Office of Transport](https://opendata.swiss/terms-of-use/#terms_by) railway network and [Natural Earth](https://www.naturalearthdata.com/about/terms-of-use/) (public domain).
- The [route-type seed](seeds/gtfs_route_types.csv) adapts labels from [Google's Extended GTFS Route Types](https://developers.google.com/transit/gtfs/reference/extended-route-types) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) and adds project-specific flags.
- Banner artwork was generated with an AI image tool for this project and then edited.
- The original code and documentation in this repository are released under the [MIT License](LICENSE). That licence does **not** cover third-party data (including data shown in the screenshots), the route-type labels above, or any third-party name, trademark or other material; each stays under its owner's terms. The dashboard repository is private and not covered.

Data providers give no warranty of accuracy or completeness and do not endorse this project.

<p align="right"><a href="#readme-top">Back to top ↑</a></p>
