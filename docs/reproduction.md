# Reproduction guide

Start with the commands in the [README](../README.md#getting-started). This page covers what to expect and the options.

## Prerequisites

| Requirement | Detail |
| --- | --- |
| Git, Python | Python 3.11 or later |
| Network | Downloads from opentransportdata.swiss and PyPI |
| Disk | About 1 GB for a two-day run, plus about 0.5 GB for the virtual environment. More for seven days or two timetable editions |
| API tokens | CKAN API and GTFS Service Alerts, free from the [API Manager](https://api-manager.opentransportdata.swiss). Subscribe to both products |

Only `CKAN_API_TOKEN` and `GTFSSA_API_TOKEN` are required. The two `_HASH` entries in `.env` are optional notes and are not used.

## Expected results

Verified on 8 December 2026 from a fresh clone: macOS 15.6 (Apple silicon), Python 3.11, empty home directory, `--days 2` (6 and 7 December 2026). Download and build took about four minutes after installation; your time depends on the connection.

| Step | Result |
| --- | --- |
| `ingest_actuals.py` | 350,411 railway observations |
| `ingest_gtfs.py` | one timetable edition, about 13 million rows |
| `dbt build` | `PASS=142 WARN=0 ERROR=0` (39 models, 102 data tests, 1 seed) |
| `fct_journey_stop_performance` | 350,411 rows, equal to the loaded observations |
| `mart_journey_performance` | 30,553 journeys |
| `dim_service_alert` | about 1,400 alert versions from one snapshot |

Row counts differ for other dates. The database is `databases/dev.duckdb`. Browse models and lineage with:

```bash
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir .
```

## Offline tests

These use synthetic inputs and disposable databases and need no token:

```bash
python -B tests/ingestion_fixtures.py
python -B tests/dimension_history_fixtures.py
python -B tests/gtfs_transition_fixture.py
```

## Options and behaviour

- **Window:** both loaders default to the previous seven completed Europe/Zurich dates. Use the same `--days` for both.
- **Alert history:** one snapshot gives the alerts published at that moment. Links for earlier operating days are then retrospective. History builds up only if you run the collector repeatedly.
- **Alert format:** without `--binary` the collector stores the JSON feed, which the [provider reserves for testing](https://opentransportdata.swiss/en/cookbook/event-cookbook/gtfs-sa/).
- **Offline replay:** keep the downloaded resource cache and archives, restore Actual Data for the same window and run the loaders with `--load-only --end-date YYYY-MM-DD`.
- **Custom paths:** `SBB_DATA_PATH` and `SBB_DATABASE_PATH`. The alert scripts read them only from the shell environment, while the other two loaders also read `.env`, so export them in the shell. Point `profiles.yml` at the same database.
- **One writer:** close other DuckDB connections before loading or building.
- **Historical dimensions:** do not use `--full-refresh` on a database whose history you want to keep.

## Platform notes

- Verified on macOS (Apple silicon). Production runs the same loaders and models on Ubuntu 24.04 with Python 3.14.
- Windows is untested. Use `.venv\Scripts\activate` and `copy` in place of the Unix commands.

## What is not reproducible from this repository

The dashboard, its exports, the Rail Insights generator and the cloud orchestration are in a private repository. They are not needed for anything above.
