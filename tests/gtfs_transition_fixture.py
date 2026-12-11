"""Exercise a same-vintage annual cutover in a disposable dbt project."""
from datetime import date, datetime, time, timedelta
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch
from zipfile import ZipFile
from zoneinfo import ZoneInfo

import duckdb

from ingestion_fixtures import actuals, alerts, csv_bytes, gtfs


def main():
    root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="sbb_annual_transition_") as directory:
        project = Path(directory)
        for name in ("models", "macros", "tests", "seeds", "analyses"):
            shutil.copytree(root / name, project / name, ignore=shutil.ignore_patterns("__pycache__"))
        shutil.copy2(root / "dbt_project.yml", project)
        shutil.copy2(root / "profiles.yml.example", project / "profiles.yml")
        (project / "databases").mkdir()
        raw = project / "fixture_input"
        raw.mkdir()
        db = project / "databases/dev.duckdb"
        sjyid = "ch:1:sjyid:100001:fixture"
        zurich = ZoneInfo("Europe/Zurich")

        def archive(year, first, last, label, extended_end=None):
            resource = dict(dataset_id=f"timetable-{year}-gtfs2020", resource_id=f"fixture-{year}",
                            annual_start=first, annual_end=last, snapshot_date="2026-12-05",
                            filename=f"GTFS_FP{year}_20261205.zip")
            start = first.replace("-", "")
            end = (extended_end or last).replace("-", "")
            rows = {
                "routes.txt": [("line", "rail", "IR", label, "", "103")],
                "trips.txt": [("line", "daily", "trip", label, "", "0", "", sjyid, "")],
                "stops.txt": [
                    ("first", label + " origin", "47", "8", "1", "", "", "s1", "8500001"),
                    ("last", label + " terminal", "47.1", "8.1", "1", "", "", "s2", "8500002"),
                ],
                "calendar.txt": [("daily", "1", "1", "1", "1", "1", "1", "1", start, end)],
                "calendar_dates.txt": [],
                "stop_times.txt": [("trip", "first", "1"), ("trip", "last", "2")],
            }
            with ZipFile(raw / resource["filename"], "w") as output:
                output.writestr("feed_info.txt", f"feed_start_date,feed_end_date\n{start},{end}\n")
                for filename, values in rows.items():
                    output.writestr(filename, csv_bytes(gtfs.EXPECTED_COLUMNS[filename], values, ","))
            return resource

        # Both archives have an active trip with the same Swiss journey ID after the cutover.
        old = archive(2026, "2025-12-14", "2026-12-12", "Old", extended_end="2026-12-17")
        new = archive(2027, "2026-12-13", "2027-12-11", "New")

        def run_window(first, last):
            resources = []
            entities = []
            for offset in range((last - first).days + 1):
                day = first + timedelta(days=offset)
                stamp = day.strftime("%d.%m.%Y")
                records = []
                for stop, sloid, stop_day, hour in (
                    ("8500001", "s1", day, "23:50"),
                    ("8500002", "s2", day + timedelta(days=1), "00:10"),
                ):
                    event = f"{stop_day:%d.%m.%Y} {hour}"
                    row = dict(BETRIEBSTAG=stamp, FAHRT_BEZEICHNER=sjyid, PRODUKT_ID="zug",
                               BETREIBER_ID="rail", BETREIBER_NAME="Fixture Railway", LINIEN_TEXT="IR",
                               BPUIC=stop, SLOID=sloid, ANKUNFTSZEIT=event,
                               ABFAHRTSZEIT=event, AN_PROGNOSE=f"{event}:00",
                               AB_PROGNOSE=f"{event}:00", AN_PROGNOSE_STATUS="REAL",
                               AB_PROGNOSE_STATUS="UNEXPECTED" if stop == "8500001" else "GESCHAETZT")
                    if stop == "8500001":
                        row["AN_PROGNOSE_STATUS"] = ""
                    records.append([row.get(column, "") for column in actuals.EXPECTED_COLUMNS])
                filename = f"actuals_{day}.csv"
                (raw / filename).write_bytes(csv_bytes(actuals.EXPECTED_COLUMNS, records, ";"))
                resources.append(dict(operating_date=str(day), filename=filename, resource_id=str(day)))
                start = datetime.combine(day, time(23, 45), zurich)
                end = datetime.combine(day + timedelta(days=1), time(0, 15), zurich)
                for label, trip_id, original_id in (
                    ("primary", sjyid, sjyid),
                    ("secondary", ".ojp-different-edition", sjyid),
                    ("conflict", sjyid, "ch:1:sjyid:100001:other"),
                ):
                    selector = dict(agencyId="rail", routeId="line", directionId=0, stopId="s2",
                                    trip=dict(tripId=trip_id, originalTripId=original_id,
                                              startDate=day.strftime("%Y%m%d"), startTime="23:40:00"))
                    entities.append(dict(id=f"{label}-{day}", alert=dict(
                        informedEntity=[selector, selector],
                        activePeriod=[dict(start=int(start.timestamp()), end=int(end.timestamp()))],
                    )))
            snapshot = raw / "alerts.json"
            snapshot.write_text(json.dumps(dict(header={}, entity=entities)))
            with duckdb.connect(str(db)) as connection, patch.object(actuals, "RAW_DATA_PATH", raw), patch.object(gtfs, "RAW_DATA_PATH", raw):
                actuals.refresh_database(connection, resources)
                gtfs.refresh_database(connection, [old, new], first, last)
                connection.execute(alerts.DDL)
                alerts.load_snapshot(connection, snapshot, datetime.combine(first, time(), zurich))
            result = subprocess.run(
                [sys.executable, "-B", "-c", "from dbt.cli.main import cli; cli()", "build",
                 "--profiles-dir", ".", "--no-use-colors"],
                cwd=project, env=dict(os.environ, DBT_SEND_ANONYMOUS_USAGE_STATS="false"),
                text=True, capture_output=True,
            )
            assert result.returncode == 0, result.stdout + result.stderr
            with duckdb.connect(str(db), read_only=True) as connection:
                observed = connection.execute("""
                    select operating_date, route_long_name, count(*), count(distinct observation_key)
                    from fct_journey_stop_performance group by all order by 1
                """).fetchall()
                assert len(observed) == 7 and all(n == distinct == 2 for _, _, n, distinct in observed), observed
                assert connection.execute("""
                    select arrival_status, departure_status, departure_status_source,
                           count(arrival_delay_seconds), count(departure_delay_seconds)
                    from mart_service_reliability group by 1,2,3 order by 1
                """).fetchall() == [
                    ("FORECAST", "UNRECOGNISED", "UNEXPECTED", 7, 0),
                    ("REAL", "ESTIMATED", "GESCHAETZT", 7, 7),
                ]
                assert connection.execute("""
                    select sum(unrecognised_arrival_status_count), sum(unrecognised_departure_status_count)
                    from mart_data_quality_daily
                """).fetchone() == (0, 7)
                assert all(label == ("Old" if day.day < 13 else "New") for day, label, _, _ in observed)
                assert connection.execute("select count(*) from mart_journey_performance where is_timetable_exact_complete").fetchone() == (7,)
                expected_editions = []
                if first < date(2026, 12, 13):
                    expected_editions.append(("fixture-2026", date(2026, 12, 12)))
                if last >= date(2026, 12, 13):
                    expected_editions.append(("fixture-2027", date(2027, 12, 11)))
                editions = connection.execute("""
                    select source_resource_id, annual_end
                    from raw_gtfs_snapshots order by source_resource_id
                """).fetchall()
                assert editions == expected_editions, editions
                assigned = connection.execute("""
                    select operating_date, source_resource_id
                    from int_gtfs_journey order by operating_date
                """).fetchall()
                assert assigned == [(day, "fixture-2026" if day.day < 13 else "fixture-2027")
                                    for day, _, _, _ in observed]
                associations = connection.execute("""
                    select a.alert_id, f.operating_date, f.stop_id
                    from bridge_service_alert_observation b
                    join dim_service_alert a using (alert_version_id)
                    join fct_journey_stop_performance f using (observation_key)
                    where f.operating_date between ? and ?
                """, [first, last]).fetchall()
                assert sorted(associations) == sorted(
                    (f"{label}-{day}", day, "8500002")
                    for day, _, _, _ in observed for label in ("primary", "secondary")
                ), associations
                stations = connection.execute("""
                    select f.operating_date, s.station_name
                    from fct_journey_stop_performance f join dim_station s using (station_key)
                """).fetchall()
                assert len(stations) == 14
                assert all(name.startswith("Old " if day.day < 13 else "New ")
                           for day, name in stations)
                history = connection.execute("select valid_from, valid_to, route_long_name from dim_route order by valid_from").fetchall()
            print(first, last, next(line.strip() for line in result.stdout.splitlines() if "PASS=" in line), flush=True)
            return history

        old_only = run_window(date(2026, 12, 6), date(2026, 12, 12))
        assert old_only == [(date(2026, 12, 5), None, "Old")]
        mixed = run_window(date(2026, 12, 10), date(2026, 12, 16))
        assert mixed == [(date(2026, 12, 5), date(2026, 12, 13), "Old"),
                         (date(2026, 12, 13), None, "New")]
        assert run_window(date(2026, 12, 13), date(2026, 12, 19)) == mixed
        print("Annual identity, fact grain, dimension history and dated Service Alert matching passed.")


if __name__ == "__main__":
    main()
