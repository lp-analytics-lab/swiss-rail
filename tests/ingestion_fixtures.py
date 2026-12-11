"""Run with the project Python. All writes occur in a temporary directory."""

from contextlib import redirect_stdout
import csv
import datetime as dt
import gzip
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))

# Synthetic cases use mocked HTTP responses and their own directories.
with patch("dotenv.load_dotenv", return_value=False):
    import collect_service_alerts as collector
    import ingest_actuals as actuals
    import ingest_gtfs as gtfs
    import ingest_service_alerts as alerts
from actuals_filter import filter_csv


def csv_bytes(header, rows, delimiter):
    stream = io.StringIO()
    writer = csv.writer(stream, delimiter=delimiter)
    writer.writerow(header)
    writer.writerows(rows)
    return stream.getvalue().encode()


class Response:
    headers = {}

    def __init__(self, payload, interrupted=False):
        self.payload = payload
        self.interrupted = interrupted

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def raise_for_status(self):
        pass

    def read(self):
        return self.payload

    def iter_content(self, **_):
        yield self.payload
        if self.interrupted:
            raise OSError("fixture interrupted transfer")


class IngestionFixtures(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory(prefix="sbb_ingestion_fixture_")
        self.addCleanup(scratch.cleanup)
        self.path = Path(scratch.name)
        self.db = duckdb.connect(config={"threads": 2, "memory_limit": "2GB"})
        self.addCleanup(self.db.close)

    def row(self, date="01.12.2026", product="zug"):
        values = dict(
            BETRIEBSTAG=date,
            FAHRT_BEZEICHNER="journey",
            PRODUKT_ID=product,
            BETREIBER_NAME="Railway fixture",
            BPUIC="8500001",
        )
        return [values.get(col, "") for col in actuals.EXPECTED_COLUMNS]

    def test_actuals_download_load_replay_and_rollback(self):
        resource = {
            "filename": "actuals_2026-12-01.csv",
            "operating_date": "2026-12-01",
            "resource_id": "fixture",
            "url": "https://example.invalid/actuals",
        }
        payload = csv_bytes(
            actuals.EXPECTED_COLUMNS, [self.row(), self.row(product="bus")], ";"
        )
        destination = self.path / resource["filename"]
        with patch.object(actuals, "RAW_DATA_PATH", self.path), patch.object(
            actuals, "API_TOKEN", "fixture"
        ):
            with patch.object(actuals.requests, "get", return_value=Response(payload)):
                updated = actuals.download_actuals_file(resource.copy(), {})
            self.assertEqual(
                (
                    updated["resource_id"],
                    updated["source_rows"],
                    updated["retained_rows"],
                ),
                ("fixture", 2, 1),
            )
            good = destination.read_bytes()
            with patch.object(
                actuals.requests,
                "get",
                return_value=Response(payload, interrupted=True),
            ):
                with self.assertRaises(OSError):
                    actuals.download_actuals_file(resource.copy(), {})
            self.assertEqual(destination.read_bytes(), good)
            self.assertFalse(list(self.path.glob("*.part")))
            bad_source = self.path / "malformed.csv"
            bad_source.write_bytes(b"wrong;header\n")
            with self.assertRaises(ValueError):
                filter_csv(
                    bad_source,
                    self.path / "filtered.part",
                    actuals.EXPECTED_COLUMNS,
                    "2026-12-01",
                )
            self.assertFalse((self.path / "filtered.part").exists())
            for _ in range(2):
                self.assertEqual(
                    actuals.refresh_database(self.db, [updated]), {"2026-12-01": 1}
                )
            self.assertEqual(
                self.db.execute(
                    "select BETRIEBSTAG, BETREIBER_NAME from raw_actuals"
                ).fetchall(),
                [("01.12.2026", "Railway fixture")],
            )
            missing = {"filename": "missing.csv", "operating_date": "2026-12-02"}
            with self.assertRaises(FileNotFoundError):
                actuals.refresh_database(self.db, [updated, missing])
            for invalid in ([], [updated, updated], [updated, dict(missing, operating_date="2026-12-03")]):
                with self.assertRaisesRegex(ValueError, "consecutive, unique"):
                    actuals.refresh_database(self.db, invalid)
            self.assertEqual(
                self.db.execute("select count(*) from raw_actuals").fetchone()[0], 1
            )
            expired = self.path / "actuals_2026-11-24.csv"
            expired.write_bytes(good)
            actuals.remove_outdated_files([updated])
            self.assertFalse(expired.exists())
            self.assertTrue(destination.exists())

    def archive(self, resource, malformed=False, stop_sequences=("1",), feed_bounds=None):
        rows = {
            "routes.txt": [("route", "agency", "IR", "", "", "103")],
            "trips.txt": [
                ("route", "service", "trip", "Fixture", "", "0", "", "journey", "")
            ],
            "stops.txt": [
                ("stop", "Fixture stop", "47", "8", "1", "", "", "sloid", "8500001")
            ],
            "calendar.txt": [
                ("service", "1", "1", "1", "1", "1", "1", "1", resource["annual_start"].replace("-", ""), resource["annual_end"].replace("-", ""))
            ],
            "calendar_dates.txt": [],
            "stop_times.txt": [("trip", "stop", sequence) for sequence in stop_sequences],
        }
        first, last = feed_bounds or (resource["annual_start"], resource["annual_end"])
        with zipfile.ZipFile(self.path / resource["filename"], "w") as archive:
            archive.writestr("feed_info.txt", csv_bytes(
                ("feed_start_date", "feed_end_date"),
                [(first.replace("-", ""), last.replace("-", ""))],
                ",",
            ))
            for name, data in rows.items():
                header = gtfs.EXPECTED_COLUMNS[name]
                if malformed and name == "stop_times.txt":
                    header = ("trip_id", "stop_id", "wrong_sequence")
                archive.writestr(name, csv_bytes(header, data, ","))

    def test_gtfs_archive_extension_and_invalid_edition_bounds(self):
        resource = {
            "annual_start": "2025-12-14",
            "annual_end": "2026-12-12",
            "filename": "GTFS_FP2026_20261210.zip",
            "url": "https://example.invalid/GTFS_FP2026_20261210.zip",
        }
        path = self.path / resource["filename"]
        for first, last, valid in (
            ("2025-12-14", "2026-12-12", True),
            ("2025-12-14", "2026-12-17", True),
            ("2025-12-14", "2026-12-11", False),
            ("2025-12-13", "2026-12-17", False),
            ("2026-12-13", "2027-12-11", False),
            ("2025-12-14", "2025-12-13", False),
        ):
            with self.subTest(first=first, last=last):
                self.archive(resource, feed_bounds=(first, last))
                payload = path.read_bytes()
                path.unlink()
                metadata = dict(resource, size=len(payload))
                with patch.object(gtfs, "RAW_DATA_PATH", self.path), patch.object(
                    gtfs.requests, "get", return_value=Response(payload)
                ):
                    if valid:
                        self.assertEqual(gtfs.download_gtfs_archive(metadata), path)
                        self.assertIn("sha256", metadata)
                        gtfs.verify_archive_metadata([metadata])
                        self.assertEqual(metadata["annual_end"], "2026-12-12")
                        path.unlink()
                    else:
                        with self.assertRaisesRegex(ValueError, "feed validity disagrees"):
                            gtfs.download_gtfs_archive(metadata)
                        self.assertFalse(path.exists())
                        self.assertNotIn("sha256", metadata)
                    self.assertEqual(list(self.path.glob("*.part")), [])

    def test_gtfs_metadata_edition_retention_and_rollback(self):
        old, baseline, current, today = [
            {
                "snapshot_date": date,
                "dataset_id": "timetable-2026-gtfs2020",
                "annual_start": "2025-12-14",
                "annual_end": "2026-12-12",
                "resource_id": f"fixture-{date}",
                "filename": f"GTFS_FP2026_{date.replace('-', '')}.zip",
            }
            for date in ("2026-11-24", "2026-11-25", "2026-11-28", "2026-12-03")
        ]
        start, end = dt.date(2026, 11, 26), dt.date(2026, 12, 2)
        first_actual = self.path / "actuals_fixture.csv"
        rows = [
            self.row((start + dt.timedelta(days=i)).strftime("%d.%m.%Y"))
            for i in range(7)
        ]
        first_actual.write_bytes(csv_bytes(actuals.EXPECTED_COLUMNS, rows, ";"))
        with patch.object(actuals, "RAW_DATA_PATH", self.path), patch.object(
            gtfs, "RAW_DATA_PATH", self.path
        ):
            self.db.execute(
                "create table raw_actuals as select * from read_csv(?, delim=';', all_varchar=true)",
                [str(first_actual)],
            )
            self.assertEqual(
                gtfs.select_required_snapshots(
                    [old, baseline, current, today], start, end
                ),
                [baseline, current],
            )
            for edition in (old, baseline, current):
                self.archive(edition)
            for _ in range(2):
                gtfs.refresh_database(self.db, [baseline, current], start, end)
            expected = [
                (dt.date.fromisoformat(x["snapshot_date"]), x["resource_id"], 6)
                for x in (baseline, current)
            ]
            query = (
                "select snapshot_date,source_resource_id,files_loaded "
                "from raw_gtfs_snapshots order by 1"
            )
            self.assertEqual(self.db.execute(query).fetchall(), expected)
            self.archive(current, malformed=True)
            with self.assertRaisesRegex(RuntimeError, "checksum"):
                gtfs.refresh_database(self.db, [baseline, current], start, end)
            # An unpinned malformed archive must fail inside the load transaction.
            unpinned = {key: value for key, value in current.items() if key != "sha256"}
            with self.assertRaises(RuntimeError):
                gtfs.refresh_database(self.db, [baseline, unpinned], start, end)
            for stop_sequences in (("1", "01"), ("not-a-sequence",)):
                self.archive(current, stop_sequences=stop_sequences)
                unpinned = {key: value for key, value in current.items() if key != "sha256"}
                with self.assertRaisesRegex(RuntimeError, "resource-scoped source key"):
                    gtfs.refresh_database(self.db, [baseline, unpinned], start, end)
                self.assertEqual(self.db.execute(query).fetchall(), expected)
            self.assertEqual(self.db.execute(query).fetchall(), expected)
            self.assertEqual(
                self.db.execute("select count(*) from raw_gtfs_stop_times").fetchone()[
                    0
                ],
                2,
            )
            original = {baseline["filename"]: (baseline["resource_id"], baseline["sha256"])}
            self.assertTrue(gtfs.recovery_archives_available(original, [current]))
            self.assertFalse(gtfs.recovery_archives_available(
                {baseline["filename"]: (baseline["resource_id"], "incorrect")}, [current]
            ))
            gtfs.remove_outdated_archives([baseline, current])
            self.assertFalse((self.path / old["filename"]).exists())
            self.assertTrue((self.path / baseline["filename"]).exists())

    def test_annual_gtfs_discovery_selection_and_incomplete_download(self):
        packages = {}
        for year, first, last in (
            (2026, "2025-12-14", "2026-12-12"),
            (2027, "2026-12-13", "2027-12-11"),
            (2028, "2027-12-12", "2028-12-09"),
        ):
            name = f"timetable-{year}-gtfs2020"
            vintage = "20261209" if year < 2028 else "20271208"
            filename = f"GTFS_FP{year}_{vintage}.zip"
            packages[name] = {
                "name": name, "organization": {"name": "oevch"},
                "temporals": [{"start_date": first, "end_date": last}],
                "resources": [
                    {"url": f"https://example.invalid/{filename}", "id": str(year),
                     "issued": "2025-01-01T09:00:00+01:00", "size": 123},
                ],
            }
        packages["timetable-2026-gtfs2020"]["resources"].append({
            "url": "https://example.invalid/GTFS_FP2026_20261205.zip",
            "id": "old-baseline", "issued": "2025-01-01T09:00:00+01:00", "size": 123,
        })
        packages["timetable-2027-gtfs2020"]["resources"].append({
            "url": "https://example.invalid/GTFS_FP2027_20261216.zip",
            "id": "delayed", "issued": "2099-01-01T09:00:00+01:00", "size": 123,
        })

        def catalogue(action, params):
            if action == "package_list":
                return [*packages, "timetable-draft-gtfs"]
            return packages[params["id"]]

        def select(first, last):
            with patch.object(gtfs, "ckan", side_effect=catalogue), patch.object(gtfs, "DATASET_ID", None):
                resources = gtfs.discover_gtfs_resources(first, last)
                return gtfs.select_required_snapshots(resources, first, last)

        dec = lambda day: dt.date(2026, 12, day)
        before = select(dec(6), dec(12))
        mixed = select(dec(10), dec(16))
        after = select(dec(13), dec(19))
        self.assertEqual([r["resource_id"] for r in before], ["old-baseline", "2026"])
        self.assertEqual([r["resource_id"] for r in mixed], ["2026", "2027"])
        self.assertEqual([r["resource_id"] for r in after], ["2027"])
        self.assertEqual(mixed[0]["snapshot_date"], mixed[1]["snapshot_date"])
        future = select(dt.date(2027, 12, 9), dt.date(2027, 12, 15))
        # No archived 2027 vintage beyond the fixture's pre-season baseline is needed.
        self.assertEqual([r["resource_id"] for r in future], ["2027", "2028"])

        later = packages["timetable-2027-gtfs2020"]
        for invalid_start in ("2026-12-12", "2026-12-14"):
            later["temporals"][0]["start_date"] = invalid_start
            with self.assertRaisesRegex(ValueError, "Expected one annual"):
                select(dec(10), dec(16))
        later["temporals"][0]["start_date"] = "2026-12-13"
        later["resources"][0]["issued"] = "2099-01-01T09:00:00+01:00"
        with self.assertRaisesRegex(ValueError, "Expected one annual|No published"):
            select(dec(10), dec(16))

        with patch.object(gtfs, "RAW_DATA_PATH", self.path), patch.object(
            gtfs.requests, "get", return_value=Response(b"partial")
        ):
            with self.assertRaisesRegex(RuntimeError, "Archive validation failed"):
                gtfs.download_gtfs_archive(mixed[1])
        self.assertFalse((self.path / mixed[1]["filename"]).exists())
        self.assertEqual(list(self.path.glob("*.part")), [])

    def snapshot(self, stamp, entities, header=None):
        path = self.path / f"service_alerts_{stamp:%Y%m%dT%H%M%SZ}.json.gz"
        with gzip.open(path, "wt") as output:
            json.dump(
                {
                    "header": header or {"timestamp": int(stamp.timestamp())},
                    "entity": entities,
                },
                output,
            )
        return path

    def test_collector_and_loader_use_same_data_path(self):
        payload = b'{"header":{},"entity":[{"id":"fixture","alert":{}}]}'
        for mode in ("default", "absolute", "relative"):
            with self.subTest(mode=mode):
                root = (self.path / mode / "project").resolve()
                custom = root.parent / "external"
                data = root / "data" if mode == "default" else custom
                database = root / "fixture.duckdb"
                root.mkdir(parents=True)
                duckdb.connect(str(database)).close()
                output = io.StringIO()
                with patch.dict(os.environ, {"SBB_DATABASE_PATH": str(database)}):
                    os.environ.pop("SBB_DATA_PATH", None)
                    if mode != "default":
                        os.environ["SBB_DATA_PATH"] = (
                            str(custom)
                            if mode == "absolute"
                            else os.path.relpath(custom)
                        )
                    with patch.object(collector, "ROOT", root), patch.object(
                        alerts, "ROOT", root
                    ), patch.object(
                        collector, "get_token", return_value="fixture"
                    ), patch.object(
                        collector, "urlopen", return_value=Response(payload)
                    ), redirect_stdout(
                        output
                    ):
                        collector.collect()
                        alerts.main()

                folder = data / "raw" / "service_alerts"
                files = list(folder.iterdir())
                self.assertEqual(len(files), 1)
                saved = files[0]
                self.assertIsNotNone(alerts.PATTERN.fullmatch(saved.name))
                self.assertEqual(gzip.decompress(saved.read_bytes()), payload)
                reported = (
                    saved.relative_to(root) if mode == "default" else saved.resolve()
                )
                self.assertIn(f"Saved: {reported}\n", output.getvalue())
                if mode != "default":
                    self.assertFalse((root / "data").exists())
                with duckdb.connect(str(database), read_only=True) as loaded:
                    self.assertEqual(
                        loaded.execute(
                            "select source_file, alert_count from raw_sa_snapshots"
                        ).fetchall(),
                        [(saved.name, 1)],
                    )
                    self.assertEqual(
                        loaded.execute(
                            "select count(*) from raw_sa_snapshot_alerts"
                        ).fetchone()[0],
                        1,
                    )

    def test_alert_replay_retention_and_atomic_snapshot(self):
        self.db.execute(alerts.DDL)
        cutoff = dt.datetime(2026, 11, 25, 23, tzinfo=dt.timezone.utc)
        shared = {"id": "shared", "alert": {"effect": "UNKNOWN_EFFECT"}}
        expired = cutoff - dt.timedelta(seconds=1)
        old = self.snapshot(expired, [shared, {"id": "expired", "alert": {}}])
        current = self.snapshot(cutoff, [shared])
        self.assertTrue(alerts.load_snapshot(self.db, old, expired))
        self.assertTrue(alerts.load_snapshot(self.db, current, cutoff))
        self.assertFalse(alerts.load_snapshot(self.db, current, cutoff))
        bad_stamp = cutoff + dt.timedelta(seconds=1)
        bad = self.snapshot(
            bad_stamp, [{"id": "new", "alert": {}}], {"timestamp": "invalid"}
        )
        with self.assertRaises(ValueError):
            alerts.load_snapshot(self.db, bad, bad_stamp)
        self.assertEqual(
            self.db.execute("select alert_id from raw_sa_alerts order by 1").fetchall(),
            [("expired",), ("shared",)],
        )
        self.assertEqual(
            self.db.execute("select count(*) from raw_sa_snapshot_alerts").fetchone()[
                0
            ],
            3,
        )
        alerts.apply_retention(
            self.db,
            [(p, alerts.PATTERN.fullmatch(p.name)) for p in (old, current)],
            cutoff,
        )
        self.assertFalse(old.exists())
        self.assertTrue(current.exists())
        self.assertEqual(
            self.db.execute("select alert_id from raw_sa_alerts").fetchall(),
            [("shared",)],
        )
        self.assertEqual(
            self.db.execute("select alert_count from raw_sa_snapshots").fetchall(),
            [(1,)],
        )
        self.assertEqual(
            self.db.execute("select count(*) from raw_sa_snapshot_alerts").fetchone()[
                0
            ],
            1,
        )


def pb(number, value):
    """Encode one protobuf field: integers as varints, text and nested messages length-delimited."""
    def varint(n):
        out = bytearray()
        while True:
            n, byte = n >> 7, n & 0x7F
            out.append(byte | (0x80 if n else 0))
            if not n:
                return bytes(out)
    if isinstance(value, int):
        return varint(number << 3) + varint(value)
    value = value.encode() if isinstance(value, str) else value
    return varint(number << 3 | 2) + varint(len(value)) + value


class BinaryAlertTests(unittest.TestCase):
    TRIP = pb(1, "trip-1") + pb(2, "08:00:00") + pb(3, "20261201") + pb(7, "ch:1:sjyid:1")
    ALERT = (pb(1, pb(1, 1796000000) + pb(2, 1796003600)) + pb(5, pb(1, "11") + pb(4, TRIP) + pb(6, 0))
             + pb(6, 10) + pb(7, 8) + pb(8, b"") + pb(10, pb(1, pb(1, "Gleisbau") + pb(2, "de"))))
    FEED = pb(1, pb(1, "2.0") + pb(2, 0) + pb(3, 1796000000)) + pb(2, pb(1, "a1") + pb(5, ALERT))

    def test_matches_provider_json_shape(self):
        entity = {"id": "a1", "alert": {
            "activePeriod": [{"start": "1796000000", "end": "1796003600"}],
            "informedEntity": [{"agencyId": "11", "directionId": 0, "trip": {
                "tripId": "trip-1", "startTime": "08:00:00", "startDate": "20261201",
                "originalTripId": "ch:1:sjyid:1"}}],
            "cause": "CONSTRUCTION", "effect": "UNKNOWN_EFFECT", "url": {},
            "headerText": {"translation": [{"text": "Gleisbau", "language": "de"}]}}}
        self.assertEqual(alerts.to_json_feed(self.FEED), {"header": {
            "gtfsRealtimeVersion": "2.0", "incrementality": "FULL_DATASET", "timestamp": "1796000000"},
            "entity": [entity]})

    def test_unknown_or_truncated_content_is_rejected(self):
        for payload in (self.FEED + pb(9, "new"), self.FEED + pb(2, pb(1, "a2") + pb(5, pb(99, 1))),
                        self.FEED + pb(2, pb(1, "a2") + pb(5, pb(6, 99))), self.FEED[:-3], b""):
            with self.assertRaises(ValueError):
                alerts.to_json_feed(payload)

    def test_rejected_snapshot_carries_its_original_bytes(self):
        changed = self.FEED + pb(9, "new")
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict(os.environ, {"SBB_DATA_PATH": directory, "GTFSSA_API_TOKEN": "fixture"}), \
                    patch.object(collector, "urlopen", return_value=Response(changed)):
                with self.assertRaises(ValueError) as caught:
                    collector.collect(binary=True)
            self.assertEqual(caught.exception.payload, changed)
            self.assertIsNotNone(caught.exception.collected.tzinfo)
            self.assertEqual(list(Path(directory).rglob("service_alerts_*")), [])  # never saved as a usable snapshot

    def test_binary_collection_keeps_original_bytes_and_loads(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict(os.environ, {"SBB_DATA_PATH": directory, "GTFSSA_API_TOKEN": "fixture"}), \
                    patch.object(collector, "urlopen", return_value=Response(self.FEED)), redirect_stdout(io.StringIO()):
                path, stamp, feed_time, count = collector.collect(binary=True)
            self.assertEqual((gzip.decompress(path.read_bytes()), feed_time, count), (self.FEED, "1796000000", 1))
            self.assertIsNotNone(alerts.PATTERN.fullmatch(path.name))
            with duckdb.connect() as db, redirect_stdout(io.StringIO()):
                db.execute(alerts.DDL)
                self.assertTrue(alerts.load_snapshot(db, path, stamp))
                self.assertEqual(db.execute("select original_trip_id from raw_sa_informed_entities").fetchone(),
                                 ("ch:1:sjyid:1",))


if __name__ == "__main__":
    unittest.main()
