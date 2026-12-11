
"""Rolling seven-day GTFS Static full-refresh ingestion pipeline.

Project
-------
SBB Swiss Rail Analytics

Source
------
Swiss Open Transport Data
https://data.opentransportdata.swiss/en/dataset/timetable-2026-gtfs2020

Purpose
-------
Maintain the GTFS timetable snapshots required to analyse the
previous seven completed calendar days.

Refresh strategy
----------------
- Dynamically calculate the rolling analysis window.
- Discover historical GTFS archives through the CKAN API.
- Include a baseline timetable snapshot when necessary.
- Reuse valid local ZIP archives.
- Fully replace the GTFS raw tables during every refresh.
- Preserve the previous database state if ingestion fails.
- Remove outdated ZIP archives after successful ingestion.
- Do not accumulate historical data across refreshes.

Execution
---------
Complete rolling refresh:
    python ingestion/ingest_gtfs.py

Custom analysis window:
    python ingestion/ingest_gtfs.py --days 14

Download only:
    python ingestion/ingest_gtfs.py --download-only

Load previously discovered local archives:
    python ingestion/ingest_gtfs.py --load-only
"""

from rail_scope import prepare_scope, scope_filter

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import shutil
import tempfile
import zipfile

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse
from zoneinfo import ZoneInfo

import duckdb
import requests

from dotenv import load_dotenv


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")

API_TOKEN = os.getenv("CKAN_API_TOKEN")

CKAN_API_URL = "https://api.opentransportdata.swiss/ckan-api"
DATASET_ID = os.getenv("SBB_GTFS_DATASET_ID")
ANNUAL_DATASET_PATTERN = re.compile(r"timetable-(\d{4})-gtfs2020")

USER_AGENT = "SBB-Swiss-Rail-Analytics/1.0"

TIME_ZONE = ZoneInfo("Europe/Zurich")

DEFAULT_LOOKBACK_DAYS = 7

DATABASE_PATH = Path(
    os.getenv(
        "SBB_DATABASE_PATH",
        str(PROJECT_ROOT / "databases" / "dev.duckdb"),
    )
).expanduser().resolve()

DATA_PATH = Path(
    os.getenv(
        "SBB_DATA_PATH",
        str(PROJECT_ROOT / "data"),
    )
).expanduser().resolve()

RAW_DATA_PATH = DATA_PATH / "raw" / "gtfs"

# Local resource metadata supports offline database loading.
RESOURCE_CACHE_PATH = RAW_DATA_PATH / "gtfs_resources.json"

MEMORY_LIMIT = "2GB"
THREADS = 2
CHUNK_SIZE = 1024 * 1024

# Match GTFS archives and extract their snapshot dates.
# Example: GTFS_FP2026_20261125.zip
ARCHIVE_PATTERN = re.compile(
    r"^GTFS_FP(\d{4})_(\d{8}|\d{4}-\d{2}-\d{2})\.zip$",
    re.IGNORECASE,
)


# ============================================================
# 2. GTFS SOURCE CONFIGURATION
# ============================================================

GTFS_FILES = {
    "routes.txt": "raw_gtfs_routes",
    "trips.txt": "raw_gtfs_trips",
    "stops.txt": "raw_gtfs_stops",
    "calendar.txt": "raw_gtfs_calendar",
    "calendar_dates.txt": "raw_gtfs_calendar_dates",
    "stop_times.txt": "raw_gtfs_stop_times",
}

# GTFS Schedule keys are unique within a resource. SJYID is deliberately
# absent here because multiple generated trip IDs can share one SJYID.
GTFS_SOURCE_KEYS = {
    "routes.txt": ("route_id",),
    "trips.txt": ("trip_id",),
    "stops.txt": ("stop_id",),
    "calendar.txt": ("service_id",),
    "calendar_dates.txt": ("service_id", """try_strptime(trim("date"), '%Y%m%d')"""),
    "stop_times.txt": ("trip_id", "try_cast(trim(stop_sequence) as integer)"),
}

# Only retain the columns required for stop identification
# and planned journey sequencing.
STOP_TIMES_COLUMNS = (
    "trip_id",
    "stop_id",
    "stop_sequence",
)

EXPECTED_COLUMNS = {
    "routes.txt": (
        "route_id",
        "agency_id",
        "route_short_name",
        "route_long_name",
        "route_desc",
        "route_type",
    ),
    "trips.txt": (
        "route_id",
        "service_id",
        "trip_id",
        "trip_headsign",
        "trip_short_name",
        "direction_id",
        "block_id",
        "original_trip_id",
        "hints",
    ),
    "stops.txt": (
        "stop_id",
        "stop_name",
        "stop_lat",
        "stop_lon",
        "location_type",
        "parent_station",
        "platform_code",
        "original_stop_id",
        "didok",
    ),
    "calendar.txt": (
        "service_id",
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
        "start_date",
        "end_date",
    ),
    "calendar_dates.txt": (
        "service_id",
        "date",
        "exception_type",
    ),
    "stop_times.txt": STOP_TIMES_COLUMNS,
}


# ============================================================
# 3. LOGGING CONFIGURATION
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# 4. COMMAND-LINE ARGUMENTS
# ============================================================

def parse_arguments() -> argparse.Namespace:
    """Parse and validate pipeline execution arguments."""

    parser = argparse.ArgumentParser(
        description="Rolling GTFS full-refresh pipeline."
    )

    parser.add_argument(
        "--days",
        type=int,
        default=DEFAULT_LOOKBACK_DAYS,
        help="Number of completed calendar days to analyse.",
    )

    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        help="Last completed operating date for a pinned offline replay (YYYY-MM-DD).",
    )

    execution_mode = parser.add_mutually_exclusive_group()

    execution_mode.add_argument(
        "--download-only",
        action="store_true",
        help="Discover and download archives without loading DuckDB.",
    )

    execution_mode.add_argument(
        "--load-only",
        action="store_true",
        help="Load local archives using cached resource metadata.",
    )

    arguments = parser.parse_args()

    if arguments.days < 1:
        parser.error("--days must be greater than zero.")

    if arguments.end_date is not None:
        if not arguments.load_only:
            parser.error("--end-date requires --load-only.")
        if arguments.end_date >= datetime.now(TIME_ZONE).date():
            parser.error("--end-date must be a completed Zurich operating date.")

    return arguments


# ============================================================
# 5. ROLLING ANALYSIS WINDOW
# ============================================================

def calculate_analysis_window(
    lookback_days: int,
) -> tuple[date, date]:
    """Calculate the previous completed Swiss calendar days.

    Today is excluded because its operational data may
    still be incomplete.

    Returns:
        Inclusive analysis start and end dates.
    """

    today = datetime.now(TIME_ZONE).date()

    start_date = today - timedelta(days=lookback_days)

    end_date = today - timedelta(days=1)

    return start_date, end_date


# ============================================================
# 6. DYNAMIC RESOURCE DISCOVERY
# ============================================================

def ckan(action: str, params: dict) -> Any:
    if not API_TOKEN:
        raise RuntimeError("CKAN_API_TOKEN is missing.")
    response = requests.get(
        f"{CKAN_API_URL}/{action}",
        params=params,
        headers={"Authorization": f"Bearer {API_TOKEN}", "User-Agent": USER_AGENT},
        timeout=60,
    )
    response.raise_for_status()
    payload = response.json()
    if not payload.get("success"):
        raise RuntimeError(f"CKAN {action} failed.")
    return payload["result"]


def discover_gtfs_resources(start_date: date, end_date: date) -> list[dict[str, Any]]:
    """Discover published SKI annual feeds and their eligible resource metadata."""
    cutoff = datetime.now(TIME_ZONE)
    dataset_ids = [DATASET_ID] if DATASET_ID else [
        name for name in ckan("package_list", {}) if ANNUAL_DATASET_PATTERN.fullmatch(name)
    ]
    resources = []
    periods = {}
    for dataset_id in sorted(set(dataset_ids)):
        match = ANNUAL_DATASET_PATTERN.fullmatch(dataset_id)
        if not match:
            raise ValueError(f"Unsupported annual GTFS dataset: {dataset_id}")
        package = ckan("package_show", {"id": dataset_id})
        if package.get("name") != dataset_id or package.get("organization", {}).get("name") != "oevch":
            raise ValueError(f"Unexpected GTFS dataset or publisher: {dataset_id}")
        periods_for_package = package.get("temporals") or []
        if len(periods_for_package) != 1:
            raise ValueError(f"Expected one annual validity period in {dataset_id}")
        period = periods_for_package[0]
        annual_start = date.fromisoformat(period["start_date"][:10])
        annual_end = date.fromisoformat(period["end_date"][:10])
        if annual_end < annual_start:
            raise ValueError(f"Invalid annual GTFS validity for {dataset_id}")
        if annual_end < start_date or annual_start > end_date:
            continue
        periods[dataset_id] = (annual_start, annual_end)
        for resource in package["resources"]:
            url = resource.get("url", "")
            filename = Path(unquote(urlparse(url).path)).name
            archive = ARCHIVE_PATTERN.fullmatch(filename)
            if not archive:
                continue
            if archive[1] != match[1]:
                raise ValueError(f"Archive timetable year differs from {dataset_id}: {filename}")
            vintage = datetime.strptime(archive[2].replace("-", ""), "%Y%m%d").date()
            if vintage > end_date:
                continue
            published = datetime.fromisoformat(resource["issued"])
            if published.tzinfo is None:
                raise ValueError(f"Missing publication timezone for {filename}")
            if published > cutoff:
                continue
            size = int(resource["size"])
            if size <= 0:
                raise ValueError(f"Invalid source file size for {filename}")
            resources.append({
                "dataset_id": dataset_id,
                "annual_start": annual_start.isoformat(),
                "annual_end": annual_end.isoformat(),
                "snapshot_date": vintage.isoformat(),
                "published_at": published.isoformat(),
                "discovered_at": cutoff.isoformat(),
                "resource_id": resource["id"],
                "filename": filename.upper().replace(".ZIP", ".zip"),
                "url": url,
                "size": size,
            })
    # Include periods with no published resources when detecting overlap.
    for offset in range((end_date - start_date).days + 1):
        day = start_date + timedelta(days=offset)
        active = [key for key, (first, last) in periods.items() if first <= day <= last]
        if len(active) != 1:
            raise ValueError(f"Expected one annual GTFS dataset for {day}, found {active}")
    return resources


# ============================================================
# 7. LOCAL RESOURCE METADATA
# ============================================================

def save_resource_cache(
    resources: list[dict[str, Any]],
) -> None:
    """Save resource metadata for subsequent offline loading."""

    RAW_DATA_PATH.mkdir(parents=True, exist_ok=True)

    temporary_path = RESOURCE_CACHE_PATH.with_suffix(".json.part")

    temporary_path.write_text(
        json.dumps(
            resources,
            indent=2,
        ),
        encoding="utf-8",
    )

    temporary_path.replace(RESOURCE_CACHE_PATH)


def read_resource_cache() -> list[dict[str, Any]]:
    """Read previously discovered GTFS resource metadata."""

    if not RESOURCE_CACHE_PATH.is_file():
        raise FileNotFoundError(
            "Resource metadata cache is missing. "
            "Run the complete pipeline or --download-only first."
        )

    resources = json.loads(RESOURCE_CACHE_PATH.read_text(encoding="utf-8"))
    if any("annual_start" not in resource or "sha256" not in resource for resource in resources):
        raise ValueError("GTFS cache lacks verified annual metadata. Run online discovery first.")
    return resources


# ============================================================
# 8. ROLLING SNAPSHOT SELECTION
# ============================================================

def select_required_snapshots(
    resources: list[dict[str, Any]], start_date: date, end_date: date,
) -> list[dict[str, Any]]:
    """Keep the union of the newest applicable vintages for the operating days."""
    selected = {}
    for offset in range((end_date - start_date).days + 1):
        day = (start_date + timedelta(days=offset)).isoformat()
        applicable = [r for r in resources if r["annual_start"] <= day <= r["annual_end"]]
        datasets = {r["dataset_id"] for r in applicable}
        if len(datasets) != 1:
            raise ValueError(f"Expected one annual GTFS dataset for {day}, found {sorted(datasets)}")
        eligible = [r for r in applicable if r["snapshot_date"] <= day]
        if not eligible:
            raise ValueError(f"No published GTFS snapshot covers {day} in {next(iter(datasets))}")
        vintage = max(r["snapshot_date"] for r in eligible)
        newest = [r for r in eligible if r["snapshot_date"] == vintage]
        if len(newest) != 1:
            raise ValueError(f"Ambiguous GTFS snapshot for {day}: {vintage}")
        resource = newest[0]
        key = resource["resource_id"]
        if selected.get(key, resource) != resource:
            raise ValueError(f"GTFS resource identity is inconsistent for {day}")
        selected[key] = resource
    result = list(selected.values())
    if len({r["filename"] for r in result}) != len(result):
        raise ValueError("Selected archive filenames collide.")
    return result


def verify_archive(path: Path, resource: dict[str, Any]) -> None:
    """Check that the archive covers its annual edition and pin its content."""
    with path.open("rb") as handle:
        checksum = hashlib.file_digest(handle, "sha256").hexdigest()
    if resource.get("sha256", checksum) != checksum:
        raise RuntimeError(f"GTFS archive checksum changed: {path.name}")
    with zipfile.ZipFile(path) as archive:
        with archive.open("feed_info.txt") as member:
            contents = member.read(65537)
    if len(contents) > 65536:
        raise ValueError(f"Unexpected GTFS feed metadata size: {path.name}")
    records = list(csv.DictReader(contents.decode("utf-8-sig").splitlines()))
    if len(records) != 1:
        raise ValueError(f"Expected one GTFS feed metadata record in {path.name}")
    first, last = (
        datetime.strptime(records[0][field], "%Y%m%d").date().isoformat()
        for field in ("feed_start_date", "feed_end_date")
    )
    # SKI can extend an outgoing export across the changeover. The catalogue
    # period still governs which edition is eligible for each operating date.
    annual_start, annual_end = resource["annual_start"], resource["annual_end"]
    if first != annual_start or last < annual_end:
        raise ValueError(
            f"GTFS feed validity disagrees with catalogue: {path.name} "
            f"(feed {first} to {last}; edition {annual_start} to {annual_end})"
        )
    resource["sha256"] = checksum


def verify_archive_metadata(resources: list[dict[str, Any]]) -> None:
    for resource in resources:
        verify_archive(RAW_DATA_PATH / resource["filename"], resource)


# ============================================================
# 9. ARCHIVE VALIDATION AND DOWNLOAD
# ============================================================

def archive_is_valid(
    archive_path: Path,
    expected_size: int,
) -> bool:
    """Perform preliminary ZIP format and size validation."""

    return (
        archive_path.is_file()
        and archive_path.stat().st_size == expected_size
        and zipfile.is_zipfile(archive_path)
    )


def download_gtfs_archive(
    resource: dict[str, Any],
) -> Path:
    """Download a selected archive or reuse a valid local copy.

    Downloads are streamed into temporary .part files.
    Incomplete downloads are never published as valid ZIPs.
    """

    RAW_DATA_PATH.mkdir(parents=True, exist_ok=True)

    archive_path = RAW_DATA_PATH / resource["filename"]

    expected_size = resource["size"]

    if archive_is_valid(archive_path, expected_size):

        logger.info(
            "Reusing existing archive: %s",
            archive_path.name,
        )

        return archive_path

    temporary_path = archive_path.with_suffix(".zip.part")

    logger.info(
        "Downloading %s (%.2f MB)...",
        archive_path.name,
        expected_size / 1_000_000,
    )

    try:

        with requests.get(
            resource["url"],
            headers={"User-Agent": USER_AGENT},
            stream=True,
            timeout=(30, 120),
        ) as response:

            response.raise_for_status()

            with temporary_path.open("wb") as output_file:

                for chunk in response.iter_content(
                    chunk_size=CHUNK_SIZE
                ):
                    if chunk:
                        output_file.write(chunk)

        if not archive_is_valid(
            temporary_path,
            expected_size,
        ):
            raise RuntimeError(
                f"Archive validation failed: {archive_path.name}"
            )

        verify_archive(temporary_path, resource)
        temporary_path.replace(archive_path)

    except Exception:

        temporary_path.unlink(missing_ok=True)

        raise

    logger.info(
        "Download completed: %s",
        archive_path.name,
    )

    return archive_path


def validate_local_archives(
    resources: list[dict[str, Any]],
) -> None:
    """Ensure every selected archive is locally available."""

    for resource in resources:

        archive_path = RAW_DATA_PATH / resource["filename"]

        if not archive_is_valid(
            archive_path,
            resource["size"],
        ):
            raise RuntimeError(
                f"Missing or invalid archive: {archive_path}. "
                "Run the complete pipeline to download it."
            )


# ============================================================
# 10. DUCKDB CONNECTION
# ============================================================

def connect_database() -> duckdb.DuckDBPyConnection:
    """Connect to the existing SBB development database.

    A missing database raises an error rather than silently
    creating a new database at an incorrect location.
    """

    if not DATABASE_PATH.is_file():
        raise FileNotFoundError(
            f"DuckDB database not found: {DATABASE_PATH}"
        )

    connection = duckdb.connect(
        str(DATABASE_PATH),
        config={
            "memory_limit": MEMORY_LIMIT,
            "threads": str(THREADS),
            "preserve_insertion_order": "false",
        },
    )

    logger.info(
        "Connected to DuckDB: %s",
        DATABASE_PATH,
    )

    return connection


# ============================================================
# 11. RAW TABLE INITIALISATION
# ============================================================

def initialise_raw_tables(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    """Replace the GTFS raw tables within a transaction.

    All original source columns are stored as VARCHAR.
    Historical metadata receives explicit data types.

    Existing GTFS records are replaced rather than retained.
    Other database tables, including raw_actuals, are untouched.
    """

    for filename, table_name in GTFS_FILES.items():

        column_definitions = [
            f'"{column}" VARCHAR'
            for column in EXPECTED_COLUMNS[filename]
        ]

        column_definitions.extend([
            "snapshot_date DATE NOT NULL",
            "source_resource_id VARCHAR NOT NULL",
            "ingested_at TIMESTAMPTZ NOT NULL",
        ])

        schema = ",\n".join(column_definitions)

        connection.execute(
            f"""
            CREATE OR REPLACE TABLE {table_name} (
                {schema}
            )
            """
        )

        logger.info(
            "Initialised replacement table: %s",
            table_name,
        )

    # The manifest describes only the current refresh.
    connection.execute("""
        CREATE OR REPLACE TABLE raw_gtfs_snapshots (
            snapshot_date DATE NOT NULL,
            source_resource_id VARCHAR PRIMARY KEY,
            dataset_id VARCHAR NOT NULL,
            annual_start DATE NOT NULL,
            annual_end DATE NOT NULL,
            archive_sha256 VARCHAR NOT NULL,
            published_at TIMESTAMPTZ,
            discovered_at TIMESTAMPTZ,
            archive_name VARCHAR NOT NULL,
            archive_size_bytes BIGINT NOT NULL,
            files_loaded INTEGER NOT NULL,
            total_rows BIGINT NOT NULL,
            analysis_start_date DATE NOT NULL,
            analysis_end_date DATE NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL
        )
    """)


# ============================================================
# 12. TEMPORARY FILE EXTRACTION
# ============================================================

def extract_gtfs_file(
    archive: zipfile.ZipFile,
    filename: str,
    temporary_directory: Path,
) -> Path:
    """Extract one GTFS source file using buffered copying.

    Only one uncompressed file is retained at a time.
    Reading the complete ZIP member also checks its CRC.
    """

    output_path = temporary_directory / filename

    logger.info(
        "Extracting %s...",
        filename,
    )

    with archive.open(filename) as source:

        with output_path.open("wb") as destination:

            shutil.copyfileobj(
                source,
                destination,
                length=CHUNK_SIZE,
            )

    logger.info(
        "Extracted %s (%.2f MB)",
        filename,
        output_path.stat().st_size / 1_000_000,
    )

    return output_path


# ============================================================
# 13. SOURCE SCHEMA VALIDATION
# ============================================================

def validate_source_schema(
    file_path: Path,
    filename: str,
) -> None:
    """Validate source column names before database loading.

    Missing required columns cause the refresh to fail.

    Unexpected columns are rejected for full-source tables.
    Additional stop_times columns are intentionally ignored.
    """

    with file_path.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as source_file:

        source_columns = next(
            csv.reader(source_file),
            [],
        )

    expected_columns = set(
        EXPECTED_COLUMNS[filename]
    )

    actual_columns = set(source_columns)

    missing_columns = (
        expected_columns - actual_columns
    )

    if missing_columns:
        raise RuntimeError(
            f"Missing columns in {filename}: "
            f"{sorted(missing_columns)}"
        )

    if len(source_columns) != len(actual_columns):
        raise RuntimeError(
            f"Duplicate source columns in {filename}."
        )

    if filename != "stop_times.txt":

        unexpected_columns = (
            actual_columns - expected_columns
        )

        if unexpected_columns:
            raise RuntimeError(
                f"Unexpected columns in {filename}: "
                f"{sorted(unexpected_columns)}"
            )

    logger.info(
        "Schema validated: %s",
        filename,
    )


# ============================================================
# 14. GTFS RAW TABLE LOADING
# ============================================================

def load_gtfs_file(
    connection: duckdb.DuckDBPyConnection,
    file_path: Path,
    filename: str,
    table_name: str,
    snapshot_date: date,
    resource_id: str,
) -> int:
    """Load a GTFS CSV file directly into DuckDB.

    DuckDB performs native CSV processing without creating
    a Python or Pandas DataFrame.

    Source identifiers remain VARCHAR. Data type conversion
    and business transformations are delegated to dbt.

    Returns:
        Number of rows loaded for the selected snapshot.
    """

    source_columns = ", ".join(
        f'"{column}"'
        for column in EXPECTED_COLUMNS[filename]
    )

    logger.info(
        "Loading %s...",
        table_name,
    )

    if filename == "calendar.txt":
        prepare_scope(connection, resource_id)

    connection.execute(
        f"""
        INSERT INTO {table_name} BY NAME

        SELECT
            {source_columns},
            CAST(? AS DATE) AS snapshot_date,
            CAST(? AS VARCHAR) AS source_resource_id,
            CURRENT_TIMESTAMP AS ingested_at

        FROM read_csv(
            ?,
            header = true,
            delim = ',',
            all_varchar = true,
            ignore_errors = false
        )
        {scope_filter(filename)}
        """,
        [
            snapshot_date,
            resource_id,
            str(file_path),
        ],
    )

    row_count = connection.execute(
        f"""
        SELECT COUNT(*)
        FROM {table_name}
        WHERE source_resource_id = ?
        """,
        [resource_id],
    ).fetchone()[0]

    # Calendar exception files may legitimately contain
    # no data rows, so they are exempt from this check.
    if row_count == 0 and filename != "calendar_dates.txt":
        raise RuntimeError(
            f"No rows loaded into {table_name}."
        )

    logger.info(
        "Loaded %s | %s | %s rows",
        table_name,
        snapshot_date,
        f"{row_count:,}",
    )

    return row_count


# ============================================================
# 15. INDIVIDUAL SNAPSHOT LOADING
# ============================================================

def load_snapshot(
    connection: duckdb.DuckDBPyConnection,
    resource: dict[str, Any],
    start_date: date,
    end_date: date,
) -> None:
    """Load the six selected GTFS files for one snapshot.

    All snapshots participate in the same full-refresh
    transaction managed by the parent orchestration function.
    """

    snapshot_date = date.fromisoformat(
        resource["snapshot_date"]
    )

    resource_id = resource["resource_id"]

    archive_path = RAW_DATA_PATH / resource["filename"]

    logger.info("=" * 60)
    logger.info(
        "Processing snapshot: %s",
        snapshot_date,
    )
    logger.info("=" * 60)

    total_rows = 0
    files_loaded = 0

    with zipfile.ZipFile(archive_path) as archive:

        missing_files = (
            set(GTFS_FILES) - set(archive.namelist())
        )

        if missing_files:
            raise RuntimeError(
                f"Missing GTFS files: {sorted(missing_files)}"
            )

        with tempfile.TemporaryDirectory(
            prefix="gtfs_",
            dir=RAW_DATA_PATH,
        ) as temporary_directory:

            temporary_path = Path(temporary_directory)

            for filename, table_name in GTFS_FILES.items():

                extracted_file = extract_gtfs_file(
                    archive,
                    filename,
                    temporary_path,
                )

                try:

                    validate_source_schema(
                        extracted_file,
                        filename,
                    )

                    row_count = load_gtfs_file(
                        connection,
                        extracted_file,
                        filename,
                        table_name,
                        snapshot_date,
                        resource_id,
                    )

                    total_rows += row_count
                    files_loaded += 1

                finally:

                    extracted_file.unlink(missing_ok=True)

                    logger.info(
                        "Temporary file removed: %s",
                        filename,
                    )

    connection.execute(
        """
        INSERT INTO raw_gtfs_snapshots (
            snapshot_date,
            source_resource_id,
            dataset_id, annual_start, annual_end, archive_sha256, published_at, discovered_at,
            archive_name,
            archive_size_bytes,
            files_loaded,
            total_rows,
            analysis_start_date,
            analysis_end_date,
            ingested_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        """,
        [
            snapshot_date,
            resource_id,
            resource["dataset_id"], resource["annual_start"], resource["annual_end"], resource["sha256"],
            resource.get("published_at"), resource.get("discovered_at"),
            archive_path.name,
            archive_path.stat().st_size,
            files_loaded,
            total_rows,
            start_date,
            end_date,
        ],
    )

    logger.info(
        "Snapshot loaded | %s | %s files | %s rows",
        snapshot_date,
        files_loaded,
        f"{total_rows:,}",
    )


# ============================================================
# 16. FULL-REFRESH VALIDATION
# ============================================================

def validate_refresh(
    connection: duckdb.DuckDBPyConnection,
    resources: list[dict[str, Any]],
) -> None:
    """Validate replacement tables before committing.

    Checks:
    - Expected snapshot count.
    - Six source files processed per snapshot.
    - Consistency between manifest and raw table row counts.
    - No unexpected resource IDs in the raw tables.
    """

    expected_ids = {
        resource["resource_id"]
        for resource in resources
    }

    manifest = connection.execute("""
        SELECT
            source_resource_id,
            files_loaded,
            total_rows
        FROM raw_gtfs_snapshots
    """).fetchall()

    manifest_ids = {
        row[0]
        for row in manifest
    }

    if manifest_ids != expected_ids:
        raise RuntimeError(
            "Manifest resource IDs do not match selection."
        )

    if any(
        row[1] != len(GTFS_FILES)
        for row in manifest
    ):
        raise RuntimeError(
            "One or more snapshots have incomplete file coverage."
        )

    actual_counts = {
        source_resource_id: 0
        for source_resource_id in expected_ids
    }

    for filename, table_name in GTFS_FILES.items():

        keys = GTFS_SOURCE_KEYS[filename]
        key_projection = ", ".join(keys)
        invalid_key = " OR ".join(f"nullif(trim(cast({key} as varchar)), '') is null" for key in keys)
        if filename == "stop_times.txt":
            invalid_key += " OR NOT regexp_full_match(trim(stop_sequence), '[0-9]+')"
        if connection.execute(f"""
            SELECT 1 FROM {table_name}
            GROUP BY source_resource_id, {key_projection}
            HAVING COUNT(*) > 1 OR bool_or({invalid_key})
            LIMIT 1
        """).fetchone():
            raise RuntimeError(f"Duplicate or invalid resource-scoped source key in {filename}.")

        results = connection.execute(
            f"""
            SELECT
                source_resource_id,
                COUNT(*)
            FROM {table_name}
            GROUP BY source_resource_id
            """
        ).fetchall()

        table_ids = {
            row[0]
            for row in results
        }

        if not table_ids.issubset(expected_ids):
            raise RuntimeError(
                f"Unexpected historical data in {table_name}."
            )

        if (
            filename != "calendar_dates.txt"
            and table_ids != expected_ids
        ):
            raise RuntimeError(
                f"Missing snapshots in {table_name}."
            )

        for source_resource_id, row_count in results:

            actual_counts[source_resource_id] += row_count

    for source_resource_id, _, expected_count in manifest:

        if actual_counts[source_resource_id] != expected_count:
            raise RuntimeError(
                f"Row count mismatch for {source_resource_id}."
            )

    logger.info(
        "Full-refresh validation completed successfully."
    )


# ============================================================
# 17. TRANSACTIONAL FULL REFRESH
# ============================================================

def refresh_database(
    connection: duckdb.DuckDBPyConnection,
    resources: list[dict[str, Any]],
    start_date: date,
    end_date: date,
) -> None:
    """Replace all GTFS tables in one atomic transaction.

    Unlike incremental ingestion, every selected snapshot
    is loaded again during each refresh.

    If any source fails, the entire transaction is rolled
    back and the previous committed database state is retained.
    """

    resources = select_required_snapshots(resources, start_date, end_date)
    verify_archive_metadata(resources)
    actual_dates = {r[0] for r in connection.execute("SELECT DISTINCT strptime(BETRIEBSTAG, '%d.%m.%Y')::DATE FROM raw_actuals").fetchall()}
    expected_dates = {start_date + timedelta(days=i) for i in range((end_date-start_date).days+1)}
    if actual_dates != expected_dates:
        raise RuntimeError("Refresh Actual Data for the same window before GTFS.")
    connection.execute("BEGIN TRANSACTION")

    try:

        initialise_raw_tables(connection)

        for resource in resources:

            load_snapshot(
                connection,
                resource,
                start_date,
                end_date,
            )

        validate_refresh(
            connection,
            resources,
        )

        connection.execute("COMMIT")

    except BaseException:

        connection.execute("ROLLBACK")

        logger.exception(
            "Full refresh failed. Transaction rolled back."
        )

        raise

    logger.info(
        "GTFS full refresh committed successfully."
    )


# ============================================================
# 18. OUTDATED ARCHIVE CLEANUP
# ============================================================

def remove_outdated_archives(
    resources: list[dict[str, Any]],
) -> None:
    """Remove GTFS ZIP archives outside the retained selection.

    Cleanup occurs only after a successful database commit.

    Only recognised GTFS timetable ZIP filenames inside
    the dedicated GTFS directory are eligible for deletion.

    The baseline snapshot is retained when required.
    """

    retained_filenames = {
        resource["filename"]
        for resource in resources
    }

    removed_files = 0
    released_bytes = 0

    for archive_path in RAW_DATA_PATH.iterdir():

        if not archive_path.is_file():
            continue

        if archive_path.is_symlink():
            continue

        if not ARCHIVE_PATTERN.fullmatch(
            archive_path.name
        ):
            continue

        if archive_path.name in retained_filenames:
            continue

        file_size = archive_path.stat().st_size

        try:

            archive_path.unlink()

        except OSError:

            logger.warning(
                "Could not remove outdated archive: %s",
                archive_path.name,
            )

            continue

        removed_files += 1
        released_bytes += file_size

        logger.info(
            "Removed outdated archive: %s",
            archive_path.name,
        )

    logger.info(
        "Archive cleanup | %s files removed | %.2f MB released",
        removed_files,
        released_bytes / 1_000_000,
    )


# ============================================================
# 19. INGESTION SUMMARY
# ============================================================

def print_ingestion_summary(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    """Display the current rolling refresh results."""

    results = connection.execute("""
        SELECT
            snapshot_date,
            files_loaded,
            total_rows
        FROM raw_gtfs_snapshots
        ORDER BY snapshot_date
    """).fetchall()

    logger.info("=" * 60)
    logger.info("GTFS FULL-REFRESH SUMMARY")
    logger.info("=" * 60)

    for snapshot_date, files_loaded, total_rows in results:

        logger.info(
            "%s | %s files | %s rows",
            snapshot_date,
            files_loaded,
            f"{total_rows:,}",
        )

    logger.info(
        "Total retained snapshots: %s",
        len(results),
    )

    logger.info(
        "Total retained rows: %s",
        f"{sum(row[2] for row in results):,}",
    )

    logger.info("=" * 60)
    logger.info("RAW TABLE ROW COUNTS")
    logger.info("=" * 60)

    for table_name in GTFS_FILES.values():

        row_count = connection.execute(
            f"SELECT COUNT(*) FROM {table_name}"
        ).fetchone()[0]

        logger.info(
            "%s | %s rows",
            table_name,
            f"{row_count:,}",
        )


# ============================================================
# 20. MAIN PIPELINE ORCHESTRATION
# ============================================================

def committed_archives() -> dict[str, tuple[str, str | None]]:
    if not DATABASE_PATH.is_file():
        return {}
    with duckdb.connect(str(DATABASE_PATH), read_only=True) as connection:
        has_manifest = connection.execute("""
            select count(*) from information_schema.tables
            where table_schema = 'main' and table_name = 'raw_gtfs_snapshots'
        """).fetchone()[0]
        if not has_manifest:
            return {}
        rows = connection.execute("""
            select archive_name, source_resource_id,
                   json_extract_string(to_json(s), '$.archive_sha256')
            from raw_gtfs_snapshots s
        """).fetchall()
    return {name: (resource_id, checksum) for name, resource_id, checksum in rows}


def recovery_archives_available(
    previous: dict[str, tuple[str, str | None]], selected: list[dict[str, Any]],
) -> bool:
    selected_names = {resource["filename"] for resource in selected}
    for name, (_, checksum) in previous.items():
        if name in selected_names:
            continue
        path = RAW_DATA_PATH / name
        if not checksum or not path.is_file():
            return False
        with path.open("rb") as handle:
            if hashlib.file_digest(handle, "sha256").hexdigest() != checksum:
                return False
    return True


def main() -> None:
    """Execute the rolling GTFS full-refresh pipeline."""

    arguments = parse_arguments()

    start_date, end_date = calculate_analysis_window(arguments.days)
    if arguments.end_date is not None:
        end_date = arguments.end_date
        start_date = end_date - timedelta(days=arguments.days - 1)

    logger.info("=" * 60)
    logger.info("SBB GTFS ROLLING FULL-REFRESH PIPELINE")
    logger.info("=" * 60)

    logger.info(
        "Analysis start date: %s",
        start_date,
    )

    logger.info(
        "Analysis end date: %s",
        end_date,
    )

    logger.info(
        "Lookback period: %s days",
        arguments.days,
    )

    logger.info(
        "Database path: %s",
        DATABASE_PATH,
    )

    logger.info(
        "Raw data path: %s",
        RAW_DATA_PATH,
    )

    # Phase 1: Discover resource metadata.
    if arguments.load_only:

        resources = read_resource_cache()

        logger.warning(
            "Offline mode: using cached resource metadata. "
            "Newly published archives cannot be discovered."
        )

    else:

        resources = discover_gtfs_resources(start_date, end_date)

    # Phase 2: Select the rolling timetable snapshots.
    selected_resources = select_required_snapshots(
        resources,
        start_date,
        end_date,
    )

    # Preserve on-disk inputs referenced by the last committed manifest.
    previous = committed_archives()
    for resource in selected_resources:
        name = resource["filename"]
        if name not in previous:
            continue
        resource_id, checksum = previous[name]
        path = RAW_DATA_PATH / name
        if resource_id != resource["resource_id"] or (
            path.exists() and not archive_is_valid(path, resource["size"])
        ):
            raise RuntimeError(f"Selected resource would replace a committed archive: {name}")
        if checksum:
            if resource.get("sha256", checksum) != checksum:
                raise RuntimeError(f"Cached checksum conflicts with committed archive: {name}")
            resource["sha256"] = checksum

    # Phase 3: Download required archives.
    if not arguments.load_only:

        for resource in selected_resources:

            download_gtfs_archive(resource)

    validate_local_archives(selected_resources)

    if arguments.download_only:

        verify_archive_metadata(selected_resources)
        save_resource_cache(selected_resources)
        logger.info(
            "Download-only mode completed successfully."
        )

        return

    # Phase 4: Replace all GTFS raw tables.
    connection = connect_database()

    try:
        refresh_database(
            connection,
            selected_resources,
            start_date,
            end_date,
        )

        print_ingestion_summary(connection)

    finally:

        connection.close()

        logger.info(
            "DuckDB connection closed."
        )

    # Phase 5: Remove archives no longer required.
    # This is deliberately executed after a successful refresh.
    if arguments.end_date is not None:
        logger.info("Pinned offline replay: preserving cached archives and metadata.")
    else:
        save_resource_cache(selected_resources)
        if recovery_archives_available(previous, selected_resources):
            remove_outdated_archives(selected_resources + [{"filename": name} for name in previous])
        else:
            logger.warning("Skipping GTFS pruning because previous recovery archives could not be verified.")

    logger.info("=" * 60)
    logger.info("GTFS PIPELINE COMPLETED SUCCESSFULLY")
    logger.info("=" * 60)


# ============================================================
# 21. SCRIPT ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        main()

    except Exception:

        logger.exception(
            "GTFS ingestion pipeline failed."
        )

        raise SystemExit(1)
