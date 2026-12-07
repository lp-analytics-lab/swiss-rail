
"""
Swiss Rail Analytics — Actual Data ingestion pipeline.

Downloads daily Actual Data v2 resources from Swiss Open Transport
Data and performs a transactional full refresh of the raw_actuals
table in DuckDB.

The default retention window consists of the seven most recent
completed calendar days in the Europe/Zurich time zone.

Execution modes:
    python ingestion/ingest_actuals.py
    python ingestion/ingest_actuals.py --download-only
    python ingestion/ingest_actuals.py --load-only
    python ingestion/ingest_actuals.py --days 7
"""

from actuals_filter import filter_csv

import argparse
import csv
import json
import logging
import os
import re

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
import requests

from dotenv import load_dotenv


# ============================================================
# Configuration
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")

DATABASE_PATH = Path(
    os.getenv(
        "SBB_DATABASE_PATH",
        str(PROJECT_ROOT / "databases" / "dev.duckdb"),
    )
).expanduser()

DATA_PATH = Path(
    os.getenv(
        "SBB_DATA_PATH",
        str(PROJECT_ROOT / "data"),
    )
).expanduser()

RAW_DATA_PATH = DATA_PATH / "raw" / "actuals"

RESOURCE_CACHE_PATH = RAW_DATA_PATH / "actuals_resources.json"

API_TOKEN = os.getenv("CKAN_API_TOKEN")

CKAN_API_URL = (
    "https://api.opentransportdata.swiss/ckan-api/package_show"
)

DATASET_ID = "ist-daten-v2"

TABLE_NAME = "raw_actuals"

USER_AGENT = "SBB-Swiss-Rail-Analytics/1.0"

TIME_ZONE = ZoneInfo("Europe/Zurich")

DEFAULT_LOOKBACK_DAYS = 7

CHUNK_SIZE = 100_000

DOWNLOAD_CHUNK_SIZE = 1024 * 1024

MEMORY_LIMIT = "2GB"

THREADS = 2

FILE_PATTERN = re.compile(
    r"^actuals_(\d{4}-\d{2}-\d{2})\.csv$"
)


# ============================================================
# Source schema
# ============================================================

EXPECTED_COLUMNS = [
    "BETRIEBSTAG",
    "FAHRT_BEZEICHNER",
    "BETREIBER_ID",
    "BETREIBER_ABK",
    "BETREIBER_NAME",
    "PRODUKT_ID",
    "LINIEN_ID",
    "LINIEN_TEXT",
    "UMLAUF_ID",
    "VERKEHRSMITTEL_TEXT",
    "ZUSATZFAHRT_TF",
    "FAELLT_AUS_TF",
    "BPUIC",
    "HALTESTELLEN_NAME",
    "ANKUNFTSZEIT",
    "AN_PROGNOSE",
    "AN_PROGNOSE_STATUS",
    "ABFAHRTSZEIT",
    "AB_PROGNOSE",
    "AB_PROGNOSE_STATUS",
    "DURCHFAHRT_TF",
    "SLOID",
]


# ============================================================
# Logging
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# Command-line arguments
# ============================================================

def parse_arguments() -> argparse.Namespace:
    """Parse ingestion execution options."""

    parser = argparse.ArgumentParser(
        description="Actual Data rolling full-refresh pipeline."
    )

    mode = parser.add_mutually_exclusive_group()

    mode.add_argument(
        "--download-only",
        action="store_true",
        help="Download resources without modifying DuckDB.",
    )

    mode.add_argument(
        "--load-only",
        action="store_true",
        help="Load previously downloaded local CSV files.",
    )

    parser.add_argument(
        "--days",
        type=int,
        default=DEFAULT_LOOKBACK_DAYS,
        help="Number of completed calendar days to retain.",
    )
    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        help="Last completed operating date for a pinned offline replay (YYYY-MM-DD).",
    )

    args = parser.parse_args()

    if args.days < 1:
        parser.error("--days must be greater than zero.")
    if args.end_date is not None:
        if not args.load_only:
            parser.error("--end-date requires --load-only.")
        if args.end_date >= datetime.now(TIME_ZONE).date():
            parser.error("--end-date must be a completed Zurich operating date.")

    return args


# ============================================================
# Rolling analysis window
# ============================================================

def calculate_analysis_window(
    lookback_days: int,
) -> tuple[date, date]:
    """Calculate the rolling window, excluding today."""

    today = datetime.now(TIME_ZONE).date()

    start_date = today - timedelta(days=lookback_days)
    end_date = today - timedelta(days=1)

    return start_date, end_date


def required_dates(
    start_date: date,
    end_date: date,
) -> list[str]:
    """Return every required operating date in ISO format."""

    number_of_days = (end_date - start_date).days + 1

    return [
        (start_date + timedelta(days=offset)).isoformat()
        for offset in range(number_of_days)
    ]


# ============================================================
# Authentication
# ============================================================

def build_headers() -> dict[str, str]:
    """Construct authenticated API request headers."""

    if not API_TOKEN:
        raise ValueError(
            "CKAN_API_TOKEN is missing. Check your .env file."
        )

    return {
        "Authorization": f"Bearer {API_TOKEN}",
        "User-Agent": USER_AGENT,
    }


# ============================================================
# Resource discovery
# ============================================================

def discover_actuals_resources(
    dates: list[str],
) -> list[dict[str, Any]]:
    """Discover catalogue resources for all required dates."""

    logger.info(
        "Discovering Actual Data resources from %s...",
        DATASET_ID,
    )

    with requests.get(
        CKAN_API_URL,
        params={"id": DATASET_ID},
        headers=build_headers(),
        timeout=60,
    ) as response:

        response.raise_for_status()
        payload = response.json()

    if not payload.get("success"):
        raise RuntimeError("CKAN resource discovery failed.")

    resources = payload["result"]["resources"]

    resources_by_date = {}

    for resource in resources:

        resource_name = resource.get("name", {})

        english_name = (
            resource_name.get("en")
            if isinstance(resource_name, dict)
            else resource_name
        )

        if not english_name:
            continue

        match = re.match(
            r"(\d{4}-\d{2}-\d{2})",
            english_name,
        )

        if not match:
            continue

        operating_date = match.group(1)

        if operating_date not in dates:
            continue

        if operating_date in resources_by_date:
            raise ValueError(
                f"Multiple resources found for {operating_date}."
            )

        resources_by_date[operating_date] = {
            "operating_date": operating_date,
            "resource_id": resource["id"],
            "filename": f"actuals_{operating_date}.csv",
            "url": resource["url"],
            "last_modified": resource.get("last_modified"),
            "catalogue_size": resource.get("size"),
        }

    missing_dates = [
        day for day in dates
        if day not in resources_by_date
    ]

    if missing_dates:
        raise ValueError(
            "Missing required Actual Data resources: "
            + ", ".join(missing_dates)
        )

    selected_resources = [
        resources_by_date[day]
        for day in dates
    ]

    logger.info(
        "Selected %s required daily resources.",
        len(selected_resources),
    )

    for resource in selected_resources:
        logger.info(
            "Selected resource | %s | %s",
            resource["operating_date"],
            resource["filename"],
        )

    return selected_resources


# ============================================================
# Resource metadata cache
# ============================================================

def read_resource_cache() -> dict[str, Any]:
    """Read previously saved local resource metadata."""

    if not RESOURCE_CACHE_PATH.exists():
        return {}

    with RESOURCE_CACHE_PATH.open(
        "r",
        encoding="utf-8",
    ) as file:

        return json.load(file)


def save_resource_cache(
    resources: list[dict[str, Any]],
    start_date: date,
    end_date: date,
) -> None:
    """Save metadata atomically after successful downloads."""

    payload = {
        "analysis_start_date": start_date.isoformat(),
        "analysis_end_date": end_date.isoformat(),
        "cached_at": datetime.now(TIME_ZONE).isoformat(),
        "resources": resources,
    }

    temporary_path = RESOURCE_CACHE_PATH.with_suffix(
        ".json.part"
    )

    with temporary_path.open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            payload,
            file,
            indent=2,
            ensure_ascii=False,
        )

    temporary_path.replace(RESOURCE_CACHE_PATH)

    logger.info("Resource metadata cache saved.")


# ============================================================
# Source schema validation
# ============================================================

def validate_source_schema(file_path: Path) -> None:
    """Validate the complete Actual Data CSV header."""

    with file_path.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as file:

        reader = csv.reader(file, delimiter=";")
        source_columns = next(reader, None)

    if source_columns is None:
        raise ValueError(
            f"Empty CSV file: {file_path.name}"
        )

    if source_columns != EXPECTED_COLUMNS:
        raise ValueError(
            f"Unexpected source schema in {file_path.name}.\n"
            f"Expected: {EXPECTED_COLUMNS}\n"
            f"Received: {source_columns}"
        )

    logger.info(
        "Schema validated: %s",
        file_path.name,
    )


# ============================================================
# Download and local file management
# ============================================================

def local_file_is_valid(
    file_path: Path,
    resource: dict[str, Any],
) -> bool:
    """Check local file size and expected source schema."""

    if not file_path.is_file():
        return False

    expected_size = resource.get("local_size_bytes")

    if not isinstance(expected_size, int):
        return False

    if expected_size <= 0:
        return False

    if file_path.stat().st_size != expected_size:
        return False

    try:
        validate_source_schema(file_path)
    except (ValueError, UnicodeError, OSError):
        return False

    return True


def resource_is_unchanged(
    current: dict[str, Any],
    cached: dict[str, Any],
) -> bool:
    """Compare available source resource version metadata."""

    version_fields = [
        "resource_id",
        "url",
        "last_modified",
        "catalogue_size",
    ]

    return all(
        current.get(field) == cached.get(field)
        for field in version_fields
    )


def download_actuals_file(
    resource: dict[str, Any],
    cached_resource: dict[str, Any],
) -> dict[str, Any]:
    """Download a daily CSV or reuse a validated local copy."""

    file_path = RAW_DATA_PATH / resource["filename"]

    if (
        resource_is_unchanged(resource, cached_resource)
        and cached_resource.get("railway_only") is True
        and local_file_is_valid(file_path, cached_resource)
    ):
        logger.info(
            "Reusing existing file: %s",
            file_path.name,
        )

        resource.update({k: cached_resource[k] for k in ("source_rows", "retained_rows", "excluded_rows", "railway_only", "local_size_bytes")})

        return resource

    temporary_path = file_path.with_suffix(".csv.part")

    logger.info(
        "Downloading %s...",
        file_path.name,
    )

    downloaded_bytes = 0

    try:
        with requests.get(
            resource["url"],
            headers=build_headers(),
            stream=True,
            timeout=(30, 300),
        ) as response:

            response.raise_for_status()

            with temporary_path.open("wb") as file:

                for chunk in response.iter_content(
                    chunk_size=DOWNLOAD_CHUNK_SIZE
                ):
                    if chunk:
                        file.write(chunk)
                        downloaded_bytes += len(chunk)

            content_length = response.headers.get(
                "Content-Length"
            )

            content_encoding = response.headers.get(
                "Content-Encoding",
                "identity",
            ).lower()

            # Content-Length can only be compared directly
            # when the response body is not encoded.
            if (
                content_length
                and content_encoding == "identity"
                and downloaded_bytes != int(content_length)
            ):
                raise ValueError(
                    f"Incomplete download: {file_path.name}"
                )

        if downloaded_bytes == 0:
            raise ValueError(
                f"Downloaded empty file: {file_path.name}"
            )

        validate_source_schema(temporary_path)

        # Replace the local file only after validation.
        filtered_path = file_path.with_suffix(".rail.part")
        resource.update(filter_csv(temporary_path, filtered_path, EXPECTED_COLUMNS, resource["operating_date"]))
        filtered_path.replace(file_path)
        temporary_path.unlink()

    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise

    resource["local_size_bytes"] = (
        file_path.stat().st_size
    )

    logger.info(
        "Downloaded %s | %.2f MB",
        file_path.name,
        resource["local_size_bytes"] / 1_000_000,
    )

    return resource


def download_required_resources(
    resources: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Download or reuse every selected daily resource."""

    cached_metadata = read_resource_cache()

    cached_resources = {
        resource["operating_date"]: resource
        for resource in cached_metadata.get("resources", [])
    }

    downloaded_resources = []

    for resource in resources:

        cached_resource = cached_resources.get(
            resource["operating_date"],
            {},
        )

        downloaded_resources.append(
            download_actuals_file(
                resource,
                cached_resource,
            )
        )

    return downloaded_resources


def validate_local_resources(
    resources: list[dict[str, Any]],
    dates: list[str],
) -> None:
    """Ensure all required local files are available."""

    actual_dates = [
        resource["operating_date"]
        for resource in resources
    ]

    if sorted(actual_dates) != sorted(dates):
        raise ValueError(
            "Local resources do not match the required "
            "rolling analysis window."
        )

    for resource in resources:

        file_path = RAW_DATA_PATH / resource["filename"]

        if not local_file_is_valid(file_path, resource):
            raise ValueError(
                f"Missing or invalid local file: "
                f"{file_path.name}"
            )

    logger.info(
        "All %s required local files validated.",
        len(resources),
    )


# ============================================================
# Database connection
# ============================================================

def connect_database() -> duckdb.DuckDBPyConnection:
    """Connect to the existing SBB DuckDB database."""

    if not DATABASE_PATH.is_file():
        raise FileNotFoundError(
            f"Expected SBB database not found: "
            f"{DATABASE_PATH}"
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
# Raw table initialisation
# ============================================================

def initialise_raw_table(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    """Create the replacement raw_actuals table."""

    column_definitions = ",\n".join(
        f'"{column}" VARCHAR'
        for column in EXPECTED_COLUMNS
    )

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE {TABLE_NAME} (
            {column_definitions}
        )
        """
    )

    logger.info(
        "Initialised replacement table: %s",
        TABLE_NAME,
    )


# ============================================================
# Daily CSV ingestion
# ============================================================

def load_daily_file(
    connection: duckdb.DuckDBPyConnection,
    resource: dict[str, Any],
) -> int:
    """Load one validated daily CSV into DuckDB in chunks."""

    operating_date = resource["operating_date"]

    file_path = RAW_DATA_PATH / resource["filename"]

    expected_source_date = date.fromisoformat(
        operating_date
    ).strftime("%d.%m.%Y")

    validate_source_schema(file_path)

    logger.info(
        "Loading %s | %s",
        TABLE_NAME,
        operating_date,
    )

    total_rows = 0

    # Preserve original source values and empty strings.
    with pd.read_csv(
        file_path,
        sep=";",
        encoding="utf-8-sig",
        dtype=str,
        keep_default_na=False,
        chunksize=CHUNK_SIZE,
        on_bad_lines="error",
    ) as chunks:

        for chunk in chunks:

            if list(chunk.columns) != EXPECTED_COLUMNS:
                raise ValueError(
                    f"Unexpected schema in {file_path.name}"
                )

            if chunk.empty:
                continue

            actual_dates = set(
                chunk["BETRIEBSTAG"].unique()
            )

            if actual_dates != {expected_source_date}:
                raise ValueError(
                    f"Unexpected operating dates in "
                    f"{file_path.name}: {actual_dates}"
                )

            connection.register("actuals_chunk", chunk)

            try:
                connection.execute(
                    f"""
                    INSERT INTO {TABLE_NAME} BY NAME
                    SELECT *
                    FROM actuals_chunk
                    WHERE lower(trim(PRODUKT_ID)) = 'zug'
                    """
                )

            finally:
                connection.unregister("actuals_chunk")

            total_rows += int(chunk["PRODUKT_ID"].str.strip(" ").str.lower().eq("zug").sum())

    if total_rows == 0:
        raise ValueError(
            f"No records loaded for {operating_date}."
        )

    logger.info(
        "Loaded %s | %s | %s rows",
        TABLE_NAME,
        operating_date,
        f"{total_rows:,}",
    )

    return total_rows


# ============================================================
# Full-refresh validation
# ============================================================

def validate_refresh(
    connection: duckdb.DuckDBPyConnection,
    expected_counts: dict[str, int],
) -> None:
    """Reconcile database dates and counts with loaded files."""

    database_counts = connection.execute(
        f"""
        SELECT
            BETRIEBSTAG,
            COUNT(*) AS row_count
        FROM {TABLE_NAME}
        GROUP BY BETRIEBSTAG
        ORDER BY BETRIEBSTAG
        """
    ).fetchall()

    actual_counts = {
        datetime.strptime(
            source_date,
            "%d.%m.%Y",
        ).date().isoformat(): row_count
        for source_date, row_count in database_counts
    }

    if actual_counts != expected_counts:
        raise ValueError(
            "Full-refresh validation failed.\n"
            f"Expected: {expected_counts}\n"
            f"Actual: {actual_counts}"
        )

    logger.info(
        "Full-refresh validation completed successfully."
    )


# ============================================================
# Transactional database refresh
# ============================================================

def refresh_database(
    connection: duckdb.DuckDBPyConnection,
    resources: list[dict[str, Any]],
) -> dict[str, int]:
    """Replace all Actual Data records in one transaction."""

    dates = sorted(resource["operating_date"] for resource in resources)
    if not dates or dates != required_dates(date.fromisoformat(dates[0]), date.fromisoformat(dates[-1])):
        raise ValueError("Actual Data refresh requires consecutive, unique operating dates.")
    daily_counts = {}

    connection.execute("BEGIN TRANSACTION")

    try:
        initialise_raw_table(connection)

        for resource in resources:

            operating_date = resource["operating_date"]

            daily_counts[operating_date] = load_daily_file(
                connection,
                resource,
            )

        validate_refresh(
            connection,
            daily_counts,
        )

        connection.execute("COMMIT")

    except BaseException:

        connection.execute("ROLLBACK")

        logger.error(
            "Actual Data refresh failed. "
            "Previous committed data preserved."
        )

        raise

    logger.info(
        "Actual Data full refresh committed successfully."
    )

    return daily_counts


# ============================================================
# Retention management
# ============================================================

def remove_outdated_files(
    resources: list[dict[str, Any]],
) -> None:
    """Delete obsolete daily CSVs after successful commit."""

    retained_filenames = {
        resource["filename"]
        for resource in resources
    }

    removed_files = 0
    released_bytes = 0

    for file_path in RAW_DATA_PATH.iterdir():

        if file_path.is_symlink():
            continue

        if not file_path.is_file():
            continue

        if not FILE_PATTERN.fullmatch(file_path.name):
            continue

        if file_path.name in retained_filenames:
            continue

        try:
            file_size = file_path.stat().st_size

            file_path.unlink()

            removed_files += 1
            released_bytes += file_size

            logger.info(
                "Removed outdated file: %s",
                file_path.name,
            )

        except OSError as error:

            logger.warning(
                "Could not remove %s: %s",
                file_path.name,
                error,
            )

    logger.info(
        "File cleanup | %s files removed | %.2f MB released",
        removed_files,
        released_bytes / 1_000_000,
    )


# ============================================================
# Ingestion summary
# ============================================================

def print_ingestion_summary(
    daily_counts: dict[str, int],
    start_date: date,
    end_date: date,
) -> None:
    """Report the completed Actual Data refresh."""

    separator = "=" * 60

    logger.info(separator)
    logger.info("ACTUAL DATA FULL-REFRESH SUMMARY")
    logger.info(separator)

    logger.info(
        "Analysis window: %s to %s",
        start_date,
        end_date,
    )

    for operating_date, row_count in sorted(
        daily_counts.items()
    ):
        logger.info(
            "%s | %s rows",
            operating_date,
            f"{row_count:,}",
        )

    logger.info(
        "Total retained days: %s",
        len(daily_counts),
    )

    logger.info(
        "Total retained rows: %s",
        f"{sum(daily_counts.values()):,}",
    )

    logger.info("Database: %s", DATABASE_PATH)
    logger.info("Table: %s", TABLE_NAME)
    logger.info(separator)


# ============================================================
# Main pipeline
# ============================================================

def main() -> None:
    """Execute the selected Actual Data ingestion workflow."""

    args = parse_arguments()

    RAW_DATA_PATH.mkdir(
        parents=True,
        exist_ok=True,
    )

    start_date, end_date = calculate_analysis_window(
        args.days
    )
    if args.end_date is not None:
        end_date = args.end_date
        start_date = end_date - timedelta(days=args.days - 1)

    dates = required_dates(
        start_date,
        end_date,
    )

    logger.info("=" * 60)
    logger.info("ACTUAL DATA ROLLING FULL-REFRESH PIPELINE")
    logger.info("=" * 60)

    logger.info(
        "Analysis window: %s to %s",
        start_date,
        end_date,
    )

    logger.info(
        "Required operating days: %s",
        len(dates),
    )

    if args.load_only:

        logger.info("Running in load-only mode.")

        cached_metadata = read_resource_cache()

        if not cached_metadata:
            raise FileNotFoundError(
                "Resource cache not found. "
                "Run --download-only first."
            )

        if (
            cached_metadata.get("analysis_start_date")
            != start_date.isoformat()
            or cached_metadata.get("analysis_end_date")
            != end_date.isoformat()
        ):
            raise ValueError(
                "Cached analysis window is outdated. "
                "Run --download-only again."
            )

        resources = cached_metadata["resources"]

        logger.warning(
            "Load-only mode does not check the API "
            "for revised source resources."
        )

    else:

        resources = discover_actuals_resources(dates)

        resources = download_required_resources(
            resources
        )

        save_resource_cache(
            resources,
            start_date,
            end_date,
        )

    validate_local_resources(
        resources,
        dates,
    )

    if args.download_only:

        logger.info(
            "Download-only mode completed successfully."
        )

        return

    connection = connect_database()

    try:
        daily_counts = refresh_database(
            connection,
            resources,
        )

        print_ingestion_summary(
            daily_counts,
            start_date,
            end_date,
        )

    finally:

        connection.close()

        logger.info("DuckDB connection closed.")

    # Never remove outdated files before database commit.
    remove_outdated_files(resources)

    logger.info("=" * 60)
    logger.info("ACTUAL DATA PIPELINE COMPLETED SUCCESSFULLY")
    logger.info("=" * 60)


# ============================================================
# Entry point
# ============================================================

if __name__ == "__main__":

    try:
        main()

    except Exception:

        logger.exception("Actual Data ingestion failed.")

        raise SystemExit(1)
