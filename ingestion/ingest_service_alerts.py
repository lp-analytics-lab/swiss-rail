"""Incrementally load GTFS-SA snapshots (JSON or official binary) into DuckDB.

Preserve source alert content, deduplicate versions and retain selector scope.
Railway classification is performed downstream using the existing dbt seed.
Run with the DuckDB CLI closed. Retain seven completed Zurich dates plus today.
"""
import gzip
import hashlib
import json
import os
import re
from datetime import datetime, timezone, timedelta, time
from zoneinfo import ZoneInfo
from pathlib import Path

import duckdb

from gtfs_sa_binary import to_json_feed

ROOT = Path(__file__).resolve().parents[1]
PATTERN = re.compile(r'service_alerts_(\d{8}T\d{6})(\d{6})?Z\.(?:json(?:\.gz)?|pb\.gz)$')
DDL = '''
CREATE TABLE IF NOT EXISTS raw_sa_snapshots (
 snapshot_timestamp TIMESTAMPTZ PRIMARY KEY, feed_timestamp TIMESTAMPTZ,
 source_file VARCHAR NOT NULL, alert_count BIGINT NOT NULL);
CREATE TABLE IF NOT EXISTS raw_sa_alerts (
 alert_version_id VARCHAR PRIMARY KEY, alert_id VARCHAR NOT NULL,
 cause VARCHAR, effect VARCHAR, alert_json JSON NOT NULL);
CREATE TABLE IF NOT EXISTS raw_sa_active_periods (
 alert_version_id VARCHAR, period_index INTEGER,
 start_timestamp TIMESTAMPTZ, end_timestamp TIMESTAMPTZ,
 PRIMARY KEY (alert_version_id, period_index));
CREATE TABLE IF NOT EXISTS raw_sa_informed_entities (
 alert_version_id VARCHAR, selector_index INTEGER, agency_id VARCHAR,
 route_id VARCHAR, route_type INTEGER, direction_id INTEGER, stop_id VARCHAR,
 trip_id VARCHAR, original_trip_id VARCHAR, start_date VARCHAR, start_time VARCHAR,
 selector_json JSON NOT NULL, PRIMARY KEY (alert_version_id, selector_index));
CREATE TABLE IF NOT EXISTS raw_sa_snapshot_alerts (
 snapshot_timestamp TIMESTAMPTZ, alert_version_id VARCHAR,
 PRIMARY KEY (snapshot_timestamp, alert_version_id));
'''


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


def epoch(value):
    return None if value is None else datetime.fromtimestamp(int(value), timezone.utc)


def read_feed(path):
    if path.name.endswith('.pb.gz'):
        return to_json_feed(gzip.decompress(path.read_bytes()))
    opener = gzip.open if path.suffix == '.gz' else open
    with opener(path, 'rt', encoding='utf-8') as handle:
        return json.load(handle)


def load_snapshot(con, path, timestamp):
    if con.execute('SELECT 1 FROM raw_sa_snapshots WHERE snapshot_timestamp = ?', [timestamp]).fetchone():
        return False
    feed = read_feed(path)
    header = feed['header']
    if header.get('incrementality', 'FULL_DATASET') not in ('FULL_DATASET', 0):
        raise ValueError('Expected full dataset')
    entities = feed.get('entity', [])
    if not isinstance(entities, list) or len({e['id'] for e in entities}) != len(entities):
        raise ValueError('Invalid entities or duplicate alert IDs')
    alerts, periods, selectors, memberships = [], [], [], []
    for entity in entities:
        alert = entity['alert']
        version = hashlib.sha256(canonical(entity).encode('utf-8')).hexdigest()
        alerts.append((version, entity['id'], alert.get('cause'), alert.get('effect'), canonical(entity)))
        memberships.append((timestamp, version))
        for i, period in enumerate(alert.get('activePeriod', [])):
            periods.append((version, i, epoch(period.get('start')), epoch(period.get('end'))))
        for i, selector in enumerate(alert.get('informedEntity', [])):
            trip = selector.get('trip') or {}
            selectors.append((version, i, selector.get('agencyId'), selector.get('routeId'),
                selector.get('routeType'), selector.get('directionId'), selector.get('stopId'),
                trip.get('tripId'), trip.get('originalTripId'), trip.get('startDate'),
                trip.get('startTime'), canonical(selector)))
    # Batch insertion avoids one database call per selector.
    import pandas as pd
    con.execute('BEGIN TRANSACTION')
    try:
        for table, rows, columns in [
            ('raw_sa_alerts', alerts, 5), ('raw_sa_active_periods', periods, 4),
            ('raw_sa_informed_entities', selectors, 12), ('raw_sa_snapshot_alerts', memberships, 2)]:
            if rows:
                batch = pd.DataFrame(rows, columns=[f'c{i}' for i in range(columns)])
                con.register('sa_batch', batch)
                try:
                    con.execute(f'INSERT INTO {table} SELECT * FROM sa_batch ON CONFLICT DO NOTHING')
                finally:
                    con.unregister('sa_batch')
        con.execute('INSERT INTO raw_sa_snapshots VALUES (?, ?, ?, ?)',
                    [timestamp, epoch(header.get('timestamp')), path.name, len(entities)])
        count = con.execute('SELECT count(*) FROM raw_sa_snapshot_alerts WHERE snapshot_timestamp = ?', [timestamp]).fetchone()[0]
        if count != len(entities):
            raise ValueError('Snapshot membership reconciliation failed')
        con.execute('COMMIT')
    except BaseException:
        con.execute('ROLLBACK')
        raise
    print(f'Loaded {path.name}: {len(entities):,} alerts, {len(selectors):,} selectors')
    return True


def apply_retention(con, files, cutoff):
    """Remove expired memberships and unreferenced versions atomically."""
    con.execute('BEGIN TRANSACTION')
    try:
        con.execute('DELETE FROM raw_sa_snapshot_alerts WHERE snapshot_timestamp < ?', [cutoff])
        con.execute('DELETE FROM raw_sa_snapshots WHERE snapshot_timestamp < ?', [cutoff])
        for table in ('raw_sa_active_periods', 'raw_sa_informed_entities', 'raw_sa_alerts'):
            con.execute(f'''DELETE FROM {table} WHERE NOT EXISTS (
                SELECT 1 FROM raw_sa_snapshot_alerts m
                WHERE m.alert_version_id = {table}.alert_version_id)''')
        con.execute('COMMIT')
    except BaseException:
        con.execute('ROLLBACK')
        raise
    removed = 0
    for path, match in files:
        if match and snapshot_time(match) < cutoff:
            path.unlink(missing_ok=True)
            removed += 1
    print(f'Retention cutoff UTC: {cutoff.isoformat()}; expired JSON files removed: {removed}')


def snapshot_time(match):
    return datetime.strptime(match[1] + (match[2] or '000000'),
                             '%Y%m%dT%H%M%S%f').replace(tzinfo=timezone.utc)


def main():
    data = Path(os.environ.get('SBB_DATA_PATH', ROOT / 'data')) / 'raw' / 'service_alerts'
    database = Path(os.environ.get('SBB_DATABASE_PATH', ROOT / 'databases' / 'dev.duckdb'))
    if not database.is_file():
        raise FileNotFoundError(database)
    files = [(p, PATTERN.fullmatch(p.name)) for p in sorted(data.iterdir())]
    zurich = ZoneInfo('Europe/Zurich')
    first_date = datetime.now(zurich).date() - timedelta(days=7)
    cutoff = datetime.combine(first_date, time.min, tzinfo=zurich).astimezone(timezone.utc)
    with duckdb.connect(str(database)) as con:
        con.execute("SET memory_limit='2GB'; SET threads=2; SET TimeZone='UTC'")
        con.execute(DDL)
        loaded = skipped = 0
        for path, match in files:
            if not match:
                continue
            stamp = snapshot_time(match)
            if stamp < cutoff:
                continue
            if load_snapshot(con, path, stamp):
                loaded += 1
            else:
                skipped += 1
        apply_retention(con, files, cutoff)
        print(f'Snapshots loaded: {loaded}; already ingested: {skipped}')
        for table in ('raw_sa_snapshots', 'raw_sa_alerts', 'raw_sa_active_periods', 'raw_sa_informed_entities', 'raw_sa_snapshot_alerts'):
            print(f'{table}: {con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]:,}')


if __name__ == '__main__':
    main()
