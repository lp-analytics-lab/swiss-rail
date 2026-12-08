"""Collect one complete GTFS Service Alerts snapshot, compressed.

The default stores the provider's JSON test feed. --binary stores the official
Protocol Buffers feed unchanged (.pb.gz); the loader converts it on read.
Run from any directory. Credentials are read from the environment or the
project's .env file. Railway classification belongs to daily processing.
"""
import gzip
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from tempfile import NamedTemporaryFile

ROOT = Path(__file__).resolve().parents[1]
BINARY_URL = 'https://api.opentransportdata.swiss/la/gtfs-sa/'
URL = BINARY_URL + '?format=json'


def get_token():
    token = os.environ.get('GTFSSA_API_TOKEN')
    if token:
        return token
    env_file = ROOT / '.env'
    if env_file.is_file():
        for line in env_file.read_text(encoding='utf-8').splitlines():
            key, sep, value = line.strip().partition('=')
            if sep and key.strip().removeprefix('export ') == 'GTFSSA_API_TOKEN':
                token = value.strip().strip('\"\'')
                if token:
                    return token
    raise ValueError('GTFSSA_API_TOKEN is missing')


def _check(payload, binary):
    """Decode and validate one snapshot; returns (header, entities)."""
    if binary:
        from gtfs_sa_binary import to_json_feed
        feed = to_json_feed(payload)
    else:
        feed = json.loads(payload)
    if not isinstance(feed, dict) or not isinstance(feed.get('header'), dict):
        raise ValueError('Invalid GTFS-SA feed header')
    header = feed['header']
    entities = feed.get('entity', [])
    if header.get('incrementality', 'FULL_DATASET') not in ('FULL_DATASET', 0):
        raise ValueError('Expected a complete feed')
    if not isinstance(entities, list) or any(
        not isinstance(e, dict) or not e.get('id') or not isinstance(e.get('alert'), dict)
        for e in entities
    ):
        raise ValueError('Invalid service alert entities')
    if len({e['id'] for e in entities}) != len(entities):
        raise ValueError('Duplicate alert IDs in snapshot')
    return header, entities


def collect(binary=False):
    request = Request(BINARY_URL if binary else URL, headers={
        'Authorization': f'Bearer {get_token()}',
        'User-Agent': 'SBB-Swiss-Rail-Analytics/1.0',
        'Accept': 'application/octet-stream' if binary else 'application/json',
        'Accept-Encoding': 'gzip',
    })
    with urlopen(request, timeout=120) as response:
        payload = response.read()
        if response.headers.get('Content-Encoding', '').lower() == 'gzip':
            payload = gzip.decompress(payload)
    collected = datetime.now(timezone.utc)
    try:
        header, entities = _check(payload, binary)
    except Exception as error:
        error.payload, error.collected = payload, collected  # the caller can keep what was rejected
        raise
    folder = Path(os.environ.get('SBB_DATA_PATH', ROOT / 'data')) / 'raw' / 'service_alerts'
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"service_alerts_{collected:%Y%m%dT%H%M%S%fZ}.{'pb' if binary else 'json'}.gz"
    temporary = None
    try:
        with NamedTemporaryFile(dir=folder, suffix='.part', delete=False) as handle:
            temporary = Path(handle.name)
            with gzip.GzipFile(fileobj=handle, mode='wb', filename='', mtime=0) as compressed:
                compressed.write(payload)
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    print(f'Collected UTC: {collected.isoformat()}')
    print(f'Feed timestamp: {header.get("timestamp", "missing")}')
    print(f'Alerts: {len(entities):,}')
    print(f'Original bytes: {len(payload):,}')
    print(f'Compressed bytes: {path.stat().st_size:,}')
    saved_path = path.resolve()
    if saved_path.is_relative_to(ROOT):
        saved_path = saved_path.relative_to(ROOT)
    print(f'Saved: {saved_path}')
    return path, collected, header.get('timestamp'), len(entities)


if __name__ == '__main__':
    try:
        collect(binary='--binary' in sys.argv[1:])
    except Exception as exc:
        print(f'Collection failed ({type(exc).__name__}): {exc}', file=sys.stderr)
        sys.exit(1)
