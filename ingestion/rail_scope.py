"""Shared GTFS scope: retain all identity evidence, prune service payloads only."""
from pathlib import Path


def prepare_scope(con, resource_id):
    seed = Path(__file__).resolve().parents[1] / 'seeds/gtfs_route_types.csv'
    con.execute('CREATE OR REPLACE TEMP TABLE rail_types AS SELECT * FROM read_csv_auto(?)', [str(seed)])
    con.execute('''CREATE OR REPLACE TEMP TABLE rail_scope AS
        SELECT DISTINCT t.trip_id, t.service_id
        FROM raw_gtfs_trips t
        LEFT JOIN raw_gtfs_routes r ON t.source_resource_id=r.source_resource_id AND t.route_id=r.route_id
        LEFT JOIN rail_types k ON try_cast(r.route_type AS INTEGER)=k.route_type
        WHERE t.source_resource_id=? AND (k.route_type IS NULL OR k.is_railway OR k.is_railway_related
          OR EXISTS (SELECT 1 FROM raw_actuals a WHERE trim(a.FAHRT_BEZEICHNER)=t.original_trip_id
             AND lower(trim(a.PRODUKT_ID))='zug'))''', [resource_id])


def scope_filter(filename):
    if filename == 'stop_times.txt':
        return 'WHERE trip_id IN (SELECT trip_id FROM rail_scope)'
    if filename in ('calendar.txt', 'calendar_dates.txt'):
        return 'WHERE service_id IN (SELECT service_id FROM rail_scope)'
    return ''
