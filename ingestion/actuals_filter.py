"""Filter a source CSV without changing retained field values or adding compression."""
import csv
from datetime import date
from pathlib import Path


def filter_csv(source, destination, expected_columns, operating_date):
    expected = date.fromisoformat(operating_date).strftime('%d.%m.%Y')
    total = retained = 0
    destination = Path(destination)
    try:
        with open(source, encoding='utf-8-sig', newline='') as src, destination.open('w', encoding='utf-8', newline='') as dst:
            reader = csv.reader(src, delimiter=';', strict=True)
            writer = csv.writer(dst, delimiter=';', lineterminator='\r\n')
            header = next(reader)
            if header != expected_columns:
                raise ValueError(f'Unexpected CSV header: {source}')
            writer.writerow(header)
            for row in reader:
                if len(row) != len(header) or row[0] != expected:
                    raise ValueError(f'Invalid row in {source}')
                total += 1
                if row[5].strip(' ').lower() == 'zug':
                    writer.writerow(row)
                    retained += 1
        if not retained:
            raise ValueError(f'No railway records: {source}')
        return {'source_rows': total, 'retained_rows': retained, 'excluded_rows': total-retained, 'railway_only': True, 'local_size_bytes': destination.stat().st_size}
    except BaseException:
        destination.unlink(missing_ok=True)
        raise
