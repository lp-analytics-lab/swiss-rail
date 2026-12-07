"""Exercise SCD2 and candidate recovery in a disposable dbt project."""

from pathlib import Path
import datetime as dt
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import duckdb


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def main():
    root = Path(__file__).resolve().parents[1]
    scratch = tempfile.TemporaryDirectory(prefix="sbb_temporal_fixture_")
    project = Path(scratch.name)
    for n in ("models", "macros", "tests", "seeds"):
        shutil.copytree(root / n, project / n)
    shutil.copy2(root / "dbt_project.yml", project)
    db = project / "fixture.duckdb"
    profile = {
        "swiss_rail": {
            "target": "fixture",
            "outputs": {
                "fixture": {
                    "type": "duckdb",
                    "path": str(db),
                    "threads": 1,
                    "settings": {
                        "memory_limit": "2GB",
                        "threads": 2,
                        "preserve_insertion_order": False,
                    },
                }
            },
        }
    }
    (project / "profiles.yml").write_text(json.dumps(profile))
    env = dict(os.environ, DBT_SEND_ANONYMOUS_USAGE_STATS="false")

    def run(*args, ok=True):
        p = subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                "from dbt.cli.main import cli; cli()",
                "--no-use-colors",
                args[0],
                "--profiles-dir",
                str(project),
                "--target",
                "fixture",
                *args[1:],
            ],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
        )
        assert (p.returncode == 0) == ok, p.stdout + p.stderr
        print(
            args[0],
            args[-1],
            next(
                (x.strip() for x in reversed(p.stdout.splitlines()) if "Done. " in x),
                "parsed",
            ),
            flush=True,
        )
        return p.stdout

    # Supply controlled observations to the original models and shared history macro.
    dimensions = {
        "station": (
            "station_business_id",
            "stop",
            [
                ("station_id", "station"),
                ("station_name", "A"),
                ("station_sloid", "sloid"),
                ("latitude", "47"),
                ("longitude", "8"),
            ],
            1,
        ),
        "operator": (
            "operator_id",
            "operator",
            [("operator_code", "op"), ("operator_name", "A")],
            1,
        ),
        "route": (
            "route_business_id",
            "route_business",
            [
                ("agency_id", "agency"),
                ("route_id", "route"),
                ("route_short_name", "A"),
                ("route_long_name", "name"),
                ("route_desc", "desc"),
                ("route_type", "103"),
            ],
            2,
        ),
    }
    for name in dimensions:
        (project / f"models/marts/dimensions/dim_{name}_observations.sql").write_text(
            '{{ config(materialized="view") }}\nselect * from fixture_' + name + "\n"
        )
    with duckdb.connect(str(db)) as c:
        for name, (business, key, attrs, changed) in dimensions.items():
            cols = ", ".join(f"{field} varchar" for field, _ in attrs)
            c.execute(
                f"create table fixture_{name} ({business} varchar, observed_on date, {cols})"
            )
        c.execute("""create table int_journey_stop_performance as
     select d::date operating_date,'stop' stop_id,'operator' operator_id,'agency' agency_id,'route' route_id
     from (values ('2026-11-29'),('2026-11-30'),('2026-12-01'),('2026-12-02')) x(d)""")

    def sightings(day, labels, replace=False):
        with duckdb.connect(str(db)) as c:
            for name, (business, key, attrs, changed) in dimensions.items():
                if replace:
                    c.execute(f"delete from fixture_{name}")
                for label in labels:
                    values = [v for _, v in attrs]
                    values[changed] = label
                    params = [key, day, *values]
                    c.execute(
                        f'insert into fixture_{name} values ({",".join("?" for _ in params)})',
                        params,
                    )

    def histories():
        with duckdb.connect(str(db), read_only=True) as c:
            return {
                name: c.execute(
                    f"select {name}_key, valid_from, last_seen_on, valid_to, is_current, attribute_hash "
                    f"from dim_{name} order by valid_from"
                ).fetchall()
                for name in dimensions
            }

    def build_dims():
        return run(
            "build",
            "--indirect-selection",
            "cautious",
            "--select",
            "dim_station_observations",
            "dim_operator_observations",
            "dim_route_observations",
            "dim_station",
            "dim_operator",
            "dim_route",
            "dim_date",
        )

    sightings("2026-11-30", ["A"])
    build_dims()
    initial = histories()
    assert all(len(x) == 1 for x in initial.values())
    sightings("2026-12-01", ["A"])
    build_dims()
    unchanged = histories()
    assert all(
        len(x) == 1 and x[0][0] == initial[n][0][0] and x[0][2] == dt.date(2026, 12, 1)
        for n, x in unchanged.items()
    )
    sightings("2026-12-02", ["B"])
    build_dims()
    changed = histories()
    for n, x in changed.items():
        assert (
            len(x) == 2
            and x[0][0] == initial[n][0][0]
            and x[0][3] == dt.date(2026, 12, 2)
        )
        assert not x[0][4] and x[1][4] and x[1][3] is None and x[0][5] != x[1][5]
    sightings("2026-12-03", ["C", "D"], replace=True)
    output = build_dims()
    assert histories() == changed and "WARN=3" in output
    print(
        "SCD2 new, unchanged, changed, conflict warnings, replay and raw expiry verified for all three dimensions."
    )
    run("run", "--select", "fct_journey_stop_performance")
    run("test", "--select", "sbb_fact_temporal_integrity")
    with duckdb.connect(str(db), read_only=True) as c:
        actual = c.execute(
            "select operating_date,station_key,operator_key,route_key from fct_journey_stop_performance order by 1"
        ).fetchall()
        previous = tuple(changed[n][0][0] for n in dimensions)
        current = tuple(changed[n][1][0] for n in dimensions)
        assert [tuple(r[1:]) for r in actual] == [
            (None, None, None),
            previous,
            previous,
            current,
        ]
        print(
            "Fact matched old version on day before boundary, new version on boundary, and no version before first observation."
        )
    checkpoint = project / "verified_back_up.duckdb"
    shutil.copy2(db, checkpoint)
    good_hash = digest(checkpoint)
    with duckdb.connect(str(checkpoint), read_only=True) as c:
        assert (
            c.execute("select count(*) from fct_journey_stop_performance").fetchone()[0]
            == 4
        )
    with duckdb.connect(str(db)) as c:
        c.execute(
            "update fct_journey_stop_performance set operator_key=? where operating_date='2026-12-02'",
            [previous[1]],
        )
        lock = subprocess.run(
            [
                sys.executable,
                "-Bc",
                "import sys,duckdb; duckdb.connect(sys.argv[1])",
                str(db),
            ],
            capture_output=True,
            text=True,
        )
        assert lock.returncode and "lock" in lock.stderr.lower()
    manifest = json.loads((project / "target/manifest.json").read_text())
    relationship = next(
        node["name"]
        for node in manifest["nodes"].values()
        if node["name"].startswith(
            "relationships_fct_journey_stop_performance_operator_key"
        )
    )
    assert "PASS=1" in run("test", "--select", relationship)
    out = run("test", "--select", "sbb_fact_temporal_integrity", ok=False)
    assert "Got 1 result" in out
    # Break a disposable copy's build and then restore the verified last good database.
    fact = project / "models/marts/facts/fct_journey_stop_performance.sql"
    original = fact.read_text()
    fact.write_text(
        original.replace("select p.*,", "select missing_fixture_column, p.*,", 1)
    )
    out = run("build", "--select", "fct_journey_stop_performance", ok=False)
    assert "missing_fixture_column" in out
    fact.write_text(original)
    assert not Path(str(db) + ".wal").exists()
    staged = db.with_suffix(".restore")
    shutil.copy2(checkpoint, staged)
    assert digest(staged) == good_hash
    os.replace(staged, db)
    assert digest(db) == good_hash
    run("test", "--select", "sbb_fact_temporal_integrity")
    print(
        "Lock refusal, invalid historical-key detection, failed build, and verified atomic restore passed."
    )


if __name__ == "__main__":
    main()
