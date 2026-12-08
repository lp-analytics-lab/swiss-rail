# Agent and contributor guide

Data engineering for Swiss rail performance: Python ingestion, DuckDB, dbt. Setup is in `README.md` and `docs/reproduction.md`, definitions in `docs/methodology.md` and the dbt YAML. This is a personal portfolio project, not an official SBB product.

## Rules
- Preserve observation grain and measurement provenance. Never silently discard unmatched rows.
- Apply `minimum_publication_coverage` (`dbt_project.yml`) to each metric's own filtered population. Below it, suppress only that aggregate; pipeline runs and other metrics continue.
- Business rules (thresholds, matching, eligibility) change only with owner approval. Documented Swiss source semantics take precedence.
- Never `--full-refresh` historical dimensions. One database writer at a time.
- Never commit `.env`, `profiles.yml`, databases, raw data or logs. Add files explicitly, never `git add .`.

## Lessons that shaped the tests
- Test uniqueness at the grain consumers use, not only the physical key, with a test that does not restate the model's own join.
- An alert's active period says when a disruption applies, not which alert version was published then; version validity comes from sightings.
- A catch-all `else` in a classification hides gaps: define classes by explicit evidence.

## Checks
```bash
dbt build --profiles-dir .
python -B tests/ingestion_fixtures.py
python -B tests/dimension_history_fixtures.py
python -B tests/gtfs_transition_fixture.py
```
