"""Data quality checks, run after the load step.

Each check is a SQL query that counts "bad" rows. Zero bad rows = pass.
If any check fails, the script exits non-zero so Airflow marks the task failed.

Run from the project root:   python -m src.quality
"""
import logging

import psycopg2

from src.extract import DB_CONFIG

log = logging.getLogger("quality")

# Plausible limits for Pacific island weather. Adjust if you add other regions.
TEMP_MIN_C, TEMP_MAX_C = -10, 50
PRECIP_MAX_MM = 1000

# (check name, SQL that returns ONE number: how many rows violate the rule)
CHECKS = [
    (
        "fact table is not empty",
        "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM marts.fact_weather_daily",
    ),
    (
        "no null temperatures",
        """SELECT count(*) FROM marts.fact_weather_daily
           WHERE temp_max_c IS NULL OR temp_min_c IS NULL""",
    ),
    (
        f"temperatures within {TEMP_MIN_C} to {TEMP_MAX_C} C",
        f"""SELECT count(*) FROM marts.fact_weather_daily
            WHERE temp_max_c NOT BETWEEN {TEMP_MIN_C} AND {TEMP_MAX_C}
               OR temp_min_c NOT BETWEEN {TEMP_MIN_C} AND {TEMP_MAX_C}""",
    ),
    (
        "min temperature is never above max temperature",
        "SELECT count(*) FROM marts.fact_weather_daily WHERE temp_min_c > temp_max_c",
    ),
    (
        f"rainfall between 0 and {PRECIP_MAX_MM} mm",
        f"""SELECT count(*) FROM marts.fact_weather_daily
            WHERE precip_mm < 0 OR precip_mm > {PRECIP_MAX_MM}""",
    ),
    (
        "every city has data from the last 2 days (freshness)",
        """SELECT count(*) FROM marts.dim_city c
           WHERE NOT EXISTS (
               SELECT 1 FROM marts.fact_weather_daily f
               JOIN marts.dim_date d USING (date_key)
               WHERE f.city_key = c.city_key
                 AND d.full_date >= current_date - 2
           )""",
    ),
    (
        "every staged row reached the fact table (reconciliation)",
        """SELECT count(*) FROM staging.weather_daily s
           JOIN marts.dim_city c ON c.city_name = s.city
           JOIN marts.dim_date d ON d.full_date = s.obs_date
           LEFT JOIN marts.fact_weather_daily f
                  ON f.city_key = c.city_key AND f.date_key = d.date_key
           WHERE f.city_key IS NULL""",
    ),
]


def run_checks(conn) -> list[tuple[str, int]]:
    """Run every check and return a list of (name, violation_count)."""
    results = []
    with conn.cursor() as cur:
        for name, sql in CHECKS:
            cur.execute(sql)
            results.append((name, cur.fetchone()[0]))
    return results


def main() -> None:
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        results = run_checks(conn)
    finally:
        conn.close()

    failures = 0
    for name, bad_rows in results:
        if bad_rows == 0:
            log.info("PASS | %s", name)
        else:
            log.error("FAIL | %s (%d bad rows)", name, bad_rows)
            failures += 1

    if failures:
        log.error("Quality checks failed: %d of %d", failures, len(results))
        raise SystemExit(1)
    log.info("All %d quality checks passed", len(results))


if __name__ == "__main__":
    main()