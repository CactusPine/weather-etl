"""Load step: staging.weather_daily -> marts.fact_weather_daily (star schema).

Run from the project root:   python -m src.load
"""
import logging

import psycopg2

from src.extract import DB_CONFIG

log = logging.getLogger("load")

# Staging rows that can't be matched to a city or date dimension row.
# If this is ever > 0, the fact load would silently skip them, so we warn.
UNMATCHED_SQL = """
    SELECT count(*)
    FROM staging.weather_daily s
    LEFT JOIN marts.dim_city c ON c.city_name = s.city
    LEFT JOIN marts.dim_date d ON d.full_date = s.obs_date
    WHERE c.city_key IS NULL OR d.date_key IS NULL
"""

# Idempotent upsert keyed on the fact table's primary key (city_key, date_key).
LOAD_FACT_SQL = """
    INSERT INTO marts.fact_weather_daily
        (city_key, date_key, temp_max_c, temp_min_c, precip_mm)
    SELECT c.city_key, d.date_key, s.temp_max_c, s.temp_min_c, s.precip_mm
    FROM staging.weather_daily s
    JOIN marts.dim_city c ON c.city_name = s.city
    JOIN marts.dim_date d ON d.full_date = s.obs_date
    ON CONFLICT (city_key, date_key) DO UPDATE SET
        temp_max_c = EXCLUDED.temp_max_c,
        temp_min_c = EXCLUDED.temp_min_c,
        precip_mm  = EXCLUDED.precip_mm
"""


def main() -> None:
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM staging.weather_daily")
            staged = cur.fetchone()[0]
            if staged == 0:
                log.error("staging.weather_daily is empty. Run the transform first.")
                raise SystemExit(1)

            cur.execute(UNMATCHED_SQL)
            unmatched = cur.fetchone()[0]
            if unmatched:
                log.warning("%d staging rows have no matching city/date dimension row", unmatched)

            cur.execute(LOAD_FACT_SQL)
            loaded = cur.rowcount
        conn.commit()
        log.info("Load finished: %d fact rows inserted or updated (%d staged)", loaded, staged)
    except Exception:
        conn.rollback()
        log.exception("Load failed, rolled back")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()