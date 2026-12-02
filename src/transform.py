"""Transform step: raw JSON -> flat, typed rows in staging.weather_daily.

Run from the project root:   python -m src.transform
"""
import logging

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from src.extract import DB_CONFIG

log = logging.getLogger("transform")

# Latest raw response per city (DISTINCT ON keeps the first row per city
# after sorting, so ordering by fetched_at DESC gives us the newest one).
LATEST_RAW_SQL = """
    SELECT DISTINCT ON (city) city, payload
    FROM raw.weather_api_response
    ORDER BY city, fetched_at DESC
"""

# Upsert: re-running never creates duplicates, it just refreshes values.
# This matters because Open-Meteo revises recent days (today's value is a
# forecast that changes), so we want the newest numbers to win.
UPSERT_SQL = """
    INSERT INTO staging.weather_daily
        (city, obs_date, temp_max_c, temp_min_c, precip_mm)
    VALUES %s
    ON CONFLICT (city, obs_date) DO UPDATE SET
        temp_max_c = EXCLUDED.temp_max_c,
        temp_min_c = EXCLUDED.temp_min_c,
        precip_mm  = EXCLUDED.precip_mm,
        loaded_at  = now()
"""

NUMERIC_COLS = ["temp_max_c", "temp_min_c", "precip_mm"]


def flatten_payload(city: str, payload: dict) -> pd.DataFrame:
    """Turn one API response into one row per day.

    The API returns parallel arrays ({"time": [...], "temperature_2m_max": [...]}),
    so we line them up into columns. Pure function: no database, easy to test.
    """
    daily = payload.get("daily") or {}
    df = pd.DataFrame(
        {
            "obs_date": daily.get("time", []),
            "temp_max_c": daily.get("temperature_2m_max", []),
            "temp_min_c": daily.get("temperature_2m_min", []),
            "precip_mm": daily.get("precipitation_sum", []),
        }
    )

    # Fix types: dates become real dates, numbers become floats (bad values -> NaN)
    df["obs_date"] = pd.to_datetime(df["obs_date"], errors="coerce").dt.date
    for col in NUMERIC_COLS:
        df[col] = pd.to_numeric(df[col], errors="coerce").round(2)

    # Drop rows with no usable date, and keep one row per date
    df = df.dropna(subset=["obs_date"]).drop_duplicates(subset=["obs_date"], keep="last")

    df.insert(0, "city", city)
    return df.reset_index(drop=True)


def to_rows(df: pd.DataFrame) -> list[tuple]:
    """DataFrame -> list of tuples, with NaN replaced by None (SQL NULL)."""
    clean = df.astype(object).where(df.notna(), None)
    return list(clean.itertuples(index=False, name=None))


def main() -> None:
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute(LATEST_RAW_SQL)
            raw_rows = cur.fetchall()

        if not raw_rows:
            log.error("No rows in raw.weather_api_response. Run the extract first.")
            raise SystemExit(1)

        frames = []
        for city, payload in raw_rows:
            df = flatten_payload(city, payload)
            log.info("Flattened %s: %d daily rows", city, len(df))
            frames.append(df)

        all_rows = to_rows(pd.concat(frames, ignore_index=True))

        with conn.cursor() as cur:
            execute_values(cur, UPSERT_SQL, all_rows)
        conn.commit()
        log.info("Transform finished: %d rows upserted into staging.weather_daily", len(all_rows))
    except Exception:
        conn.rollback()
        log.exception("Transform failed, rolled back")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()