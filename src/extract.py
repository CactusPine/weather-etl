"""Extract step: call the Open-Meteo API for each city and store the raw JSON.

Run from the project root:   python -m src.extract
"""
import json
import logging
import os

import psycopg2
import requests
from tenacity import retry, stop_after_attempt, wait_exponential

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("extract")

API_URL = "https://api.open-meteo.com/v1/forecast"

CITIES = {
    "Suva":      (-18.1416, 178.4415),
    "Nadi":      (-17.8000, 177.4167),
    "Apia":      (-13.8333, -171.7500),
    "Nukualofa": (-21.1393, -175.2049),
}

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "weather_dw"),
    "user": os.getenv("DB_USER", "etl_user"),
    "password": os.getenv("DB_PASSWORD", "etl_pass"),
}


@retry(stop=stop_after_attempt(4), wait=wait_exponential(multiplier=2, min=2, max=30))
def fetch_city(city: str, lat: float, lon: float) -> dict:
    """Fetch the last 7 days plus today's forecast. Retries with backoff on failure."""
    params = {
        "latitude": lat,
        "longitude": lon,
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "timezone": "auto",
        "past_days": 7,
        "forecast_days": 1,
    }
    log.info("Requesting %s", city)
    resp = requests.get(API_URL, params=params, timeout=15)
    resp.raise_for_status()  # raises on 4xx/5xx so tenacity retries
    return resp.json()


def save_raw(conn, city: str, payload: dict) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO raw.weather_api_response (city, payload) VALUES (%s, %s)",
            (city, json.dumps(payload)),
        )
    conn.commit()


def main() -> None:
    conn = psycopg2.connect(**DB_CONFIG)
    ok, failed = 0, 0
    try:
        for city, (lat, lon) in CITIES.items():
            try:
                payload = fetch_city(city, lat, lon)
                save_raw(conn, city, payload)
                ok += 1
            except Exception:
                # one bad city shouldn't kill the whole run
                log.exception("Failed to extract %s", city)
                conn.rollback()
                failed += 1
    finally:
        conn.close()

    log.info("Extract finished: %d succeeded, %d failed", ok, failed)
    if failed:
        raise SystemExit(1)  # non-zero exit lets Airflow mark the task as failed


if __name__ == "__main__":
    main()
