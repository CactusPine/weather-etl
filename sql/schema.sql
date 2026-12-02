-- Three layers: raw (untouched API data) -> staging (cleaned) -> marts (star schema)
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- ---------- RAW: exactly what the API returned ----------
CREATE TABLE IF NOT EXISTS raw.weather_api_response (
    id          BIGSERIAL PRIMARY KEY,
    city        TEXT        NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload     JSONB       NOT NULL
);

-- ---------- STAGING: flattened and typed, one row per city per day ----------
CREATE TABLE IF NOT EXISTS staging.weather_daily (
    city          TEXT    NOT NULL,
    obs_date      DATE    NOT NULL,
    temp_max_c    NUMERIC(5,2),
    temp_min_c    NUMERIC(5,2),
    precip_mm     NUMERIC(6,2),
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city, obs_date)
);

-- ---------- MARTS: star schema ----------
CREATE TABLE IF NOT EXISTS marts.dim_city (
    city_key    SERIAL PRIMARY KEY,           -- surrogate key
    city_name   TEXT UNIQUE NOT NULL,
    country     TEXT,
    latitude    NUMERIC(8,4),
    longitude   NUMERIC(8,4)
);

CREATE TABLE IF NOT EXISTS marts.dim_date (
    date_key     INT PRIMARY KEY,             -- e.g. 20261202
    full_date    DATE UNIQUE NOT NULL,
    year         INT  NOT NULL,
    month        INT  NOT NULL,
    day          INT  NOT NULL,
    day_name     TEXT NOT NULL,
    is_weekend   BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS marts.fact_weather_daily (
    city_key    INT  NOT NULL REFERENCES marts.dim_city(city_key),
    date_key    INT  NOT NULL REFERENCES marts.dim_date(date_key),
    temp_max_c  NUMERIC(5,2),
    temp_min_c  NUMERIC(5,2),
    precip_mm   NUMERIC(6,2),
    PRIMARY KEY (city_key, date_key)          -- this is what makes upserts idempotent
);

-- Seed the city dimension
INSERT INTO marts.dim_city (city_name, country, latitude, longitude) VALUES
    ('Suva',       'Fiji',  -18.1416,  178.4415),
    ('Nadi',       'Fiji',  -17.8000,  177.4167),
    ('Apia',       'Samoa', -13.8333, -171.7500),
    ('Nukualofa',  'Tonga', -21.1393, -175.2049)
ON CONFLICT (city_name) DO NOTHING;

-- Populate dim_date for 2020-2030
INSERT INTO marts.dim_date (date_key, full_date, year, month, day, day_name, is_weekend)
SELECT
    to_char(d, 'YYYYMMDD')::INT,
    d::DATE,
    EXTRACT(YEAR  FROM d)::INT,
    EXTRACT(MONTH FROM d)::INT,
    EXTRACT(DAY   FROM d)::INT,
    trim(to_char(d, 'Day')),
    EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series('2020-01-01'::DATE, '2030-12-31'::DATE, '1 day') AS d
ON CONFLICT (date_key) DO NOTHING;
