import datetime

import pandas as pd

from src.transform import flatten_payload, to_rows


def make_payload(**overrides):
    daily = {
        "time": ["2026-12-01", "2026-12-02"],
        "temperature_2m_max": [30.123, 31.0],
        "temperature_2m_min": [24.0, 25.5],
        "precipitation_sum": [0.0, 12.4],
    }
    daily.update(overrides)
    return {"daily": daily}


def test_flatten_gives_one_row_per_day():
    df = flatten_payload("Suva", make_payload())
    assert len(df) == 2
    assert list(df.columns) == ["city", "obs_date", "temp_max_c", "temp_min_c", "precip_mm"]
    assert (df["city"] == "Suva").all()


def test_types_and_rounding():
    df = flatten_payload("Suva", make_payload())
    assert df.loc[0, "obs_date"] == datetime.date(2026, 12, 1)
    assert df.loc[0, "temp_max_c"] == 30.12  # rounded to 2 decimals


def test_missing_values_become_null():
    df = flatten_payload("Suva", make_payload(temperature_2m_max=[None, 31.0]))
    assert pd.isna(df.loc[0, "temp_max_c"])
    rows = to_rows(df)
    assert rows[0][2] is None  # NaN converted to None so SQL stores NULL


def test_duplicate_dates_are_removed():
    df = flatten_payload("Suva", make_payload(
        time=["2026-12-01", "2026-12-01"],
        temperature_2m_max=[30.0, 31.0],
    ))
    assert len(df) == 1


def test_bad_dates_are_dropped():
    df = flatten_payload("Suva", make_payload(time=["not-a-date", "2026-12-02"]))
    assert len(df) == 1


def test_empty_payload_returns_empty_frame():
    df = flatten_payload("Suva", {})
    assert df.empty