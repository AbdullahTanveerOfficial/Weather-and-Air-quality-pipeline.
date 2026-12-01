import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from config import AIR_FIELDS, CITIES, WEATHER_FIELDS  # noqa: E402
from quality import check  # noqa: E402
from transform import get_spark, transform  # noqa: E402

DAY = "2026-11-29"


@pytest.fixture(scope="module")
def spark():
    session = get_spark()
    yield session
    session.stop()


def write_sample(root, source, fields, override=None):
    folder = root / source
    folder.mkdir()
    for city in CITIES:
        hourly = {"time": [f"{DAY}T{h:02d}:00" for h in range(24)]}
        for field in fields:
            hourly[field] = [10.0] * 24
        hourly.update(override or {})
        (folder / f"{city}.json").write_text(json.dumps({"hourly": hourly}, indent=2))
    return str(folder)


def test_transform_and_quality_pass(spark, tmp_path):
    df = transform(spark, write_sample(tmp_path, "weather", WEATHER_FIELDS),
                   write_sample(tmp_path, "air", AIR_FIELDS))
    assert df.count() == 24 * len(CITIES)
    assert check(df, DAY) == []


def test_quality_rejects_bad_values(spark, tmp_path):
    df = transform(spark, write_sample(tmp_path, "weather", WEATHER_FIELDS),
                   write_sample(tmp_path, "air", AIR_FIELDS, {"pm2_5": [-1.0] * 24}))
    assert "negative values in pm2_5" in check(df, DAY)


def test_quality_rejects_missing_data(spark, tmp_path):
    df = transform(spark, write_sample(tmp_path, "weather", WEATHER_FIELDS),
                   write_sample(tmp_path, "air", AIR_FIELDS, {"pm10": [None] * 24}))
    assert "pm10 is 100% null" in check(df, DAY)
