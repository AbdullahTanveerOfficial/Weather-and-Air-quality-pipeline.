"""Quality gate: fail the run before bad data reaches the warehouse."""
import sys
import tempfile

from pyspark.sql import DataFrame, functions as F

from config import AIR_FIELDS, BUCKET, CITIES, s3_client
from transform import RENAME, get_spark

MEASURES = list(RENAME.values()) + AIR_FIELDS
MAX_NULL_RATE = 0.2


def check(df: DataFrame, day: str) -> list[str]:
    total = df.count()
    expected = 24 * len(CITIES)
    if total != expected:
        return [f"expected {expected} rows, got {total}"]
    problems = []
    if df.select("city", "observed_at").distinct().count() != total:
        problems.append("duplicate city/hour rows")
    wrong_day = df.filter(F.col("observed_at").isNull()
                          | (F.date_format("observed_at", "yyyy-MM-dd") != day)).count()
    if wrong_day:
        problems.append(f"{wrong_day} rows outside {day}")
    if {r.city for r in df.select("city").distinct().collect()} != set(CITIES):
        problems.append("city list does not match")
    for column in ["precipitation_mm", "wind_kmh"] + AIR_FIELDS:
        if df.filter(F.col(column) < 0).count():
            problems.append(f"negative values in {column}")
    if df.filter((F.col("humidity_pct") < 0) | (F.col("humidity_pct") > 100)).count():
        problems.append("humidity outside 0-100")
    for column in MEASURES:
        rate = df.filter(F.col(column).isNull()).count() / total
        if rate > MAX_NULL_RATE:
            problems.append(f"{column} is {rate:.0%} null")
    return problems


def main(day: str):
    with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
        s3_client().download_file(BUCKET, f"processed/dt={day}/data.parquet", tmp.name)
        spark = get_spark()
        try:
            problems = check(spark.read.parquet(tmp.name), day)
        finally:
            spark.stop()
    if problems:
        sys.exit("Quality check failed: " + "; ".join(problems))
    print("Quality check passed")


if __name__ == "__main__":
    main(sys.argv[1])
