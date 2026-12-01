"""Raw JSON -> clean hourly Parquet, using PySpark."""
import sys
import tempfile
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType

from config import AIR_FIELDS, BUCKET, CITIES, WEATHER_FIELDS, s3_client

RENAME = {
    "temperature_2m": "temperature_c", "relative_humidity_2m": "humidity_pct",
    "precipitation": "precipitation_mm", "wind_speed_10m": "wind_kmh",
}


def get_spark() -> SparkSession:
    return (SparkSession.builder.master("local[2]").appName("weather-pipeline")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.memory", "1g")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


def flatten(spark: SparkSession, folder: str, fields: list[str]) -> DataFrame:
    """Turn the API's parallel hourly arrays into one row per city and hour."""
    hourly = StructType(
        [StructField("time", ArrayType(StringType()))]
        + [StructField(f, ArrayType(DoubleType())) for f in fields])
    raw = (spark.read.schema(StructType([StructField("hourly", hourly)]))
           .option("multiLine", True).json(folder)
           .withColumn("city", F.regexp_extract(F.input_file_name(), r"([a-z]+)\.json$", 1)))
    zipped = F.arrays_zip(*[F.col(f"hourly.{c}").alias(c) for c in ["time"] + fields])
    rows = raw.select("city", F.explode(zipped).alias("h"))
    return rows.select(
        "city",
        F.to_timestamp("h.time", "yyyy-MM-dd'T'HH:mm").alias("observed_at"),
        *[F.col(f"h.{c}").alias(RENAME.get(c, c)) for c in fields],
    ).dropDuplicates(["city", "observed_at"])


def transform(spark: SparkSession, weather_dir: str, air_dir: str) -> DataFrame:
    weather = flatten(spark, weather_dir, WEATHER_FIELDS)
    air = flatten(spark, air_dir, AIR_FIELDS)
    # Full outer join keeps gaps visible. Missing values stay NULL.
    return weather.join(air, ["city", "observed_at"], "full_outer")


def main(day: str):
    s3 = s3_client()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for source in ("weather", "air"):
            (root / source).mkdir()
            for city in CITIES:
                s3.download_file(BUCKET, f"raw/{source}/dt={day}/{city}.json",
                                 str(root / source / f"{city}.json"))
        spark = get_spark()
        try:
            out = root / "out"
            transform(spark, str(root / "weather"), str(root / "air")) \
                .coalesce(1).write.parquet(str(out))
        finally:
            spark.stop()
        part = next(out.glob("part-*.parquet"))
        key = f"processed/dt={day}/data.parquet"
        s3.upload_file(str(part), BUCKET, key)
        print(f"saved {key}")


if __name__ == "__main__":
    main(sys.argv[1])
