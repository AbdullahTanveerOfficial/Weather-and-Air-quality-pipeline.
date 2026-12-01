"""Upsert one day of processed data into PostgreSQL."""
import os
import sys
import tempfile

import psycopg2
from psycopg2.extras import execute_values

from config import BUCKET, CITIES, s3_client
from transform import get_spark

COLUMNS = ["temperature_c", "humidity_pct", "precipitation_mm", "wind_kmh",
           "pm2_5", "pm10", "us_aqi"]


def upsert(connection, rows):
    """rows: tuples of (city, observed_at as UTC text, *COLUMNS)."""
    with connection, connection.cursor() as cursor:  # one transaction
        execute_values(cursor, """
            INSERT INTO dim_city (name, latitude, longitude) VALUES %s
            ON CONFLICT (name) DO NOTHING""",
            [(name, lat, lon) for name, (lat, lon) in CITIES.items()])
        cursor.execute("SELECT name, city_id FROM dim_city")
        ids = dict(cursor.fetchall())
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS)
        execute_values(cursor, f"""
            INSERT INTO fact_hourly (city_id, observed_at, {", ".join(COLUMNS)}) VALUES %s
            ON CONFLICT (city_id, observed_at) DO UPDATE SET {updates}, loaded_at = now()""",
            [(ids[row[0]], f"{row[1]}+00", *row[2:]) for row in rows])


def main(day: str):
    with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
        s3_client().download_file(BUCKET, f"processed/dt={day}/data.parquet", tmp.name)
        spark = get_spark()
        try:
            # Format the timestamp inside Spark to avoid local-timezone shifts
            df = spark.read.parquet(tmp.name).selectExpr(
                "city", "date_format(observed_at, 'yyyy-MM-dd HH:mm:ss') AS observed_at",
                *COLUMNS)
            rows = [tuple(r) for r in df.collect()]  # small: 144 rows per day
        finally:
            spark.stop()
    connection = psycopg2.connect(
        os.getenv("WAREHOUSE_DSN", "postgresql://de:de_local@localhost:5433/warehouse"))
    try:
        upsert(connection, rows)
    finally:
        connection.close()
    print(f"upserted {len(rows)} rows")


if __name__ == "__main__":
    main(sys.argv[1])
