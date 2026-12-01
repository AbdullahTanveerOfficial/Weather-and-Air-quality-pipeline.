"""Fetch one UTC day from Open-Meteo and store the raw responses in the lake."""
import sys
from datetime import date

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config import AIR_FIELDS, BUCKET, CITIES, WEATHER_FIELDS, ensure_bucket, s3_client

SOURCES = {
    "weather": ("https://api.open-meteo.com/v1/forecast", WEATHER_FIELDS),
    "air": ("https://air-quality-api.open-meteo.com/v1/air-quality", AIR_FIELDS),
}


def main(day: str):
    date.fromisoformat(day)  # reject bad input early
    session = requests.Session()
    retry = Retry(total=4, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    s3 = s3_client()
    ensure_bucket(s3)

    for source, (url, fields) in SOURCES.items():
        for city, (lat, lon) in CITIES.items():
            response = session.get(url, timeout=30, params={
                "latitude": lat, "longitude": lon, "hourly": ",".join(fields),
                "start_date": day, "end_date": day, "timezone": "UTC",
            })
            response.raise_for_status()
            key = f"raw/{source}/dt={day}/{city}.json"
            s3.put_object(Bucket=BUCKET, Key=key, Body=response.content)
            print(f"saved {key}")


if __name__ == "__main__":
    main(sys.argv[1])
