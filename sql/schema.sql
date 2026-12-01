CREATE TABLE IF NOT EXISTS dim_city (
  city_id SERIAL PRIMARY KEY,
  name TEXT UNIQUE NOT NULL,
  latitude NUMERIC NOT NULL,
  longitude NUMERIC NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_hourly (
  city_id INT NOT NULL REFERENCES dim_city,
  observed_at TIMESTAMPTZ NOT NULL,
  temperature_c REAL, humidity_pct REAL,
  precipitation_mm REAL, wind_kmh REAL,
  pm2_5 REAL, pm10 REAL, us_aqi REAL,
  loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (city_id, observed_at)
);
