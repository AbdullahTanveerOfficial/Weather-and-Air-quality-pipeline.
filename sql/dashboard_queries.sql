-- Paste each query into Metabase as a separate SQL question.

-- 1. Daily PM2.5 trend by city (line chart)
SELECT (f.observed_at AT TIME ZONE 'Asia/Karachi')::date AS day, c.name AS city,
       round(avg(f.pm2_5)::numeric, 1) AS avg_pm2_5
FROM fact_hourly f JOIN dim_city c USING (city_id)
GROUP BY 1, 2 ORDER BY 1, 2;

-- 2. City ranking by average US AQI, all loaded data (bar chart)
SELECT c.name AS city, round(avg(f.us_aqi)::numeric, 0) AS avg_us_aqi
FROM fact_hourly f JOIN dim_city c USING (city_id)
GROUP BY 1 ORDER BY 2 DESC;

-- 3. Hour-of-day pattern, Pakistan time (line chart)
SELECT extract(hour FROM f.observed_at AT TIME ZONE 'Asia/Karachi') AS hour_pkt,
       c.name AS city, round(avg(f.pm2_5)::numeric, 1) AS avg_pm2_5
FROM fact_hourly f JOIN dim_city c USING (city_id)
GROUP BY 1, 2 ORDER BY 1, 2;

-- 4. Wind and rain compared with PM2.5 (scatter chart, not proof of cause)
SELECT c.name AS city, f.wind_kmh, f.precipitation_mm, f.pm2_5
FROM fact_hourly f JOIN dim_city c USING (city_id)
WHERE f.pm2_5 IS NOT NULL;

-- 5. Freshness and missing readings, stored rows only (table)
SELECT c.name AS city, max(f.observed_at) AS latest_hour, count(*) AS stored_rows,
       count(*) - count(f.pm2_5) AS missing_pm2_5
FROM fact_hourly f JOIN dim_city c USING (city_id)
GROUP BY 1 ORDER BY 1;
