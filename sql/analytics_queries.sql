-- Amazon Athena: replace smart_city_db if using a different database.

SELECT * FROM smart_city_db.vehicle_analytics;

SELECT * FROM smart_city_db.gps_analytics;

SELECT * FROM smart_city_db.traffic_analytics;

SELECT * FROM smart_city_db.weather_analytics;

SELECT * FROM smart_city_db.emergency_analytics;

SELECT * FROM smart_city_db.city_daily_summary;

-- Validate all six tables
SELECT 'vehicle_analytics' AS table_name, COUNT(*) AS total_rows FROM smart_city_db.vehicle_analytics
UNION ALL
SELECT 'gps_analytics' AS table_name, COUNT(*) AS total_rows FROM smart_city_db.gps_analytics
UNION ALL
SELECT 'traffic_analytics' AS table_name, COUNT(*) AS total_rows FROM smart_city_db.traffic_analytics
UNION ALL
SELECT 'weather_analytics' AS table_name, COUNT(*) AS total_rows FROM smart_city_db.weather_analytics
UNION ALL
SELECT 'emergency_analytics' AS table_name, COUNT(*) AS total_rows FROM smart_city_db.emergency_analytics
UNION ALL
SELECT 'city_daily_summary' AS table_name, COUNT(*) AS total_rows FROM smart_city_db.city_daily_summary;
