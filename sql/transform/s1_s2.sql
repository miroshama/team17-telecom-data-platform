-- S1 очистка и дедупликация
INSERT INTO silver.s1_network_monitoring (
    timestamp, tower_id, users_connected, download_speed, upload_speed, latency, weather, congestion, _load_dt
)
SELECT DISTINCT ON (timestamp, tower_id)
    timestamp, tower_id, users_connected, download_speed, upload_speed, latency, weather, congestion, NOW()
FROM bronze.s1_network_monitoring
WHERE run_id = :run_id 
  -- исключаем то, что попало в карантин
  AND bronze_id NOT IN (
      SELECT bronze_id FROM quarantine.rejected_records 
      WHERE run_id = :run_id AND source_name = 's1_network_monitoring'
  )
ORDER BY timestamp, tower_id, bronze_id DESC
ON CONFLICT (tower_id, timestamp) DO UPDATE SET
    users_connected = EXCLUDED.users_connected, download_speed = EXCLUDED.download_speed,
    upload_speed = EXCLUDED.upload_speed, latency = EXCLUDED.latency,
    weather = EXCLUDED.weather, congestion = EXCLUDED.congestion, _load_dt = NOW();

-- S2 очистка и дедупликация
INSERT INTO silver.s2_weather_data (
    timestamp, temperature, precipitation, pressure, humidity, wind_speed, _load_dt
)
SELECT DISTINCT ON (timestamp)
    timestamp, temperature, COALESCE(precipitation, 0), pressure, humidity, wind_speed, NOW()
FROM bronze.s2_weather_data
WHERE run_id = :run_id
  AND bronze_id NOT IN (
      SELECT bronze_id FROM quarantine.rejected_records 
      WHERE run_id = :run_id AND source_name = 's2_weather_data'
  )
ORDER BY timestamp, bronze_id DESC
ON CONFLICT (timestamp) DO UPDATE SET
    temperature = EXCLUDED.temperature, precipitation = EXCLUDED.precipitation,
    pressure = EXCLUDED.pressure, humidity = EXCLUDED.humidity,
    wind_speed = EXCLUDED.wind_speed, _load_dt = NOW();