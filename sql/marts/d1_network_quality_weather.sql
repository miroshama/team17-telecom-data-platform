INSERT INTO gold.d1_network_quality_weather (
    timestamp, tower_id, users_connected, 
    download_speed, upload_speed, latency, congestion,
    temperature, precipitation, pressure, humidity, 
    _load_dt
)
SELECT 
    s1.timestamp,
    s1.tower_id,
    s1.users_connected,
    s1.download_speed,
    s1.upload_speed,
    s1.latency,
    s1.congestion,
    s2.temperature,
    s2.precipitation,
    s2.pressure,
    s2.humidity,
    NOW()
FROM silver.s1_network_monitoring s1
LEFT JOIN silver.s2_weather_data s2 
       ON s1.timestamp = s2.timestamp
ON CONFLICT (tower_id, timestamp) DO UPDATE SET
    users_connected = EXCLUDED.users_connected,
    download_speed = EXCLUDED.download_speed,
    upload_speed = EXCLUDED.upload_speed,
    latency = EXCLUDED.latency,
    congestion = EXCLUDED.congestion,
    temperature = EXCLUDED.temperature,
    precipitation = EXCLUDED.precipitation,
    pressure = EXCLUDED.pressure,
    humidity = EXCLUDED.humidity,
    _load_dt = NOW();