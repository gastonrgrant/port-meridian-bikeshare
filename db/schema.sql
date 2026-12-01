CREATE TABLE IF NOT EXISTS trips (
    trip_id TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    neighborhood TEXT NOT NULL,
    duration_min DOUBLE PRECISION NOT NULL,
    distance_km DOUBLE PRECISION NOT NULL,
    bike_type TEXT NOT NULL,
    rider_type TEXT NOT NULL,
    start_station TEXT NOT NULL,
    end_station TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS trips_event_time_idx ON trips (event_time DESC);

CREATE TABLE IF NOT EXISTS minute_stats (
    minute_start TIMESTAMPTZ NOT NULL,
    neighborhood TEXT NOT NULL,
    trip_count INTEGER NOT NULL,
    avg_duration_min DOUBLE PRECISION NOT NULL,
    avg_distance_km DOUBLE PRECISION NOT NULL,
    electric_share DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (minute_start, neighborhood)
);

CREATE TABLE IF NOT EXISTS station_anomalies (
    anomaly_id TEXT PRIMARY KEY,
    detected_at TIMESTAMPTZ NOT NULL,
    start_station TEXT NOT NULL,
    neighborhood TEXT NOT NULL,
    window_departures INTEGER NOT NULL,
    baseline_departures DOUBLE PRECISION NOT NULL,
    z_score DOUBLE PRECISION NOT NULL,
    reason TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS station_anomalies_detected_idx
    ON station_anomalies (detected_at DESC);
