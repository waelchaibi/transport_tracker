-- PostgreSQL schema for transport tracker

-- Core reference tables
CREATE TABLE IF NOT EXISTS routes (
  route_id         TEXT PRIMARY KEY,
  route_short_name TEXT,
  route_long_name  TEXT,
  route_type       INT,
  agency_name      TEXT,
  updated_at       TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_routes_short_name ON routes(route_short_name);

CREATE TABLE IF NOT EXISTS stops (
  stop_id     TEXT PRIMARY KEY,
  stop_name   TEXT NOT NULL,
  stop_lat    DOUBLE PRECISION NOT NULL,
  stop_lon    DOUBLE PRECISION NOT NULL,
  updated_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stops_name ON stops(stop_name);
-- Geospatial index using point type (simple for demo; PostGIS can be added later)
CREATE INDEX IF NOT EXISTS idx_stops_geo ON stops USING GIST (POINT(stop_lon, stop_lat));

CREATE TABLE IF NOT EXISTS trips (
  trip_id     TEXT PRIMARY KEY,
  route_id    TEXT NOT NULL REFERENCES routes(route_id) ON DELETE CASCADE,
  service_id  TEXT,
  headsign    TEXT,
  direction_id INT,
  updated_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_trips_route ON trips(route_id);

-- Vehicles observed (optional persistent identity)
CREATE TABLE IF NOT EXISTS vehicles (
  vehicle_id   TEXT PRIMARY KEY,
  label        TEXT,
  updated_at   TIMESTAMPTZ DEFAULT NOW()
);

-- Time-series vehicle positions
CREATE TABLE IF NOT EXISTS vehicle_positions (
  id              BIGSERIAL PRIMARY KEY,
  observed_at     TIMESTAMPTZ NOT NULL,
  vehicle_id      TEXT,
  route_id        TEXT,
  trip_id         TEXT,
  latitude        DOUBLE PRECISION NOT NULL,
  longitude       DOUBLE PRECISION NOT NULL,
  bearing         DOUBLE PRECISION,
  speed_mps       DOUBLE PRECISION,
  delay_seconds   INT,
  raw_payload     TEXT,
  ingested_at     TIMESTAMPTZ DEFAULT NOW()
);

-- Efficient querying by time and dimensions
CREATE INDEX IF NOT EXISTS idx_vp_observed_at ON vehicle_positions(observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_vp_vehicle_time ON vehicle_positions(vehicle_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_vp_route_time ON vehicle_positions(route_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_vp_trip_time ON vehicle_positions(trip_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_vp_geo ON vehicle_positions USING GIST (POINT(longitude, latitude));

-- Aggregates for dashboards (precomputed summaries)
CREATE TABLE IF NOT EXISTS route_delay_agg_hourly (
  bucket_start   TIMESTAMPTZ NOT NULL,
  route_id       TEXT NOT NULL REFERENCES routes(route_id),
  avg_delay_sec  NUMERIC,
  p95_delay_sec  NUMERIC,
  samples        INT,
  PRIMARY KEY (bucket_start, route_id)
);

CREATE INDEX IF NOT EXISTS idx_rda_route_time ON route_delay_agg_hourly(route_id, bucket_start DESC);

-- Latest position per vehicle for quick dashboards
CREATE OR REPLACE VIEW latest_vehicle_positions AS
SELECT DISTINCT ON (vehicle_id)
  vehicle_id,
  route_id,
  trip_id,
  observed_at,
  latitude,
  longitude,
  bearing,
  speed_mps
FROM vehicle_positions
WHERE latitude IS NOT NULL AND longitude IS NOT NULL
ORDER BY vehicle_id, observed_at DESC;


