-- =====================================================================
-- Twisto DataOps - 01 : schémas et tables
-- PostgreSQL 15+ (MERGE). Script idempotent : peut être rejoué.
--   raw      : données telles que reçues (texte), + run_id / loaded_at
--   staging  : données typées, dédoublonnées, chargées par MERGE
--   mart     : jeux de données prêts pour Power BI / Qlik
--   ops      : journal d'exécution, résultats qualité, quarantaine
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;

-- ---------------------------------------------------------------- OPS
CREATE TABLE IF NOT EXISTS ops.run_log (
    run_id       TEXT        NOT NULL,
    flow_name    TEXT        NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at     TIMESTAMPTZ,
    rows_loaded  BIGINT,
    status       TEXT        NOT NULL DEFAULT 'RUNNING',   -- RUNNING / OK / KO / SKIPPED
    source_file  TEXT,
    error_msg    TEXT,
    PRIMARY KEY (run_id, flow_name)
);

CREATE TABLE IF NOT EXISTS ops.quality_results (
    run_id       TEXT        NOT NULL,
    check_name   TEXT        NOT NULL,
    target       TEXT        NOT NULL,
    severity     TEXT        NOT NULL,                     -- BLOCKING / WARNING
    status       TEXT        NOT NULL,                     -- OK / KO
    failed_rows  BIGINT      NOT NULL DEFAULT 0,
    details      TEXT,
    checked_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, check_name)
);

-- ---------------------------------------------------------------- RAW : GTFS (offre théorique réelle Twisto)
CREATE TABLE IF NOT EXISTS raw.gtfs_routes (
    route_id TEXT, agency_id TEXT, route_short_name TEXT, route_long_name TEXT,
    route_type TEXT, route_color TEXT, route_text_color TEXT,
    run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS raw.gtfs_stops (
    stop_id TEXT, stop_code TEXT, stop_name TEXT, stop_lat TEXT, stop_lon TEXT,
    location_type TEXT, parent_station TEXT, wheelchair_boarding TEXT,
    run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS raw.gtfs_trips (
    route_id TEXT, service_id TEXT, trip_id TEXT, trip_headsign TEXT, direction_id TEXT,
    run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS raw.gtfs_stop_times (
    trip_id TEXT, arrival_time TEXT, departure_time TEXT, stop_id TEXT, stop_sequence TEXT,
    run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS raw.gtfs_calendar (
    service_id TEXT, monday TEXT, tuesday TEXT, wednesday TEXT, thursday TEXT, friday TEXT,
    saturday TEXT, sunday TEXT, start_date TEXT, end_date TEXT,
    run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS raw.gtfs_calendar_dates (
    service_id TEXT, date TEXT, exception_type TEXT,
    run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());

-- ---------------------------------------------------------------- RAW : GBFS Vélolib (disponibilité réelle)
CREATE TABLE IF NOT EXISTS raw.gbfs_station_information (
    payload JSONB, run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS raw.gbfs_station_status (
    payload JSONB, run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());

-- ---------------------------------------------------------------- RAW : portail open data Twisto (API REST JSON)
CREATE TABLE IF NOT EXISTS raw.ods_records (
    dataset_key TEXT NOT NULL, payload JSONB NOT NULL, run_id TEXT NOT NULL, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE INDEX IF NOT EXISTS ix_ods_key_run ON raw.ods_records (dataset_key, run_id);
CREATE TABLE IF NOT EXISTS ops.schema_registry (
    dataset_key TEXT PRIMARY KEY, fields TEXT[] NOT NULL,
    first_seen TIMESTAMPTZ DEFAULT now(), last_seen TIMESTAMPTZ DEFAULT now());

-- ---------------------------------------------------------------- RAW : validations billettique (SIMULÉES)
CREATE TABLE IF NOT EXISTS raw.validations (
    validation_id TEXT, validated_at TEXT, stop_id TEXT, route_id TEXT,
    ticket_type TEXT, device_id TEXT, depot TEXT,
    run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());

-- ---------------------------------------------------------------- STAGING
CREATE TABLE IF NOT EXISTS staging.routes (
    route_id TEXT PRIMARY KEY, route_short_name TEXT, route_long_name TEXT,
    route_type INT, mode TEXT, route_color TEXT, updated_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS staging.stops (
    stop_id TEXT PRIMARY KEY, stop_name TEXT, stop_lat DOUBLE PRECISION, stop_lon DOUBLE PRECISION,
    location_type INT, parent_station TEXT, updated_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS staging.trips (
    trip_id TEXT PRIMARY KEY, route_id TEXT, service_id TEXT, direction_id INT,
    first_departure TEXT, nb_stops INT, updated_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS staging.route_stops (
    route_id TEXT, stop_id TEXT, nb_passages INT, PRIMARY KEY (route_id, stop_id));
CREATE TABLE IF NOT EXISTS staging.service_days (
    service_id TEXT, service_date DATE, PRIMARY KEY (service_id, service_date));
CREATE TABLE IF NOT EXISTS staging.gbfs_stations (
    station_id TEXT PRIMARY KEY, name TEXT, lat DOUBLE PRECISION, lon DOUBLE PRECISION,
    capacity INT, updated_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS staging.gbfs_status (
    station_id TEXT, snapshot_at TIMESTAMPTZ, bikes_available INT, docks_available INT,
    is_renting BOOLEAN, last_reported TIMESTAMPTZ, PRIMARY KEY (station_id, snapshot_at));
CREATE TABLE IF NOT EXISTS staging.validations (
    validation_id TEXT PRIMARY KEY, validated_at TIMESTAMP, stop_id TEXT, route_id TEXT,
    ticket_type TEXT, device_id TEXT, depot TEXT, run_id TEXT, updated_at TIMESTAMPTZ DEFAULT now());
CREATE INDEX IF NOT EXISTS ix_val_date ON staging.validations ((validated_at::date), depot);
CREATE TABLE IF NOT EXISTS ops.quarantine_validations (
    validation_id TEXT, validated_at TEXT, stop_id TEXT, route_id TEXT, depot TEXT,
    reason TEXT, run_id TEXT, quarantined_at TIMESTAMPTZ DEFAULT now());
