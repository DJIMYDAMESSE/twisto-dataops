-- =====================================================================
-- Twisto DataOps - 04 : MART (jeux de données pour Power BI / Qlik)
--   CALL mart.refresh_reference();            -- dimensions + offre (après GTFS)
--   CALL mart.refresh_validations('<run_id>'); -- uniquement si les contrôles BLOQUANTS sont OK
--   CALL mart.refresh_velolib();
-- =====================================================================
CREATE TABLE IF NOT EXISTS mart.dim_route (
    route_id TEXT PRIMARY KEY, route_short_name TEXT, route_long_name TEXT, mode TEXT, route_color TEXT);
CREATE TABLE IF NOT EXISTS mart.dim_stop (
    stop_id TEXT PRIMARY KEY, stop_name TEXT, stop_lat DOUBLE PRECISION, stop_lon DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS mart.dim_date (
    date_id DATE PRIMARY KEY, year INT, month INT, day INT, iso_dow INT, day_name TEXT, is_weekend BOOLEAN);
CREATE TABLE IF NOT EXISTS mart.fact_offer_day (
    service_date DATE, route_id TEXT, nb_trips INT, PRIMARY KEY (service_date, route_id));
CREATE TABLE IF NOT EXISTS mart.fact_validations_hour (
    val_date DATE, val_hour INT, route_id TEXT, stop_id TEXT, depot TEXT, ticket_type TEXT, nb_validations INT);
CREATE INDEX IF NOT EXISTS ix_fvh_date ON mart.fact_validations_hour (val_date);
CREATE TABLE IF NOT EXISTS mart.dim_velolib_station (
    station_id TEXT PRIMARY KEY, name TEXT, lat DOUBLE PRECISION, lon DOUBLE PRECISION, capacity INT);
CREATE TABLE IF NOT EXISTS mart.fact_velolib_status (
    station_id TEXT, snapshot_at TIMESTAMPTZ, bikes_available INT, docks_available INT, fill_rate NUMERIC(5,2),
    PRIMARY KEY (station_id, snapshot_at));

CREATE OR REPLACE PROCEDURE mart.refresh_reference()
LANGUAGE plpgsql AS $$
BEGIN
    TRUNCATE mart.dim_route, mart.dim_stop, mart.fact_offer_day;
    INSERT INTO mart.dim_route SELECT route_id, route_short_name, route_long_name, mode, route_color FROM staging.routes;
    INSERT INTO mart.dim_stop  SELECT stop_id, stop_name, stop_lat, stop_lon FROM staging.stops WHERE COALESCE(location_type, 0) = 0;
    INSERT INTO mart.fact_offer_day (service_date, route_id, nb_trips)
    SELECT sd.service_date, t.route_id, COUNT(*)
    FROM staging.trips t JOIN staging.service_days sd ON sd.service_id = t.service_id
    GROUP BY sd.service_date, t.route_id;
    CALL mart.refresh_dim_date();
END $$;

CREATE OR REPLACE PROCEDURE mart.refresh_dim_date()
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO mart.dim_date
    SELECT d::DATE, EXTRACT(YEAR FROM d), EXTRACT(MONTH FROM d), EXTRACT(DAY FROM d), EXTRACT(ISODOW FROM d),
           (ARRAY['Lundi','Mardi','Mercredi','Jeudi','Vendredi','Samedi','Dimanche'])[EXTRACT(ISODOW FROM d)],
           EXTRACT(ISODOW FROM d) >= 6
    FROM generate_series(
            LEAST((SELECT MIN(service_date) FROM staging.service_days), (SELECT MIN(validated_at)::DATE FROM staging.validations), CURRENT_DATE),
            GREATEST((SELECT MAX(service_date) FROM staging.service_days), (SELECT MAX(validated_at)::DATE FROM staging.validations), CURRENT_DATE),
            INTERVAL '1 day') d
    ON CONFLICT (date_id) DO NOTHING;
END $$;

-- Rechargement ciblé : seuls les jours présents dans l'exécution sont recalculés (rejouable)
CREATE OR REPLACE PROCEDURE mart.refresh_validations(p_run_id TEXT)
LANGUAGE plpgsql AS $$
BEGIN
    CREATE TEMP TABLE tmp_days ON COMMIT DROP AS
    SELECT DISTINCT validated_at::DATE AS d FROM staging.validations WHERE run_id = p_run_id;

    DELETE FROM mart.fact_validations_hour f USING tmp_days t WHERE f.val_date = t.d;
    INSERT INTO mart.fact_validations_hour (val_date, val_hour, route_id, stop_id, depot, ticket_type, nb_validations)
    SELECT v.validated_at::DATE, EXTRACT(HOUR FROM v.validated_at)::INT, v.route_id, v.stop_id, v.depot, v.ticket_type, COUNT(*)
    FROM staging.validations v JOIN tmp_days t ON t.d = v.validated_at::DATE
    GROUP BY 1, 2, 3, 4, 5, 6;
    CALL mart.refresh_dim_date();
END $$;

CREATE OR REPLACE PROCEDURE mart.refresh_velolib()
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO mart.dim_velolib_station SELECT station_id, name, lat, lon, capacity FROM staging.gbfs_stations
    ON CONFLICT (station_id) DO UPDATE SET name = EXCLUDED.name, lat = EXCLUDED.lat, lon = EXCLUDED.lon, capacity = EXCLUDED.capacity;
    INSERT INTO mart.fact_velolib_status
    SELECT s.station_id, s.snapshot_at, s.bikes_available, s.docks_available,
           ROUND(100.0 * s.bikes_available / NULLIF(s.bikes_available + s.docks_available, 0), 2)
    FROM staging.gbfs_status s
    ON CONFLICT (station_id, snapshot_at) DO NOTHING;
END $$;

-- ---------------------------------------------------------------- Vues de supervision (page « Santé des flux »)
CREATE OR REPLACE VIEW mart.v_flow_health AS
SELECT DISTINCT ON (flow_name)
       flow_name, run_id, started_at, ended_at,
       EXTRACT(EPOCH FROM (ended_at - started_at))::INT AS duration_s,
       rows_loaded, status, error_msg
FROM ops.run_log ORDER BY flow_name, started_at DESC;

CREATE OR REPLACE VIEW mart.v_quality_latest AS
SELECT q.* FROM ops.quality_results q
WHERE q.run_id = (SELECT run_id FROM ops.quality_results ORDER BY checked_at DESC LIMIT 1);

CREATE OR REPLACE VIEW mart.v_offer_vs_ridership AS
SELECT o.service_date, o.route_id, r.route_short_name, r.mode, o.nb_trips,
       COALESCE(v.nb_validations, 0) AS nb_validations,
       ROUND(COALESCE(v.nb_validations, 0)::NUMERIC / NULLIF(o.nb_trips, 0), 1) AS validations_per_trip
FROM mart.fact_offer_day o
JOIN mart.dim_route r USING (route_id)
LEFT JOIN (SELECT val_date, route_id, SUM(nb_validations) AS nb_validations
           FROM mart.fact_validations_hour GROUP BY 1, 2) v
       ON v.val_date = o.service_date AND v.route_id = o.route_id;

-- ---------------------------------------------------------------- Rétention du RAW (le Data Lake garde les fichiers)
CREATE OR REPLACE PROCEDURE ops.purge_raw(p_keep_days INT DEFAULT 30)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM raw.gtfs_stop_times        WHERE loaded_at < now() - make_interval(days => p_keep_days);
    DELETE FROM raw.gtfs_trips             WHERE loaded_at < now() - make_interval(days => p_keep_days);
    DELETE FROM raw.gtfs_stops             WHERE loaded_at < now() - make_interval(days => p_keep_days);
    DELETE FROM raw.gtfs_routes            WHERE loaded_at < now() - make_interval(days => p_keep_days);
    DELETE FROM raw.gtfs_calendar          WHERE loaded_at < now() - make_interval(days => p_keep_days);
    DELETE FROM raw.gtfs_calendar_dates    WHERE loaded_at < now() - make_interval(days => p_keep_days);
    DELETE FROM raw.gbfs_station_information WHERE loaded_at < now() - make_interval(days => p_keep_days);
    DELETE FROM raw.gbfs_station_status    WHERE loaded_at < now() - make_interval(days => p_keep_days);
    DELETE FROM raw.validations            WHERE loaded_at < now() - make_interval(days => p_keep_days);
    -- les instantanés open data (ex. P+R) sont conservés : ils servent à l'historique d'occupation
END $$;
