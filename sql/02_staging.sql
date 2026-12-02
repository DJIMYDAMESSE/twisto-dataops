-- =====================================================================
-- Twisto DataOps - 02 : chargement RAW -> STAGING (procédures rejouables)
-- Appelables depuis Python ou depuis Talend (tDBRow) :
--   CALL staging.load_gtfs('<run_id>');
--   CALL staging.load_gbfs('<run_id>');
--   CALL staging.load_validations('<run_id>');
-- Principe : MERGE sur la clé métier => relancer 1 ou 10 fois donne le même résultat.
-- =====================================================================

-- ---------------------------------------------------------------- GTFS (référentiel d'offre)
CREATE OR REPLACE PROCEDURE staging.load_gtfs(p_run_id TEXT)
LANGUAGE plpgsql AS $$
BEGIN
    -- Lignes
    MERGE INTO staging.routes t
    USING (SELECT DISTINCT ON (route_id)
                  route_id, route_short_name, route_long_name,
                  NULLIF(route_type, '')::INT AS route_type,
                  CASE NULLIF(route_type, '')::INT WHEN 0 THEN 'Tram' WHEN 3 THEN 'Bus' ELSE 'Autre' END AS mode,
                  route_color
           FROM raw.gtfs_routes WHERE run_id = p_run_id AND route_id <> ''
           ORDER BY route_id, loaded_at DESC) s
    ON t.route_id = s.route_id
    WHEN MATCHED THEN UPDATE SET route_short_name = s.route_short_name, route_long_name = s.route_long_name,
         route_type = s.route_type, mode = s.mode, route_color = s.route_color, updated_at = now()
    WHEN NOT MATCHED THEN INSERT (route_id, route_short_name, route_long_name, route_type, mode, route_color)
         VALUES (s.route_id, s.route_short_name, s.route_long_name, s.route_type, s.mode, s.route_color);

    -- Arrêts
    MERGE INTO staging.stops t
    USING (SELECT DISTINCT ON (stop_id)
                  stop_id, stop_name,
                  NULLIF(stop_lat, '')::DOUBLE PRECISION AS stop_lat,
                  NULLIF(stop_lon, '')::DOUBLE PRECISION AS stop_lon,
                  COALESCE(NULLIF(location_type, ''), '0')::INT AS location_type,
                  NULLIF(parent_station, '') AS parent_station
           FROM raw.gtfs_stops WHERE run_id = p_run_id AND stop_id <> ''
           ORDER BY stop_id, loaded_at DESC) s
    ON t.stop_id = s.stop_id
    WHEN MATCHED THEN UPDATE SET stop_name = s.stop_name, stop_lat = s.stop_lat, stop_lon = s.stop_lon,
         location_type = s.location_type, parent_station = s.parent_station, updated_at = now()
    WHEN NOT MATCHED THEN INSERT (stop_id, stop_name, stop_lat, stop_lon, location_type, parent_station)
         VALUES (s.stop_id, s.stop_name, s.stop_lat, s.stop_lon, s.location_type, s.parent_station);

    -- Courses (avec heure de premier départ et nombre d'arrêts, calculés depuis stop_times)
    MERGE INTO staging.trips t
    USING (SELECT tr.trip_id, tr.route_id, tr.service_id,
                  NULLIF(tr.direction_id, '')::INT AS direction_id,
                  st.first_departure, st.nb_stops
           FROM (SELECT DISTINCT ON (trip_id) * FROM raw.gtfs_trips
                 WHERE run_id = p_run_id ORDER BY trip_id, loaded_at DESC) tr
           JOIN (SELECT trip_id,
                        MIN(LPAD(departure_time, 8, '0')) AS first_departure,
                        COUNT(*) AS nb_stops
                 FROM raw.gtfs_stop_times WHERE run_id = p_run_id GROUP BY trip_id) st
             ON st.trip_id = tr.trip_id) s
    ON t.trip_id = s.trip_id
    WHEN MATCHED THEN UPDATE SET route_id = s.route_id, service_id = s.service_id, direction_id = s.direction_id,
         first_departure = s.first_departure, nb_stops = s.nb_stops, updated_at = now()
    WHEN NOT MATCHED THEN INSERT (trip_id, route_id, service_id, direction_id, first_departure, nb_stops)
         VALUES (s.trip_id, s.route_id, s.service_id, s.direction_id, s.first_departure, s.nb_stops);

    -- Arrêts desservis par ligne (utile pour l'analyse et la simulation)
    DELETE FROM staging.route_stops;
    INSERT INTO staging.route_stops (route_id, stop_id, nb_passages)
    SELECT tr.route_id, st.stop_id, COUNT(*)
    FROM raw.gtfs_stop_times st JOIN raw.gtfs_trips tr ON tr.trip_id = st.trip_id AND tr.run_id = p_run_id
    WHERE st.run_id = p_run_id GROUP BY 1, 2;

    -- On retire ce qui n'existe plus dans la nouvelle version du GTFS
    DELETE FROM staging.trips  WHERE trip_id  NOT IN (SELECT trip_id  FROM raw.gtfs_trips  WHERE run_id = p_run_id);
    DELETE FROM staging.routes WHERE route_id NOT IN (SELECT route_id FROM raw.gtfs_routes WHERE run_id = p_run_id);

    -- Jours de service : calendar (jours de semaine) + calendar_dates (ajouts / suppressions)
    DELETE FROM staging.service_days;
    INSERT INTO staging.service_days (service_id, service_date)
    SELECT c.service_id, d::DATE
    FROM raw.gtfs_calendar c
    CROSS JOIN LATERAL generate_series(to_date(c.start_date, 'YYYYMMDD'), to_date(c.end_date, 'YYYYMMDD'), INTERVAL '1 day') d
    WHERE c.run_id = p_run_id
      AND (CASE EXTRACT(ISODOW FROM d)
             WHEN 1 THEN c.monday WHEN 2 THEN c.tuesday WHEN 3 THEN c.wednesday WHEN 4 THEN c.thursday
             WHEN 5 THEN c.friday WHEN 6 THEN c.saturday ELSE c.sunday END) = '1'
    ON CONFLICT DO NOTHING;
    INSERT INTO staging.service_days (service_id, service_date)
    SELECT service_id, to_date(date, 'YYYYMMDD') FROM raw.gtfs_calendar_dates
    WHERE run_id = p_run_id AND exception_type = '1'
    ON CONFLICT DO NOTHING;
    DELETE FROM staging.service_days sd USING raw.gtfs_calendar_dates cd
    WHERE cd.run_id = p_run_id AND cd.exception_type = '2'
      AND sd.service_id = cd.service_id AND sd.service_date = to_date(cd.date, 'YYYYMMDD');
END $$;

-- ---------------------------------------------------------------- GBFS Vélolib
CREATE OR REPLACE PROCEDURE staging.load_gbfs(p_run_id TEXT)
LANGUAGE plpgsql AS $$
BEGIN
    MERGE INTO staging.gbfs_stations t
    USING (SELECT DISTINCT ON (s->>'station_id')
                  s->>'station_id' AS station_id, s->>'name' AS name,
                  (s->>'lat')::DOUBLE PRECISION AS lat, (s->>'lon')::DOUBLE PRECISION AS lon,
                  (s->>'capacity')::INT AS capacity
           FROM raw.gbfs_station_information r,
                jsonb_array_elements(r.payload->'data'->'stations') s
           WHERE r.run_id = p_run_id
           ORDER BY s->>'station_id', r.loaded_at DESC) s
    ON t.station_id = s.station_id
    WHEN MATCHED THEN UPDATE SET name = s.name, lat = s.lat, lon = s.lon, capacity = s.capacity, updated_at = now()
    WHEN NOT MATCHED THEN INSERT (station_id, name, lat, lon, capacity)
         VALUES (s.station_id, s.name, s.lat, s.lon, s.capacity);

    -- Un instantané par exécution : la clé (station, horodatage du flux) évite les doublons
    MERGE INTO staging.gbfs_status t
    USING (SELECT DISTINCT ON (s->>'station_id', to_timestamp((r.payload->>'last_updated')::BIGINT))
                  s->>'station_id' AS station_id,
                  to_timestamp((r.payload->>'last_updated')::BIGINT) AS snapshot_at,
                  (s->>'num_bikes_available')::INT AS bikes_available,
                  (s->>'num_docks_available')::INT AS docks_available,
                  CASE WHEN s ? 'is_renting' THEN (s->>'is_renting') IN ('true', '1') END AS is_renting,
                  to_timestamp(NULLIF(s->>'last_reported', '')::BIGINT) AS last_reported
           FROM raw.gbfs_station_status r,
                jsonb_array_elements(r.payload->'data'->'stations') s
           WHERE r.run_id = p_run_id
           ORDER BY s->>'station_id', to_timestamp((r.payload->>'last_updated')::BIGINT), r.loaded_at DESC) s
    ON t.station_id = s.station_id AND t.snapshot_at = s.snapshot_at
    WHEN MATCHED THEN UPDATE SET bikes_available = s.bikes_available, docks_available = s.docks_available,
         is_renting = s.is_renting, last_reported = s.last_reported
    WHEN NOT MATCHED THEN INSERT (station_id, snapshot_at, bikes_available, docks_available, is_renting, last_reported)
         VALUES (s.station_id, s.snapshot_at, s.bikes_available, s.docks_available, s.is_renting, s.last_reported);
END $$;

-- ---------------------------------------------------------------- Validations
-- 1) les lignes invalides partent en quarantaine (avec la raison)
-- 2) les lignes valides sont dédoublonnées puis fusionnées (MERGE)
CREATE OR REPLACE PROCEDURE staging.load_validations(p_run_id TEXT, p_offhours_start INT DEFAULT 2, p_offhours_end INT DEFAULT 5)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM ops.quarantine_validations WHERE run_id = p_run_id;   -- rejouable

    CREATE TEMP TABLE tmp_val ON COMMIT DROP AS
    SELECT r.*,
           CASE WHEN r.validated_at ~ '^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}$'
                THEN r.validated_at::TIMESTAMP END AS ts
    FROM raw.validations r WHERE r.run_id = p_run_id;

    INSERT INTO ops.quarantine_validations (validation_id, validated_at, stop_id, route_id, depot, reason, run_id)
    SELECT validation_id, validated_at, stop_id, route_id, depot,
           CASE WHEN ts IS NULL THEN 'horodatage illisible'
                WHEN EXTRACT(HOUR FROM ts) >= p_offhours_start AND EXTRACT(HOUR FROM ts) < p_offhours_end
                     THEN 'validation hors heures de service'
                WHEN NOT EXISTS (SELECT 1 FROM staging.stops s WHERE s.stop_id = v.stop_id) THEN 'arrêt inconnu du référentiel GTFS'
                ELSE 'ligne inconnue du référentiel GTFS' END,
           p_run_id
    FROM tmp_val v
    WHERE ts IS NULL
       OR (EXTRACT(HOUR FROM ts) >= p_offhours_start AND EXTRACT(HOUR FROM ts) < p_offhours_end)
       OR NOT EXISTS (SELECT 1 FROM staging.stops  s WHERE s.stop_id  = v.stop_id)
       OR NOT EXISTS (SELECT 1 FROM staging.routes r WHERE r.route_id = v.route_id);

    MERGE INTO staging.validations t
    USING (SELECT DISTINCT ON (validation_id)
                  validation_id, ts AS validated_at, stop_id, route_id, ticket_type, device_id, depot
           FROM tmp_val v
           WHERE ts IS NOT NULL
             AND NOT (EXTRACT(HOUR FROM ts) >= p_offhours_start AND EXTRACT(HOUR FROM ts) < p_offhours_end)
             AND EXISTS (SELECT 1 FROM staging.stops  s WHERE s.stop_id  = v.stop_id)
             AND EXISTS (SELECT 1 FROM staging.routes r WHERE r.route_id = v.route_id)
           ORDER BY validation_id, loaded_at DESC) s
    ON t.validation_id = s.validation_id
    WHEN MATCHED THEN UPDATE SET validated_at = s.validated_at, stop_id = s.stop_id, route_id = s.route_id,
         ticket_type = s.ticket_type, device_id = s.device_id, depot = s.depot, run_id = p_run_id, updated_at = now()
    WHEN NOT MATCHED THEN INSERT (validation_id, validated_at, stop_id, route_id, ticket_type, device_id, depot, run_id)
         VALUES (s.validation_id, s.validated_at, s.stop_id, s.route_id, s.ticket_type, s.device_id, s.depot, p_run_id);
END $$;
