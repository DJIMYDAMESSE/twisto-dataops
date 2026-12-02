-- =====================================================================
-- Twisto DataOps - 03 : contrôles qualité automatiques
--   SELECT ops.run_quality_checks('<run_id>');  -> nombre de contrôles BLOQUANTS en échec
-- Chaque contrôle écrit une ligne dans ops.quality_results (rejouable).
-- =====================================================================
CREATE OR REPLACE FUNCTION ops.add_check(p_run TEXT, p_name TEXT, p_target TEXT, p_sev TEXT, p_failed BIGINT, p_details TEXT)
RETURNS VOID LANGUAGE sql AS $$
    INSERT INTO ops.quality_results (run_id, check_name, target, severity, status, failed_rows, details)
    VALUES (p_run, p_name, p_target, p_sev, CASE WHEN p_failed > 0 THEN 'KO' ELSE 'OK' END, p_failed, p_details)
    ON CONFLICT (run_id, check_name) DO UPDATE
       SET status = EXCLUDED.status, failed_rows = EXCLUDED.failed_rows, details = EXCLUDED.details, checked_at = now();
$$;

CREATE OR REPLACE FUNCTION ops.run_quality_checks(
    p_run_id TEXT,
    p_min_ratio NUMERIC DEFAULT 0.7,          -- complétude : seuil vs moyenne historique
    p_lat_min NUMERIC DEFAULT 49.05, p_lat_max NUMERIC DEFAULT 49.36,   -- périmètre Caen la Mer (approx.)
    p_lon_min NUMERIC DEFAULT -0.62, p_lon_max NUMERIC DEFAULT -0.17)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_n BIGINT; v_det TEXT; has_val BOOLEAN;
BEGIN
    SELECT EXISTS (SELECT 1 FROM raw.validations WHERE run_id = p_run_id) INTO has_val;

    IF has_val THEN
        -- 1. Complétude (BLOQUANT) : validations par dépôt et par jour
        --    >= p_min_ratio x moyenne des 4 mêmes jours de semaine précédents.
        --    Un couple (jour, dépôt) totalement absent du flux est aussi détecté.
        WITH run_days AS (
                SELECT DISTINCT validated_at::DATE AS d FROM raw.validations
                WHERE run_id = p_run_id AND validated_at ~ '^\d{4}-\d{2}-\d{2}'),
             depots AS (SELECT DISTINCT depot FROM staging.validations),
             daily AS (SELECT validated_at::DATE AS d, depot, COUNT(*) AS nb
                       FROM staging.validations GROUP BY 1, 2),
             cmp AS (
                SELECT rd.d, dp.depot, COALESCE(cur.nb, 0) AS nb,
                       (SELECT AVG(h.nb) FROM daily h
                        WHERE h.depot = dp.depot AND h.d IN (rd.d - 7, rd.d - 14, rd.d - 21, rd.d - 28)) AS ref,
                       (SELECT COUNT(*) FROM daily h
                        WHERE h.depot = dp.depot AND h.d IN (rd.d - 7, rd.d - 14, rd.d - 21, rd.d - 28)) AS n_ref
                FROM run_days rd CROSS JOIN depots dp
                LEFT JOIN daily cur ON cur.d = rd.d AND cur.depot = dp.depot)
        SELECT COUNT(*), string_agg(format('%s %s : %s validations (réf. %s)', d, depot, nb, ROUND(ref)), ' ; ' ORDER BY d, depot)
          INTO v_n, v_det
        FROM cmp WHERE n_ref >= 2 AND nb < p_min_ratio * ref;
        PERFORM ops.add_check(p_run_id, 'completude_validations', 'staging.validations', 'BLOCKING', v_n, v_det);

        -- 2. Doublons reçus (AVERTISSEMENT : le MERGE les absorbe, mais la source est à signaler)
        SELECT COUNT(*) - COUNT(DISTINCT validation_id) INTO v_n FROM raw.validations WHERE run_id = p_run_id;
        PERFORM ops.add_check(p_run_id, 'doublons_recus', 'raw.validations', 'WARNING', v_n,
                              'Lignes en double dans le fichier reçu (absorbées par le MERGE)');

        -- 3. Cohérence horaire et référentiel (lignes mises en quarantaine)
        SELECT COUNT(*) INTO v_n FROM ops.quarantine_validations
        WHERE run_id = p_run_id AND reason = 'validation hors heures de service';
        PERFORM ops.add_check(p_run_id, 'validations_hors_service', 'ops.quarantine_validations', 'WARNING', v_n, NULL);

        SELECT COUNT(*) INTO v_n FROM ops.quarantine_validations
        WHERE run_id = p_run_id AND reason IN ('arrêt inconnu du référentiel GTFS', 'ligne inconnue du référentiel GTFS', 'horodatage illisible');
        PERFORM ops.add_check(p_run_id, 'validations_referentiel', 'ops.quarantine_validations', 'WARNING', v_n, NULL);
    END IF;

    -- 4. Géographie des arrêts GTFS (AVERTISSEMENT)
    SELECT COUNT(*) INTO v_n FROM staging.stops
    WHERE stop_lat IS NOT NULL
      AND (stop_lat NOT BETWEEN p_lat_min AND p_lat_max OR stop_lon NOT BETWEEN p_lon_min AND p_lon_max);
    PERFORM ops.add_check(p_run_id, 'arrets_hors_perimetre', 'staging.stops', 'WARNING', v_n,
                          'Arrêts hors du périmètre Caen la Mer (ex. lignes régionales présentes dans le fichier)');

    SELECT COUNT(*) INTO v_n FROM staging.stops WHERE stop_lat IS NULL OR stop_lon IS NULL;
    PERFORM ops.add_check(p_run_id, 'arrets_sans_coordonnees', 'staging.stops', 'WARNING', v_n, NULL);

    -- 5. Vélolib : stations hors périmètre et stations muettes depuis plus de 2 h
    IF EXISTS (SELECT 1 FROM raw.gbfs_station_status WHERE run_id = p_run_id) THEN
        SELECT COUNT(*) INTO v_n FROM staging.gbfs_stations
        WHERE lat NOT BETWEEN p_lat_min AND p_lat_max OR lon NOT BETWEEN p_lon_min AND p_lon_max;
        PERFORM ops.add_check(p_run_id, 'velolib_hors_perimetre', 'staging.gbfs_stations', 'WARNING', v_n, NULL);

        SELECT COUNT(*), string_agg(st.station_id, ', ') INTO v_n, v_det
        FROM staging.gbfs_status st
        WHERE st.snapshot_at = (SELECT MAX(snapshot_at) FROM staging.gbfs_status)
          AND st.last_reported < st.snapshot_at - INTERVAL '2 hours';
        PERFORM ops.add_check(p_run_id, 'velolib_stations_muettes', 'staging.gbfs_status', 'WARNING', v_n, v_det);
    END IF;

    SELECT COUNT(*) INTO v_n FROM ops.quality_results
    WHERE run_id = p_run_id AND severity = 'BLOCKING' AND status = 'KO';
    RETURN v_n;
END $$;
