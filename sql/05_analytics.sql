-- =====================================================================
-- Twisto DataOps - 05 : SQL avancé (fonctions d'analyse réutilisées par l'API et l'interface)
-- CTE, fonctions de fenêtrage (RANK, LAG, AVG OVER, NTILE), PERCENTILE_CONT, écart-type, generate_series.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS analytics;

-- 1. Tendance quotidienne : total, moyenne mobile 7 jours, comparaison au même jour de la semaine précédente
CREATE OR REPLACE FUNCTION analytics.daily_trend(p_days INT DEFAULT 35)
RETURNS TABLE (jour DATE, validations BIGINT, moyenne_7j NUMERIC, meme_jour_s1 BIGINT, evolution_pct NUMERIC)
LANGUAGE sql STABLE AS $$
    WITH jours AS (                       -- generate_series : un jour sans donnée apparaît à 0 au lieu de disparaître
        SELECT d::DATE AS jour
        FROM generate_series((SELECT MAX(val_date) FROM mart.fact_validations_hour) - (p_days - 1),
                             (SELECT MAX(val_date) FROM mart.fact_validations_hour), INTERVAL '1 day') d),
    t AS (
        SELECT j.jour, COALESCE(SUM(f.nb_validations), 0)::BIGINT AS validations
        FROM jours j LEFT JOIN mart.fact_validations_hour f ON f.val_date = j.jour
        GROUP BY j.jour)
    SELECT jour, validations,
           ROUND(AVG(validations) OVER (ORDER BY jour ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 0),
           LAG(validations, 7) OVER (ORDER BY jour),
           ROUND(100.0 * (validations - LAG(validations, 7) OVER (ORDER BY jour))
                 / NULLIF(LAG(validations, 7) OVER (ORDER BY jour), 0), 1)
    FROM t ORDER BY jour;
$$;

-- 2. Arrêts les plus fréquentés par ligne (RANK sur partition)
CREATE OR REPLACE FUNCTION analytics.top_stops(p_from DATE, p_to DATE, p_n INT DEFAULT 5)
RETURNS TABLE (ligne TEXT, rang BIGINT, arret TEXT, validations BIGINT, part_ligne_pct NUMERIC)
LANGUAGE sql STABLE AS $$
    WITH par_arret AS (
        SELECT r.route_short_name AS ligne, s.stop_name AS arret, SUM(f.nb_validations)::BIGINT AS validations
        FROM mart.fact_validations_hour f
        JOIN mart.dim_route r USING (route_id)
        JOIN mart.dim_stop  s USING (stop_id)
        WHERE f.val_date BETWEEN p_from AND p_to
        GROUP BY 1, 2),
    classe AS (
        SELECT *, RANK() OVER (PARTITION BY ligne ORDER BY validations DESC) AS rang,
               ROUND(100.0 * validations / SUM(validations) OVER (PARTITION BY ligne), 1) AS part
        FROM par_arret)
    SELECT ligne, rang, arret, validations, part FROM classe WHERE rang <= p_n ORDER BY ligne, rang;
$$;

-- 3. Heures de pointe par mode : part de chaque heure et cumul
CREATE OR REPLACE FUNCTION analytics.peak_hours(p_from DATE, p_to DATE)
RETURNS TABLE (mode TEXT, heure INT, validations BIGINT, part_pct NUMERIC, cumul_pct NUMERIC)
LANGUAGE sql STABLE AS $$
    WITH h AS (
        SELECT r.mode, f.val_hour AS heure, SUM(f.nb_validations)::BIGINT AS validations
        FROM mart.fact_validations_hour f JOIN mart.dim_route r USING (route_id)
        WHERE f.val_date BETWEEN p_from AND p_to GROUP BY 1, 2)
    SELECT mode, heure, validations,
           ROUND(100.0 * validations / SUM(validations) OVER (PARTITION BY mode), 1),
           ROUND(100.0 * SUM(validations) OVER (PARTITION BY mode ORDER BY heure) / SUM(validations) OVER (PARTITION BY mode), 1)
    FROM h ORDER BY mode, heure;
$$;

-- 4. Charge par course : lignes en tension (au-dessus du 90e centile) et quartiles
CREATE OR REPLACE FUNCTION analytics.load_per_trip(p_from DATE, p_to DATE)
RETURNS TABLE (ligne TEXT, mode TEXT, courses BIGINT, validations BIGINT, par_course NUMERIC, quartile INT, en_tension BOOLEAN)
LANGUAGE sql STABLE AS $$
    WITH x AS (
        SELECT route_short_name AS ligne, mode, SUM(nb_trips)::BIGINT AS courses, SUM(nb_validations)::BIGINT AS validations
        FROM mart.v_offer_vs_ridership
        WHERE service_date BETWEEN p_from AND p_to GROUP BY 1, 2),
    y AS (SELECT *, ROUND(validations::NUMERIC / NULLIF(courses, 0), 1) AS par_course FROM x),
    seuil AS (SELECT PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY par_course) AS p90 FROM y)
    SELECT ligne, mode, courses, validations, par_course,
           NTILE(4) OVER (ORDER BY par_course)::INT, par_course > seuil.p90
    FROM y CROSS JOIN seuil ORDER BY par_course DESC;
$$;

-- 5. Détection d'arrêts anormaux (ex. valideur en panne) : écart au même jour des 4 semaines précédentes (z-score)
DROP FUNCTION IF EXISTS analytics.stop_anomalies(DATE, NUMERIC, NUMERIC);
CREATE OR REPLACE FUNCTION analytics.stop_anomalies(p_day DATE, p_z NUMERIC DEFAULT 3, p_min_ref NUMERIC DEFAULT 30,
                                                    p_min_rel NUMERIC DEFAULT 0.2)
RETURNS TABLE (arret TEXT, stop_id TEXT, validations BIGINT, reference NUMERIC, ecart_type NUMERIC, z_score NUMERIC)
LANGUAGE sql STABLE AS $$
    WITH j AS (
        SELECT stop_id, val_date, SUM(nb_validations) AS nb
        FROM mart.fact_validations_hour
        WHERE val_date IN (p_day, p_day - 7, p_day - 14, p_day - 21, p_day - 28)
        GROUP BY 1, 2),
    ref AS (
        SELECT stop_id, AVG(nb) AS moy, STDDEV_SAMP(nb) AS et, COUNT(*) AS n
        FROM j WHERE val_date < p_day GROUP BY 1)
    SELECT s.stop_name, r.stop_id, COALESCE(c.nb, 0)::BIGINT, ROUND(r.moy, 1), ROUND(r.et, 1),
           ROUND((COALESCE(c.nb, 0) - r.moy) / NULLIF(r.et, 0), 2)
    FROM ref r
    LEFT JOIN j c ON c.stop_id = r.stop_id AND c.val_date = p_day
    JOIN mart.dim_stop s ON s.stop_id = r.stop_id
    WHERE r.n >= 3 AND r.moy >= p_min_ref
      AND ABS(COALESCE(c.nb, 0) - r.moy) > p_z * GREATEST(r.et, 1)      -- écart statistiquement fort
      AND ABS(COALESCE(c.nb, 0) - r.moy) > p_min_rel * r.moy            -- ET significatif en volume (20 %)
    ORDER BY 6;
$$;

-- 6. Jours manquants dans un flux (trous dans l'historique)
CREATE OR REPLACE FUNCTION analytics.missing_days(p_from DATE, p_to DATE)
RETURNS TABLE (jour DATE, depot TEXT)
LANGUAGE sql STABLE AS $$
    SELECT d::DATE, dp.depot
    FROM generate_series(p_from, p_to, INTERVAL '1 day') d
    CROSS JOIN (SELECT DISTINCT depot FROM staging.validations) dp
    WHERE NOT EXISTS (SELECT 1 FROM staging.validations v
                      WHERE v.depot = dp.depot AND v.validated_at >= d AND v.validated_at < d + INTERVAL '1 day')
    ORDER BY 1, 2;
$$;
