-- =====================================================================
-- Twisto DataOps - 06 : performance
-- Index ciblés sur les requêtes réellement exécutées, index BRIN pour une table qui grossit par date,
-- vue matérialisée rafraîchie sans bloquer les lecteurs, statistiques à jour.
-- Le protocole de mesure (EXPLAIN ANALYZE avant / après) est dans docs/PERFORMANCE.md.
-- =====================================================================

-- Contrôle de complétude et jours manquants : filtre par jour + dépôt
CREATE INDEX IF NOT EXISTS ix_val_depot_ts ON staging.validations (depot, validated_at);

-- Table alimentée chronologiquement : un BRIN est minuscule et suffit pour les filtres par période
CREATE INDEX IF NOT EXISTS brin_val_ts ON staging.validations USING BRIN (validated_at);

-- Analyses par arrêt (anomalies) et par ligne
CREATE INDEX IF NOT EXISTS ix_fvh_stop_date  ON mart.fact_validations_hour (stop_id, val_date);
CREATE INDEX IF NOT EXISTS ix_fvh_route_date ON mart.fact_validations_hour (route_id, val_date);

-- Quarantaine : consultée par run
CREATE INDEX IF NOT EXISTS ix_quar_run ON ops.quarantine_validations (run_id, reason);

-- Vue matérialisée : fréquentation quotidienne par ligne (lue par l'API et l'interface)
CREATE MATERIALIZED VIEW IF NOT EXISTS mart.mv_daily_route AS
SELECT f.val_date, f.route_id, r.route_short_name, r.mode, SUM(f.nb_validations)::BIGINT AS validations
FROM mart.fact_validations_hour f JOIN mart.dim_route r USING (route_id)
GROUP BY 1, 2, 3, 4;
-- un index unique est requis pour REFRESH ... CONCURRENTLY (les lectures ne sont pas bloquées)
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_daily_route ON mart.mv_daily_route (val_date, route_id);

CREATE OR REPLACE PROCEDURE mart.refresh_mv()
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM mart.mv_daily_route LIMIT 1) THEN
        REFRESH MATERIALIZED VIEW CONCURRENTLY mart.mv_daily_route;
    ELSE
        REFRESH MATERIALIZED VIEW mart.mv_daily_route;   -- première alimentation
    END IF;
END $$;

-- Diagnostic : les plus grosses tables et leurs index
CREATE OR REPLACE VIEW ops.v_table_sizes AS
SELECT n.nspname AS schema, c.relname AS table_name, c.reltuples::BIGINT AS lignes_estimees,
       pg_size_pretty(pg_total_relation_size(c.oid)) AS taille_totale,
       pg_size_pretty(pg_indexes_size(c.oid))        AS taille_index
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'm') AND n.nspname IN ('raw', 'staging', 'mart', 'ops')
ORDER BY pg_total_relation_size(c.oid) DESC;
