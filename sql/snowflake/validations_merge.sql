-- Variante Snowflake du chargement des validations (même logique que sql/02_staging.sql).
-- Non exécutée dans ce projet : à valider sur un compte d'essai Snowflake.
-- Différence principale avec PostgreSQL : QUALIFY remplace DISTINCT ON.
MERGE INTO staging.validations t
USING (
    SELECT validation_id, TRY_TO_TIMESTAMP(validated_at) AS validated_at, stop_id, route_id,
           ticket_type, device_id, depot
    FROM raw.validations
    WHERE run_id = $run_id
      AND TRY_TO_TIMESTAMP(validated_at) IS NOT NULL
      AND HOUR(TRY_TO_TIMESTAMP(validated_at)) NOT BETWEEN 2 AND 4
      AND stop_id  IN (SELECT stop_id  FROM staging.stops)
      AND route_id IN (SELECT route_id FROM staging.routes)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY validation_id ORDER BY loaded_at DESC) = 1
) s
ON t.validation_id = s.validation_id
WHEN MATCHED THEN UPDATE SET validated_at = s.validated_at, stop_id = s.stop_id, route_id = s.route_id,
     ticket_type = s.ticket_type, device_id = s.device_id, depot = s.depot, run_id = $run_id
WHEN NOT MATCHED THEN INSERT (validation_id, validated_at, stop_id, route_id, ticket_type, device_id, depot, run_id)
     VALUES (s.validation_id, s.validated_at, s.stop_id, s.route_id, s.ticket_type, s.device_id, s.depot, $run_id);
-- En cas d'erreur : Time Travel, ex. SELECT * FROM staging.validations AT(OFFSET => -3600);
