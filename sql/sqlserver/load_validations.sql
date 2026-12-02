-- =====================================================================
-- Variante SQL Server (T-SQL) de staging.load_validations (sql/02_staging.sql).
-- NON EXÉCUTÉE dans ce projet : à valider sur SQL Server Express / Developer (gratuits).
-- Différences avec PostgreSQL : ROW_NUMBER() au lieu de DISTINCT ON, TRY_CONVERT au lieu de la regex,
-- EXEC au lieu de CALL, MERGE terminé par un point-virgule, TRY...CATCH pour la gestion d'erreurs.
-- =====================================================================
CREATE OR ALTER PROCEDURE staging.load_validations
    @run_id NVARCHAR(50), @offhours_start INT = 2, @offhours_end INT = 5
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        BEGIN TRANSACTION;

        DELETE FROM ops.quarantine_validations WHERE run_id = @run_id;

        SELECT r.*, TRY_CONVERT(DATETIME2(0), REPLACE(r.validated_at, 'T', ' '), 120) AS ts
        INTO #val
        FROM raw.validations r WHERE r.run_id = @run_id;

        INSERT INTO ops.quarantine_validations (validation_id, validated_at, stop_id, route_id, depot, reason, run_id)
        SELECT validation_id, validated_at, stop_id, route_id, depot,
               CASE WHEN ts IS NULL THEN N'horodatage illisible'
                    WHEN DATEPART(HOUR, ts) >= @offhours_start AND DATEPART(HOUR, ts) < @offhours_end
                         THEN N'validation hors heures de service'
                    WHEN NOT EXISTS (SELECT 1 FROM staging.stops s WHERE s.stop_id = v.stop_id) THEN N'arrêt inconnu du référentiel GTFS'
                    ELSE N'ligne inconnue du référentiel GTFS' END,
               @run_id
        FROM #val v
        WHERE ts IS NULL
           OR (DATEPART(HOUR, ts) >= @offhours_start AND DATEPART(HOUR, ts) < @offhours_end)
           OR NOT EXISTS (SELECT 1 FROM staging.stops  s WHERE s.stop_id  = v.stop_id)
           OR NOT EXISTS (SELECT 1 FROM staging.routes r WHERE r.route_id = v.route_id);

        WITH valides AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY validation_id ORDER BY loaded_at DESC) AS rn
            FROM #val v
            WHERE ts IS NOT NULL
              AND NOT (DATEPART(HOUR, ts) >= @offhours_start AND DATEPART(HOUR, ts) < @offhours_end)
              AND EXISTS (SELECT 1 FROM staging.stops  s WHERE s.stop_id  = v.stop_id)
              AND EXISTS (SELECT 1 FROM staging.routes r WHERE r.route_id = v.route_id))
        MERGE staging.validations AS t
        USING (SELECT * FROM valides WHERE rn = 1) AS s
        ON t.validation_id = s.validation_id
        WHEN MATCHED THEN UPDATE SET validated_at = s.ts, stop_id = s.stop_id, route_id = s.route_id,
             ticket_type = s.ticket_type, device_id = s.device_id, depot = s.depot, run_id = @run_id, updated_at = SYSDATETIME()
        WHEN NOT MATCHED THEN INSERT (validation_id, validated_at, stop_id, route_id, ticket_type, device_id, depot, run_id)
             VALUES (s.validation_id, s.ts, s.stop_id, s.route_id, s.ticket_type, s.device_id, s.depot, @run_id);

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;   -- l'erreur remonte à l'appelant (Talend / Python) qui journalise le KO
    END CATCH
END;
GO
-- Appel : EXEC staging.load_validations @run_id = N'20261201T053000_ab12cd';
