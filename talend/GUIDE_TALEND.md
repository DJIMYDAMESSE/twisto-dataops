# Reproduire les flux dans Talend

Le pipeline Python et les jobs Talend appellent **les mêmes procédures SQL** (`sql/02_staging.sql`, `03_quality.sql`, `04_marts.sql`).
Toute la logique métier (MERGE, quarantaine, contrôles, MART) est donc en base : Talend ne fait que **transporter les fichiers et orchestrer**.
C'est ce qui permet de passer de Python à Talend, ou l'inverse, sans rien réécrire.

> Les fichiers `.item` de Talend ne sont pas fournis : ils se construisent dans Talend Studio en suivant ce guide (environ 1 h).

## Contexte (variables de contexte)

| Variable | Exemple | Rôle |
|---|---|---|
| `db_host`, `db_port`, `db_name` | `localhost`, `5432`, `twisto` | Connexion PostgreSQL (ou SQL Server, voir plus bas) |
| `db_user`, `db_password` | `twisto` | Identifiants (type *Password*) |
| `gtfs_url` | `https://transport.data.gouv.fr/resources/83513/download` | Offre réelle Twisto |
| `datalake_dir` | `C:/twisto/data/lake` | Fichiers bruts |
| `export_dir` | `C:/twisto/data/lake/validations_export` | Exports billettique à charger |
| `run_id` | (calculé) | Identifiant d'exécution |

## Job `J00_INIT_RUN` (sous-job appelé en tPrejob par tous les jobs)

1. `tJava` : `context.run_id = TalendDate.formatDate("yyyyMMdd'T'HHmmss", TalendDate.getCurrentDate()) + "_" + jobName;`
2. `tDBRow` :
   `"INSERT INTO ops.run_log (run_id, flow_name, status) VALUES ('" + context.run_id + "', '" + jobName + "', 'RUNNING')"`

## Job `J10_GTFS_TO_RAW` (offre théorique)

```
tPrejob ── J00_INIT_RUN
tFileFetch (context.gtfs_url → datalake_dir/gtfs/<date>/GTFS_twisto.zip)
  └─OnSubjobOk─ tFileUnarchive
       └─OnSubjobOk─ 6 sous-jobs, un par fichier :
            tFileInputDelimited (séparateur ",", encodage UTF-8, en-tête 1, option CSV avec guillemets "\"")
              → tMap (ajoute run_id = context.run_id)
              → tDBOutput (table raw.gtfs_routes / gtfs_stops / gtfs_trips / gtfs_stop_times / gtfs_calendar / gtfs_calendar_dates,
                           action « Insert », batch 10 000)
       └─OnSubjobOk─ tDBRow  "CALL staging.load_gtfs('" + context.run_id + "')"
       └─OnSubjobOk─ tDBRow  "CALL mart.refresh_reference()"
       └─OnSubjobOk─ tDBRow  "SELECT ops.run_quality_checks('" + context.run_id + "')"
tPostjob ── tDBRow  UPDATE ops.run_log SET status='OK', ended_at=now(), rows_loaded=<NB_LINE cumulé> ...
```

Contrôle « extrait vide » : après chaque `tFileInputDelimited`, un `RunIf`
`((Integer)globalMap.get("tFileInputDelimited_1_NB_LINE")) == 0` vers un `tDie("routes.txt est vide")`.

## Job `J20_VALIDATIONS` (export billettique quotidien)

```
tPrejob ── J00_INIT_RUN
tFileList (export_dir, masque "validations_*.csv")
  → tFileInputDelimited (séparateur ";", en-tête 1)  → tMap (+ run_id) → tDBOutput raw.validations
  └─RunIf NB_LINE == 0 ─ tDie("Fichier vide")
└─OnSubjobOk─ tDBRow   "CALL staging.load_validations('" + context.run_id + "', 2, 5)"
└─OnSubjobOk─ tDBInput "SELECT ops.run_quality_checks('" + context.run_id + "') AS blocking"
                → tJavaRow : globalMap.put("blocking", input_row.blocking);
   ├─RunIf ((Integer)globalMap.get("blocking")) == 0 ─ tDBRow "CALL mart.refresh_validations('" + context.run_id + "')"
   └─RunIf ((Integer)globalMap.get("blocking")) > 0  ─ tDBRow (run_log SKIPPED) + alerte (ci-dessous)
```

## Export XML du dépôt tram (dans `J20_VALIDATIONS`)

```
tFileList (masque "validations_tram_*.xml")
  → tFileInputXML  (boucle XPath : "/ExportValidations/Validation" ;
                    colonnes : "@id", "@horodatage", "Arret", "Ligne", "Titre", "Valideur", "../@depot")
  → tMap (+ run_id) → tDBOutput raw.validations
Contrôle du total : un 2e tFileInputXML lit "/ExportValidations/@nb" ;
RunIf nb annoncé != NB_LINE lu → tDie("Fichier XML tronqué")
```

## Job `J30_OPENDATA` (API REST JSON du portail open data)

```
tLoop (offset de 0 à total_count, pas de 100)
  → tRESTClient  GET https://data.twisto.fr/api/explore/v2.1/catalog/datasets/base-arret/records?limit=100&offset=<offset>
  → tExtractJSONFields (boucle "$.results[*]")
  → tMap (+ dataset_key, run_id) → tDBOutput raw.ods_records (payload en JSON)
Premier appel : lire "$.total_count" pour borner la boucle.
```

## Gestion des erreurs et alertes (dans chaque job)

- `tLogCatcher` (Java exceptions + tDie) → `tMap` → `tDBOutput ops.run_log`
  (status = `KO`, error_msg = `message`) → `tSendMail` vers l'équipe Data.
- Alerte Teams : `tRESTClient` en POST sur l'URL du webhook, corps JSON `{"text": "Flux J20_VALIDATIONS en échec : ..."}`.
- Relance : comme tout est en MERGE, il suffit de relancer le job sur le même fichier.

## Planification

*Build Job* → archive autonome (`.bat`) → **Planificateur de tâches Windows** (Windows Server) :
GTFS chaque nuit à 2 h, validations à 5 h 30, Vélolib toutes les 15 minutes (via le script Python ou un job `tRESTClient` équivalent).

## Et avec SQL Server ?

Les composants deviennent `tMSSqlOutput` / `tMSSqlRow`. Les procédures sont à adapter en T-SQL :
`MERGE` existe aussi (terminer par `;`), `DISTINCT ON` devient `ROW_NUMBER() OVER (PARTITION BY ...) = 1`, et `CALL` devient `EXEC`.
