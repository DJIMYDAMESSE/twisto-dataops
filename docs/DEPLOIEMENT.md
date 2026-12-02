# Versionnement, mise en production et exploitation sur Windows Server

## Git : comment le code évolue

| Règle | Pourquoi |
|---|---|
| `main` protégée : on n'y pousse jamais directement | Ce qui est sur `main` est ce qui tourne en production |
| Une branche par évolution ou correction : `fix/format-date-billettique`, `feat/flux-pr-temps-reel` | Changements isolés, faciles à relire et à annuler |
| Pull request + CI verte obligatoire (`.github/workflows/ci.yml`) | Les tests rejouent tout le scénario sur PostgreSQL avant fusion |
| Messages de commit explicites : `fix(validations): accepter le format de date ISO (#42)` | L'historique sert de documentation |
| Une version taguée par mise en production : `git tag v1.3.0` + `CHANGELOG.md` | On sait exactement ce qui tourne et on peut revenir en arrière |
| Aucun secret dans Git (`.gitignore`, variables d'environnement) | Les mots de passe ne fuient pas dans l'historique |

## Base de données : des scripts rejouables

Les scripts `sql/01` à `06` sont **idempotents** (`IF NOT EXISTS`, `CREATE OR REPLACE`) : `init-db` peut être relancé à chaque
déploiement sans risque. Une évolution de structure = un nouveau script numéroté, jamais la modification d'une table à la main.

## Check-list de mise en production

1. CI verte sur la pull request, relecture faite.
2. Test sur l'environnement de recette avec les fichiers de la veille (copie du Data Lake).
3. Sauvegarde : `pg_dump -Fc twisto > twisto_avant_v1.3.0.dump` (ou sauvegarde SQL Server / Time Travel Snowflake).
4. Déploiement hors des fenêtres de chargement (pas entre 2 h et 7 h).
5. `git checkout v1.3.0` → `python -m twisto_dataops.pipeline init-db`.
6. Relance d'un flux et contrôle dans la console : statut OK, contrôles qualité OK, volumes cohérents.
7. **Retour arrière** si besoin : `git checkout v1.2.0` + `init-db` ; les données se rechargent par MERGE.

## Planification sur Windows Server

Les scripts `scripts/*.bat` activent l'environnement Python et lancent un flux. Les créer dans le Planificateur de tâches :

```bat
schtasks /Create /TN "Twisto\GTFS"        /TR "C:\twisto\scripts\run_gtfs.bat"        /SC DAILY  /ST 02:00 /RU svc_data
schtasks /Create /TN "Twisto\Validations" /TR "C:\twisto\scripts\run_validations.bat" /SC DAILY  /ST 05:30 /RU svc_data
schtasks /Create /TN "Twisto\Mobilites"   /TR "C:\twisto\scripts\run_mobilites.bat"   /SC MINUTE /MO 15  /RU svc_data
schtasks /Create /TN "Twisto\Exports"     /TR "C:\twisto\scripts\run_exports.bat"     /SC DAILY  /ST 06:30 /RU svc_data
```

- Compte de service dédié (`svc_data`), droits minimaux.
- Variables d'environnement système : `TWISTO_DB_DSN`, `TEAMS_WEBHOOK_URL`, `SMTP_PASSWORD`.
- Le code retour non nul d'un `.bat` apparaît dans l'historique du Planificateur ; le détail est dans `logs\twisto.log`
  et dans `ops.run_log`.

## Astreinte

Toute alerte contient le flux, le run_id et l'erreur. Démarche : `docs/FICHE_EXPLOITATION.md` (diagnostic en 4 requêtes,
relance, escalade). La console (`python -m twisto_dataops.ui`) donne la même vue sans écrire de SQL.
