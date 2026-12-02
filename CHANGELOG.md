# Historique des versions

## v2.0.0
- Portail open data Twisto (API REST JSON) : arrêts, couleurs des lignes, points de vente, tarifs, autopartage,
  **P+R en temps réel** avec historique d'occupation ; détection de changement de schéma.
- Export billettique du dépôt tram au **format XML** (lecture en flux, total de contrôle).
- SQL avancé (`sql/05_analytics.sql`) et performance (`sql/06_performance.sql`, `docs/PERFORMANCE.md`).
- **API REST** (FastAPI) et **console d'exploitation** web (Gradio).
- Data Lake bronze / silver (Parquet) / gold, exports pour Qlik Cloud, synchronisation Snowflake optionnelle.
- Exercice de maintenance sur un script hérité (`legacy/`, `docs/MAINTENANCE.md`).
- Journal fichier tournant, alerte e-mail, scripts Windows Server, notebook Google Colab.

## v1.0.0
- GTFS Twisto et GBFS Vélolib (données réelles), validations simulées, MERGE idempotent, quarantaine,
  contrôles qualité, journal d'exécution, alertes, publication conditionnelle du MART, tests et CI.
