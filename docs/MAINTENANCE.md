# Exercice de maintenance : reprendre un traitement existant

`legacy/import_validations_legacy.py` est un import « historique » volontairement défectueux.
Il illustre le cœur du poste : **reprendre un développement existant, comprendre son fonctionnement et corriger les anomalies**.

## L'incident

> Lundi, 8 h : le tableau de bord de fréquentation est vide pour dimanche.
> Le script de nuit a pourtant affiché « Import terminé », et personne n'a été alerté.

## La démarche

| Étape | Ce que je fais | Dans ce cas |
|---|---|---|
| 1. Reproduire | Relancer le traitement sur le fichier de la veille, dans un environnement de test | Le script affiche « Import terminé »… et 0 ligne est chargée |
| 2. Observer | Logs, volumes en base, fichier source | Aucun log ; `SELECT COUNT(*)` = 0 ; le fichier contient bien des milliers de lignes |
| 3. Lire le code | Suivre le chemin d'une ligne du fichier jusqu'à la base | `except: pass` avale toutes les erreurs |
| 4. Isoler la cause | Retirer le `try/except`, relancer sur 1 ligne | `ValueError: time data '2026-12-01 07:12:33' does not match format '%d/%m/%Y %H:%M:%S'` : **l'éditeur est passé au format ISO** |
| 5. Corriger | Corriger la cause **et** les défauts qui ont empêché de la voir | Voir le tableau ci-dessous |
| 6. Prouver | Test de non-régression, relance, contrôle des volumes | `tests/test_legacy.py` |
| 7. Documenter | Fiche d'exploitation, message de commit, ticket | `docs/FICHE_EXPLOITATION.md` |

## Les 7 défauts et leur correction

| # | Défaut dans le code hérité | Conséquence | Correction (dans `src/twisto_dataops/`) |
|---|---|---|---|
| 1 | `except: pass` | Échec silencieux : 0 ligne, « Import terminé » | Exceptions remontées, journal `ops.run_log` en KO, alerte (`common.run_logged`) |
| 2 | Format de date figé `%d/%m/%Y` | Toutes les lignes rejetées au changement de format | Contrôle du format en SQL ; ligne illisible → quarantaine avec la raison (`staging.load_validations`) |
| 3 | Aucun contrôle de volume | Un fichier vide ou incomplet passe inaperçu | Extrait vide = erreur ; contrôle de complétude bloquant (`sql/03_quality.sql`) |
| 4 | SQL construit par concaténation | Plantage sur une apostrophe (« Côte d'Albâtre »), injection SQL possible | Requêtes paramétrées et `COPY` |
| 5 | Un `commit` par ligne | Import 100 fois plus lent | `COPY` en une transaction : tout ou rien |
| 6 | Pas de clé ni de dédoublonnage | Relancer double les données | `MERGE` sur `validation_id` : relance sans risque |
| 7 | Mot de passe dans le code, fichier ouvert sans encodage | Secret dans Git ; accents corrompus sous Windows | Variable d'environnement `TWISTO_DB_DSN` ; `encoding="utf-8"` explicite |

## Le reproduire

```bash
python -m twisto_dataops.pipeline simulate --days 1
python legacy/import_validations_legacy.py data/lake/validations_export/validations_AAAAMMJJ.csv   # « Import terminé »
psql -c "SELECT COUNT(*) FROM legacy.validations"                                                 # 0
pytest tests/test_legacy.py -v                                                                    # les défauts, prouvés par des tests
```

## En entretien

« Face à un incident, je ne corrige pas seulement la cause visible (le format de date).
Je corrige aussi ce qui l'a rendue invisible : l'erreur avalée, l'absence de contrôle de volume et l'absence d'alerte.
Sinon, le prochain changement de format produira le même lundi matin. »
