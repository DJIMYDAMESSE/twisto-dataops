# Performance : diagnostiquer et optimiser

## Méthode

1. **Mesurer** avant de toucher à quoi que ce soit : `EXPLAIN (ANALYZE, BUFFERS)` sur la requête lente.
2. **Lire le plan** : `Seq Scan` sur une grosse table, `rows` estimées très loin des `actual rows`, beaucoup de `Buffers read`.
3. **Corriger la cause** : index adapté au filtre, statistiques à jour (`ANALYZE`), requête réécrite, pré-calcul (vue matérialisée).
4. **Mesurer après**, et garder la preuve.

## Exemple mesuré : le contrôle de complétude

Requête exécutée à chaque chargement (nombre de validations d'un dépôt sur un jour) :

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*) FROM staging.validations
WHERE depot = 'Dépôt Bus Nord' AND validated_at >= '2026-11-30' AND validated_at < '2026-12-01';
```

Mesure sur le **jeu de test local** (653 836 validations simulées, PostgreSQL 16) :

| | Plan | Pages lues | Temps |
|---|---|---|---|
| Sans index | `Parallel Seq Scan` (toute la table) | 11 741 | 39,6 ms |
| Avec `(depot, validated_at)` | `Index Only Scan` | 256 | 0,34 ms |

Sur un an de vraies validations (des dizaines de millions de lignes), l'écart serait de plusieurs secondes à quelques millisecondes.
Refaites la mesure sur vos données avec le notebook (section « Performance »).

## Les choix de `sql/06_performance.sql`

| Élément | Pourquoi |
|---|---|
| Index B-tree `(depot, validated_at)` | Colonne d'égalité d'abord, plage de dates ensuite : c'est l'ordre qui sert le filtre. Index couvrant : la table n'est pas lue (*Index Only Scan*). |
| Index BRIN sur `validated_at` | Table alimentée dans l'ordre chronologique : un BRIN de **24 Ko** (contre 23 Mo pour le B-tree) suffit pour les filtres par période. |
| Index `(stop_id, val_date)` sur le MART | Détection d'arrêts anormaux, qui compare un arrêt à ses semaines précédentes. |
| Vue matérialisée `mart.mv_daily_route` | L'API et l'interface lisent un agrégat pré-calculé ; `REFRESH ... CONCURRENTLY` ne bloque pas les lecteurs (index unique requis). |
| `ANALYZE` après les gros chargements | Sans statistiques à jour, le planificateur choisit de mauvais plans. |

## Autres leviers, selon le volume

- **Partitionnement** de `staging.validations` par mois quand la table dépasse quelques dizaines de millions de lignes :
  purge instantanée (`DROP` d'une partition) et requêtes limitées aux partitions utiles.
- **`COPY`** plutôt que des `INSERT` ligne à ligne : c'est ce qu'utilise l'ingestion (dizaines de milliers de lignes par seconde).
- **Charger par lots** et ne recalculer que les jours touchés : `mart.refresh_validations` supprime et recalcule uniquement les jours du run.
- Sur **SQL Server** : plans d'exécution réels, `SET STATISTICS IO ON`, index couvrants (`INCLUDE`).
- Sur **Snowflake** : pas d'index ; on agit sur les *clustering keys*, la taille de l'entrepôt virtuel et le *pruning* par micro-partitions.
