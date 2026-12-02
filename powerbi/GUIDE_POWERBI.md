# Rapport Power BI « Twisto DataOps »

Le rapport lit uniquement le schéma `mart` : ce sont les jeux de données publiés **après** les contrôles qualité.
Le même modèle est réutilisable tel quel dans **Qlik Cloud**.

> Le fichier `.pbix` n'est pas fourni (il ne se génère pas par code). Ce guide permet de le construire en 30 à 45 minutes.

## 1. Connexion

*Obtenir les données → Base de données PostgreSQL* → serveur `localhost:5432`, base `twisto`, mode **Importation**.
Sélectionner : `mart.dim_date`, `mart.dim_route`, `mart.dim_stop`, `mart.fact_validations_hour`, `mart.fact_offer_day`,
`mart.dim_velolib_station`, `mart.fact_velolib_status`, `mart.v_flow_health`, `mart.v_quality_latest`.

Ou par requête (Power Query, éditeur avancé) : voir `requete_power_query.m`.

## 2. Modèle (schéma en étoile)

| De | Vers | Cardinalité |
|---|---|---|
| `dim_date[date_id]` | `fact_validations_hour[val_date]` | 1 → * |
| `dim_date[date_id]` | `fact_offer_day[service_date]` | 1 → * |
| `dim_route[route_id]` | `fact_validations_hour[route_id]` | 1 → * |
| `dim_route[route_id]` | `fact_offer_day[route_id]` | 1 → * |
| `dim_stop[stop_id]` | `fact_validations_hour[stop_id]` | 1 → * |
| `dim_velolib_station[station_id]` | `fact_velolib_status[station_id]` | 1 → * |

Marquer `dim_date` comme **table de dates** (colonne `date_id`). Trier `day_name` par `iso_dow`.

## 3. Mesures

Toutes les mesures sont dans `mesures.dax` (à coller dans une table de mesures `_Mesures`).

## 4. Pages

1. **Fréquentation** : cartes (Validations, Évolution vs S-1, Part abonnements), courbe par jour, barres par ligne,
   matrice heure × jour de semaine (mise en forme conditionnelle = carte de chaleur des heures de pointe).
2. **Offre vs fréquentation** : barres `Validations par course` par ligne, segment Tram / Bus.
3. **Vélolib** : carte (latitude / longitude des stations), taille = capacité, couleur = taux de remplissage, nombre de stations vides.
4. **Santé des flux** : tableau `v_flow_health` (statut en couleur : OK vert, KO rouge, SKIPPED orange), tableau `v_quality_latest`,
   carte « Flux en anomalie ». C'est la page que l'équipe Data regarde avant 8 h.

## 5. Actualisation

Passerelle de données locale (*on-premises data gateway*) + actualisation planifiée à 7 h 00, après le job de 5 h 30.
