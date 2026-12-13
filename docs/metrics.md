# Métriques

**Français** · [English](metrics.en.md) · [retour au README](../README.md)

Ce que signifie chaque chiffre du tableau de bord et du schéma `bi`, quels trajets il compte et d'où il vient. Les mêmes définitions sont attachées à chaque vue et à chaque colonne dans Postgres (`COMMENT ON`) : `\d+ bi.daily_kpis` dans `make psql` les affiche aussi.

## Périmètre : quels trajets sont comptés

Chaque métrique ne compte que les **trajets propres** : les lignes silver qui ont passé toutes les règles de rejet et qui ne sont pas des doublons.

| Étape | Règle | Effet |
|---|---|---|
| Bronze | Tous les trajets que l'API SODA renvoie pour le jour (`trip_start_timestamp` dans `[jour, jour + 1)`) | CSV brut, vérifié contre le `count(*)` de l'API |
| Rejeté | `trip_id` ou heure de début manquant ; valeur illisible (horodatage, entier, décimal à plus de 2 décimales) ; début hors du jour de la partition ; montant négatif ; doublon de `trip_id` | La ligne va dans `silver/taxi_trips_rejected` avec ses raisons et ses valeurs brutes |
| Propre | Tout le reste | La ligne va dans `silver/taxi_trips` avec ses indicateurs de qualité |

Pour chaque jour, les lignes bronze sont toujours égales aux propres plus les rejetées. Sinon, la tâche silver échoue.

Les indicateurs n'écartent jamais un trajet. Ils précisent seulement quels trajets entrent dans une moyenne :

| Indicateur | Vrai quand | Utilisé par |
|---|---|---|
| `is_duration_valid` | `trip_seconds` est entre 1 et 21 600 (6 h) | durée moyenne |
| `is_distance_valid` | `trip_miles` est au-dessus de 0 et au plus 100 | distance moyenne |
| `is_end_valid` | l'heure de fin existe et n'est pas avant le début | panneau qualité seulement |
| `is_speed_plausible` | vitesse ≤ 80 mph (nulle sauf si durée et distance sont valides) | panneau qualité seulement |
| `is_amount_outlier` | course ou total ≥ 1 000 USD | revenu hors valeurs aberrantes |
| `is_amount_consistent` | `trip_total` égale course + pourboires + péages + suppléments à 0,01 USD près | panneau qualité seulement |
| `is_pickup_area_known` | la zone de prise en charge est entre 1 et 77 | classement des zones |

## KPI

| KPI | Définition | Trajets inclus | Vue et colonne |
|---|---|---|---|
| Trajets | Nombre de trajets propres | tous les propres | `daily_kpis.trips` |
| Revenu | Somme de `trip_total` (USD, décimal exact) | tous les propres ; un trajet sans total compte pour 0 | `daily_kpis.revenue_usd` |
| Revenu hors valeurs aberrantes | Revenu moins les trajets dont la course ou le total atteint 1 000 USD | propres, hors valeurs aberrantes | `daily_kpis.revenue_excl_outliers_usd` |
| Revenu par trajet | Moyenne de `trip_total` | propres avec un total | `daily_kpis.avg_revenue_per_trip_usd` |
| Durée moyenne | Moyenne de `trip_seconds` / 60 | `is_duration_valid` | `daily_kpis.avg_trip_minutes` (avec `duration_trips`) |
| Distance moyenne | Moyenne de `trip_miles` | `is_distance_valid` | `daily_kpis.avg_trip_miles` (avec `distance_trips`) |
| Pourboires sur course | Somme des pourboires / somme des courses | tous les propres | `daily_kpis.tip_to_fare_ratio` |
| Zones de prise en charge en tête | Zones classées par trajets ; les ex æquo partagent un rang | `is_pickup_area_known` | `zone_daily.pickup_rank` (par jour), `top_pickup_zones` (sur la période) |
| Part d'une zone | Trajets de la zone / tous les trajets du jour (Unknown inclus au dénominateur) | tous les propres | `zone_daily.trip_share` |
| Profil horaire | Trajets par heure de prise en charge / nombre de jours de ce type (semaine ou week-end) | tous les propres | `hourly_profile.avg_trips_per_day` |
| Répartition des paiements | Trajets par type de paiement / tous les trajets | tous les propres ; un type manquant devient `Unknown` | `payment_daily.trip_share` |
| Taux de rejet | Lignes rejetées / lignes bronze | bronze | `silver_quality_runs.reject_rate` |

### Moyennes sur plusieurs jours

Les moyennes journalières ne sont pas moyennées à nouveau. Sur une période, une moyenne est repondérée par le nombre de trajets sur lesquels elle a été calculée :

```sql
SELECT sum(avg_trip_minutes * duration_trips) / nullif(sum(duration_trips), 0) AS avg_trip_minutes
FROM bi.daily_kpis
WHERE trip_date >= '2023-01-01' AND trip_date < '2023-02-01';
```

Le tableau de bord fait exactement cela, tout comme `top_pickup_zones` et `hourly_profile`.

## Grain et clés

| Table (`mart`) | Vue (`bi`) | Une ligne par |
|---|---|---|
| `agg_daily` | `daily_kpis` | `trip_date` |
| `agg_zone_daily` | `zone_daily` | `trip_date`, zone de prise en charge (nulle pour Unknown) |
| `agg_hourly` | `hourly`, `hourly_profile` | `trip_date`, `pickup_hour` |
| `agg_payment_daily` | `payment_daily` | `trip_date`, `payment_type` |
| `dim_zone` | (jointe dans les vues de zones) | zone (community area), de 1 à 77 |

Avant la publication, la tâche gold vérifie chaque table contre silver : pour chaque jour, les trajets et le revenu correspondent au centime près, et aucune clé n'apparaît deux fois.

## Porte de qualité

Entre silver et gold, la tâche `check_quality` compare à des limites configurables le taux de rejet (sur la fenêtre et sur le pire jour) et la part de trajets propres touchés par chaque indicateur. Un dépassement fait échouer le run avant toute publication, sauf si le run est lancé avec `QUALITY=warn`. Les contrôles, leurs valeurs sur Q1 2023 et les limites par défaut sont listés dans [le détail des couches](layers.md#porte-de-qualité). Le résultat de chaque run est `quality_gate_status` dans `bi.pipeline_runs`.

## À savoir pour lire les chiffres

- **Heure locale.** Les horodatages SODA sont en heure murale de Chicago, sans fuseau. `trip_date` et `pickup_hour` sont locaux. Le jour du passage à l'heure d'été (2023-03-12), il n'y a pas de 2 h du matin, donc ce jour compte 23 lignes horaires. Le jour du retour à l'heure d'hiver, en novembre, 1 h du matin regroupe deux heures réelles, et un trajet qui la traverse peut afficher une fin avant son début, ce qui le marque `is_end_valid = false`.
- **L'écart de 0,50 USD.** Environ 27 % des trajets de Q1 ont un total supérieur d'exactement 0,50 USD à course + pourboires + péages + suppléments, presque tous payés par carte ou mobile. Le jeu de données n'a pas de colonne pour ce montant. Le revenu utilise `trip_total`, donc il l'inclut ; `is_amount_consistent` marque ces trajets.
- **Pourboires en espèces.** Les pourboires sont rarement enregistrés pour les trajets payés en espèces, donc `tip_to_fare_ratio` est bas dans l'ensemble. Lisez-le par type de paiement dans `payment_daily`.
- **Distances nulles.** Environ 11 % des trajets déclarent 0 mile. Ils comptent dans les trajets et le revenu, mais pas dans la distance moyenne.
- **Zéro rejet sur Q1 2023.** La source est bien formée pour ce trimestre : les problèmes de qualité apparaissent dans les indicateurs, pas dans les rejets.
- **O'Hare.** C'est la deuxième zone par trajets, mais de loin la première par revenu (environ un tiers du total), parce que les trajets vers l'aéroport sont longs.

## Exemples de requêtes (`make psql`, ou tout client connecté en `bi_reader`)

```sql
-- Revenu et trajets par semaine
SELECT week_start, sum(trips) AS trips, sum(revenue_usd) AS revenue_usd
FROM bi.daily_kpis GROUP BY week_start ORDER BY week_start;

-- Les 5 premières zones de prise en charge en février 2023
SELECT pickup_zone, sum(trips) AS trips
FROM bi.zone_daily
WHERE trip_date >= '2023-02-01' AND trip_date < '2023-03-01' AND pickup_community_area IS NOT NULL
GROUP BY pickup_zone ORDER BY trips DESC LIMIT 5;

-- Les heures les plus chargées en semaine
SELECT pickup_hour, avg_trips_per_day FROM bi.hourly_profile
WHERE NOT is_weekend ORDER BY avg_trips_per_day DESC LIMIT 3;

-- Les données sont-elles fraîches et réconciliées ?
SELECT * FROM bi.data_coverage;
SELECT run_id, published_at, silver_status, gold_status FROM bi.pipeline_runs ORDER BY published_at DESC;
```
