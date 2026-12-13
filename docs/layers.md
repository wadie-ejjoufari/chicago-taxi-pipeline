# Ce que fait chaque couche

**Français** · [English](layers.en.md) · [retour au README](../README.md)

## Bronze : brut, partitionné, non modifié

Pour chaque jour, la tâche :

1. interroge `count(*)` ;
2. télécharge les pages CSV telles que l'API les renvoie dans un préfixe `attempt=<id>`, en vérifiant l'en-tête de chaque page ;
3. compare le total au `count(*)` ;
4. écrit `_manifest.json` en dernier : clés, nombre de lignes, octets et SHA-256 de chaque page, plus la requête source ;
5. supprime seulement ensuite les tentatives précédentes.

Un jour déjà présent est sauté, sauf avec `force_download`. Même dans ce cas, les données valides ne sont jamais supprimées avant que leur remplaçante soit complète.

## Silver : typé, dédupliqué, contrôlé

Spark relit uniquement les fichiers listés dans les manifestes, avec un schéma explicite et `FAILFAST`.

- **Typage strict** : horodatages en `TIMESTAMP_NTZ` (heure locale de Chicago), entiers et montants validés par expression régulière avant conversion. `"7.6"` ne devient pas `7`, `"47.004"` n'est pas arrondi : ces valeurs sont rejetées. Montants en `decimal(10,2)`.
- **Rejets** vers une table dédiée, avec la liste des raisons et la ligne brute :
  - identifiant ou début manquant ;
  - valeur illisible ;
  - début hors du jour de la partition ;
  - montant négatif ;
  - doublon de `trip_id` dans la fenêtre traitée. Le départage est déterministe : la tentative la plus ancienne, puis le fichier, puis le hash de la ligne.
- **Indicateurs de qualité** conservés sur les lignes propres, sans les écarter :
  - durée de 1 s à 6 h ;
  - distance de plus de 0 à 100 miles ;
  - fin présente et pas avant le début ;
  - vitesse de 80 mph au plus ;
  - montant d'au moins 1 000 USD ;
  - total cohérent avec ses composantes ;
  - zone de prise en charge connue.
- **Réconciliation** : pour chaque jour, bronze = propres + rejetées. Sinon la tâche échoue, après avoir écrit son rapport.

## Porte de qualité

La tâche `check_quality` relit le rapport silver, sans Spark, et compare chaque taux à une limite. Si une limite est dépassée, le run échoue avant gold : rien n'est publié. Le rapport de la porte (`ops/quality/gate/…`) liste chaque contrôle, sa valeur, sa limite et son résultat. Il est publié dans `ops.quality_reports`, et son statut apparaît dans `bi.pipeline_runs` et sur le tableau de bord.

| Contrôle | Ce qui est mesuré | Q1 2023 | Limite par défaut |
|---|---|---|---|
| `reject_rate` | lignes rejetées / lignes bronze, sur la fenêtre | 0 % | 1 % |
| `worst_day_reject_rate` | le même taux, sur le pire jour | 0 % | 5 % |
| `invalid_duration` | trajets propres de durée manquante, nulle ou de plus de 6 h | 2,07 % | 5 % |
| `invalid_distance` | distance manquante, nulle ou de plus de 100 miles | 10,67 % | 20 % |
| `invalid_end` | fin manquante ou avant le début | 0,003 % | 1 % |
| `implausible_speed` | plus de 80 mph | 0,08 % | 1 % |
| `amount_outlier` | course ou total d'au moins 1 000 USD | 0,002 % | 0,1 % |
| `inconsistent_amount` | total différent de la somme de ses composantes | 27,06 % | 40 % |
| `unknown_pickup` | zone de prise en charge inconnue | 6,06 % | 15 % |

Chaque limite laisse une marge nette au-dessus de sa valeur de Q1 : au moins deux fois pour sept des neuf contrôles, et 1,5 à 1,9 fois pour `inconsistent_amount` et `invalid_distance`, fréquents dans la source. La porte détecte une source qui se dégrade, pas le bruit normal. Chacune se règle par variable d'environnement (voir [Configuration](configuration.md)). Pour explorer une autre période sans être bloqué, `make run QUALITY=warn` (ou le paramètre `enforce_quality_gate=false`) journalise les dépassements, marque la porte `warned` et laisse le run continuer.

## Gold : marts métier

| Table | Grain | Contenu |
|---|---|---|
| `agg_daily` | jour | trajets, revenu (somme de `trip_total`), revenu hors valeurs aberrantes, composantes, revenu par trajet, durée et distance moyennes, compteurs d'exclusions |
| `agg_zone_daily` | jour × zone de prise en charge | mêmes métriques, rang parmi les zones connues, part du jour, ligne `Unknown` |
| `agg_hourly` | jour × heure | mêmes métriques |
| `agg_payment_daily` | jour × moyen de paiement | mêmes métriques |
| `dim_zone` | zone | les 77 *community areas* officielles, issues du jeu de données de la Ville |

Toutes les tables partagent une seule définition des métriques. Les moyennes de durée et de distance n'utilisent que les trajets valides pour ce critère. Avant publication, chaque table est comparée à silver, jour par jour : mêmes trajets, même revenu au centime près, aucune clé en double.

## Exposition

La publication relit le gold de la fenêtre avec `pyarrow`, sans Spark. Elle écrit ensuite dans PostgreSQL en **une seule transaction**, sous verrou consultatif :

1. DDL idempotent ;
2. détection de dérive de colonnes ;
3. recréation des vues `bi` et des droits ;
4. `dim_zone` en upsert ;
5. pour chaque mart, `DELETE` puis `INSERT` des jours de la fenêtre seulement, puis vérification des lignes, trajets et revenus stockés ;
6. enregistrement des rapports de qualité et du run.

La moindre erreur annule tout.
