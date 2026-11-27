# Expérience : enrichir les données pour améliorer le modèle

Branche d'expérimentation `experimentation/donnees-enrichies`, non fusionnée dans `main`.
Les jobs écrivent dans des chemins séparés : `/data/clean/readmission_v2`, `/data/ml_v2`, `/models/readmission_v2`.

## Idée

Les trois techniques de ML donnent quasiment le même résultat (AUC ROC ≈ 0,66) : la limite vient des
données plus que des algorithmes. On ajoute donc de l'information dans `batch/preparation.py`, sans changer
les modèles.

| Variable ajoutée | Calcul | Pourquoi |
|---|---|---|
| `nb_sejours_precedents` | nombre de séjours antérieurs du même patient | 23 % des patients ont plusieurs séjours |
| `nb_readmis_precedents` | nombre de séjours antérieurs suivis d'une réadmission < 30 j | un patient déjà réadmis a plus de risque de l'être à nouveau |
| `readmis_sejour_precedent` | le séjour précédent a-t-il été suivi d'une réadmission < 30 j (0/1) | idem, information la plus récente |
| `insuffisance_cardiaque`, `insuffisance_renale`, `bpco`, `cancer` | 1 si l'un des diagnostics `diag_1` à `diag_3` correspond (codes ICD-9) | maladies chroniques connues pour provoquer des réadmissions |
| `nb_comorbidites` | somme des quatre indicateurs | lourdeur du patient (esprit de l'indice de Charlson) |

Autre nettoyage : suppression des 3 séjours dont le sexe est `Unknown/Invalid`.

## Absence de fuite de données

- L'historique n'utilise que les séjours **précédents** du patient (fenêtre `ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING`,
  ordonnée par `encounter_id`). Hypothèse : `encounter_id` croît avec le temps.
- Si le séjour précédent a été suivi d'une réadmission, celle-ci a eu lieu avant le séjour actuel : l'information est connue à la sortie.
- Le découpage par patient du livrable 3 place tous les séjours d'un patient dans le même jeu.

## Lancement

```powershell
powershell -ExecutionPolicy Bypass -File scripts\experience_donnees.ps1
```

## Résultats

À compléter après exécution (comparaison avec `main`, même découpage par patient).
