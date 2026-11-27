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

Exécution du 27/11/2026 sur le même cluster, le même jour que la référence `main`, avec le même découpage par patient (test : 19 541 séjours).

**Signal brut de l'historique** : quand le séjour précédent a été suivi d'une réadmission, le taux de réadmission est de **21,63 %** (7 845 séjours), contre **10,51 %** sinon (91 495 séjours) : deux fois plus.

| Modèle (test) | AUC ROC `main` | AUC ROC enrichi | AUC PR `main` | AUC PR enrichi | F1 `main` | F1 enrichi |
|---|---|---|---|---|---|---|
| Régression logistique | 0,661 | 0,666 | 0,214 | 0,213 | 0,280 | 0,278 |
| Random Forest | 0,660 | 0,663 | 0,207 | 0,208 | 0,278 | 0,280 |
| Gradient-Boosted Trees | 0,656 | **0,667** | 0,212 | **0,224** | 0,274 | **0,288** |
| Random Forest réglé (modèle final) | 0,668 | 0,671 | 0,217 | 0,219 | 0,280 | 0,285 |

Modèle final enrichi (seuil 0,480 choisi sur la validation) : précision 0,198 (contre 0,185), rappel 0,512 (contre 0,580). Le réglage retenu reste 150 arbres, profondeur 14, `minInstancesPerNode` 5.

**Lecture :**
- Le gain est **modeste**, conforme à l'attendu (+0,01 environ). Il est le plus net pour le **GBT** (+0,012 d'AUC PR, +0,014 de F1), qui exploite mieux les interactions entre l'historique et le mode de sortie.
- `readmis_sejour_precedent` devient la **3ᵉ variable** qui augmente le plus le risque dans la régression logistique (coefficient +0,328).
- Le gain reste limité car `number_inpatient` décrit déjà les hospitalisations de l'année précédente : l'information est en partie redondante.
- Une seule exécution : les écarts inférieurs à 0,005 sont du même ordre que la variation observée d'une machine à l'autre ; seul le gain du GBT dépasse nettement cet ordre.
- Pour le streaming (livrable 4), l'historique demanderait un état conservé par patient (clé Kafka `patient_nbr`).
