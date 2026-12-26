# Livrable 4 — Modèle v2 : validation croisée par patient et niveaux de risque

Cette partie prépare le modèle utilisé par l'inférence en temps réel du livrable 4 :

1. **réglage du Random Forest avec les classes du cours** (`ParamGridBuilder` + `CrossValidator`) ;
2. **choix des modèles sur la validation**, jamais sur le test (`ml_comparaison.py`) ;
3. **modèle final `v2`** avec des **niveaux de risque** et des **actions recommandées** dans `metadata.json` (analyse prescriptive).

Lancement : `powershell -ExecutionPolicy Bypass -File scripts\lancer_modele_v2.ps1` (≈ 20 min sur le cluster).
Journaux complets : [`docs/journaux/ml_tuning_rf_cv.txt`](journaux/ml_tuning_rf_cv.txt) et [`docs/journaux/ml_modele_final_v2.txt`](journaux/ml_modele_final_v2.txt).

## 1. Validation croisée par patient (`batch/ml_tuning_rf.py`)

- **Grille** (`ParamGridBuilder`) : `numTrees` ∈ {100, 150} × `maxDepth` ∈ {10, 14} × `minInstancesPerNode` ∈ {1, 5} = **8 combinaisons**.
- **Validation croisée** (`CrossValidator`, k = 3) sur le jeu d'entraînement, critère **AUC-PR**.
- **Plis par patient** : colonne `pli = hash(patient_nbr) mod 3` passée en `foldCol`. Un patient n'est jamais dans deux plis, sinon ses autres séjours fuiraient entre entraînement et évaluation. Contrôle dans le journal : **0 patient dans plusieurs plis**.
- La **préparation** (encodage, imputation) fait partie du pipeline évalué : elle est réapprise dans chaque pli.

| Pli | Séjours | Patients | Réadmis < 30 j |
|---|---|---|---|
| 0 | 23 463 | 16 460 | 11,54 % |
| 1 | 23 013 | 16 217 | 11,22 % |
| 2 | 23 354 | 16 431 | 11,29 % |

Grille triée (AUC-PR moyenne sur les 3 plis, cluster Spark 4.1.3, 10/12/2026, 1 017 s) :

| Arbres | Profondeur | Min. par feuille | AUC-PR (moyenne) | Écart-type |
|---|---|---|---|---|
| **150** | **10** | **1** | **0,2092** | 0,0047 |
| 150 | 14 | 5 | 0,2087 | 0,0036 |
| 150 | 10 | 5 | 0,2081 | 0,0045 |
| 100 | 10 | 5 | 0,2080 | 0,0024 |
| 100 | 14 | 5 | 0,2075 | 0,0026 |
| 100 | 10 | 1 | 0,2039 | 0,0058 |
| 150 | 14 | 1 | 0,2025 | 0,0029 |
| 100 | 14 | 1 | 0,1983 | 0,0042 |

Les 5 meilleurs réglages sont à **moins d'un écart-type** l'un de l'autre : le modèle est stable, le choix exact des paramètres change peu le résultat.

## 2. Choix sur la validation (`batch/ml_comparaison.py`)

Le modèle utilisé pour le tableau de compromis précision / rappel est maintenant choisi sur le **F1 de la validation**. Le test ne sert qu'au rapport final : choisir sur le test reviendrait à garder le modèle « qui a eu de la chance » sur ce jeu.

## 3. Modèle final `v2` (`batch/ml_modele_final.py`)

Résultats sur le **test** (19 541 séjours, seuil choisi sur la validation) :

| Modèle | Réglage | Seuil | Précision | Rappel | F1 | Exactitude | AUC-ROC | AUC-PR |
|---|---|---|---|---|---|---|---|---|
| `v1` (livrable 3) | grille sur la validation : 150 / 14 / 5 | 0,475 | 0,186 | 0,550 | 0,279 | — | 0,666 | 0,215 |
| **`v2` (livrable 4, modèle en service)** | **CrossValidator par patient : 150 / 10 / 1** | **0,501** | **0,190** | **0,539** | **0,281** | **0,682** | **0,662** | **0,207** |

Lecture : `v2` n'est **pas** plus performant que `v1` — les écarts (±0,01) sont du même ordre que l'écart-type de la validation croisée. Son intérêt est ailleurs : un réglage obtenu par une méthode plus rigoureuse (k-fold par patient), un modèle plus léger (profondeur 10, entraînement en 58 s) et les **niveaux de risque** nécessaires au livrable 4. `v1` reste dans HDFS ; `LATEST` pointe vers `v2`.

### Niveaux de risque (analyse prescriptive)

Seuils choisis sur la **validation** puis contrôlés sur le test :

| Niveau | Règle | Action recommandée | Séjours (test) | Réadmis < 30 j (réel) |
|---|---|---|---|---|
| `faible` | p1 < 0,5014 | Suivi standard | 67,3 % | **7,9 %** |
| `moyen` | 0,5014 ≤ p1 < 0,5723 | Appel de suivi dans les 30 jours | 21,9 % | **16,0 %** |
| `eleve` | p1 ≥ 0,5723 (10 % les plus à risque) | Appel de suivi sous 7 jours + consultation de contrôle | 10,7 % | **25,0 %** |

Les patients classés `eleve` sont réadmis **3 fois plus souvent** que les patients `faible` : les niveaux permettent de concentrer le suivi là où il est le plus utile.

Extrait de `/models/readmission/v2/metadata.json` lu par le job d'inférence :

```json
"seuil": 0.5014,
"niveaux": {"seuil_moyen": 0.5014, "seuil_eleve": 0.5723},
"actions": {
  "faible": "Suivi standard",
  "moyen": "Appel de suivi dans les 30 jours",
  "eleve": "Appel de suivi sous 7 jours + consultation de contrôle"
}
```

Test d'inférence après rechargement du modèle sur 5 événements bruts : **0 prédiction incohérente** avec le seuil.

## 4. Ré-exécution du 17/12/2026

La chaîne v2 a été relancée sur une autre machine le 17/12/2026 (journaux dans [`docs/journaux/reexecution_2026-12-17/`](journaux/reexecution_2026-12-17/)). Les AUC-PR de la validation croisée diffèrent de quelques millièmes et cette exécution retient **150 / 14 / 5** (AUC-PR moyenne 0,2102) au lieu de 150 / 10 / 1. Sur le test, elle obtient exactement les métriques de `v1` (même réglage) : précision 0,186, rappel 0,550, F1 0,279, seuils de risque 0,4746 / 0,5566.

Les deux réglages restent à moins d'un écart-type l'un de l'autre, ce qui confirme la lecture du § 1 : le choix exact des paramètres change peu le résultat. Le modèle `v2` utilisé par l'inférence, le tableau de bord et la démonstration finale est celui décrit aux § 1 à 3 (seuils 0,5014 / 0,5723).

