# Script de soutenance — Projet Readmission Big Data

Projet : Prédiction des réadmissions hospitalières des patients diabétiques.

Équipe : BENRBIB Aymen, AMIRACHE Zaid, ZIANE Marya, KARAM Ines.

Durée proposée : 25 à 30 minutes.

---

## 1. Préparation avant la soutenance

### Sur la machine de démonstration

1. Installer Docker Desktop ou Docker Engine avec Docker Compose v2.24 ou plus récent.
2. Allouer au moins 8 Go de RAM à Docker, 4 cœurs et environ 6 Go d'espace disque.
3. Vérifier que les ports suivants sont libres : 9870, 8080 ou 8085, 18081, 18082, 8090, 4040, 29092, 5432, 9308, 3000 et 9090.
4. Fermer ou arrêter les anciens clusters Docker des travaux pratiques.
5. Ouvrir les terminaux PowerShell suivants : racine du dépôt, journal d'inférence, PostgreSQL, et navigateur.

### À faire depuis la racine du projet

```powershell
# Configuration locale
Copy-Item .env.example .env

# Télécharger le dataset UCI dans data/
powershell -ExecutionPolicy Bypass -File scripts\download_dataset.ps1

# Construire l'image Spark du projet
docker compose build spark-master

# Vérifier Docker et la configuration Compose
docker compose config -q
docker info
```

Le dataset attendu est `data/diabetic_data.csv`. Le fichier `IDs_mapping.csv` est également téléchargé pour les codes administratifs.

### Vérifier les fichiers importants

```powershell
Test-Path data\diabetic_data.csv
Test-Path infra\postgres\init_livrable4.sql
Test-Path scripts\lancer_modele_v2.ps1
Test-Path scripts\demo_livrable4.ps1
```

Tous les fichiers doivent exister avant la démonstration.

---

## 2. Introduction — 3 minutes

**Interlocuteur recommandé : Zaid.**

« Bonjour à tous. Nous sommes l'équipe composée de BENRBIB Aymen, AMIRACHE Zaid, ZIANE Marya et KARAM Ines. Notre projet porte sur la prédiction du risque de réadmission des patients diabétiques dans les 30 jours suivant leur sortie d'hôpital.

Le jeu de données contient 101 766 séjours hospitaliers provenant du dataset *Diabetes 130-US Hospitals*. Notre objectif n'est pas seulement d'entraîner un modèle : nous avons construit une architecture Big Data complète permettant d'ingérer les sorties d'hôpital, de les stocker, de les analyser, d'entraîner un modèle et enfin de produire des prédictions en temps réel.

La chaîne utilisée est : producteur Python vers Kafka, Kafka vers Spark Structured Streaming, stockage des données dans HDFS, traitement Spark SQL et MLlib, restitution dans PostgreSQL et visualisation dans Grafana.

Nous avons découpé le travail en quatre livrables : infrastructure et ingestion, analyse batch, pipeline de machine learning, puis inférence temps réel et analyse prescriptive. »

Montrer :

- `docs/architecture.png`.
- `README.md`, section « État des livrables ».

---

## 3. Contexte métier et architecture — 3 minutes

**Interlocuteurs possibles : Aymen ou Zaid.**

« Chaque ligne du dataset représente un séjour. Les variables disponibles à la sortie comprennent l'âge, la durée du séjour, le nombre d'hospitalisations antérieures, les diagnostics, les traitements, les examens réalisés et plusieurs informations administratives.

La cible est `readmitted`, qui vaut `<30`, `>30` ou `NO`. Nous transformons cette cible en une classification binaire : 1 si la réadmission intervient dans moins de 30 jours, 0 sinon. Environ 11 % des séjours appartiennent à la classe positive.

Cette cible n'est connue qu'après 30 jours. Nous avons donc séparé les variables connues au moment de la sortie des variables qui ne peuvent servir qu'à l'évaluation. `readmitted`, `encounter_id` et `patient_nbr` ne sont jamais utilisés comme variables explicatives.

Notre cluster simule plusieurs composants distribués avec Docker :

- HDFS conserve les données brutes, nettoyées, les indicateurs et les modèles.
- Kafka reçoit les sorties d'hôpital comme des événements.
- Spark réalise l'archivage streaming, les traitements batch et l'inférence.
- PostgreSQL stocke les indicateurs et les prédictions.
- Grafana affiche les résultats.
- Prometheus supervise notamment Kafka. »

Montrer les interfaces :

- HDFS NameNode : http://localhost:9870.
- Spark Master : http://localhost:8080.
- Kafka UI : http://localhost:8090.
- Grafana : http://localhost:3000.

---

## 4. Répartition des contributions

**Interlocuteur recommandé : Zaid.**

### BENRBIB Aymen

Aymen a contribué principalement à :

- la mise en place du cluster Docker ;
- la fiabilité de l'ingestion et du streaming ;
- les scripts de démonstration des livrables ;
- la préparation commune des données ;
- le découpage par patient ;
- les modèles de référence ;
- le notebook de comparaison de modèles ;
- la validation croisée du modèle v2 ;
- l'intégration des pull requests ;
- l'image JupyterLab liée au cluster.

### AMIRACHE Zaid

Zaid a contribué principalement à :

- la vérification du pipeline PySpark et du livrable 1 ;
- Prometheus et Grafana pour la supervision ;
- les indicateurs Spark SQL ;
- l'intégration des résultats dans PostgreSQL ;
- Random Forest et Gradient-Boosted Trees ;
- la comparaison des techniques et les compromis précision/rappel ;
- l'analyse des faux positifs et faux négatifs ;
- le job d'inférence Spark Structured Streaming ;
- les scripts de démarrage, d'arrêt et de démonstration ;
- les tests automatisés, healthcheck et CI ;
- la validation croisée v2 et le versionnage du modèle ;
- la documentation de la soutenance et des livrables.

### ZIANE Marya

Marya a contribué principalement à :

- les tests de reprise et de résilience ;
- les rapports de qualité des données ;
- le rapport de résilience du livrable 2 ;
- le modèle final `v1` versionné ;
- le test d'inférence sur des événements bruts ;
- la fermeture du livrable 3 ;
- le dashboard Grafana des prédictions ;
- la figure d'architecture ;
- la documentation du livrable 4.

### KARAM Ines

Ines a contribué principalement à :

- les choix techniques sur Kafka, HDFS et Spark ;
- la fiabilité de l'ingestion ;
- le traitement des erreurs dans la Dead Letter Queue ;
- le runbook opérationnel ;
- la base PostgreSQL du livrable 2 ;
- les requêtes de contrôle PostgreSQL ;
- le tuning du Random Forest ;
- les scripts de démonstration du livrable 3 ;
- les tables, vues et triggers PostgreSQL du livrable 4 ;
- le protocole de démonstration et de résilience.

---

## 5. Livrable 1 — Cluster et ingestion — 5 minutes

**Interlocuteur recommandé : Aymen.**

### Lancer le livrable 1

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable1.ps1
```

Cette démonstration lance les services nécessaires, démarre l'archivage Kafka vers HDFS, publie les événements et vérifie la chaîne complète.

### À expliquer pendant la démonstration

« Dans le livrable 1, le producteur lit le fichier CSV et envoie un événement JSON pour chaque sortie d'hôpital dans le topic Kafka `hospital-discharges`.

La clé Kafka est `patient_nbr`. Tous les séjours du même patient restent donc liés à la même partition.

Nous avons configuré une livraison fiable avec `acks=all` et l'idempotence. Les lignes invalides sont envoyées dans la DLQ `hospital-discharges-dlq` plutôt que d'arrêter le flux.

Spark Structured Streaming lit Kafka et écrit les données dans HDFS au format Parquet. Les données sont partitionnées par date d'ingestion. Le checkpoint permet au job de reprendre exactement à l'endroit où il s'était arrêté. »

### Vérifications à présenter

```powershell
python scripts\healthcheck.py
powershell -ExecutionPolicy Bypass -File scripts\verify_livrable1.ps1
```

Montrer :

1. les 101 766 séjours dans HDFS ;
2. les trois partitions Kafka ;
3. le topic principal et la DLQ ;
4. une application Spark Structured Streaming active ;
5. les deux DataNodes HDFS actifs ;
6. les captures du livrable 1.

---

## 6. Livrable 2 — Analyse batch — 5 minutes

**Interlocuteur recommandé : Ines ou Zaid.**

### Lancer le livrable 2

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable2.ps1
```

Pour une démonstration plus longue avec plus d'événements :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable2.ps1 -Events 20000 -Rate 500
```

### À expliquer

« Le livrable 2 transforme les données brutes archivées dans HDFS en données nettoyées et analyse les indicateurs cliniques.

Le pipeline batch comprend quatre étapes :

1. `qualite.py` mesure les valeurs manquantes et les doublons ;
2. `preparation.py` nettoie les données et dédoublonne les séjours ;
3. `indicateurs.py` calcule dix indicateurs avec Spark SQL ;
4. `export_postgres.py` exporte les résultats dans PostgreSQL. »

Points importants :

- 101 766 séjours lus.
- 101 766 séjours uniques après dédoublonnage.
- 99 343 séjours conservés après exclusion des sorties liées aux décès ou aux soins palliatifs.
- 11,39 % de réadmissions dans moins de 30 jours.
- `weight` est presque entièrement vide et est retiré.
- plusieurs séjours peuvent appartenir au même patient : cela sera important pour éviter la fuite de données dans le livrable 3.

### Vérification PostgreSQL

```powershell
docker exec postgres psql -U readmission -d readmission -c "SELECT indicateur, dimension, taux_readmission FROM indicateurs ORDER BY taux_readmission DESC LIMIT 15;"
```

Montrer les dashboards Grafana des indicateurs, puis expliquer les résultats :

- les hospitalisations antérieures sont fortement associées au risque ;
- les ajustements d'insuline indiquent un diabète instable ;
- la durée du séjour augmente avec le risque ;
- le groupe `3+` hospitalisations antérieures atteint un taux plus élevé que les patients sans hospitalisation récente.

---

## 7. Livrable 3 — Machine learning — 6 minutes

**Interlocuteur recommandé : Zaid ou Marya.**

### Règle importante : pas de fuite entre patients

« Les jeux ne sont pas découpés au hasard. Ils sont découpés par `patient_nbr`, avec trois partitions : 70 % entraînement, 10 % validation et 20 % test.

Un même patient apparaît dans un seul jeu. Nous avons vérifié que zéro patient n'est présent dans plusieurs jeux.

Les transformations sont apprises uniquement sur l'entraînement. Elles sont intégrées au pipeline Spark ML afin que le streaming puisse appliquer exactement les mêmes transformations aux événements bruts. »

### Lancer la démonstration Livrable 3

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable3.ps1
```

Pour exécuter les jobs individuellement :

```powershell
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_decoupage.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_reference.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_comparaison.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_tuning_rf.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_modele_final.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_erreurs.py
```

### Modèles comparés

Nous avons comparé :

- une classe majoritaire ;
- une règle métier sur le nombre d'hospitalisations ;
- une régression logistique ;
- un Random Forest ;
- un Gradient-Boosted Tree ;
- cinq algorithmes dans le notebook de comparaison, en ajoutant SVM linéaire ou arbre de décision selon l'analyse.

### Résultats à présenter

Le modèle final choisi est Random Forest. Sur le test :

- précision : environ 18,6 % ;
- rappel : environ 55 % ;
- F1 : environ 0,279 ;
- AUC-ROC : environ 0,666 ;
- AUC-PR : environ 0,215.

Expliquer :

« L'exactitude seule n'est pas suffisante : le jeu contient seulement 11 % de réadmissions. Un modèle qui prédit toujours « non » aurait une bonne exactitude mais ne détecterait aucune réadmission.

Nous privilégions donc le rappel et le F1, car un faux négatif représente une réadmission non anticipée alors qu'un faux positif représente surtout un appel de suivi supplémentaire.

Le modèle final est enregistré dans HDFS sous une nouvelle version et `LATEST` pointe vers cette version. »

Montrer :

- `/models/readmission/v1` ;
- `LATEST` ;
- `metadata.json` ;
- les captures du notebook et des jobs Spark.

---

## 8. Livrable 4 — Inférence temps réel — 6 minutes

**Interlocuteur recommandé : Zaid.**

### Architecture d'inférence

« Chaque sortie d'hôpital publiée dans Kafka est lue par Spark Structured Streaming. Le job charge le modèle pointé par `LATEST`, applique le pipeline complet, calcule la probabilité `p1`, puis la prédiction, le niveau de risque et l'action recommandée.

Le résultat est écrit toutes les 20 secondes dans `predictions_lot`. Un trigger PostgreSQL transfère automatiquement la ligne vers `predictions` et empêche les doublons grâce à `encounter_id`. »

Flux final :

```text
producer
  -> Kafka hospital-discharges
  -> Spark Structured Streaming
  -> HDFS / checkpoint
  -> predictions_lot
  -> trigger PostgreSQL
  -> predictions
  -> vues PostgreSQL
  -> Grafana
```

### Lancer le modèle v2

La première fois, sur une base de données contenant seulement `v1` ou avant une démonstration finale v2 :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\lancer_modele_v2.ps1
```

Ce script :

1. vérifie les jeux train, validation et test ;
2. lance la validation croisée avec 8 configurations × 3 plis par patient ;
3. réentraîne le meilleur pipeline final ;
4. choisit le seuil sur la validation ;
5. calcule les niveaux de risque ;
6. sauvegarde une nouvelle version dans HDFS ;
7. met `LATEST` sur cette nouvelle version ;
8. applique le modèle rechargé à cinq événements bruts.

Durée indicative : 10 à 20 minutes selon les ressources. Sur l'exécution du 18/12/2026, la validation croisée a duré 656 secondes.

### Résultat v2

Le réglage final obtenu est :

- 150 arbres ;
- profondeur 14 ;
- `minInstancesPerNode` 5 ;
- `featureSubsetStrategy` sqrt.

Niveaux de risque :

| Niveau | Règle | Réadmis réels dans le test |
|---|---|---|
| faible | p1 < 0,474612 | 7,8 % |
| moyen | 0,474612 ≤ p1 < 0,556638 | 15,5 % |
| élevé | p1 ≥ 0,556638 | 25,1 % |

Sur le test :

- précision : 0,1864 ;
- rappel : 0,5503 ;
- F1 : 0,2785 ;
- AUC-ROC : 0,6655 ;
- AUC-PR : 0,2149.

### Démonstration complète

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable4.ps1
```

Le script peut recevoir des paramètres :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable4.ps1 -Evenements 1000 -Debut 50000 -Debit 5
```

Le script démonstration :

- démarre HDFS, Kafka, Spark, PostgreSQL et Grafana ;
- attend la sortie du safe mode HDFS ;
- vérifie le modèle pointé par `LATEST` ;
- applique le contrat PostgreSQL ;
- lance l'archivage Kafka vers HDFS ;
- lance l'inférence Spark ;
- publie les sorties d'hôpital ;
- vérifie les doublons, les niveaux de risque, la latence et la performance directe ;
- affiche les résultats dans Grafana.

Pour ajouter un flux continu après la première démonstration :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\flux_continu.ps1
```

Pour arrêter le flux continu :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\flux_continu.ps1 -Arreter
```

### Vérification en direct

Dans PostgreSQL :

```powershell
docker exec -it postgres sh -lc 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

Puis :

```sql
SELECT COUNT(*) AS lignes,
       COUNT(DISTINCT encounter_id) AS sejours,
       COUNT(*) - COUNT(DISTINCT encounter_id) AS doublons
FROM predictions;

SELECT version_modele, COUNT(*)
FROM predictions
GROUP BY version_modele;

SELECT * FROM v_niveaux;

SELECT COUNT(*) FROM predictions_lot;

SELECT * FROM v_performance_direct;

SELECT * FROM v_latence;
```

Résultat attendu après 1 000 rejoués :

- 1 000 prédictions distinctes ;
- 1 000 `encounter_id` uniques ;
- 0 doublon ;
- `predictions_lot` vide après le transfert ;
- 0 incohérence entre `prediction` et `p1` ;
- niveau `eleve` concentrant les patients ayant le risque réel le plus élevé.

Montrer dans Grafana :

- nombre total de prédictions ;
- nombre de patients à suivre ;
- répartition faible / moyen / élevé ;
- patients à risque élevé ;
- taux réel de réadmission par niveau ;
- matrice de confusion ;
- précision, rappel, F1 et exactitude ;
- modèle utilisé dans le tableau de bord.

---

## 9. Tests automatisés — 2 minutes

**Interlocuteur recommandé : Zaid ou Marya.**

### Tests rapides

```powershell
python -m pip install -r tests\requirements.txt
python -m pytest -m "not integration"
```

Ces tests vérifient :

- le schéma des événements Kafka ;
- le découpage par patient ;
- le modèle et ses métadonnées ;
- le contrat PostgreSQL ;
- les liens locaux du README ;
- la présence des captures Livrable 4.

### Tests PySpark locaux

Avec Java 17 et Python 3.11 :

```powershell
python -m pip install -r tests\requirements-integration.txt
python -m pytest
```

Résultat attendu : 20 tests passés.

Les tests locaux utilisent Spark `local[2]` et des données synthétiques. Ils ne nécessitent ni HDFS, ni Kafka, ni PostgreSQL.

CI GitHub Actions lance les tests rapides à chaque push ou pull request. Les tests PySpark peuvent être exécutés manuellement via `workflow_dispatch`.

---

## 10. Arrêt propre et reprises — 2 minutes

### Arrêter uniquement l'inférence

```powershell
powershell -ExecutionPolicy Bypass -File scripts\stop_inference.ps1
```

Le job s'arrête proprement et conserve le checkpoint HDFS. Relancer `start_inference.ps1` reprend les offsets déjà traités.

### Arrêter les services en conservant les données

```powershell
docker compose --profile ingestion --profile monitoring --profile restitution down
```

Les volumes HDFS, Kafka et PostgreSQL sont conservés.

### Repartir complètement de zéro

```powershell
docker compose --profile ingestion --profile monitoring --profile restitution down -v
```

Attention : cette commande supprime les volumes HDFS, Kafka et PostgreSQL.

### Dépanner rapidement

```powershell
python scripts\healthcheck.py
 docker exec namenode hdfs dfsadmin -report
docker compose ps
docker compose logs --tail=100 spark-master
docker compose logs --tail=100 kafka
docker compose logs --tail=100 postgres
```

---

## 11. Points techniques à défendre

### Pourquoi Kafka

- découplage entre producteur et Spark ;
- répartition sur trois partitions ;
- reprise possible grâce aux offsets ;
- DLQ pour les événements invalides ;
- livraison fiable avec confirmation et idempotence.

### Pourquoi HDFS

- stockage distribué ;
- deux DataNodes avec réplication ;
- séparation entre données brutes, données propres, indicateurs, checkpoints et modèles ;
- Parquet adapté aux traitements Spark.

### Pourquoi Spark

- traitement distribué ;
- Structured Streaming pour Kafka ;
- Spark SQL pour les indicateurs ;
- MLlib pour l'entraînement et l'inférence ;
- application du pipeline complet aux données brutes.

### Pourquoi PostgreSQL

- restitution structurée des indicateurs ;
- tables de prédictions ;
- trigger anti-doublon ;
- vues prêtes pour Grafana ;
- performance directe calculée à partir de `readmitted_reel`.

### Pourquoi Grafana

- démonstration immédiate des niveaux de risque ;
- suivi des patients à contacter ;
- visualisation de la performance du modèle ;
- présentation compréhensible pour un jury métier.

---

## 12. Limites du projet

Il est important de les expliquer honnêtement :

- les données sont historiques et largement administratives ;
- les variables biologiques fines sont limitées ;
- la AUC-PR reste modérée autour de 0,21 ;
- environ quatre alertes sur cinq peuvent être des faux positifs ;
- les performances directes sur un rejeu historique sont indicatives ;
- le projet est une démonstration académique et non un outil médical validé ;
- les niveaux de risque servent à prioriser un suivi, pas à poser un diagnostic médical ;
- les identifiants et mots de passe du dépôt sont adaptés à un environnement local, pas à une production exposée.

---

## 13. Conclusion — 2 minutes

**Interlocuteur recommandé : Zaid.**

« Nous avons réalisé une chaîne Big Data complète, du dataset brut jusqu'à l'analyse prescriptive en temps réel.

Le livrable 1 montre Kafka vers HDFS avec reprise sur checkpoint.

Le livrable 2 montre Spark SQL, les indicateurs cliniques et leur restitution dans PostgreSQL.

Le livrable 3 montre une démarche de machine learning rigoureuse : découpage par patient, transformations apprises sur l'entraînement, comparaison de plusieurs modèles, tuning du Random Forest et versionnage dans HDFS.

Le livrable 4 complète la chaîne avec Spark Structured Streaming, inférence, niveaux de risque, PostgreSQL et Grafana.

Le modèle v2 ajoute une sélection plus rigoureuse par validation croisée par patient et des seuils opérationnels pour prioriser les patients à faible, moyen ou haut risque.

Ce que nous avons démontré n'est pas seulement une prédiction : c'est une infrastructure complète, testée, versionnée, rejouable, résiliente et visualisable.

Merci pour votre attention. Nous sommes maintenant disponibles pour vos questions. »

---

## 14. Liste des questions possibles du jury

### Question : Pourquoi le Random Forest

Réponse : le sujet demandait une approche adaptée à Spark MLlib, les importances sont interprétables et le modèle est robuste aux interactions entre variables. Nous l'avons également comparé à la régression logistique et au GBT.

### Question : Pourquoi découper par patient

Réponse : plusieurs séjours peuvent appartenir au même patient. Un découpage aléatoire aurait placé des séjours similaires dans l'entraînement et le test, créant une fuite de données.

### Question : Pourquoi privilégier le rappel

Réponse : un faux négatif correspond à une réadmission non anticipée, tandis qu'un faux positif entraîne surtout un appel de suivi. Dans ce contexte métier, il est préférable de détecter davantage de patients à risque.

### Question : Pourquoi la précision est-elle faible

Réponse : la classe positive représente 11 % des séjours. Le modèle signale davantage de faux positifs, mais ils correspondissent souvent à des profils cliniques réellement proches des vrais positifs.

### Question : Que se passe-t-il si une modalité est nouvelle

Réponse : les indexeurs utilisent `handleInvalid='keep'`, ce qui permet au modèle de traiter une catégorie jamais vue sans faire échouer l'inférence.

### Question : Comment éviter les doublons

Réponse : `encounter_id` est la clé principale dans `predictions` et le trigger utilise `ON CONFLICT` ou l'équivalent pour ignorer les lignes déjà présentes.

### Question : Que se passe-t-il si Spark redémarre

Réponse : le checkpoint HDFS conserve les offsets Kafka, tandis que le trigger évite les doublons dans PostgreSQL.

### Question : Que se passe-t-il si `LATEST` change pendant l'inférence

Réponse : le job relit `LATEST` pour chaque micro-lot. Il peut donc passer de `v1` à `v2` sans redémarrer Spark.

### Question : Quelle est la différence entre v1 et v2

Réponse : v1 utilise un tuning sur la validation avec la grille standard. v2 utilise une validation croisée à trois plis par patient. Les métriques restent proches, mais la méthode de sélection est plus rigoureuse et v2 fournit les niveaux de risque opérationnels.

### Question : Les résultats sont-ils utilisables en pratique

Réponse : ils constituent une démonstration académique. Ils ne sont pas validés cliniquement et ne remplacent pas une décision médicale.

---

## 15. Ordre recommandé pour la démonstration finale

1. Présenter l'architecture.
2. Ouvrir HDFS, Kafka, Spark et PostgreSQL.
3. Expliquer les livrables 1 et 2.
4. Montrer les résultats ML du livrable 3.
5. Vérifier que `LATEST` pointe vers `v2`.
6. Lancer `demo_livrable4.ps1`.
7. Publier les événements.
8. Montrer les micro-lots dans le journal Spark.
9. Vérifier PostgreSQL.
10. Montrer Grafana.
11. Exécuter les tests automatisés.
12. Conclure avec les limites et les contributions.
