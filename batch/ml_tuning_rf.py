"""Livrable 3 / 4 - réglage du Random Forest par validation croisée (classes du cours).

- ParamGridBuilder : grille de 8 combinaisons (2 x 2 x 2) ;
- CrossValidator   : validation croisée à 3 plis (k-fold, k = 3) sur le jeu d'entraînement ;
- plis PAR PATIENT : colonne 'pli' = hash(patient_nbr) mod 3, fournie via foldCol.
  Un patient n'est jamais dans deux plis : sinon ses autres séjours « fuiraient »
  entre entraînement et évaluation du pli, et le score serait trop optimiste ;
- critère : AUC-PR (classe positive rare, 11 %).

La préparation fait partie du pipeline évalué : elle est réapprise dans chaque pli.
Le test n'est utilisé qu'une fois, à la fin, pour le rapport.

Lancement :
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_tuning_rf.py
"""

import time

from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import ml_commun as mc

NB_PLIS = 3
PLI = "pli"


def ajouter_pli(df):
    """Pli 0, 1 ou 2 calculé à partir du patient (sel 'pli' : indépendant du découpage train/val/test)."""
    return df.withColumn(PLI, F.pmod(F.xxhash64(F.col("patient_nbr"), F.lit(PLI)), F.lit(NB_PLIS)).cast("int"))


def main():
    spark = SparkSession.builder.appName("ml-tuning-random-forest-cv").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    train, validation, test = mc.charger_jeux(spark)
    train = ajouter_pli(train).cache()

    print("\n===== PLIS PAR PATIENT =====")
    train.groupBy(PLI).agg(F.count("*").alias("sejours"),
                           F.countDistinct("patient_nbr").alias("patients"),
                           F.round(100 * F.avg(mc.LABEL), 2).alias("taux_readmis_%")).orderBy(PLI).show()
    # Contrôle : aucun patient dans deux plis
    patients_multi_plis = (train.groupBy("patient_nbr").agg(F.countDistinct(PLI).alias("n"))
                           .filter("n > 1").count())
    print(f"Patients présents dans plusieurs plis : {patients_multi_plis}")

    foret = RandomForestClassifier(featuresCol="features", labelCol=mc.LABEL, weightCol=mc.POIDS,
                                   seed=mc.GRAINE, featureSubsetStrategy="sqrt")

    # Grille du cours : ParamGridBuilder (produit cartésien 2 x 2 x 2 = 8 combinaisons)
    grille = (ParamGridBuilder()
              .addGrid(foret.numTrees, [100, 150])
              .addGrid(foret.maxDepth, [10, 14])
              .addGrid(foret.minInstancesPerNode, [1, 5])
              .build())

    evaluateur = BinaryClassificationEvaluator(labelCol=mc.LABEL, rawPredictionCol="probability",
                                               metricName="areaUnderPR")

    validation_croisee = CrossValidator(estimator=mc.pipeline(foret), estimatorParamMaps=grille,
                                        evaluator=evaluateur, numFolds=NB_PLIS, foldCol=PLI,
                                        parallelism=2, seed=mc.GRAINE)

    print(f"\n===== VALIDATION CROISÉE : {len(grille)} combinaisons x {NB_PLIS} plis =====")
    debut = time.time()
    modele_cv = validation_croisee.fit(train)
    duree_cv = round(time.time() - debut, 1)
    print(f"Validation croisée terminée en {duree_cv} s")

    resultats_grille = []
    for numero, (parametres, moyenne, ecart) in enumerate(
            zip(grille, modele_cv.avgMetrics, modele_cv.stdMetrics), start=1):
        lisibles = {p.name: int(v) for p, v in parametres.items()}
        # float() : Spark renvoie des nombres numpy, que createDataFrame ne sait pas typer
        resultats_grille.append({"essai": numero, **lisibles, "featureSubsetStrategy": "sqrt",
                                 "auc_pr_cv": round(float(moyenne), 4), "ecart_type_cv": round(float(ecart), 4)})

    tableau = spark.createDataFrame(resultats_grille)
    print("\n===== GRILLE TRIÉE PAR AUC-PR MOYENNE (3 plis) =====")
    tableau.orderBy("auc_pr_cv", ascending=False).show(truncate=False)

    meilleur = max(resultats_grille, key=lambda ligne: ligne["auc_pr_cv"])
    meilleurs_parametres = {k: meilleur[k] for k in
                            ("numTrees", "maxDepth", "minInstancesPerNode", "featureSubsetStrategy")}
    print("Meilleurs paramètres :", meilleurs_parametres)

    # CrossValidator a déjà réentraîné le meilleur pipeline sur tout le jeu d'entraînement
    modele_final = modele_cv.bestModel

    prediction_validation = mc.avec_proba(modele_final.transform(validation))
    seuil_final = mc.choisir_seuil(prediction_validation)
    metriques_validation = mc.metriques(prediction_validation, seuil=seuil_final)
    print(f"\nContrôle sur la validation : AUC-PR={metriques_validation['auc_pr']}  "
          f"F1={metriques_validation['f1']}  (seuil {seuil_final:.3f})")

    prediction_test = mc.avec_proba(modele_final.transform(test))
    metriques_test = mc.metriques(prediction_test, seuil=seuil_final)
    mc.afficher(f"Random Forest réglé par validation croisée (seuil {seuil_final:.3f})", metriques_test)

    # Mêmes clés qu'avant : ml_modele_final.py relit "meilleurs_parametres"
    mc.enregistrer_resultats(spark, "random_forest_tuning", {
        "modele": "Random Forest réglé",
        "methode": f"CrossValidator {NB_PLIS} plis par patient + ParamGridBuilder (critère AUC-PR)",
        "meilleurs_parametres": meilleurs_parametres,
        "seuil": seuil_final,
        "duree_validation_croisee_s": duree_cv,
        "validation": metriques_validation,
        "test": metriques_test,
        "grille": resultats_grille,
    })
    print("\nRésultats enregistrés dans :", mc.RESULTATS_PATH)

    train.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
