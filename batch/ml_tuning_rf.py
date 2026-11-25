"""Livrable 3 - réglage du modèle Random Forest.

Lancement :
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_tuning_rf.py
"""

import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.sql import SparkSession

import ml_commun as mc


# Huit combinaisons raisonnables pour le cluster disponible.
GRILLE = [
    {"numTrees": 50, "maxDepth": 6, "minInstancesPerNode": 1, "featureSubsetStrategy": "sqrt"},
    {"numTrees": 50, "maxDepth": 10, "minInstancesPerNode": 1, "featureSubsetStrategy": "sqrt"},
    {"numTrees": 100, "maxDepth": 6, "minInstancesPerNode": 1, "featureSubsetStrategy": "sqrt"},
    {"numTrees": 100, "maxDepth": 10, "minInstancesPerNode": 1, "featureSubsetStrategy": "sqrt"},
    {"numTrees": 100, "maxDepth": 10, "minInstancesPerNode": 5, "featureSubsetStrategy": "sqrt"},
    {"numTrees": 150, "maxDepth": 10, "minInstancesPerNode": 1, "featureSubsetStrategy": "sqrt"},
    {"numTrees": 150, "maxDepth": 14, "minInstancesPerNode": 1, "featureSubsetStrategy": "sqrt"},
    {"numTrees": 150, "maxDepth": 14, "minInstancesPerNode": 5, "featureSubsetStrategy": "sqrt"},
]


def creer_foret(parametres):
    """Crée un Random Forest avec les paramètres reçus."""
    return RandomForestClassifier(
        featuresCol="features",
        labelCol=mc.LABEL,
        weightCol=mc.POIDS,
        seed=mc.GRAINE,
        **parametres,
    )


def main():
    spark = SparkSession.builder.appName("ml-tuning-random-forest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    train, validation, test = mc.charger_jeux(spark)

    # La préparation est apprise UNE seule fois sur train.
    preparation = Pipeline(stages=mc.etapes_preparation()).fit(train)
    train_prepare = preparation.transform(train).cache()
    validation_prepare = preparation.transform(validation).cache()

    # Matérialise le cache avant de commencer la grille.
    train_prepare.count()
    validation_prepare.count()

    resultats_grille = []

    print("\n===== RÉGLAGE RANDOM FOREST =====")

    for numero, parametres in enumerate(GRILLE, start=1):
        print(f"\nEssai {numero}/{len(GRILLE)} : {parametres}")

        debut = time.time()
        foret = creer_foret(parametres)
        modele = foret.fit(train_prepare)
        duree = round(time.time() - debut, 1)

        prediction_validation = mc.avec_proba(modele.transform(validation_prepare))
        seuil = mc.choisir_seuil(prediction_validation)
        metriques_validation = mc.metriques(prediction_validation, seuil=seuil)

        resultat = {
            "essai": numero,
            **parametres,
            "seuil": seuil,
            "auc_pr": metriques_validation["auc_pr"],
            "auc_roc": metriques_validation["auc_roc"],
            "f1_validation": metriques_validation["f1"],
            "precision_validation": metriques_validation["precision"],
            "rappel_validation": metriques_validation["rappel"],
            "duree_s": duree,
        }

        resultats_grille.append(resultat)

        print(
            f"AUC PR={resultat['auc_pr']:.4f} | "
            f"F1 validation={resultat['f1_validation']:.4f} | "
            f"durée={duree} s"
        )

    # Affichage de la grille, triée selon le critère principal AUC PR.
    tableau = spark.createDataFrame(resultats_grille)
    print("\n===== GRILLE TRIÉE PAR AUC PR =====")
    tableau.orderBy("auc_pr", ascending=False).show(truncate=False)

    meilleur = max(resultats_grille, key=lambda ligne: ligne["auc_pr"])
    meilleurs_parametres = {
        "numTrees": meilleur["numTrees"],
        "maxDepth": meilleur["maxDepth"],
        "minInstancesPerNode": meilleur["minInstancesPerNode"],
        "featureSubsetStrategy": meilleur["featureSubsetStrategy"],
    }

    print("\nMeilleurs paramètres :", meilleurs_parametres)

    # Réentraînement final avec préparation incluse dans le Pipeline.
    debut = time.time()
    modele_final = mc.pipeline(creer_foret(meilleurs_parametres)).fit(train)
    duree_finale = round(time.time() - debut, 1)

    prediction_validation = mc.avec_proba(modele_final.transform(validation))
    seuil_final = mc.choisir_seuil(prediction_validation)

    prediction_test = mc.avec_proba(modele_final.transform(test))
    metriques_test = mc.metriques(prediction_test, seuil=seuil_final)

    mc.afficher(
        f"Random Forest réglé (seuil {seuil_final:.3f})",
        metriques_test,
    )

    mc.enregistrer_resultats(
        spark,
        "random_forest_tuning",
        {
            "modele": "Random Forest réglé",
            "meilleurs_parametres": meilleurs_parametres,
            "seuil": seuil_final,
            "duree_entrainement_s": duree_finale,
            "test": metriques_test,
            "grille": resultats_grille,
        },
    )

    print("\nRésultats enregistrés dans :", mc.RESULTATS_PATH)

    train_prepare.unpersist()
    validation_prepare.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()