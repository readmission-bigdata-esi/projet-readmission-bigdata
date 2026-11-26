"""Livrable 3 - étape 2 : références simples et premier modèle (régression logistique).

La fiche demande une « référence simple » avant les modèles : sans elle, impossible de dire si un F1
de 0,25 est bon ou mauvais. On en calcule deux, puis la régression logistique (technique ML n° 1) :
  1. classe majoritaire : toujours « non réadmis » -> exactitude ~89 %, mais rappel = 0 ;
  2. règle métier issue des indicateurs du livrable 2 : réadmis si number_inpatient >= 2
     (17,9 % puis 26,4 % de réadmission pour 2 et 3+ hospitalisations, contre 8,6 % pour 0) ;
  3. régression logistique avec poids de classe, seuil choisi sur la validation (F1 max), évaluée sur le test.

Entrées : hdfs://namenode:8020/data/ml/{train,validation,test} (ml_decoupage.py)
Sorties : hdfs://namenode:8020/data/ml/resultats/{reference_majoritaire,reference_regle,regression_logistique}
Lancement : docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_reference.py
"""
import time

from pyspark.ml.classification import LogisticRegression
from pyspark.ml.stat import Summarizer
from pyspark.sql import SparkSession, functions as F

import ml_commun as mc


def main():
    spark = SparkSession.builder.appName("ml-reference").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    train, validation, test = mc.charger_jeux(spark)
    # train est réutilisé plusieurs fois : on le garde en mémoire
    train.cache()

    print("\n===== RÉFÉRENCES SIMPLES (sur le test) =====")
    # pred = 0 pour tous les séjours
    majoritaire = mc.metriques(test.withColumn("pred", F.lit(0)), col_prediction="pred")
    mc.afficher("Référence 1 : classe majoritaire (toujours 0)", majoritaire)
    mc.enregistrer_resultats(spark, "reference_majoritaire", {"modele": "Classe majoritaire", "test": majoritaire})

    # pred = 1 si au moins 2 hospitalisations l'année précédente
    regle = mc.metriques(test.withColumn("pred", (F.col("number_inpatient") >= 2).cast("int")), col_prediction="pred")
    mc.afficher("Référence 2 : règle métier number_inpatient >= 2", regle)
    mc.enregistrer_resultats(spark, "reference_regle", {"modele": "Règle number_inpatient >= 2", "test": regle})

    print("\n===== RÉGRESSION LOGISTIQUE =====")
    # regParam : légère régularisation (limite les coefficients extrêmes) ; elasticNetParam = 0 -> pénalité L2
    params = {"maxIter": 100, "regParam": 0.01, "elasticNetParam": 0.0}
    # weightCol : les séjours réadmis (classe 1) comptent davantage à l'entraînement
    lr = LogisticRegression(featuresCol="features", labelCol=mc.LABEL, weightCol=mc.POIDS, **params)
    debut = time.time()
    modele = mc.pipeline(lr).fit(train)            # préparation + modèle appris sur l'entraînement seul
    duree = round(time.time() - debut, 1)

    # Seuil choisi sur la validation, puis métriques calculées sur le test (jamais utilisé avant)
    seuil = mc.choisir_seuil(mc.avec_proba(modele.transform(validation)))
    pred_test = mc.avec_proba(modele.transform(test))
    m = mc.metriques(pred_test, seuil=seuil)
    mc.afficher(f"Régression logistique (seuil {seuil:.3f} choisi sur la validation)", m)
    print(f"  entraînement : {duree} s, {modele.stages[-1].numFeatures} variables après encodage")

    # Lecture des coefficients : on ne garde que les variables présentes dans au moins 1 % des séjours
    # (une modalité très rare peut avoir un gros coefficient sans être fiable)
    transforme = modele.transform(train)
    # moyenne de chaque composante du vecteur = part des séjours concernés par la variable
    frequences = transforme.select(Summarizer.mean(F.col("features")).alias("m")).first()["m"].toArray()
    noms = mc.noms_features(transforme)
    coefs = [(n, c) for n, c, f in zip(noms, modele.stages[-1].coefficients.toArray(), frequences)
             if n.startswith("n_") or f >= 0.01]
    # coefficient > 0 : augmente le risque ; < 0 : le diminue
    coefs.sort(key=lambda t: -t[1])
    print("\n  Variables (>= 1 % des séjours) qui augmentent le plus le risque :")
    for nom, c in coefs[:10]:
        print(f"    {c:+.3f}  {nom}")
    print("  ... et qui le diminuent le plus :")
    for nom, c in coefs[-5:]:
        print(f"    {c:+.3f}  {nom}")

    mc.enregistrer_resultats(spark, "regression_logistique", {
        "modele": "Régression logistique", "parametres": params, "seuil": seuil,
        "duree_entrainement_s": duree, "test": m,
        "top_variables": [{"variable": n, "coefficient": round(float(c), 4)} for n, c in coefs[:10]],
        "variables_protectrices": [{"variable": n, "coefficient": round(float(c), 4)} for n, c in coefs[-5:]],
    })
    print("\nRésultats enregistrés dans", mc.RESULTATS_PATH)
    spark.stop()


if __name__ == "__main__":
    main()
