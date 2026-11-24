"""Livrable 3 - étape 1 : découpage entraînement / validation / test PAR PATIENT.

23 % des patients ont plusieurs séjours (qualite.py). Un découpage ligne à ligne mettrait des séjours
d'un même patient des deux côtés : le modèle « reconnaîtrait » le patient et le test serait trop optimiste.
On découpe donc sur patient_nbr (hachage déterministe, reproductible d'une exécution à l'autre) :
  70 % des patients -> entraînement, 10 % -> validation (choix des paramètres et du seuil), 20 % -> test.

Entrée  : hdfs://namenode:8020/data/clean/readmission (preparation.py)
Sorties : hdfs://namenode:8020/data/ml/{train,validation,test} (Parquet)
Lancement : docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_decoupage.py
"""
from pyspark.sql import SparkSession, functions as F

import ml_commun as mc


def main():
    spark = SparkSession.builder.appName("ml-decoupage").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    donnees = mc.seau_patient(spark.read.parquet(mc.CLEAN_PATH))
    jeux = {
        "train": donnees.filter(F.col("seau") < mc.SEUIL_VALIDATION),
        "validation": donnees.filter((F.col("seau") >= mc.SEUIL_VALIDATION) & (F.col("seau") < mc.SEUIL_TEST)),
        "test": donnees.filter(F.col("seau") >= mc.SEUIL_TEST),
    }
    chemins = {"train": mc.TRAIN_PATH, "validation": mc.VALIDATION_PATH, "test": mc.TEST_PATH}

    print("\n===== DÉCOUPAGE PAR PATIENT =====")
    print(f"{'jeu':<11}{'séjours':>9}{'patients':>10}{'réadmis <30j':>14}{'taux':>8}")
    for nom, df in jeux.items():
        df = df.drop("seau")
        df.write.mode("overwrite").parquet(chemins[nom])
        relu = spark.read.parquet(chemins[nom])
        r = relu.agg(F.count("*").alias("n"), F.countDistinct("patient_nbr").alias("p"),
                     F.sum(mc.LABEL).alias("pos")).first()
        print(f"{nom:<11}{r['n']:>9}{r['p']:>10}{r['pos']:>14}{100.0 * r['pos'] / r['n']:>7.2f}%")

    # Contrôle : aucun patient ne doit apparaître dans deux jeux
    patients = {n: spark.read.parquet(chemins[n]).select("patient_nbr").distinct() for n in chemins}
    communs = (patients["train"].intersect(patients["test"]).count()
               + patients["train"].intersect(patients["validation"]).count()
               + patients["validation"].intersect(patients["test"]).count())
    print(f"\nPatients présents dans deux jeux : {communs} (attendu : 0)")
    spark.stop()


if __name__ == "__main__":
    main()
