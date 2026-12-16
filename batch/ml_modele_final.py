"""Livrable 3 - modèle final, versionné et prêt pour l'inférence.

Ce job :
1. relit les meilleurs paramètres du Random Forest réglé (ml_tuning_rf.py) ;
2. réentraîne le pipeline complet (préparation + forêt) sur l'entraînement ;
3. choisit le seuil de décision sur la VALIDATION et l'inscrit dans le modèle,
   pour que la colonne "prediction" l'applique directement (utile en streaming) ;
4. évalue sur le test (matrice de confusion, précision, rappel, F1, AUC) ;
5. sauvegarde le modèle dans /models/readmission/vN (jamais d'écrasement) avec
   metadata.json, et met à jour /models/readmission/LATEST ;
6. recharge le modèle et l'applique à 5 événements bruts de l'archive Kafka.

Livrable 4 (analyse prescriptive) : metadata.json contient aussi les niveaux de risque
(faible / moyen / eleve) et l'action recommandée pour chacun, lus par le job d'inférence.

Le test ne sert qu'à évaluer : ni les paramètres ni le seuil ne sont choisis dessus.

Lancement :
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_modele_final.py
(prérequis : ml_decoupage.py et ml_tuning_rf.py déjà exécutés)
"""
import json
import time
from datetime import datetime, timezone

from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import ml_commun as mc

RAW_PATH = "hdfs://namenode:8020/data/raw/hospital_discharges"

# Paramètres utilisés si le tuning n'a pas encore été exécuté.
PARAMETRES_DEFAUT = {"numTrees": 100, "maxDepth": 10}

# Écart minuscule sous le seuil : Spark classe en 1 seulement si p1 est strictement
# supérieur au seuil, alors que mc.metriques compte p1 >= seuil. Cet écart rend les deux cohérents.
ECART_SEUIL = 1e-6

# Niveaux de risque (livrable 4) : seuil_moyen = seuil du modèle (F1 max sur la validation),
# seuil_eleve = p1 au-delà duquel se trouvent les 10 % de séjours les plus à risque (validation).
QUANTILE_ELEVE = 0.90
ACTIONS = {
    "faible": "Suivi standard",
    "moyen": "Appel de suivi dans les 30 jours",
    "eleve": "Appel de suivi sous 7 jours + consultation de contrôle",
}

VARIABLES_BRUTES = (["age"] + mc.NUMERIQUES + mc.CODES + mc.TEXTE
                    + mc.MEDICAMENTS + mc.MEDICAMENTS_RARES + mc.DIAGNOSTICS)


def lire_parametres_tuning(spark):
    """Lit "meilleurs_parametres" dans les résultats du tuning ; sinon paramètres par défaut."""
    chemin = f"{mc.RESULTATS_PATH}/random_forest_tuning"
    try:
        ligne = spark.read.text(chemin).first()
        contenu = json.loads(ligne["value"])
        parametres = dict(contenu["meilleurs_parametres"])
        print(f"Paramètres lus dans {chemin} : {parametres}")
        return parametres, "tuning"
    except Exception as erreur:  # dossier absent ou JSON inattendu
        print(f"\n*** AVERTISSEMENT : résultats du tuning introuvables ({type(erreur).__name__}).")
        print(f"*** Paramètres par défaut utilisés : {PARAMETRES_DEFAUT}")
        print("*** Lance ml_tuning_rf.py puis relance ce job pour le modèle définitif.\n")
        return dict(PARAMETRES_DEFAUT), "defaut"


def effectifs(df):
    """Nombre de lignes et de patients d'un jeu."""
    resultat = {"lignes": df.count()}
    if "patient_nbr" in df.columns:
        resultat["patients"] = df.select("patient_nbr").distinct().count()
    return resultat


# ----------------------------------------------------------------------------- HDFS
def systeme_fichiers(spark):
    """Accès au système de fichiers Hadoop (HDFS) via la JVM de Spark."""
    jvm = spark._jvm
    chemin_base = jvm.org.apache.hadoop.fs.Path(mc.MODELS_PATH)
    fs = chemin_base.getFileSystem(spark._jsc.hadoopConfiguration())
    return jvm, fs


def premiere_version_libre(jvm, fs):
    """Première version vN qui n'existe pas encore sous MODELS_PATH (on n'écrase jamais)."""
    numero = 1
    while fs.exists(jvm.org.apache.hadoop.fs.Path(f"{mc.MODELS_PATH}/v{numero}")):
        numero += 1
    return f"v{numero}"


def ecrire_texte(jvm, fs, chemin, texte):
    """Écrit un petit fichier texte dans HDFS (remplace le fichier s'il existe)."""
    flux = fs.create(jvm.org.apache.hadoop.fs.Path(chemin), True)
    flux.write(bytearray(texte.encode("utf-8")))
    flux.close()


def main():
    spark = SparkSession.builder.appName("ml-modele-final").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    train, validation, test = mc.charger_jeux(spark)
    validation = validation.cache()
    test = test.cache()

    # 1. Paramètres du Random Forest réglé
    parametres, source = lire_parametres_tuning(spark)

    # 2. Entraînement du pipeline complet (préparation apprise sur train uniquement)
    print("\n===== ENTRAÎNEMENT DU MODÈLE FINAL =====")
    foret = RandomForestClassifier(featuresCol="features", labelCol=mc.LABEL,
                                   weightCol=mc.POIDS, seed=mc.GRAINE, **parametres)
    debut = time.time()
    modele = mc.pipeline(foret).fit(train)
    duree = round(time.time() - debut, 1)
    print(f"Entraînement terminé en {duree} s")

    # 3. Seuil choisi sur la validation, puis inscrit dans le modèle
    p_validation = mc.avec_proba(modele.transform(validation))
    seuil = mc.choisir_seuil(p_validation)
    seuil_applique = min(max(seuil - ECART_SEUIL, 0.001), 0.999)
    modele.stages[-1].setThresholds([1 - seuil_applique, seuil_applique])
    print(f"Seuil choisi sur la validation : {seuil:.4f}")

    # 4. Évaluation sur le test
    p_test = mc.avec_proba(modele.transform(test))
    metriques_test = mc.metriques(p_test, seuil=seuil)
    mc.afficher(f"Modèle final - test (seuil {seuil:.3f})", metriques_test)

    # La colonne "prediction" doit donner la même matrice que le seuil sur p1
    par_prediction = mc.metriques(p_test, col_prediction="prediction")
    memes = all(par_prediction[k] == metriques_test[k] for k in ("vp", "fp", "fn", "vn"))
    print(f"\nColonne 'prediction' identique au seuil sur p1 : {'OUI' if memes else 'NON'}")
    if not memes:
        print("  matrice via prediction :", {k: par_prediction[k] for k in ("vp", "fp", "fn", "vn")})

    noms = mc.noms_features(p_test)

    # 4 bis. Niveaux de risque, choisis sur la VALIDATION puis contrôlés sur le test
    quantile = p_validation.approxQuantile("p1", [QUANTILE_ELEVE], 0.0)[0]
    seuil_eleve = max(quantile, seuil)
    niveaux = {"seuil_moyen": round(seuil, 6), "seuil_eleve": round(seuil_eleve, 6)}
    print(f"\nNiveaux de risque : moyen si p1 >= {seuil:.4f}, eleve si p1 >= {seuil_eleve:.4f}")

    niveau = (F.when(F.col("p1") >= F.lit(seuil_eleve), "eleve")
               .when(F.col("p1") >= F.lit(seuil), "moyen").otherwise("faible"))
    total_test = p_test.count()
    repartition = (p_test.withColumn("niveau_risque", niveau).groupBy("niveau_risque")
                   .agg(F.count("*").alias("sejours"), F.avg(mc.LABEL).alias("taux"))
                   .collect())
    stats_niveaux = {}
    print("\n  niveau   séjours   part   taux réel de réadmission < 30 j")
    for nom in ("faible", "moyen", "eleve"):
        ligne = next((r for r in repartition if r["niveau_risque"] == nom), None)
        sejours, taux = (ligne["sejours"], ligne["taux"]) if ligne else (0, 0.0)
        stats_niveaux[nom] = {"sejours": sejours, "part": round(sejours / total_test, 4),
                              "taux_readmission": round(taux or 0.0, 4)}
        print(f"  {nom:<7} {sejours:>8}  {100 * sejours / total_test:5.1f} %  {100 * (taux or 0):6.1f} %")

    # 5. Versionnage
    jvm, fs = systeme_fichiers(spark)
    version = premiere_version_libre(jvm, fs)
    chemin_modele = f"{mc.MODELS_PATH}/{version}"
    modele.save(chemin_modele)

    metadata = {
        "version": version,
        "date_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "spark_version": spark.version,
        "modele": "Random Forest réglé (pipeline complet)",
        "source_parametres": source,
        "parametres": parametres,
        "seuil": round(seuil, 6),
        "duree_entrainement_s": duree,
        "metriques_test": metriques_test,
        "niveaux": niveaux,
        "actions": ACTIONS,
        "niveaux_test": stats_niveaux,
        "jeux": {"train": effectifs(train), "validation": effectifs(validation), "test": effectifs(test)},
        "variables_brutes": VARIABLES_BRUTES,
        "nb_composantes_vecteur": len(noms),
        "chemin": chemin_modele,
    }
    ecrire_texte(jvm, fs, f"{chemin_modele}/metadata.json",
                 json.dumps(metadata, ensure_ascii=False, indent=2))
    ecrire_texte(jvm, fs, f"{mc.MODELS_PATH}/LATEST", version)
    print(f"\nModèle sauvegardé : {chemin_modele}")
    print(f"LATEST -> {version}")

    # 6. Prêt pour l'inférence : rechargement puis application à des événements BRUTS
    print("\n===== TEST D'INFÉRENCE (modèle rechargé, événements bruts) =====")
    recharge = PipelineModel.load(chemin_modele)
    evenements = spark.read.parquet(RAW_PATH).limit(5)
    resultat = mc.avec_proba(recharge.transform(evenements))
    resultat = resultat.withColumn("attendu", (F.col("p1") >= F.lit(seuil)).cast("int"))
    resultat.select("encounter_id", F.round("p1", 4).alias("p1"), "prediction", "attendu").show(truncate=False)
    incoherents = resultat.filter(F.col("prediction").cast("int") != F.col("attendu")).count()
    print(f"Prédictions incohérentes avec le seuil : {incoherents} sur 5")

    # 7. Résultats
    mc.enregistrer_resultats(spark, "modele_final", {
        "modele": "Modèle final (Random Forest réglé)",
        "version": version,
        "chemin": chemin_modele,
        "source_parametres": source,
        "parametres": parametres,
        "seuil": seuil,
        "duree_entrainement_s": duree,
        "test": metriques_test,
        "niveaux": niveaux,
        "niveaux_test": stats_niveaux,
    })
    print("\nRésultats enregistrés dans :", mc.RESULTATS_PATH)

    validation.unpersist()
    test.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
