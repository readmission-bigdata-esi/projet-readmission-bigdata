"""Livrable 3 - analyse des erreurs : faux positifs et faux négatifs.

Ce job charge le modèle final versionné (via /models/readmission/LATEST) ou, s'il n'existe
pas encore, entraîne un Random Forest de secours. Il classe chaque séjour du test en VP
(vrai positif), FP (faux positif), FN (faux négatif) ou VN (vrai négatif), puis compare
les caractéristiques cliniques des FN vs VP (réadmis manqués vs bien détectés) et des
FP vs VN (fausses alarmes vs non-réadmis bien classés).

Coût métier :
  - Faux négatif : patient réhospitalisé dans les 30 jours sans avoir été suivi — coût humain
    et financier élevé, à minimiser via un rappel plus haut (seuil plus bas).
  - Faux positif : appel de suivi inutile — coût opérationnel moindre, mais un trop grand
    nombre épuise les équipes soignantes (seuil plus haut réduit les alertes).

Lancement :
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_erreurs.py
(prérequis : ml_decoupage.py exécuté ; ml_modele_final.py de préférence exécuté)
À relancer dès que Marya a versionné le modèle final.
"""
import time

from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import ml_commun as mc

# Variables numériques à comparer entre groupes d'erreur
NUMERIQUES_ANALYSE = [
    "number_inpatient", "number_emergency", "time_in_hospital",
    "num_medications", "number_diagnoses",
]
# Variables catégorielles dont on affiche la répartition (%)
CATEGORIES_ANALYSE = ["discharge_disposition_id", "age", "A1Cresult", "insulin"]


# ------------------------------------------------------------------ chargement du modèle

def charger_modele(spark, train, validation):
    """Charge le modèle final si LATEST existe, sinon entraîne un Random Forest de secours.

    Retourne (modele, est_secours) :
      - est_secours=False  → modèle final avec seuil inscrit, utiliser col 'prediction' directement
      - est_secours=True   → modèle de secours, le seuil est choisi sur la validation
    """
    latest_path = mc.MODELS_PATH + "/LATEST"
    try:
        version = spark.read.text(latest_path).first()["value"].strip()
        model_path = f"{mc.MODELS_PATH}/{version}"
        print(f"  Chargement du modèle final : {model_path}")
        modele = PipelineModel.load(model_path)
        return modele, False
    except Exception:
        print("  ATTENTION : /models/readmission/LATEST introuvable.")
        print("  Entraînement d'un Random Forest de secours (numTrees=100, maxDepth=10).")
        rf = RandomForestClassifier(
            featuresCol="features", labelCol=mc.LABEL,
            numTrees=100, maxDepth=10, weightCol=mc.POIDS, seed=mc.GRAINE,
        )
        debut = time.time()
        modele = mc.pipeline(rf).fit(train)
        print(f"  Modèle de secours entraîné en {round(time.time() - debut, 1)} s.")
        return modele, True


# ------------------------------------------------------------------ affichage

def _titre(texte):
    print(f"\n{'=' * 5} {texte} {'=' * (60 - len(texte))}")


def afficher_moyennes(df_groupe, groupes):
    """Affiche un tableau de moyennes par groupe (FN/VP ou FP/VN)."""
    largeur = max(len(c) for c in NUMERIQUES_ANALYSE) + 2
    entete = f"{'Variable':<{largeur}}" + "".join(f"  {g:>12}" for g in groupes)
    print(entete)
    print("-" * len(entete))
    moys = {g: {} for g in groupes}
    for g in groupes:
        sous = df_groupe.filter(F.col("type_erreur") == g)
        for col in NUMERIQUES_ANALYSE:
            val = sous.agg(F.mean(col).alias("m")).first()["m"]
            moys[g][col] = round(float(val), 2) if val is not None else "-"
    for col in NUMERIQUES_ANALYSE:
        ligne = f"{col:<{largeur}}"
        for g in groupes:
            v = str(moys[g][col])
            ligne += f"  {v:>12}"
        print(ligne)


def afficher_distribution(df_groupe, col_cat, groupes):
    """Affiche la répartition (%) d'une variable catégorielle par groupe."""
    print(f"\n  Distribution de {col_cat} :")
    for g in groupes:
        sous = df_groupe.filter(F.col("type_erreur") == g)
        total = sous.count()
        if total == 0:
            continue
        rows = (sous.groupBy(col_cat).count()
                .withColumn("pct", F.round(F.col("count") / total * 100, 1))
                .orderBy(F.col("count").desc())
                .limit(5)
                .collect())
        valeurs = "  |  ".join(f"{r[col_cat]}={r['pct']}%" for r in rows)
        print(f"    {g:4} (top 5) : {valeurs}")


# ------------------------------------------------------------------ main

def main():
    spark = SparkSession.builder.appName("ml-erreurs").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    train, validation, test = mc.charger_jeux(spark)
    modele, est_secours = charger_modele(spark, train, validation)

    # Transformation du test + ajout de p1 pour les métriques AUC
    pred_test = mc.avec_proba(modele.transform(test))

    if est_secours:
        # Le modèle de secours n'a pas de seuil inscrit : on le choisit sur la validation
        seuil = mc.choisir_seuil(mc.avec_proba(modele.transform(validation)))
        pred_test = pred_test.withColumn(
            "pred_finale", (F.col("p1") >= F.lit(seuil)).cast("int")
        )
    else:
        # Le seuil est inscrit dans le modèle (setThresholds) : 'prediction' est déjà correct
        seuil = None
        pred_test = pred_test.withColumn("pred_finale", F.col("prediction").cast("int"))

    # Métriques sur le test — toujours via pred_finale (p1 reste disponible pour l'AUC)
    m = mc.metriques(pred_test, col_prediction="pred_finale")
    mc.afficher("Modèle sur le test (analyse des erreurs)", m)

    # Classement de chaque séjour en VP / FP / FN / VN
    test_classe = pred_test.withColumn(
        "type_erreur",
        F.when((F.col("pred_finale") == 1) & (F.col(mc.LABEL) == 1), F.lit("VP"))
         .when((F.col("pred_finale") == 1) & (F.col(mc.LABEL) == 0), F.lit("FP"))
         .when((F.col("pred_finale") == 0) & (F.col(mc.LABEL) == 1), F.lit("FN"))
         .otherwise(F.lit("VN")),
    ).cache()

    # Comptages globaux
    comptages = {r["type_erreur"]: r["count"]
                 for r in test_classe.groupBy("type_erreur").count().collect()}
    print("\n  Répartition des erreurs sur le test :")
    for t in ("VP", "FP", "FN", "VN"):
        print(f"    {t} : {comptages.get(t, 0)}")

    # ---------------------------------------------------------------- FN vs VP (réadmis)
    _titre("FN vs VP — parmi les réadmis (label=1)")
    print("  FN = patient réadmis non détecté (manqué) | VP = réadmis bien signalé")
    readmis = test_classe.filter(F.col(mc.LABEL) == 1)
    afficher_moyennes(readmis, ["FN", "VP"])
    for col in CATEGORIES_ANALYSE + ["c_diag_1"]:
        try:
            afficher_distribution(readmis, col, ["FN", "VP"])
        except Exception:
            pass

    # ---------------------------------------------------------------- FP vs VN (non réadmis)
    _titre("FP vs VN — parmi les non-réadmis (label=0)")
    print("  FP = non réadmis signalé à tort (fausse alarme) | VN = non réadmis bien classé")
    non_readmis = test_classe.filter(F.col(mc.LABEL) == 0)
    afficher_moyennes(non_readmis, ["FP", "VN"])
    for col in CATEGORIES_ANALYSE + ["c_diag_1"]:
        try:
            afficher_distribution(non_readmis, col, ["FP", "VN"])
        except Exception:
            pass

    # ---------------------------------------------------------------- enregistrement
    # Résumé des moyennes pour le JSON (calcul sur le driver depuis le cache)
    def _moy(df_groupe, groupe, col):
        val = df_groupe.filter(F.col("type_erreur") == groupe).agg(F.mean(col)).first()[0]
        return round(float(val), 3) if val is not None else None

    resume = {g: {c: _moy(test_classe, g, c) for c in NUMERIQUES_ANALYSE}
              for g in ("VP", "FP", "FN", "VN")}

    mc.enregistrer_resultats(spark, "analyse_erreurs", {
        "modele": "modèle final" if not est_secours else "Random Forest de secours",
        "comptages": {k: int(v) for k, v in comptages.items()},
        "test": m,
        "moyennes_par_groupe": resume,
    })

    print("\nRésultats enregistrés dans", mc.RESULTATS_PATH)
    spark.stop()


if __name__ == "__main__":
    main()
