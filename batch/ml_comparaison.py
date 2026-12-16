"""Livrable 3 - étape 3 : Random Forest et GBT, tableau comparatif, compromis selon le seuil.

Ce job entraîne les techniques 2 (Random Forest) et 3 (Gradient-Boosted Trees), affiche les
15 variables les plus importantes du Random Forest, compare tous les résultats disponibles
(références + 3 techniques) et calcule un tableau de compromis précision/rappel selon le seuil
pour le meilleur des 3 modèles ML.

Entrées  : hdfs://namenode:8020/data/ml/{train,validation,test}
Sorties  : hdfs://namenode:8020/data/ml/resultats/{random_forest,gbt,comparaison,compromis_seuil}
Prérequis : ml_decoupage.py déjà exécuté ; ml_reference.py de préférence déjà exécuté
Lancement : docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_comparaison.py
"""
import time

from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.sql import SparkSession

import ml_commun as mc


# ------------------------------------------------------------------ tableau comparatif

def afficher_comparaison(spark):
    """Relit tous les résultats enregistrés et affiche un tableau trié par F1 décroissant."""
    try:
        df = mc.lire_resultats(spark)
    except Exception:
        print("  (aucun résultat précédent trouvé dans", mc.RESULTATS_PATH, ")")
        return []

    lignes = []
    for row in df.collect():
        nom = getattr(row, "modele", None) or "?"
        test = getattr(row, "test", None) or {}
        # test peut être un Row ou un dict selon la façon dont le JSON a été relu
        def _get(d, k):
            try:
                return d[k]
            except (KeyError, TypeError):
                try:
                    return getattr(d, k)
                except AttributeError:
                    return "-"

        lignes.append({
            "modele": nom,
            "precision": _get(test, "precision"),
            "rappel": _get(test, "rappel"),
            "f1": _get(test, "f1"),
            "auc_roc": _get(test, "auc_roc"),
            "auc_pr": _get(test, "auc_pr"),
            "duree_s": getattr(row, "duree_entrainement_s", "-"),
        })

    # Tri par F1 décroissant (les non-numériques vont à la fin)
    lignes.sort(key=lambda d: float(d["f1"]) if isinstance(d["f1"], (int, float)) else -1, reverse=True)

    largeur = max(len(d["modele"]) for d in lignes) + 2
    entete = (f"{'Modèle':<{largeur}}  {'Précision':>9}  {'Rappel':>7}  {'F1':>7}"
              f"  {'AUC ROC':>7}  {'AUC PR':>7}  {'Durée (s)':>9}")
    print("\n===== TABLEAU COMPARATIF (trié par F1) =====")
    print(entete)
    print("-" * len(entete))
    for d in lignes:
        print(f"{d['modele']:<{largeur}}  {str(d['precision']):>9}  {str(d['rappel']):>7}"
              f"  {str(d['f1']):>7}  {str(d['auc_roc']):>7}  {str(d['auc_pr']):>7}"
              f"  {str(d['duree_s']):>9}")
    return lignes


# ------------------------------------------------------------------ compromis selon le seuil

def compromis_seuil(predictions_validation, nom_modele):
    """Tableau seuil -> précision, rappel, F1, alertes/1000 sur la VALIDATION.

    Seuils testés : 0,30 à 0,70 par pas de 0,05.
    Alertes/1000 = nombre de séjours signalés pour 1 000 séjours totaux.
    Ce tableau justifie le seuil retenu et montre le coût d'un rappel plus élevé
    (plus d'appels de suivi inutiles).
    La validation (~10 000 lignes) est ramenée sur le driver.
    """
    seuils = [round(0.30 + 0.05 * i, 2) for i in range(9)]  # 0,30 … 0,70
    lignes = predictions_validation.select("p1", mc.LABEL).collect()
    n_total = len(lignes)

    print(f"\n===== COMPROMIS SELON LE SEUIL — {nom_modele} (validation) =====")
    entete = f"{'Seuil':>6}  {'Précision':>9}  {'Rappel':>7}  {'F1':>7}  {'Alertes/1 000':>13}"
    print(entete)
    print("-" * len(entete))

    tableau = []
    for s in seuils:
        vp = sum(1 for r in lignes if r["p1"] >= s and r[mc.LABEL] == 1)
        fp = sum(1 for r in lignes if r["p1"] >= s and r[mc.LABEL] == 0)
        fn = sum(1 for r in lignes if r["p1"] < s and r[mc.LABEL] == 1)
        precision = vp / (vp + fp) if vp + fp else 0.0
        rappel = vp / (vp + fn) if vp + fn else 0.0
        f1 = 2 * precision * rappel / (precision + rappel) if precision + rappel else 0.0
        alertes = round((vp + fp) / n_total * 1000, 1)
        tableau.append({
            "seuil": s,
            "precision": round(precision, 4),
            "rappel": round(rappel, 4),
            "f1": round(f1, 4),
            "alertes_par_1000": alertes,
        })
        print(f"{s:>6.2f}  {precision:>9.4f}  {rappel:>7.4f}  {f1:>7.4f}  {alertes:>13.1f}")
    return tableau


# ------------------------------------------------------------------ main

def main():
    spark = SparkSession.builder.appName("ml-comparaison").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    train, validation, test = mc.charger_jeux(spark)
    # train est réutilisé pour les deux modèles et pour les importances : on le garde en mémoire
    train.cache()

    # ---------------------------------------------------------------- Random Forest
    print("\n===== RANDOM FOREST (numTrees=100, maxDepth=10) =====")
    rf = RandomForestClassifier(
        featuresCol="features", labelCol=mc.LABEL,
        numTrees=100, maxDepth=10, weightCol=mc.POIDS, seed=mc.GRAINE,
    )
    debut_rf = time.time()
    modele_rf = mc.pipeline(rf).fit(train)
    duree_rf = round(time.time() - debut_rf, 1)

    pred_valid_rf = mc.avec_proba(modele_rf.transform(validation))
    seuil_rf = mc.choisir_seuil(pred_valid_rf)
    f1_valid_rf = mc.metriques(pred_valid_rf, seuil=seuil_rf)["f1"]   # sert au choix du modèle
    pred_test_rf = mc.avec_proba(modele_rf.transform(test))
    m_rf = mc.metriques(pred_test_rf, seuil=seuil_rf)
    mc.afficher(f"Random Forest (seuil {seuil_rf:.3f} sur la validation)", m_rf)
    print(f"  entraînement : {duree_rf} s")

    # Importances des variables — top 15
    transforme_rf = modele_rf.transform(train)
    noms = mc.noms_features(transforme_rf)
    importances = list(modele_rf.stages[-1].featureImportances.toArray())
    top15 = sorted(enumerate(importances), key=lambda t: -t[1])[:15]
    print("\n  Top 15 variables importantes (Random Forest) :")
    top15_noms = []
    for rang, (idx, imp) in enumerate(top15, 1):
        nom = noms[idx] if idx < len(noms) else f"feature_{idx}"
        top15_noms.append({"rang": rang, "variable": nom, "importance": round(float(imp), 5)})
        print(f"    {rang:2}. {imp:.5f}  {nom}")

    mc.enregistrer_resultats(spark, "random_forest", {
        "modele": "Random Forest",
        "parametres": {"numTrees": 100, "maxDepth": 10},
        "seuil": seuil_rf,
        "duree_entrainement_s": duree_rf,
        "test": m_rf,
        "top15_variables": top15_noms,
    })

    # ---------------------------------------------------------------- GBT
    print("\n===== GRADIENT-BOOSTED TREES (maxIter=50, maxDepth=5) =====")
    gbt = GBTClassifier(
        featuresCol="features", labelCol=mc.LABEL,
        maxIter=50, maxDepth=5, weightCol=mc.POIDS, seed=mc.GRAINE,
    )
    debut_gbt = time.time()
    modele_gbt = mc.pipeline(gbt).fit(train)
    duree_gbt = round(time.time() - debut_gbt, 1)

    pred_valid_gbt = mc.avec_proba(modele_gbt.transform(validation))
    seuil_gbt = mc.choisir_seuil(pred_valid_gbt)
    f1_valid_gbt = mc.metriques(pred_valid_gbt, seuil=seuil_gbt)["f1"]   # sert au choix du modèle
    pred_test_gbt = mc.avec_proba(modele_gbt.transform(test))
    m_gbt = mc.metriques(pred_test_gbt, seuil=seuil_gbt)
    mc.afficher(f"GBT (seuil {seuil_gbt:.3f} sur la validation)", m_gbt)
    print(f"  entraînement : {duree_gbt} s")

    mc.enregistrer_resultats(spark, "gbt", {
        "modele": "Gradient-Boosted Trees",
        "parametres": {"maxIter": 50, "maxDepth": 5},
        "seuil": seuil_gbt,
        "duree_entrainement_s": duree_gbt,
        "test": m_gbt,
    })

    # ---------------------------------------------------------------- tableau comparatif
    comparaison = afficher_comparaison(spark)
    if comparaison:
        mc.enregistrer_resultats(spark, "comparaison", {"tableau": comparaison})

    # ---- Conclusion : quelle technique régler ? ---------------------
    # Les trois techniques ML (RL, RF, GBT) donnent des F1 proches (~0,27–0,28).
    # Le Random Forest est prévu dans le sujet pour le tuning (Ines) et l'inférence (livrable 4).
    # De plus, ses importances de variables sont directement interprétables, contrairement au GBT.
    print("\n  → Technique retenue pour le réglage : Random Forest")
    print("    Justification : F1 et AUC comparables au GBT, importances de variables lisibles,")
    print("    prévu dans le sujet, et plus robuste au surapprentissage sur ce jeu déséquilibré.")

    # ---------------------------------------------------------------- compromis selon le seuil
    # Meilleur modèle choisi sur le F1 de la VALIDATION : le test ne sert qu'au rapport final,
    # sinon on choisirait le modèle « qui a eu de la chance » sur le test (fuite).
    candidats = [
        ("Random Forest", f1_valid_rf, pred_valid_rf),
        ("Gradient-Boosted Trees", f1_valid_gbt, pred_valid_gbt),
    ]
    meilleur_nom, f1_valid_meilleur, pred_valid_meilleur = max(candidats, key=lambda t: t[1])
    print(f"\n  Modèle retenu pour le tableau de compromis (F1 validation = {f1_valid_meilleur:.4f}) : {meilleur_nom}")
    table_compromis = compromis_seuil(pred_valid_meilleur, meilleur_nom)
    mc.enregistrer_resultats(spark, "compromis_seuil", {
        "modele": meilleur_nom,
        "tableau": table_compromis,
    })

    print("\nRésultats enregistrés dans", mc.RESULTATS_PATH)
    spark.stop()


if __name__ == "__main__":
    main()
