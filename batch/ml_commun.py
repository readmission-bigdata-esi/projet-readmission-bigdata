"""Livrable 3 - éléments communs à tous les jobs ML (chemins, variables, préparation, évaluation).

Ce module est importé par ml_decoupage.py, ml_reference.py et les jobs suivants
(comparaison des modèles, tuning, modèle final). Il ne lance aucun calcul à l'import.

Principes :
- les variables explicatives sont uniquement celles connues à la sortie du patient
  (docs/donnees.md) ; encounter_id, patient_nbr et readmitted n'entrent jamais dans le modèle ;
- toute la préparation est faite par des étapes de Pipeline Spark ML, apprises sur
  l'entraînement seulement, et enregistrées avec le modèle : le job de streaming du
  livrable 4 pourra appliquer le modèle directement aux événements Kafka bruts ;
- aucune UDF Python : tout est en expressions Spark SQL (exécutées par les executors).
"""
import json
import os

from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, SQLTransformer, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

# ----------------------------------------------------------------------------- chemins
CLEAN_PATH = os.getenv("CLEAN_PATH", "hdfs://namenode:8020/data/clean/readmission")
ML_PATH = os.getenv("ML_PATH", "hdfs://namenode:8020/data/ml")
MODELS_PATH = os.getenv("MODELS_PATH", "hdfs://namenode:8020/models/readmission")

TRAIN_PATH = f"{ML_PATH}/train"
VALIDATION_PATH = f"{ML_PATH}/validation"
TEST_PATH = f"{ML_PATH}/test"
RESULTATS_PATH = f"{ML_PATH}/resultats"

LABEL = "label"           # 1 = réadmis dans les 30 jours
POIDS = "poids"           # poids de classe (déséquilibre 11 % / 89 %)
# graine aléatoire fixe : mêmes résultats à chaque exécution
GRAINE = 42

# Découpage par patient : un patient (patient_nbr) tombe toujours dans le même jeu.
# seau = xxhash64(patient_nbr) mod 100 -> [0, 70) entraînement, [70, 80) validation, [80, 100) test
SEUIL_VALIDATION, SEUIL_TEST = 70, 80

# ----------------------------------------------------------------------------- variables
NUMERIQUES = [
    "time_in_hospital", "num_lab_procedures", "num_procedures", "num_medications",
    "number_outpatient", "number_emergency", "number_inpatient", "number_diagnoses",
]
CODES = ["admission_type_id", "discharge_disposition_id", "admission_source_id"]   # entiers, traités comme catégories
TEXTE = ["race", "gender", "payer_code", "medical_specialty", "max_glu_serum", "A1Cresult", "change", "diabetesMed"]
# Antidiabétiques prescrits dans au moins 1 % des séjours : une variable catégorielle chacun (No / Steady / Up / Down)
MEDICAMENTS = ["insulin", "metformin", "glipizide", "glyburide", "pioglitazone", "rosiglitazone",
               "glimepiride", "repaglinide"]
# Les 15 autres concernent moins de 1 % des séjours (souvent 0) : résumés par un compteur
MEDICAMENTS_RARES = [
    "glyburide-metformin", "nateglinide", "acarbose", "chlorpropamide", "tolazamide", "miglitol",
    "tolbutamide", "glipizide-metformin", "troglitazone", "metformin-rosiglitazone", "acetohexamide",
    "glimepiride-pioglitazone", "metformin-pioglitazone", "examide", "citoglipton",
]
DIAGNOSTICS = ["diag_1", "diag_2", "diag_3"]
# Variables ajoutées par preparation.py : historique du patient et comorbidités chroniques
ENRICHIES = ["nb_sejours_precedents", "nb_readmis_precedents", "readmis_sejour_precedent",
             "insuffisance_cardiaque", "insuffisance_renale", "bpco", "cancer", "nb_comorbidites"]
NUMERIQUES = NUMERIQUES + ENRICHIES

# Colonnes calculées par l'étape SQL (préfixes : n_ numérique, c_ catégorie)
DERIVEES_NUM = ["n_age", "n_visites_annee", "n_autres_medicaments", "n_doses_modifiees"]


def _cat(col):
    """Nom de la colonne catégorielle normalisée (les tirets des médicaments deviennent _)."""
    return "c_" + col.replace("-", "_")


CATEGORIES = [_cat(c) for c in CODES + TEXTE + MEDICAMENTS + DIAGNOSTICS]
FEATURES_NUM = ["n_" + c for c in NUMERIQUES] + DERIVEES_NUM


def _famille_icd9(col):
    """Famille ICD-9 d'un code de diagnostic (mêmes regroupements que indicateurs.py)."""
    c = f"`{col}`"
    return f"""CASE
        WHEN {c} IS NULL OR {c} IN ('Unknown', '') THEN 'Inconnu'
        WHEN {c} RLIKE '^250'                            THEN 'Diabete'
        WHEN {c} RLIKE '^(39[0-9]|4[0-5][0-9]|785)'      THEN 'Circulatoire'
        WHEN {c} RLIKE '^(4[6-9][0-9]|5[01][0-9]|786)'   THEN 'Respiratoire'
        WHEN {c} RLIKE '^(5[2-7][0-9]|787)'              THEN 'Digestif'
        WHEN {c} RLIKE '^[89][0-9][0-9]'                 THEN 'Blessure'
        WHEN {c} RLIKE '^7[1-3][0-9]'                    THEN 'Musculo-squelettique'
        WHEN {c} RLIKE '^(5[89][0-9]|6[0-2][0-9]|788)'   THEN 'Genito-urinaire'
        WHEN {c} RLIKE '^(1[4-9][0-9]|2[0-3][0-9])'      THEN 'Neoplasme'
        ELSE 'Autre' END"""


def requete_preparation():
    """Requête SQL de normalisation, valable sur les données nettoyées ET sur les événements bruts.

    - valeurs manquantes (null ou 'Unknown') -> 'Unknown' pour les catégories, 0 pour les nombres ;
    - codes d'admission / sortie convertis en texte (ce sont des catégories, pas des quantités) ;
    - âge '[70-80)' -> 75 ; nombre total de visites de l'année précédente ;
    - antidiabétiques rares résumés par un compteur ; nombre de doses modifiées (Up / Down) pendant le séjour ;
    - diagnostics ICD-9 regroupés en 10 familles (plusieurs centaines de codes sinon).
    """
    # n_ : variables numériques (null -> 0)
    exprs = [f"CAST(coalesce(`{c}`, 0) AS DOUBLE) AS n_{c}" for c in NUMERIQUES]
    # '[70-80)' -> 70 + 5 = 75 (milieu de la tranche d'âge)
    exprs.append("CAST(coalesce(regexp_extract(age, '([0-9]+)', 1), '50') AS DOUBLE) + 5 AS n_age")
    exprs.append("CAST(coalesce(number_outpatient, 0) + coalesce(number_emergency, 0)"
                 " + coalesce(number_inpatient, 0) AS DOUBLE) AS n_visites_annee")
    prescrit = " + ".join(f"CASE WHEN coalesce(`{m}`, 'No') NOT IN ('No', 'Unknown') THEN 1 ELSE 0 END"
                          for m in MEDICAMENTS_RARES)
    exprs.append(f"CAST({prescrit} AS DOUBLE) AS n_autres_medicaments")
    modifie = " + ".join(f"CASE WHEN `{m}` IN ('Up', 'Down') THEN 1 ELSE 0 END"
                         for m in MEDICAMENTS + MEDICAMENTS_RARES)
    exprs.append(f"CAST({modifie} AS DOUBLE) AS n_doses_modifiees")
    # c_ : variables catégorielles (null ou vide -> 'Unknown')
    exprs += [f"coalesce(CAST(`{c}` AS STRING), 'Unknown') AS {_cat(c)}" for c in CODES]
    exprs += [f"coalesce(nullif(trim(`{c}`), ''), 'Unknown') AS {_cat(c)}" for c in TEXTE + MEDICAMENTS]
    exprs += [f"{_famille_icd9(c)} AS {_cat(c)}" for c in DIAGNOSTICS]
    # __THIS__ désigne le DataFrame reçu par l'étape SQLTransformer
    return "SELECT *, " + ",\n       ".join(exprs) + "\nFROM __THIS__"


def etapes_preparation():
    """Étapes de préparation communes à tous les modèles (à placer avant le classifieur).

    StringIndexer / OneHotEncoder sont appris sur le jeu d'entraînement uniquement ;
    handleInvalid='keep' : une modalité jamais vue (nouvel événement en streaming) ne fait pas échouer la prédiction.
    """
    # 1) SQL : normalisation  2) StringIndexer : texte -> numéro de modalité
    # 3) OneHotEncoder : numéro -> vecteur de 0/1  4) VectorAssembler : tout dans la colonne 'features'
    sql = SQLTransformer(statement=requete_preparation())
    index = StringIndexer(inputCols=CATEGORIES, outputCols=[f"i_{c}" for c in CATEGORIES],
                          handleInvalid="keep", stringOrderType="frequencyDesc")
    onehot = OneHotEncoder(inputCols=[f"i_{c}" for c in CATEGORIES], outputCols=[f"o_{c}" for c in CATEGORIES],
                           handleInvalid="keep", dropLast=True)
    assembleur = VectorAssembler(inputCols=FEATURES_NUM + [f"o_{c}" for c in CATEGORIES],
                                 outputCol="features", handleInvalid="keep")
    return [sql, index, onehot, assembleur]


def pipeline(classifieur):
    """Pipeline complet : préparation + classifieur (featuresCol='features', labelCol='label')."""
    return Pipeline(stages=etapes_preparation() + [classifieur])


# ----------------------------------------------------------------------------- données
def seau_patient(df):
    """Ajoute 'seau' (0..99) calculé de façon déterministe à partir de patient_nbr."""
    return df.withColumn("seau", F.pmod(F.xxhash64(F.col("patient_nbr")), F.lit(100)))


def charger_jeux(spark):
    """Lit les trois jeux produits par ml_decoupage.py et ajoute les poids de classe à l'entraînement."""
    train = spark.read.parquet(TRAIN_PATH)
    validation = spark.read.parquet(VALIDATION_PATH)
    test = spark.read.parquet(TEST_PATH)
    return ajouter_poids(train), validation, test


def ajouter_poids(df):
    """Poids 'équilibrés' : w = N / (2 * N_classe). La classe 1 (11 %) pèse environ 8 fois plus."""
    total = df.count()
    positifs = df.filter(F.col(LABEL) == 1).count()
    # ex. train : 69 830 séjours dont 7 926 réadmis -> w1 ≈ 4,4 et w0 ≈ 0,56
    w1 = total / (2.0 * positifs)
    w0 = total / (2.0 * (total - positifs))
    return df.withColumn(POIDS, F.when(F.col(LABEL) == 1, F.lit(w1)).otherwise(F.lit(w0)))


# ----------------------------------------------------------------------------- évaluation
def avec_proba(predictions):
    """Ajoute p1 = probabilité prédite de réadmission (classe 1)."""
    return predictions.withColumn("p1", vector_to_array("probability")[1])


def metriques(df, seuil=None, col_prediction=None):
    """Matrice de confusion et métriques de la classe 1.

    - modèle probabiliste : seuil sur p1 (colonne ajoutée par avec_proba) ;
    - règle ou référence : col_prediction contient déjà 0 / 1.
    """
    if col_prediction is None:
        pred = (F.col("p1") >= F.lit(seuil)).cast("int")
    else:
        pred = F.col(col_prediction).cast("int")
    y = F.col(LABEL)
    # vp / fp / fn / vn : vrais positifs, faux positifs, faux négatifs, vrais négatifs
    r = df.select(
        F.sum(((pred == 1) & (y == 1)).cast("int")).alias("vp"),
        F.sum(((pred == 1) & (y == 0)).cast("int")).alias("fp"),
        F.sum(((pred == 0) & (y == 1)).cast("int")).alias("fn"),
        F.sum(((pred == 0) & (y == 0)).cast("int")).alias("vn"),
    ).first()
    vp, fp, fn, vn = (int(r[k] or 0) for k in ("vp", "fp", "fn", "vn"))
    # précision : parmi les séjours signalés, part vraiment réadmis
    # rappel : parmi les réadmis, part bien signalés ; F1 : moyenne harmonique des deux
    precision = vp / (vp + fp) if vp + fp else 0.0
    rappel = vp / (vp + fn) if vp + fn else 0.0
    f1 = 2 * precision * rappel / (precision + rappel) if precision + rappel else 0.0
    m = {"vp": vp, "fp": fp, "fn": fn, "vn": vn,
         "precision": round(precision, 4), "rappel": round(rappel, 4), "f1": round(f1, 4),
         "exactitude": round((vp + vn) / max(vp + fp + fn + vn, 1), 4)}
    if seuil is not None:
        m["seuil"] = round(seuil, 3)
    if "p1" in df.columns:
        m.update(aires(df))
    return m


def aires(df):
    """AUC ROC et AUC PR (indépendantes du seuil). L'AUC PR est plus parlante avec 11 % de positifs."""
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    ev = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="p1")
    d = df.select("p1", LABEL)
    return {"auc_roc": round(ev.setMetricName("areaUnderROC").evaluate(d), 4),
            "auc_pr": round(ev.setMetricName("areaUnderPR").evaluate(d), 4)}


def choisir_seuil(predictions_validation):
    """Seuil de décision qui maximise le F1 sur la VALIDATION (jamais sur le test).

    Avec des poids de classe, le seuil 0,5 surestime les positifs ; on le recale ici.
    La validation (~10 000 lignes) est ramenée sur le driver : quelques centaines de Ko.
    """
    lignes = predictions_validation.select("p1", LABEL).collect()
    # Tri par probabilité décroissante : chaque probabilité est testée comme seuil
    lignes.sort(key=lambda r: -r["p1"])
    total_pos = sum(r[LABEL] for r in lignes)
    meilleur, vp, fp = (0.0, 0.5), 0, 0
    for i, r in enumerate(lignes):
        if r[LABEL] == 1:
            vp += 1
        else:
            fp += 1
        # seuil = p1 de la ligne courante, appliqué seulement là où la probabilité change
        if i + 1 < len(lignes) and lignes[i + 1]["p1"] == r["p1"]:
            continue
        precision, rappel = vp / (vp + fp), vp / total_pos
        f1 = 2 * precision * rappel / (precision + rappel) if precision + rappel else 0.0
        if f1 > meilleur[0]:
            meilleur = (f1, float(r["p1"]))
    return meilleur[1]


def afficher(nom, m):
    """Affichage lisible d'une matrice de confusion et des métriques."""
    print(f"\n----- {nom} -----")
    print("                  prédit 0   prédit 1")
    print(f"  réel 0 (non)   {m['vn']:>8}   {m['fp']:>8}")
    print(f"  réel 1 (<30 j) {m['fn']:>8}   {m['vp']:>8}")
    autres = {k: v for k, v in m.items() if k not in ("vp", "fp", "fn", "vn")}
    print("  " + "  ".join(f"{k}={v}" for k, v in autres.items()))


def enregistrer_resultats(spark, nom, contenu):
    """Écrit les résultats d'un modèle en JSON dans HDFS : /data/ml/resultats/<nom>/ (une ligne)."""
    texte = json.dumps(contenu, ensure_ascii=False)
    spark.createDataFrame([(texte,)], ["value"]).coalesce(1).write.mode("overwrite").text(f"{RESULTATS_PATH}/{nom}")


def lire_resultats(spark):
    """Relit tous les résultats enregistrés (un DataFrame, une ligne par modèle)."""
    return spark.read.json(f"{RESULTATS_PATH}/*")


def noms_features(df_transforme):
    """Noms lisibles des composantes du vecteur 'features' (pour les importances / coefficients)."""
    attrs = df_transforme.schema["features"].metadata["ml_attr"]["attrs"]
    noms = {}
    for groupe in attrs.values():
        for a in groupe:
            noms[a["idx"]] = a["name"]
    return [noms[i] for i in sorted(noms)]
