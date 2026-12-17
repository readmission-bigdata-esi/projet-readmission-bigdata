"""Tests d'intégration PySpark local (petits jeux synthétiques, aucun HDFS/Kafka).

Marqués ``integration`` : ignorés proprement si pyspark n'est pas installé.
Lancer avec ``python -m pytest`` après ``pip install -r tests/requirements-integration.txt``.
"""
from datetime import datetime

import pytest

pytest.importorskip("numpy", reason="PySpark ML nécessite numpy")
pytest.importorskip("pyspark.ml", reason="installer tests/requirements-integration.txt")

from pyspark.ml.classification import RandomForestClassifier  # noqa: E402
from pyspark.ml.linalg import VectorUDT, Vectors  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

import inference_streaming as inf  # noqa: E402
import ml_commun as mc  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("tests-readmission")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.mark.integration
def test_seau_patient_sans_fuite(spark):
    """Deux séjours du même patient restent dans le même jeu (et un seul)."""
    lignes = [(p, p * 10 + s) for p in range(1, 101) for s in range(2)]
    df = mc.seau_patient(spark.createDataFrame(lignes, ["patient_nbr", "encounter_id"]))

    seaux = {}
    for ligne in df.select("patient_nbr", "seau").distinct().collect():
        seaux.setdefault(ligne["patient_nbr"], set()).add(ligne["seau"])
    assert all(len(valeurs) == 1 for valeurs in seaux.values())

    jeux = {
        "train": set(r["patient_nbr"] for r in df.filter(F.col("seau") < mc.SEUIL_VALIDATION)
                     .select("patient_nbr").distinct().collect()),
        "validation": set(r["patient_nbr"] for r in df.filter(
            (F.col("seau") >= mc.SEUIL_VALIDATION) & (F.col("seau") < mc.SEUIL_TEST))
            .select("patient_nbr").distinct().collect()),
        "test": set(r["patient_nbr"] for r in df.filter(F.col("seau") >= mc.SEUIL_TEST)
                    .select("patient_nbr").distinct().collect()),
    }
    assert not (jeux["train"] & jeux["validation"])
    assert not (jeux["train"] & jeux["test"])
    assert not (jeux["validation"] & jeux["test"])
    assert jeux["train"] | jeux["validation"] | jeux["test"] == set(range(1, 101))


def _ligne_synthetique(i):
    ligne = {colonne: i % 5 for colonne in mc.NUMERIQUES}
    ligne.update({colonne: str(i % 3) for colonne in mc.CODES})
    ligne.update({colonne: ("Unknown" if i % 7 == 0 else ("A" if i % 2 else "B"))
                  for colonne in mc.TEXTE})
    ligne.update({colonne: ("No" if i % 2 else "Steady")
                  for colonne in mc.MEDICAMENTS + mc.MEDICAMENTS_RARES})
    ligne.update({colonne: "250" for colonne in mc.DIAGNOSTICS})
    ligne["age"] = "[70-80)"
    ligne[mc.LABEL] = i % 2
    return ligne


@pytest.mark.integration
def test_pipeline_preparation_et_categories_inconnues(spark):
    """Le pipeline sont appris sur l'entraînement et accepte une modalité jamais vue."""
    df = spark.createDataFrame([_ligne_synthetique(i) for i in range(40)])
    rf = RandomForestClassifier(numTrees=2, maxDepth=3, seed=mc.GRAINE,
                                labelCol=mc.LABEL, featuresCol="features")
    modele = mc.pipeline(rf).fit(df)
    transforme = mc.avec_proba(modele.transform(df))

    noms = mc.noms_features(transforme)
    assert noms and all("readmitted" not in n and "patient_nbr" not in n
                        and "encounter_id" not in n for n in noms)
    assert "n_age" in transforme.columns
    assert transforme.filter(F.col("n_age") != 75).count() == 0
    assert transforme.filter((F.col("p1") < 0) | (F.col("p1") > 1)).count() == 0

    # handleInvalid='keep' : obligation pour un événement streaming inédit
    inedit = _ligne_synthetique(1)
    inedit["race"] = "NOUVELLE_MODALITE"
    inedit["diag_1"] = "99999"
    assert modele.transform(spark.createDataFrame([inedit])).count() == 1


class _ModeleFaux:
    """Enregistre les colonnes reçues et renvoie p1 sans entraînement réel."""

    def __init__(self):
        self.colonnes_vues = None

    def transform(self, df):
        self.colonnes_vues = df.columns
        return df


@pytest.mark.integration
def test_predire_respecte_seuils_niveaux_et_sans_fuite(spark):
    """prediction = p1 >= seuil ; readmitted n'est jamais soumis au modèle."""
    schema = StructType([
        StructField("encounter_id", LongType()), StructField("patient_nbr", LongType()),
        StructField("readmitted", StringType()), StructField("age", StringType()),
        StructField("time_in_hospital", IntegerType()),
        StructField("number_inpatient", IntegerType()),
        StructField("kafka_timestamp", TimestampType()), StructField("probability", VectorUDT()),
    ])
    horodatage = datetime(2026, 11, 6, 12, 0)
    evenements = spark.createDataFrame([
        (1, 101, "NO", "[70-80)", 3, 0, horodatage, Vectors.dense([0.7, 0.3])),
        (2, 102, "NO", "[70-80)", 3, 1, horodatage, Vectors.dense([0.45, 0.55])),
        (3, 103, "<30", "[70-80)", 3, 2, horodatage, Vectors.dense([0.30, 0.70])),
    ], schema)

    modele = _ModeleFaux()
    etat = {"version": "v-test", "modele": modele, "seuil_moyen": 0.50, "seuil_eleve": 0.60,
            "actions": {"faible": "Suivi standard", "moyen": "Appel", "eleve": "Appel urgent"}}
    resultat = inf.predire(evenements, etat).collect()

    assert "readmitted" not in modele.colonnes_vues
    assert "readmitted_reel" in modele.colonnes_vues
    assert [r["niveau_risque"] for r in resultat] == ["faible", "moyen", "eleve"]
    assert [r["prediction"] for r in resultat] == [0, 1, 1]
    assert [r["action_recommandee"] for r in resultat] == ["Suivi standard", "Appel", "Appel urgent"]
    assert all(r["prediction"] == int(r["p1"] >= etat["seuil_moyen"]) for r in resultat)
    assert inf.predire(evenements, etat).columns == inf.COLONNES_SORTIE
