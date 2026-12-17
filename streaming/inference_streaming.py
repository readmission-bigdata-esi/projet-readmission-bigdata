"""Livrable 4 — inférence en temps réel et analyse prescriptive (Spark Structured Streaming).

Kafka (topic hospital-discharges)  ->  parsing JSON (streaming/evenements.py)
   ->  modèle /models/readmission/<LATEST>  (PipelineModel : préparation + Random Forest)
   ->  p1, prediction, niveau_risque, action_recommandee
   ->  PostgreSQL : predictions_lot  (un trigger recopie dans predictions sans doublon)

  - modèle      : hdfs://namenode:8020/models/readmission/LATEST -> vN (PipelineModel + metadata.json)
                  LATEST est relu à chaque micro-lot : un nouveau modèle (ex. v2) est pris
                  en compte sans redémarrer le job
  - niveaux     : faible si p1 < seuil_moyen, moyen si p1 < seuil_eleve, sinon eleve
                  seuil_moyen = metadata["seuil"], seuil_eleve = metadata["niveaux"]["seuil_eleve"]
                  (0,60 si absent, modèle v1)
  - sortie      : table predictions_lot (JDBC, append) -> trigger -> predictions (clé encounter_id)
  - checkpoint  : hdfs://namenode:8020/checkpoints/inference
                  => reprise exacte après arrêt ; un micro-lot rejoué ne crée pas de doublon (trigger)

La colonne readmitted de l'événement n'est jamais donnée au modèle : elle est renommée
readmitted_reel et ne sert qu'au suivi de la performance en direct (Grafana).

Lancement (depuis la racine du projet) :
  powershell -ExecutionPolicy Bypass -File scripts/start_inference.ps1   (Windows)
  ./scripts/start_inference.sh                                    (Linux)
"""
import json
import os
import signal
import sys

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from evenements import lire_kafka, parser_evenements

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "hospital-discharges")
MODELS_PATH = os.getenv("MODELS_PATH", "hdfs://namenode:8020/models/readmission")
CHECKPOINT = os.getenv("INFERENCE_CHECKPOINT", "hdfs://namenode:8020/checkpoints/inference")
TRIGGER = os.getenv("TRIGGER", "20 seconds")
# latest : seules les NOUVELLES sorties sont notées (temps réel). Ne sert qu'au premier
# lancement : ensuite Spark reprend à l'offset enregistré dans le checkpoint.
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")
MAX_OFFSETS = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "5000"))

PG_DB = os.getenv("POSTGRES_DB", "readmission")
PG_USER = os.getenv("POSTGRES_USER", "readmission")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "change_me")
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
JDBC_URL = os.getenv("JDBC_URL", f"jdbc:postgresql://{PG_HOST}:5432/{PG_DB}")
TABLE_LOT = os.getenv("TABLE_LOT", "predictions_lot")

# Valeurs du contrat (§ 1.2) si metadata.json ne les fournit pas (modèle v1)
SEUIL_ELEVE_DEFAUT = 0.60
ACTIONS_DEFAUT = {
    "faible": "Suivi standard",
    "moyen": "Appel de suivi dans les 30 jours",
    "eleve": "Appel de suivi sous 7 jours + consultation de contrôle",
}

# Colonnes écrites dans predictions_lot, dans l'ordre du contrat (§ 1.1).
# horodatage_prediction est absent : PostgreSQL le remplit (DEFAULT now()).
COLONNES_SORTIE = [
    "encounter_id", "patient_nbr", "p1", "prediction", "niveau_risque", "action_recommandee",
    "version_modele", "age", "time_in_hospital", "number_inpatient", "readmitted_reel",
    "horodatage_kafka",
]


# ----------------------------------------------------------------------------- modèle
def lire_texte_hdfs(spark, chemin):
    """Lit un petit fichier texte de HDFS sans lancer de job Spark (API Hadoop via la JVM)."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(chemin)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    flux = fs.open(path)
    try:
        scanner = jvm.java.util.Scanner(flux, "UTF-8").useDelimiter("\\A")
        return scanner.next() if scanner.hasNext() else ""
    finally:
        flux.close()


def version_latest(spark):
    """Version pointée par LATEST (ex. 'v2')."""
    return lire_texte_hdfs(spark, f"{MODELS_PATH}/LATEST").strip()


def charger_modele(spark, version):
    """Charge le PipelineModel et ses seuils / actions depuis metadata.json."""
    chemin = f"{MODELS_PATH}/{version}"
    modele = PipelineModel.load(chemin)
    metadata = json.loads(lire_texte_hdfs(spark, f"{chemin}/metadata.json"))
    niveaux = metadata.get("niveaux") or {}
    seuil_moyen = float(niveaux.get("seuil_moyen", metadata["seuil"]))
    seuil_eleve = float(niveaux.get("seuil_eleve", SEUIL_ELEVE_DEFAUT))
    # garde-fou : le niveau "eleve" ne peut pas commencer sous le niveau "moyen"
    seuil_eleve = max(seuil_eleve, seuil_moyen)
    actions = dict(ACTIONS_DEFAUT, **(metadata.get("actions") or {}))
    print(f"Modèle chargé : {chemin}  (seuil_moyen = {seuil_moyen:.4f}, "
          f"seuil_eleve = {seuil_eleve:.4f}"
          f"{'' if 'seuil_eleve' in niveaux else ', valeur provisoire du contrat'})", flush=True)
    return {"version": version, "modele": modele, "seuil_moyen": seuil_moyen,
            "seuil_eleve": seuil_eleve, "actions": actions}


# ----------------------------------------------------------------------------- prédiction
def predire(evenements, etat):
    """Applique le modèle à des événements bruts et renvoie les colonnes du contrat (§ 1.1).

    prediction est recalculée à partir de p1 (p1 >= seuil_moyen) : elle est ainsi toujours
    cohérente avec le seuil et avec les niveaux (prediction = 1 <=> niveau moyen ou eleve).
    """
    seuil_moyen, seuil_eleve, actions = etat["seuil_moyen"], etat["seuil_eleve"], etat["actions"]
    # événements illisibles (JSON invalide -> encounter_id nul) écartés : clé obligatoire en base
    entree = (evenements
              .filter(F.col("encounter_id").isNotNull() & F.col("patient_nbr").isNotNull())
              # la vérité terrain est renommée : aucune étape du modèle ne la lit
              .withColumnRenamed("readmitted", "readmitted_reel"))
    p1 = vector_to_array("probability")[1]
    niveau = (F.when(F.col("p1") >= F.lit(seuil_eleve), "eleve")
               .when(F.col("p1") >= F.lit(seuil_moyen), "moyen")
               .otherwise("faible"))
    action = (F.when(F.col("niveau_risque") == "eleve", actions["eleve"])
               .when(F.col("niveau_risque") == "moyen", actions["moyen"])
               .otherwise(actions["faible"]))
    return (etat["modele"].transform(entree)
            .withColumn("p1", p1)
            .withColumn("prediction", (F.col("p1") >= F.lit(seuil_moyen)).cast("short"))
            .withColumn("niveau_risque", niveau)
            .withColumn("action_recommandee", action)
            .withColumn("version_modele", F.lit(etat["version"]))
            .select(F.col("encounter_id").cast("long"), F.col("patient_nbr").cast("long"),
                    "p1", "prediction", "niveau_risque", "action_recommandee", "version_modele",
                    "age", "time_in_hospital", "number_inpatient", "readmitted_reel",
                    F.col("kafka_timestamp").alias("horodatage_kafka")))


def ecrire_postgres(df):
    """Append JDBC dans predictions_lot (le trigger PostgreSQL rend l'écriture idempotente)."""
    (df.select(*COLONNES_SORTIE).write
       .format("jdbc")
       .option("url", JDBC_URL)
       .option("dbtable", TABLE_LOT)
       .option("user", PG_USER)
       .option("password", PG_PASSWORD)
       .option("driver", "org.postgresql.Driver")
       .option("batchsize", "1000")
       .mode("append")
       .save())


def main():
    # sans barre de progression : le journal ne garde que les bilans des micro-lots
    spark = (SparkSession.builder.appName("inference-readmission")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # Modèle chargé au démarrage ; le job s'arrête tout de suite s'il n'existe pas
    etat = charger_modele(spark, version_latest(spark))

    def traiter_lot(lot, batch_id):
        """Un micro-lot : (nouveau modèle ?) -> prédiction -> PostgreSQL -> bilan console."""
        nonlocal etat
        # LATEST relu à chaque lot : bascule v1 -> v2 sans redémarrage
        try:
            version = version_latest(spark)
            if version and version != etat["version"]:
                print(f"[batch {batch_id}] LATEST -> {version} : rechargement du modèle", flush=True)
                etat = charger_modele(spark, version)
        except Exception as erreur:  # HDFS indisponible un instant : on garde le modèle courant
            print(f"[batch {batch_id}] LATEST illisible ({type(erreur).__name__}), "
                  f"modèle {etat['version']} conservé", flush=True)

        resultat = predire(lot, etat).persist()
        try:
            # un seul passage sur les données : répartition des niveaux (le total s'en déduit)
            repartition = {r["niveau_risque"]: r["n"] for r in
                           resultat.groupBy("niveau_risque").agg(F.count("*").alias("n")).collect()}
            total = sum(repartition.values())
            if total == 0:
                return
            ecrire_postgres(resultat)
            detail = "  ".join(f"{n} {repartition.get(n, 0)} ({100 * repartition.get(n, 0) / total:.0f} %)"
                               for n in ("faible", "moyen", "eleve"))
            print(f"[batch {batch_id}] {total} prédictions ({etat['version']}) -> {TABLE_LOT} | {detail}",
                  flush=True)
        finally:
            resultat.unpersist()

    evenements = parser_evenements(lire_kafka(spark, BOOTSTRAP, TOPIC, STARTING_OFFSETS, MAX_OFFSETS))

    # Micro-lots de 20 s ; le checkpoint mémorise les offsets traités : reprise sans perte
    query = (evenements.writeStream
             .foreachBatch(traiter_lot)
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .queryName("inference")
             .start())
    print(f"Inférence démarrée : {TOPIC} -> modèle {etat['version']} -> {JDBC_URL} ({TABLE_LOT})",
          flush=True)

    # Arrêt propre (Ctrl+C, docker stop, kill) : on termine la requête puis la session
    arret = {"demande": False}

    def demander_arret(signum, _frame):
        print(f"Signal {signum} reçu : arrêt de la requête 'inference'...", flush=True)
        arret["demande"] = True

    signal.signal(signal.SIGINT, demander_arret)
    signal.signal(signal.SIGTERM, demander_arret)

    # attente par tranches de 5 s pour que les signaux soient traités
    erreur = None
    try:
        while query.isActive and not arret["demande"]:
            query.awaitTermination(5)
    except Exception as e:  # la requête a échoué (ex. PostgreSQL injoignable)
        erreur = e
    if query.isActive:
        query.stop()
    erreur = erreur or query.exception()
    spark.stop()
    if erreur:
        print(f"La requête s'est arrêtée sur une erreur : {erreur}", file=sys.stderr, flush=True)
        sys.exit(1)
    print("Inférence arrêtée.", flush=True)


if __name__ == "__main__":
    main()
