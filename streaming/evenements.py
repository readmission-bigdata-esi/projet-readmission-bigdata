"""Schéma et parsing des événements Kafka « sortie d'hôpital », partagés par les jobs streaming.

Copie fidèle du schéma et du parsing de archive_to_hdfs.py (laissé inchangé pour ne pas
toucher la voie d'archivage du livrable 1). Utilisé par inference_streaming.py (livrable 4).
"""
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

INT_COLUMNS = [
    "encounter_id", "patient_nbr", "admission_type_id", "discharge_disposition_id",
    "admission_source_id", "time_in_hospital", "num_lab_procedures", "num_procedures",
    "num_medications", "number_outpatient", "number_emergency", "number_inpatient",
    "number_diagnoses",
]
STRING_COLUMNS = [
    "race", "gender", "age", "weight", "payer_code", "medical_specialty",
    "diag_1", "diag_2", "diag_3", "max_glu_serum", "A1Cresult",
    "metformin", "repaglinide", "nateglinide", "chlorpropamide", "glimepiride",
    "acetohexamide", "glipizide", "glyburide", "tolbutamide", "pioglitazone",
    "rosiglitazone", "acarbose", "miglitol", "troglitazone", "tolazamide", "examide",
    "citoglipton", "insulin", "glyburide-metformin", "glipizide-metformin",
    "glimepiride-pioglitazone", "metformin-rosiglitazone", "metformin-pioglitazone",
    "change", "diabetesMed", "readmitted",
]

# Schéma de l'événement JSON publié par ingestion/producer.py
EVENT_SCHEMA = StructType(
    [StructField("event_id", StringType()), StructField("event_type", StringType()),
     StructField("event_time", StringType()), StructField("seq", LongType()),
     StructField("source", StringType())]
    + [StructField(c, IntegerType()) for c in INT_COLUMNS]
    + [StructField(c, StringType()) for c in STRING_COLUMNS]
)


def lire_kafka(spark, bootstrap, topic, starting_offsets="earliest", max_offsets=None):
    """Flux brut du topic Kafka (colonnes key, value, partition, offset, timestamp...)."""
    lecteur = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", bootstrap)
               .option("subscribe", topic)
               .option("startingOffsets", starting_offsets)
               .option("failOnDataLoss", "false"))
    if max_offsets:
        # limite la taille d'un micro-lot (rattrapage d'un retard après un arrêt)
        lecteur = lecteur.option("maxOffsetsPerTrigger", str(max_offsets))
    return lecteur.load()


def parser_evenements(raw):
    """value (octets) -> texte -> colonnes selon EVENT_SCHEMA (même parsing que archive_to_hdfs.py).

    partition / offset / horodatage Kafka gardés pour la traçabilité.
    """
    return (raw
        .select(
            F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"))
        .select("e.*", "kafka_partition", "kafka_offset", "kafka_timestamp")
        .withColumn("event_time", F.to_timestamp("event_time")))
