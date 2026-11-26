"""Producteur Kafka - couche d'ingestion du projet.

Rejoue le dataset « Diabetes 130-US Hospitals (1999-2008) » ligne par ligne,
comme si chaque sortie d'hôpital était publiée en temps réel par le système
d'information hospitalier.

  - topic      : hospital-discharges (variable KAFKA_TOPIC)
  - DLQ        : hospital-discharges-dlq (variable DLQ_TOPIC)
  - clé        : patient_nbr -> tous les séjours d'un patient vont dans la
                 même partition, donc restent ordonnés
  - valeur     : événement JSON plat (voir schema.py)
  - débit      : EVENTS_PER_SECOND événements / seconde (simulation du flux)
"""
import csv
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

from schema import to_event

# Réglages lus dans les variables d'environnement (valeur par défaut sinon)
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "hospital-discharges")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "hospital-discharges-dlq")
DATA_FILE = os.getenv("DATA_FILE", "/data/diabetic_data.csv")
RATE = float(os.getenv("EVENTS_PER_SECOND", "20"))
MAX_EVENTS = int(os.getenv("MAX_EVENTS", "0"))
START_ROW = int(os.getenv("START_ROW", "0"))
LOOP = os.getenv("LOOP", "false").lower() in ("1", "true", "yes")

# Compteurs affichés pendant l'envoi et dans le bilan final
stats = {"sent": 0, "rejected": 0, "acked": 0, "failed": 0}
running = True


def stop(*_):
    global running
    running = False


# Ctrl+C ou arrêt du conteneur : on sort de la boucle proprement (flush à la fin)
signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def on_delivery(err, msg):
    """Callback appelé par Kafka pour chaque message : confirmation ou erreur."""
    if err is not None:
        stats["failed"] += 1
        print(f"[ERREUR] livraison échouée : {err}", file=sys.stderr)
    else:
        stats["acked"] += 1


def main():
    if not os.path.exists(DATA_FILE):
        sys.exit(
            f"Fichier introuvable : {DATA_FILE} "
            "(lancez scripts/download_dataset)"
        )

    # acks=all + idempotence : chaque message est confirmé par Kafka, sans doublon en cas de renvoi
    # linger.ms + lz4 : les messages sont regroupés par petits lots et compressés
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "readmission-producer",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "compression.type": "lz4",
    })

    print(
        f"Producteur connecté à {BOOTSTRAP} | "
        f"topic={TOPIC} | débit={RATE or 'max'} evt/s"
    )

    source = f"replay:{os.path.basename(DATA_FILE)}"
    # 20 événements/s par défaut : simule l'arrivée des sorties en temps réel
    pause = 1.0 / RATE if RATE > 0 else 0
    seq, t0 = 0, time.time()

    # LOOP=true : on recommence le fichier à la fin (flux continu)
    while running:
        with open(DATA_FILE, newline="", encoding="utf-8-sig") as f:
            # DictReader : chaque ligne du CSV devient un dictionnaire {colonne: valeur}
            for i, row in enumerate(csv.DictReader(f)):
                if not running or (MAX_EVENTS and stats["sent"] >= MAX_EVENTS):
                    break

                # START_ROW : reprendre l'envoi à partir d'une ligne donnée
                if i < START_ROW:
                    continue

                now = datetime.now(timezone.utc).isoformat(
                    timespec="milliseconds"
                )

                try:
                    # Ligne CSV -> événement JSON typé (voir schema.py)
                    event = to_event(row, seq, now, source)

                except Exception as error:
                    # Ligne invalide : envoyée dans la DLQ au lieu d'arrêter le producteur
                    rejected_event = {
                        "row_number": i + 2,
                        "error": str(error),
                        "rejected_at": now,
                        "raw_row": row,
                    }

                    producer.produce(
                        DLQ_TOPIC,
                        key=str(row.get("encounter_id", "")),
                        value=json.dumps(rejected_event, ensure_ascii=False),
                        on_delivery=on_delivery,
                    )

                    stats["rejected"] += 1
                    print(f"[DLQ] ligne {i + 2} rejetée : {error}")
                    producer.poll(0)
                    continue

                # Clé = patient_nbr : tous les séjours d'un patient vont dans la même partition (ordre conservé)
                producer.produce(
                    TOPIC,
                    key=str(event["patient_nbr"]),
                    value=json.dumps(event, ensure_ascii=False),
                    on_delivery=on_delivery,
                )

                # Le numéro de séquence augmente uniquement pour un événement valide.
                seq += 1
                stats["sent"] += 1
                # poll : traite les accusés de réception reçus (appelle on_delivery)
                producer.poll(0)

                if stats["sent"] % 500 == 0:
                    rate = stats["sent"] / (time.time() - t0)
                    print(
                        f"{stats['sent']} événements envoyés "
                        f"({stats['acked']} confirmés, {rate:.1f} evt/s) "
                        f"- dernier encounter_id={event['encounter_id']}"
                    )

                if pause:
                    time.sleep(pause)

        if not LOOP or (MAX_EVENTS and stats["sent"] >= MAX_EVENTS):
            break

    # Attend que les messages encore en mémoire soient envoyés (30 s max)
    producer.flush(30)

    print(
        f"Terminé : {stats['sent']} envoyés, "
        f"{stats['rejected']} rejetés, "
        f"{stats['acked']} confirmés, "
        f"{stats['failed']} en échec, "
        f"durée {time.time() - t0:.0f} s"
    )


if __name__ == "__main__":
    main()
