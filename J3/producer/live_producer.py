import argparse
import csv
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from confluent_kafka import Producer


WEATHER_API_URL = "https://api.open-meteo.com/v1/forecast"
AIR_API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

STREAMS = [
    {
        "event_type": "weather",
        "topic": "weather-events",
        "url": WEATHER_API_URL,
        "fields": [
            "temperature_2m",
            "relative_humidity_2m",
            "apparent_temperature",
            "precipitation",
            "wind_speed_10m",
        ],
    },
    {
        "event_type": "air_quality",
        "topic": "air-quality-events",
        "url": AIR_API_URL,
        "fields": [
            "pm10",
            "pm2_5",
            "ozone",
            "nitrogen_dioxide",
        ],
    },
]


def current_utc_time():
    """Retourne l'heure actuelle au format ISO 8601 UTC."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def normalize_event_time(value):
    """Ajoute le fuseau UTC si Open-Meteo ne le fournit pas."""
    if value.endswith("Z"):
        return value

    if len(value) >= 6 and value[-6] in ("+", "-") and value[-3] == ":":
        return value

    return f"{value}Z"


def load_cities(path):
    """Charge les villes, coordonnées et régions du fichier CSV."""
    cities = []

    with Path(path).open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            cities.append(
                {
                    "city": row["city"],
                    "latitude": float(row["latitude"]),
                    "longitude": float(row["longitude"]),
                    "region": row["region"],
                }
            )

    if not cities:
        raise ValueError("Le fichier des villes est vide.")

    return cities


def fetch_current_data(session, city, stream):
    """Récupère les mesures actuelles d'une ville depuis Open-Meteo."""
    parameters = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "current": ",".join(stream["fields"]),
        "timezone": "GMT",
    }

    response = session.get(
        stream["url"],
        params=parameters,
        timeout=30,
    )
    response.raise_for_status()

    payload = response.json()

    if "current" not in payload:
        raise ValueError("La réponse Open-Meteo ne contient pas 'current'.")

    return payload["current"]


def build_event(city, stream, current_data):
    """Transforme la réponse Open-Meteo selon le contrat Kafka."""
    event_time = normalize_event_time(current_data["time"])

    event_id = (
        f"open-meteo:{stream['event_type']}:"
        f"{city['city']}:{event_time}"
    )

    return {
        "schema_version": "1.0",
        "event_id": event_id,
        "event_type": stream["event_type"],
        "event_time": event_time,
        "ingested_at": current_utc_time(),
        "source": "open-meteo",
        "mode": "live",
        "city": city["city"],
        "region": city["region"],
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "data": {
            field: current_data.get(field)
            for field in stream["fields"]
        },
    }


def delivery_report(error, message):
    """Affiche le résultat de l'envoi Kafka."""
    if error is not None:
        print(f"Échec Kafka : {error}")
        return

    print(
        f"Envoyé : topic={message.topic()} "
        f"partition={message.partition()} "
        f"offset={message.offset()}"
    )


def publish_event(producer, topic, event):
    """Envoie un événement JSON dans Kafka avec la ville comme clé."""
    producer.produce(
        topic=topic,
        key=event["city"].encode("utf-8"),
        value=json.dumps(
            event,
            ensure_ascii=False,
        ).encode("utf-8"),
        callback=delivery_report,
    )

    producer.poll(0)


def collect_once(producer, cities, session, last_sent):
    """Effectue une collecte météo et pollution pour toutes les villes."""
    queued_messages = 0

    for city in cities:
        for stream in STREAMS:
            try:
                current_data = fetch_current_data(
                    session,
                    city,
                    stream,
                )

                event = build_event(
                    city,
                    stream,
                    current_data,
                )

                stream_key = (
                    stream["event_type"],
                    city["city"],
                )

                if last_sent.get(stream_key) == event["event_id"]:
                    print(
                        f"Ignoré : aucune nouvelle mesure pour "
                        f"{city['city']} / {stream['event_type']}"
                    )
                    continue

                publish_event(
                    producer,
                    stream["topic"],
                    event,
                )

                last_sent[stream_key] = event["event_id"]
                queued_messages += 1

            except (requests.RequestException, ValueError, KeyError) as error:
                print(
                    f"Erreur pour {city['city']} / "
                    f"{stream['event_type']} : {error}"
                )

    remaining = producer.flush(30)

    print(
        f"Collecte terminée : {queued_messages} messages préparés, "
        f"{remaining} non livrés."
    )


def main():
    parser = argparse.ArgumentParser(
        description="Producteur Open-Meteo vers Kafka"
    )

    parser.add_argument(
        "--cities-file",
        default="config/cities.csv",
        help="Chemin vers le fichier CSV des villes",
    )

    parser.add_argument(
        "--once",
        action="store_true",
        help="Effectue une seule collecte puis s'arrête",
    )

    parser.add_argument(
        "--interval",
        type=int,
        default=300,
        help="Intervalle entre deux collectes, en secondes",
    )

    arguments = parser.parse_args()

    cities = load_cities(arguments.cities_file)

    producer = Producer(
        {
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS",
                "localhost:9092",
            ),
            "client.id": "open-meteo-live-producer",
            "enable.idempotence": True,
            "acks": "all",
        }
    )

    session = requests.Session()
    last_sent = {}

    while True:
        collect_once(
            producer,
            cities,
            session,
            last_sent,
        )

        if arguments.once:
            break

        print(
            f"Prochaine collecte dans "
            f"{arguments.interval} secondes..."
        )
        time.sleep(arguments.interval)


if __name__ == "__main__":
    main()
