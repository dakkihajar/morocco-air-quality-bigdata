import argparse
import csv
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer


MOROCCO_SUMMER_TIMEZONE = timezone(timedelta(hours=1))

STREAMS = {
    "weather": {
        "topic": "weather-events",
        "fields": [
            "temperature_2m",
            "relative_humidity_2m",
            "apparent_temperature",
            "precipitation",
            "wind_speed_10m",
        ],
    },
    "air_quality": {
        "topic": "air-quality-events",
        "fields": [
            "pm10",
            "pm2_5",
            "ozone",
            "nitrogen_dioxide",
        ],
    },
}


def current_utc_time():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def normalize_historical_time(value):
    parsed_time = datetime.fromisoformat(value)

    if parsed_time.tzinfo is None:
        parsed_time = parsed_time.replace(
            tzinfo=MOROCCO_SUMMER_TIMEZONE
        )

    return parsed_time.isoformat()


def parse_number(value):
    if value is None:
        return None

    cleaned_value = value.strip()

    if cleaned_value == "" or cleaned_value.lower() in {
        "null",
        "none",
        "nan",
    }:
        return None

    return float(cleaned_value)


def load_city_metadata(path):
    cities = {}

    with Path(path).open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            cities[row["city"]] = {
                "region": row["region"],
                "latitude": float(row["latitude"]),
                "longitude": float(row["longitude"]),
            }

    return cities


def load_events(directory, event_type, cities):
    stream = STREAMS[event_type]
    events = []

    csv_files = sorted(Path(directory).glob("*.csv"))

    if not csv_files:
        raise FileNotFoundError(
            f"Aucun fichier CSV trouvé dans {directory}"
        )

    for csv_path in csv_files:
        print(f"Lecture de {csv_path}")

        with csv_path.open(encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file)

            for row in reader:
                city_name = row["city"]

                if city_name not in cities:
                    raise ValueError(
                        f"Ville inconnue dans Bronze : {city_name}"
                    )

                event_time = normalize_historical_time(row["time"])
                city_metadata = cities[city_name]

                event = {
                    "schema_version": "1.0",
                    "event_id": (
                        f"open-meteo:{event_type}:"
                        f"{city_name}:{event_time}"
                    ),
                    "event_type": event_type,
                    "event_time": event_time,
                    "ingested_at": None,
                    "source": "open-meteo",
                    "mode": "replay",
                    "city": city_name,
                    "region": city_metadata["region"],
                    "latitude": city_metadata["latitude"],
                    "longitude": city_metadata["longitude"],
                    "data": {
                        field: parse_number(row.get(field))
                        for field in stream["fields"]
                    },
                }

                events.append(
                    {
                        "topic": stream["topic"],
                        "event": event,
                    }
                )

    return events


def replay_events(producer, events, events_per_second):
    if events_per_second <= 0:
        raise ValueError(
            "Le débit doit être strictement supérieur à zéro."
        )

    delivery_errors = []

    def delivery_report(error, message):
        if error is not None:
            delivery_errors.append(str(error))

    start_time = time.monotonic()

    for index, item in enumerate(events, start=1):
        event = item["event"]
        event["ingested_at"] = current_utc_time()

        encoded_event = json.dumps(
            event,
            ensure_ascii=False,
        ).encode("utf-8")

        while True:
            try:
                producer.produce(
                    topic=item["topic"],
                    key=event["city"].encode("utf-8"),
                    value=encoded_event,
                    callback=delivery_report,
                )
                break
            except BufferError:
                producer.poll(1)

        producer.poll(0)

        if index % 1000 == 0 or index == len(events):
            print(
                f"Progression : {index}/{len(events)} événements"
            )

        expected_elapsed_time = index / events_per_second
        actual_elapsed_time = time.monotonic() - start_time
        sleep_duration = expected_elapsed_time - actual_elapsed_time

        if sleep_duration > 0:
            time.sleep(sleep_duration)

    remaining_messages = producer.flush(60)
    elapsed_time = time.monotonic() - start_time
    measured_rate = len(events) / max(elapsed_time, 0.001)

    print(f"Événements rejoués : {len(events)}")
    print(f"Durée : {elapsed_time:.2f} secondes")
    print(f"Débit mesuré : {measured_rate:.2f} événements/s")
    print(f"Messages non livrés : {remaining_messages}")
    print(f"Erreurs de livraison : {len(delivery_errors)}")


def main():
    parser = argparse.ArgumentParser(
        description="Simulateur de rejeu Bronze vers Kafka"
    )

    parser.add_argument(
        "--weather-dir",
        default="/data/bronze/meteo",
    )

    parser.add_argument(
        "--air-dir",
        default="/data/bronze/air",
    )

    parser.add_argument(
        "--cities-file",
        default="config/cities.csv",
    )

    parser.add_argument(
        "--events-per-second",
        type=float,
        default=10.0,
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Nombre maximal d'événements, 0 pour tout rejouer",
    )

    arguments = parser.parse_args()

    cities = load_city_metadata(arguments.cities_file)

    events = load_events(
        arguments.weather_dir,
        "weather",
        cities,
    )

    events.extend(
        load_events(
            arguments.air_dir,
            "air_quality",
            cities,
        )
    )

    events.sort(
        key=lambda item: (
            item["event"]["event_time"],
            item["event"]["event_type"],
            item["event"]["city"],
        )
    )

    if arguments.limit > 0:
        events = events[: arguments.limit]

    print(f"Nombre d'événements à rejouer : {len(events)}")

    producer = Producer(
        {
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS",
                "localhost:9092",
            ),
            "client.id": "open-meteo-replay-producer",
            "enable.idempotence": True,
            "acks": "all",
        }
    )

    replay_events(
        producer,
        events,
        arguments.events_per_second,
    )


if __name__ == "__main__":
    main()
