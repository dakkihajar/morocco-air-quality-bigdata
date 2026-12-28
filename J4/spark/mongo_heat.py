import os
from datetime import date, timedelta
from mongo_combined import upsert_combined_alert
from pymongo import MongoClient, ReplaceOne, ReturnDocument
from pyspark.sql.functions import col, max as spark_max


MONGODB_URI = os.getenv(
    "MONGODB_URI",
    "mongodb://mongodb:27017",
)

MONGODB_DATABASE = os.getenv(
    "MONGODB_DATABASE",
    "morocco_air",
)


def find_hot_runs(documents):
    runs = []
    current_run = []
    previous_date = None

    for document in documents:
        current_date = date.fromisoformat(document["date"])

        is_consecutive = (
            previous_date is not None
            and current_date == previous_date + timedelta(days=1)
        )

        if document.get("jour_chaud") and (
            not current_run or is_consecutive
        ):
            current_run.append(document)
        else:
            if len(current_run) >= 3:
                runs.append(current_run)

            current_run = (
                [document]
                if document.get("jour_chaud")
                else []
            )

        previous_date = current_date

    if len(current_run) >= 3:
        runs.append(current_run)

    return runs


def recompute_heatwaves(city, daily_collection, alerts_collection):
    documents = list(
        daily_collection
        .find({"city": city})
        .sort("date", 1)
    )

    for run in find_hot_runs(documents):
        run_start = run[0]["date"]
        run_end = run[-1]["date"]
        run_length = len(run)
        alert_operations = []

        for document in run:
            daily_collection.update_one(
                {"_id": document["_id"]},
                {
                    "$set": {
                        "vague_chaleur": True,
                        "debut_vague": run_start,
                        "fin_vague": run_end,
                        "longueur_vague": run_length,
                    }
                },
            )

            alert_id = (
                f"heatwave:{city}:{document['date']}"
            )

            alert_document = {
                "_id": alert_id,
                "event_id": alert_id,
                "alert_type": "vague_chaleur",
                "city": city,
                "date": document["date"],
                "tmax": document["tmax"],
                "seuil_chaud": document["seuil_chaud"],
                "jour_tres_chaud": document.get(
                    "jour_tres_chaud",
                    False,
                ),
                "debut_vague": run_start,
                "fin_vague": run_end,
                "longueur_vague": run_length,
            }

            alert_operations.append(
                ReplaceOne(
                    {"_id": alert_id},
                    alert_document,
                    upsert=True,
                )
            )

        if alert_operations:
            alerts_collection.bulk_write(
                alert_operations,
                ordered=False,
            )
        for document in run:
            upsert_combined_alert(
                alerts_collection.database,
                city,
                document["date"],
            )

def write_heat_state_batch(batch_df, batch_id):
    del batch_id

    daily_rows = (
        batch_df
        .filter(
            col("date").isNotNull()
            & col("temperature_2m").isNotNull()
            & col("seuil_chaud").isNotNull()
        )
        .groupBy(
            "city",
            "date",
            "seuil_chaud",
        )
        .agg(
            spark_max("temperature_2m").alias(
                "batch_tmax"
            )
        )
        .collect()
    )

    if not daily_rows:
        return

    client = MongoClient(
        MONGODB_URI,
        serverSelectionTimeoutMS=5000,
    )

    try:
        database = client[MONGODB_DATABASE]
        daily_collection = database["daily_heat"]
        alerts_collection = database["alerts"]
        touched_cities = set()

        for row in daily_rows:
            city = row["city"]
            event_date = row["date"].isoformat()
            threshold = float(row["seuil_chaud"])
            batch_tmax = float(row["batch_tmax"])
            state_id = f"{city}:{event_date}"

            state = daily_collection.find_one_and_update(
                {"_id": state_id},
                {
                    "$set": {
                        "city": city,
                        "date": event_date,
                        "seuil_chaud": threshold,
                    },
                    "$max": {
                        "tmax": batch_tmax,
                    },
                    "$setOnInsert": {
                        "vague_chaleur": False,
                    },
                },
                upsert=True,
                return_document=ReturnDocument.AFTER,
            )

            current_tmax = float(state["tmax"])

            daily_collection.update_one(
                {"_id": state_id},
                {
                    "$set": {
                        "jour_chaud": (
                            current_tmax >= threshold
                        ),
                        "jour_tres_chaud": (
                            current_tmax >= 40.0
                        ),
                    }
                },
            )

            touched_cities.add(city)

        for city in touched_cities:
            recompute_heatwaves(
                city,
                daily_collection,
                alerts_collection,
            )

        print(
            "MongoDB chaleur : "
            f"{len(daily_rows)} état(s) journalier(s) traité(s)."
        )
    finally:
        client.close()
