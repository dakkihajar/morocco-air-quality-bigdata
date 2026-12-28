import os

from pymongo import MongoClient, ReplaceOne
from mongo_heat import write_heat_state_batch
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    from_json,
    greatest,
    lit,
    to_date,
    try_to_timestamp,
    when,
)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from mongo_combined import upsert_combined_alert

KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "broker:19092",
)

MONGODB_URI = os.getenv(
    "MONGODB_URI",
    "mongodb://mongodb:27017",
)

MONGODB_DATABASE = os.getenv(
    "MONGODB_DATABASE",
    "morocco_air",
)

DATA_SCHEMA = StructType(
    [
        StructField("temperature_2m", DoubleType()),
        StructField("relative_humidity_2m", DoubleType()),
        StructField("apparent_temperature", DoubleType()),
        StructField("precipitation", DoubleType()),
        StructField("wind_speed_10m", DoubleType()),
        StructField("pm10", DoubleType()),
        StructField("pm2_5", DoubleType()),
        StructField("ozone", DoubleType()),
        StructField("nitrogen_dioxide", DoubleType()),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("schema_version", StringType()),
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_time", StringType()),
        StructField("ingested_at", StringType()),
        StructField("source", StringType()),
        StructField("mode", StringType()),
        StructField("city", StringType()),
        StructField("region", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("data", DATA_SCHEMA),
    ]
)
EAQI_THRESHOLDS = {
    "pm2_5": [5, 15, 50, 90, 140],
    "pm10": [15, 45, 120, 195, 270],
    "ozone": [60, 100, 120, 160, 180],
    "nitrogen_dioxide": [10, 25, 60, 100, 150],
}


def eaqi_subindex(column_name, thresholds):
    value = col(column_name)

    result = when(
        value.isNull(),
        lit(None).cast("integer"),
    )

    for level, upper_bound in enumerate(thresholds, start=1):
        result = result.when(
            value <= upper_bound,
            lit(level),
        )

    return result.otherwise(lit(6))

def write_air_alert_partition(rows):
    operations = []
    dates_to_check = set()

    for row in rows:
        document = row.asDict(recursive=True)
        event_id = document.get("event_id")

        if not event_id:
            continue
        event_time = document.get("event_time")

        if event_time is not None:
            if hasattr(event_time, "date"):
                event_date = event_time.date().isoformat()
            else:
                event_date = str(event_time)[:10]

            document["date"] = event_date
            dates_to_check.add(
                (
                    document["city"],
                    event_date,
                )
            )
        document["_id"] = f"air:{event_id}"
        document["alert_type"] = (
            "poussieres"
            if document.get("alerte_poussieres")
            else "pollution"
        )

        operations.append(
            ReplaceOne(
                {"_id": document["_id"]},
                document,
                upsert=True,
            )
        )

    if not operations:
        return

    client = MongoClient(
        MONGODB_URI,
        serverSelectionTimeoutMS=5000,
    )

    try:
        collection = client[MONGODB_DATABASE]["alerts"]
        collection.bulk_write(
            operations,
            ordered=False,
        )
        for city, event_date in dates_to_check:
            upsert_combined_alert(
                client[MONGODB_DATABASE],
                city,
                event_date,
            )
    finally:
        client.close()


def write_air_alert_batch(batch_df, batch_id):
    del batch_id

    (
        batch_df
        .filter(col("alerte_air"))
        .foreachPartition(write_air_alert_partition)
    )

spark = (
    SparkSession.builder
    .appName("MoroccoAirStreaming")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
heat_thresholds = (
    spark.read
    .option("header", "true")
    .schema("city STRING, seuil_chaud DOUBLE")
    .csv("/opt/project/config/heat_thresholds.csv")
)


print(f"Seuils chaleur chargés : {heat_thresholds.count()}")

print("Démarrage de Spark Structured Streaming...")
print(f"Kafka : {KAFKA_SERVERS}")

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", "weather-events,air-quality-events")
    .option("startingOffsets", "latest")
    .load()
)

parsed_events = (
    kafka_stream
    .select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        from_json(
            col("value").cast("string"),
            EVENT_SCHEMA,
        ).alias("event"),
    )
    .filter(col("event").isNotNull())
    .select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("kafka_timestamp"),
        col("event.event_id").alias("event_id"),
        col("event.event_type").alias("event_type"),
        coalesce(
            try_to_timestamp(
                col("event.event_time"),
                lit("yyyy-MM-dd'T'HH:mmX"),
            ),
            try_to_timestamp(
                col("event.event_time"),
                lit("yyyy-MM-dd'T'HH:mm:ssXXX"),
            ),
        ).alias("event_time"),
        col("event.mode").alias("mode"),
        col("event.city").alias("city"),
        col("event.region").alias("region"),
        col("event.latitude").alias("latitude"),
        col("event.longitude").alias("longitude"),
        col("event.data.temperature_2m").alias("temperature_2m"),
        col("event.data.relative_humidity_2m").alias(
            "relative_humidity_2m"
        ),
        col("event.data.apparent_temperature").alias(
            "apparent_temperature"
        ),
        col("event.data.precipitation").alias("precipitation"),
        col("event.data.wind_speed_10m").alias("wind_speed_10m"),
        col("event.data.pm10").alias("pm10"),
        col("event.data.pm2_5").alias("pm2_5"),
        col("event.data.ozone").alias("ozone"),
        col("event.data.nitrogen_dioxide").alias(
            "nitrogen_dioxide"
        ),
    )
)
weather_events = (
    parsed_events
    .filter(col("event_type") == "weather")
    .join(
        heat_thresholds,
        on="city",
        how="left",
    )
    .withColumn(
        "date",
        to_date(col("event_time")),
    )
    .withColumn(
        "depasse_seuil_chaud",
        coalesce(
            col("temperature_2m") >= col("seuil_chaud"),
            lit(False),
        ),
    )
    .withColumn(
        "jour_tres_chaud",
        coalesce(
            col("temperature_2m") >= lit(40.0),
            lit(False),
        ),
    )
)
air_events = (
    parsed_events
    .filter(col("event_type") == "air_quality")
    .withColumn(
        "idx_pm2_5",
        eaqi_subindex(
            "pm2_5",
            EAQI_THRESHOLDS["pm2_5"],
        ),
    )
    .withColumn(
        "idx_pm10",
        eaqi_subindex(
            "pm10",
            EAQI_THRESHOLDS["pm10"],
        ),
    )
    .withColumn(
        "idx_ozone",
        eaqi_subindex(
            "ozone",
            EAQI_THRESHOLDS["ozone"],
        ),
    )
    .withColumn(
        "idx_nitrogen_dioxide",
        eaqi_subindex(
            "nitrogen_dioxide",
            EAQI_THRESHOLDS["nitrogen_dioxide"],
        ),
    )
    .withColumn(
        "eaqi",
        greatest(
            col("idx_pm2_5"),
            col("idx_pm10"),
            col("idx_ozone"),
            col("idx_nitrogen_dioxide"),
        ),
    )
)
alert_events = (
    air_events
    .withColumn(
        "polluant_dominant",
        when(
            col("eaqi") == col("idx_pm2_5"),
            lit("pm2_5"),
        )
        .when(
            col("eaqi") == col("idx_pm10"),
            lit("pm10"),
        )
        .when(
            col("eaqi") == col("idx_ozone"),
            lit("ozone"),
        )
        .when(
            col("eaqi") == col("idx_nitrogen_dioxide"),
            lit("nitrogen_dioxide"),
        ),
    )
    .withColumn(
        "eaqi_libelle",
        when(col("eaqi") == 1, lit("Bon"))
        .when(col("eaqi") == 2, lit("Passable"))
        .when(col("eaqi") == 3, lit("Modéré"))
        .when(col("eaqi") == 4, lit("Mauvais"))
        .when(col("eaqi") == 5, lit("Très mauvais"))
        .when(col("eaqi") == 6, lit("Extrêmement mauvais")),
    )
    .withColumn(
        "alerte_air",
        coalesce(
            col("eaqi") >= lit(5),
            lit(False),
        ),
    )
)
classified_events = (
    alert_events
    .withColumn(
        "ratio_pm25_pm10",
        when(
            col("pm10") > 0,
            col("pm2_5") / col("pm10"),
        ),
    )
    .withColumn(
        "alerte_poussieres",
        coalesce(
            col("alerte_air")
            & (col("polluant_dominant") == lit("pm10"))
            & (col("ratio_pm25_pm10") < lit(0.3)),
            lit(False),
        ),
    )
    .withColumn(
        "alerte_pollution",
        col("alerte_air") & ~col("alerte_poussieres"),
    )
)
weather_output = weather_events.select(
    "event_id",
    "event_time",
    "mode",
    "city",
    "temperature_2m",
    "seuil_chaud",
    "depasse_seuil_chaud",
    "jour_tres_chaud",
)
air_output = classified_events.select(
    "event_id",
    "event_time",
    "mode",
    "city",
    "pm2_5",
    "idx_pm2_5",
    "pm10",
    "idx_pm10",
    "ozone",
    "idx_ozone",
    "nitrogen_dioxide",
    "idx_nitrogen_dioxide",
    "eaqi",
    "eaqi_libelle",
    "polluant_dominant",
    "alerte_air",
    "ratio_pm25_pm10",
    "alerte_poussieres",
    "alerte_pollution",
)
query = (
    air_output.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", "50")
    .option(
        "checkpointLocation",
        "/tmp/spark-checkpoints/air-classification-v1",
    )
    .start()
)

heat_query = (
    weather_output.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", "50")
    .option(
        "checkpointLocation",
        "/tmp/spark-checkpoints/heat-classification-v1",
    )
    .start()
)

mongo_air_query = (
    air_output.writeStream
    .option(
        "checkpointLocation",
        "/tmp/spark-checkpoints/mongo-air-v1",
    )
    .foreachBatch(write_air_alert_batch)
    .start()
)

mongo_heat_query = (
    weather_events.writeStream
    .option(
        "checkpointLocation",
        "/tmp/spark-checkpoints/mongo-heat-v1",
    )
    .foreachBatch(write_heat_state_batch)
    .start()
)

print("Spark calcule maintenant les alertes de qualité de l'air.")

print("Spark calcule aussi les dépassements des seuils de chaleur.")

spark.streams.awaitAnyTermination()
